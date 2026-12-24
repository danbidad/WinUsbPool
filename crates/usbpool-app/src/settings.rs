use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs,
    io::{self, Write},
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use usbpool_core::{config::APP_DATA_DIR, CacheMode, CompressionCodec, RaidMode};
#[cfg(windows)]
use usbpool_win::protection::default_meta_root;
#[cfg(windows)]
use usbpool_win::volumes::{default_backup_root, default_mount_root};

use crate::{AppError, Result};

#[cfg(windows)]
use usbpool_win::volumes::HUB_WRITE_LIMIT_MAX;
#[cfg(not(windows))]
const HUB_WRITE_LIMIT_MAX: usize = 16;

pub const CONFIG_FILE: &str = "gui-config.json";
pub const MIB: u64 = 1024 * 1024;

pub fn default_ram_cache_mb() -> u64 {
    usbpool_core::DEFAULT_RAM_CACHE_BYTES / MIB
}

pub fn default_cache_mb() -> u64 {
    usbpool_core::DEFAULT_MAX_CACHE_BYTES / MIB
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum MountMode {
    #[default]
    Disk,
    Network,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RegisteredPool {
    pub pool_id: String,
    pub name: String,
    pub meta_dir: PathBuf,
    pub mount_point: String,
    #[serde(default)]
    pub mount_mode: MountMode,
    pub auto_mount: bool,
    #[serde(default)]
    pub raid_mode: Option<RaidMode>,
    #[serde(default)]
    pub reserve_percent: Option<u8>,
    pub cache_mode: CacheMode,
    #[serde(default = "default_ram_cache_mb")]
    pub ram_cache_mb: u64,
    #[serde(default = "default_cache_mb")]
    pub cache_mb: u64,
    #[serde(default)]
    pub compression: CompressionCodec,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_compression: Option<CompressionCodec>,
}

fn default_config_version() -> u32 {
    2
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct ManagedVolumeRecord {
    pub original_drive_letter: Option<char>,
    pub managed_mount_path: Option<PathBuf>,
    pub last_label: String,
    pub last_pool_id: Option<String>,
    pub last_member_id: Option<u32>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct AppConfig {
    #[serde(default = "default_config_version")]
    pub config_version: u32,
    pub pool_root: PathBuf,
    pub mount_root: PathBuf,
    pub backup_root: PathBuf,
    pub theme: String,
    pub language: String,
    pub close_action: String,
    #[serde(default)]
    pub backup_metadata_on_unmount: bool,
    #[serde(default)]
    pub auto_backup_metadata_while_mounted: bool,
    #[serde(default, skip_serializing)]
    minimize_to_tray: Option<bool>,
    pub launch_on_startup: bool,
    pub trace_fs_timing: bool,
    pub pools: Vec<RegisteredPool>,
    pub volume_registry: BTreeMap<String, ManagedVolumeRecord>,
    #[serde(default)]
    pub hub_external_power: BTreeMap<String, bool>,
    #[serde(default)]
    pub hub_write_limits: BTreeMap<String, usize>,
    pub hub_power_protection_enabled: bool,
    #[serde(default, with = "hub_cooldowns")]
    pub hub_switch_cooldown_ms: BTreeMap<String, u64>,
    pub hub_flush_on_switch: bool,
    pub auto_recover_on_reconnect: bool,
    #[serde(default)]
    pub volume_hub_overrides: BTreeMap<String, String>,
    #[serde(default)]
    pub verified_defender_paths: BTreeSet<String>,
}

impl Default for AppConfig {
    fn default() -> Self {
        #[cfg(windows)]
        let (pool_root, mount_root, backup_root) = (
            default_meta_root(),
            default_mount_root(),
            default_backup_root(),
        );
        #[cfg(not(windows))]
        let (pool_root, mount_root, backup_root) = {
            let root = env::var_os("LOCALAPPDATA")
                .filter(|path| !path.is_empty())
                .map_or_else(env::temp_dir, PathBuf::from)
                .join(APP_DATA_DIR);
            (
                root.join("pools"),
                root.join("mounts"),
                root.join("backups"),
            )
        };
        Self {
            config_version: default_config_version(),
            pool_root,
            mount_root,
            backup_root,
            theme: "system".into(),
            language: "auto".into(),
            close_action: "ask".into(),
            backup_metadata_on_unmount: false,
            auto_backup_metadata_while_mounted: false,
            minimize_to_tray: None,
            launch_on_startup: false,
            trace_fs_timing: false,
            pools: Vec::new(),
            volume_registry: BTreeMap::new(),
            hub_external_power: BTreeMap::new(),
            hub_write_limits: BTreeMap::new(),
            hub_power_protection_enabled: true,
            hub_switch_cooldown_ms: BTreeMap::new(),
            hub_flush_on_switch: false,
            auto_recover_on_reconnect: true,
            volume_hub_overrides: BTreeMap::new(),
            verified_defender_paths: BTreeSet::new(),
        }
    }
}

impl AppConfig {
    pub fn path() -> Result<PathBuf> {
        env::var_os("LOCALAPPDATA")
            .filter(|path| !path.is_empty())
            .map(|path| PathBuf::from(path).join(APP_DATA_DIR).join(CONFIG_FILE))
            .ok_or_else(|| AppError::Message("LOCALAPPDATA is unavailable".into()))
    }

    pub fn load(path: &Path) -> Result<Self> {
        match read_config(path) {
            Ok(bytes) => {
                let mut raw: serde_json::Value = serde_json::from_slice(&bytes)?;
                let version = raw.get("config_version").and_then(|v| v.as_u64()).unwrap_or(1);
                if version < 2 {
                    if let Some(pools) = raw.get_mut("pools").and_then(|pools| pools.as_array_mut()) {
                        for pool in pools.iter_mut().filter_map(|pool| pool.as_object_mut()) {
                            pool.insert("compression".into(), "none".into());
                            pool.remove("pending_compression");
                        }
                    }
                }
                let has_close_action = raw.get("close_action").is_some();
                let mut config: Self = serde_json::from_value(raw)?;
                if let Some(minimize) = config.minimize_to_tray.take() {
                    if !has_close_action {
                        config.close_action = if minimize { "tray" } else { "exit" }.into();
                    }
                }
                config.config_version = default_config_version();
                config.normalize_hub_settings();
                Ok(config)
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Self::default()),
            Err(error) => Err(error.into()),
        }
    }

    fn normalize_hub_settings(&mut self) {
        for (hub_id, powered) in std::mem::take(&mut self.hub_external_power) {
            self.hub_external_power
                .entry(hub_id.trim().to_ascii_uppercase())
                .and_modify(|current| *current &= powered)
                .or_insert(powered);
        }
        for (hub_id, limit) in std::mem::take(&mut self.hub_write_limits) {
            let key = hub_id.trim().to_ascii_uppercase();
            if !key.is_empty() && limit > 0 {
                let limit = limit.min(HUB_WRITE_LIMIT_MAX);
                self.hub_write_limits
                    .entry(key)
                    .and_modify(|current| *current = (*current).min(limit))
                    .or_insert(limit);
            }
        }
        self.hub_switch_cooldown_ms = hub_cooldowns::normalize(&self.hub_switch_cooldown_ms);
        for (volume_guid, hub_id) in std::mem::take(&mut self.volume_hub_overrides) {
            self.set_volume_hub_override(&volume_guid, Some(&hub_id));
        }
    }

    pub fn hub_settings(&self) -> HubSettings {
        HubSettings {
            hub_external_power: self.hub_external_power.clone(),
            hub_write_limits: self.hub_write_limits.clone(),
            hub_power_protection_enabled: self.hub_power_protection_enabled,
            hub_switch_cooldown_ms: hub_cooldowns::normalize(&self.hub_switch_cooldown_ms),
            hub_flush_on_switch: self.hub_flush_on_switch,
            auto_recover_on_reconnect: self.auto_recover_on_reconnect,
            volume_hub_overrides: self.volume_hub_overrides.clone(),
        }
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        let parent = path
            .parent()
            .ok_or_else(|| AppError::Message("Missing configuration directory".into()))?;
        fs::create_dir_all(parent)?;
        let mut temp = tempfile::NamedTempFile::new_in(parent)?;
        let mut config = self.clone();
        config.config_version = default_config_version();
        config.normalize_hub_settings();
        serde_json::to_writer_pretty(&mut temp, &config)?;
        temp.flush()?;
        temp.as_file().sync_all()?;
        temp.persist(path).map_err(|error| error.error)?;
        Ok(())
    }

    pub fn record(
        &mut self,
        guid: &str,
        letter: Option<char>,
        label: &str,
    ) -> &mut ManagedVolumeRecord {
        let record = self
            .volume_registry
            .entry(guid.to_ascii_lowercase())
            .or_default();
        record.original_drive_letter = record.original_drive_letter.or(letter);
        label.clone_into(&mut record.last_label);
        record
    }

    pub fn volume_record(&self, guid: &str) -> Option<&ManagedVolumeRecord> {
        self.volume_registry.get(&guid.to_ascii_lowercase())
    }

    pub fn hub_has_external_power(&self, hub_id: &str) -> bool {
        self.hub_external_power
            .get(&hub_id.trim().to_ascii_uppercase())
            .copied()
            .unwrap_or(false)
    }

    pub fn set_hub_external_power(&mut self, hub_id: &str, powered: bool) {
        self.hub_external_power
            .insert(hub_id.trim().to_ascii_uppercase(), powered);
    }

    pub fn hub_write_limit(&self, hub_id: &str) -> usize {
        self.hub_write_limits
            .get(&hub_id.trim().to_ascii_uppercase())
            .copied()
            .unwrap_or(usbpool_core::UNPOWERED_HUB_MAX_CONCURRENT_WRITES)
    }

    pub fn set_hub_write_limit(&mut self, hub_id: &str, limit: Option<usize>) {
        let key = hub_id.trim().to_ascii_uppercase();
        if key.is_empty() {
            return;
        }
        match limit {
            Some(0) => {}
            Some(limit) => {
                self.hub_write_limits
                    .insert(key, limit.min(HUB_WRITE_LIMIT_MAX));
            }
            None => {
                self.hub_write_limits.remove(&key);
            }
        }
    }

    pub fn set_volume_hub_override(&mut self, volume_guid: &str, hub_id: Option<&str>) {
        let key = volume_guid.trim().to_ascii_lowercase();
        match hub_id.map(str::trim).filter(|id| !id.is_empty()) {
            Some(id) => self
                .volume_hub_overrides
                .insert(key, id.to_ascii_uppercase()),
            None => self.volume_hub_overrides.remove(&key),
        };
    }
}

fn read_config(path: &Path) -> io::Result<Vec<u8>> {
    fs::read(path).or_else(|error| {
        if error.kind() == io::ErrorKind::NotFound
            && path.ends_with(Path::new(APP_DATA_DIR).join(CONFIG_FILE))
        {
            if let Some(parent) = path.parent() {
                return fs::read(parent.with_file_name("usbpool").join(CONFIG_FILE));
            }
        }
        Err(error)
    })
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct HubSettings {
    pub hub_external_power: BTreeMap<String, bool>,
    pub hub_write_limits: BTreeMap<String, usize>,
    pub hub_power_protection_enabled: bool,
    #[serde(default, with = "hub_cooldowns")]
    pub hub_switch_cooldown_ms: BTreeMap<String, u64>,
    pub hub_flush_on_switch: bool,
    pub auto_recover_on_reconnect: bool,
    pub volume_hub_overrides: BTreeMap<String, String>,
}

impl Default for HubSettings {
    fn default() -> Self {
        AppConfig::default().hub_settings()
    }
}

mod hub_cooldowns {
    use super::*;

    pub(super) fn normalize(values: &BTreeMap<String, u64>) -> BTreeMap<String, u64> {
        let mut normalized = BTreeMap::<String, u64>::new();
        for (id, &value) in values {
            let id = id.trim().to_ascii_uppercase();
            if !id.is_empty() {
                let value = value.min(500);
                normalized
                    .entry(id)
                    .and_modify(|current| *current = (*current).max(value))
                    .or_insert(value);
            }
        }
        normalized
    }

    pub(super) fn serialize<S: serde::Serializer>(
        values: &BTreeMap<String, u64>,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        normalize(values).serialize(serializer)
    }

    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<BTreeMap<String, u64>, D::Error> {
        BTreeMap::deserialize(deserializer).map(|values| normalize(&values))
    }
}

impl HubSettings {
    pub fn load_best_effort(path: &Path) -> Self {
        let Some(mut raw) = read_config(path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
        else {
            return Self::default();
        };
        let mut config = AppConfig {
            hub_external_power: read_hub_field(&mut raw, "hub_external_power"),
            hub_write_limits: read_hub_field(&mut raw, "hub_write_limits"),
            hub_power_protection_enabled: read_hub_field::<Option<bool>>(
                &mut raw,
                "hub_power_protection_enabled",
            )
            .unwrap_or(true),
            hub_switch_cooldown_ms: read_hub_field(&mut raw, "hub_switch_cooldown_ms"),
            hub_flush_on_switch: read_hub_field(&mut raw, "hub_flush_on_switch"),
            auto_recover_on_reconnect: read_hub_field::<Option<bool>>(
                &mut raw,
                "auto_recover_on_reconnect",
            )
            .unwrap_or(true),
            volume_hub_overrides: read_hub_field(&mut raw, "volume_hub_overrides"),
            ..AppConfig::default()
        };
        config.normalize_hub_settings();
        config.hub_external_power.remove("");
        config.volume_hub_overrides.remove("");
        config.hub_settings()
    }

    pub fn load_default() -> Self {
        AppConfig::path()
            .map(|path| Self::load_best_effort(&path))
            .unwrap_or_default()
    }
}

fn read_hub_field<T: serde::de::DeserializeOwned + Default>(
    raw: &mut serde_json::Value,
    field: &str,
) -> T {
    raw.get_mut(field)
        .and_then(|value| serde_json::from_value(value.take()).ok())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config_with_saved_paths(root: &Path, label: &str) -> AppConfig {
        let mut config = AppConfig::default();
        config.pool_root = root.join(format!("{label}-pools"));
        config.mount_root = root.join(format!("{label}-mounts"));
        config.backup_root = root.join(format!("{label}-backups"));
        config.theme = label.to_owned();
        config.pools.push(RegisteredPool {
            pool_id: format!("{label}-pool"),
            name: format!("{label} pool"),
            meta_dir: root.join(format!("{label}-metadata")),
            mount_point: "M:".into(),
            mount_mode: MountMode::Disk,
            auto_mount: true,
            raid_mode: None,
            reserve_percent: None,
            cache_mode: CacheMode::WriteBack,
            ram_cache_mb: default_ram_cache_mb(),
            cache_mb: default_cache_mb(),
            compression: CompressionCodec::None,
            pending_compression: None,
        });
        let volume = config.record("volume-guid", Some('R'), "Archive");
        volume.managed_mount_path = Some(root.join(format!("{label}-managed-mount")));
        volume.last_pool_id = Some(format!("{label}-pool"));
        volume.last_member_id = Some(3);
        config
    }

    #[test]
    fn config_round_trip_replaces_existing_file() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("gui-config.json");
        let mut config = AppConfig::load(&path).unwrap();
        assert_eq!(config.theme, "system");
        assert_eq!(config.language, "auto");
        assert_eq!(config.close_action, "ask");
        config.save(&path).unwrap();
        config.theme = "light".into();
        config.language = "en".into();
        config.close_action = "tray".into();
        config.save(&path).unwrap();
        let restored = AppConfig::load(&path).unwrap();
        assert_eq!(restored.theme, "light");
        assert_eq!(restored.language, "en");
        assert_eq!(restored.close_action, "tray");
    }

    #[test]
    fn legacy_config_defaults_hub_external_power_to_off() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("gui-config.json");
        fs::write(&path, r#"{"theme":"dark"}"#).unwrap();

        for config in [AppConfig::default(), AppConfig::load(&path).unwrap()] {
            assert!(config.hub_external_power.is_empty());
            assert!(!config.hub_has_external_power("USB hub"));
        }
    }

    #[test]
    fn hub_write_limits_normalize_clamp_and_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gui-config.json");
        fs::write(
            &path,
            r#"{"hub_write_limits":{" Hub A ":3,"hub a":0," Hub B ":25," Hub C ":0," ":4}}"#,
        )
        .unwrap();
        let mut config = AppConfig::load(&path).unwrap();
        assert_eq!(config.hub_write_limit(" hub a "), 3);
        assert_eq!(config.hub_write_limit("hub b"), 16);
        assert_eq!(config.hub_write_limit("hub c"), 1);

        config.set_hub_write_limit("hub a", None);
        config.set_hub_write_limit(" hub d ", Some(20));
        config.set_hub_write_limit("hub d", Some(0));
        config.save(&path).unwrap();
        let expected = BTreeMap::from([("HUB B".into(), 16), ("HUB D".into(), 16)]);
        assert_eq!(AppConfig::load(&path).unwrap().hub_write_limits, expected);
    }

    #[test]
    fn hub_external_power_normalizes_keys_and_round_trips() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("gui-config.json");
        fs::write(&path, r#"{"hub_external_power":{" Hub A ":true}}"#).unwrap();
        let mut config = AppConfig::load(&path).unwrap();
        assert!(config.hub_has_external_power(" hub a "));

        config.set_hub_external_power("hub A", false);
        config.set_hub_external_power(" Hub B ", true);
        config.save(&path).unwrap();

        let expected = BTreeMap::from([("HUB A".to_owned(), false), ("HUB B".to_owned(), true)]);
        let saved: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(saved["hub_external_power"], serde_json::json!(expected));
        let restored = AppConfig::load(&path).unwrap();
        assert_eq!(restored.hub_external_power, expected);
        assert!(!restored.hub_has_external_power("HUB a"));
        assert!(restored.hub_has_external_power(" hub b "));
    }

    #[test]
    fn manual_volume_hub_config_normalizes_ids_and_clears_assignments() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join(CONFIG_FILE);
        fs::write(&path, "{}").unwrap();
        assert!(AppConfig::load(&path)
            .unwrap()
            .volume_hub_overrides
            .is_empty());
        fs::write(
            &path,
            r#"{"volume_hub_overrides":{" Volume-A ":" Hub A ","volume-b":"  "}}"#,
        )
        .unwrap();
        let mut config = AppConfig::load(&path).unwrap();
        assert_eq!(
            config.volume_hub_overrides,
            BTreeMap::from([("volume-a".into(), "HUB A".into())])
        );
        config.set_volume_hub_override(" VOLUME-A", Some("hub B "));
        config.set_volume_hub_override("volume-b", Some("hub C"));
        config.set_volume_hub_override(" Volume-B ", None);
        config.save(&path).unwrap();
        let mut config = AppConfig::load(&path).unwrap();
        assert_eq!(
            config.volume_hub_overrides,
            BTreeMap::from([("volume-a".into(), "HUB B".into())])
        );
        config.set_volume_hub_override(" VOLUME-A ", Some("  "));
        assert!(config.volume_hub_overrides.is_empty());
    }

    #[test]
    fn legacy_pool_defaults_to_disk_and_network_mode_round_trips() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("gui-config.json");
        let config = config_with_saved_paths(temp.path(), "legacy");
        let mut legacy = serde_json::to_value(config).unwrap();
        assert_eq!(legacy["pools"][0]["mount_mode"], "disk");
        assert!(legacy["pools"][0]
            .as_object_mut()
            .unwrap()
            .remove("mount_mode")
            .is_some());
        fs::write(&path, serde_json::to_vec(&legacy).unwrap()).unwrap();

        let mut restored = AppConfig::load(&path).unwrap();
        assert_eq!(restored.pools[0].mount_mode, MountMode::Disk);
        restored.pools[0].mount_mode = MountMode::Network;
        restored.save(&path).unwrap();
        let saved: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(saved["pools"][0]["mount_mode"], "network");
        assert_eq!(
            AppConfig::load(&path).unwrap().pools[0].mount_mode,
            MountMode::Network
        );
    }

    #[test]
    fn legacy_pool_config_defaults_cache_sizes_to_512_and_4096_mib() {
        // Older gui-config.json files predate the cache controls; loading them must preserve
        // the established 512 MiB RAM and 4096 MiB local cache defaults for each pool.
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("gui-config.json");
        let mut legacy =
            serde_json::to_value(config_with_saved_paths(temp.path(), "legacy")).unwrap();
        let pool = legacy["pools"][0].as_object_mut().unwrap();
        assert!(pool.remove("ram_cache_mb").is_some());
        assert!(pool.remove("cache_mb").is_some());
        fs::write(&path, serde_json::to_vec(&legacy).unwrap()).unwrap();

        let restored = AppConfig::load(&path).unwrap();

        assert_eq!(restored.pools[0].ram_cache_mb, 512);
        assert_eq!(restored.pools[0].cache_mb, 4096);
    }

    #[test]
    fn legacy_registered_pool_without_raid_mode_loads_with_unknown_mode() {
        // GUI configs created before RAID selection have no raid_mode key; they must remain
        // loadable and represent that unknown saved mode without assuming a manifest value.
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("gui-config.json");
        let mut legacy =
            serde_json::to_value(config_with_saved_paths(temp.path(), "legacy")).unwrap();
        assert!(legacy["pools"][0]
            .as_object_mut()
            .unwrap()
            .remove("raid_mode")
            .is_some());
        legacy["pools"][0]["group_delete_sync"] = serde_json::json!(true);
        fs::write(&path, serde_json::to_vec(&legacy).unwrap()).unwrap();

        let restored = AppConfig::load(&path).unwrap();

        assert_eq!(restored.pools[0].raid_mode, None);
        assert!(serde_json::to_value(restored).unwrap()["pools"][0]
            .get("group_delete_sync")
            .is_none());
    }

    #[test]
    fn compression_config_migrates_v1_and_roundtrips_v2() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join(CONFIG_FILE);
        let mut config = config_with_saved_paths(temp.path(), "codec");
        for version in [None, Some(1_u32)] {
            for codec in ["lz4", "zstd"] {
                let mut raw = serde_json::to_value(&config).unwrap();
                if let Some(version) = version {
                    raw["config_version"] = version.into();
                } else {
                    raw.as_object_mut().unwrap().remove("config_version");
                }
                raw["pools"][0]["compression"] = codec.into();
                raw["pools"][0]["pending_compression"] = "zstd_fast".into();
                fs::write(&path, serde_json::to_vec(&raw).unwrap()).unwrap();
                let loaded = AppConfig::load(&path).unwrap();
                assert_eq!(loaded.config_version, 2);
                assert_eq!(loaded.pools[0].compression, CompressionCodec::None);
                assert_eq!(loaded.pools[0].pending_compression, None);
                loaded.save(&path).unwrap();
                assert_eq!(AppConfig::load(&path).unwrap().pools[0].compression, CompressionCodec::None);
            }
        }
        for codec in [CompressionCodec::Lz4, CompressionCodec::ZstdFast, CompressionCodec::Zstd] {
            config.pools[0].compression = codec;
            config.pools[0].pending_compression = Some(CompressionCodec::None);
            config.save(&path).unwrap();
            let loaded = AppConfig::load(&path).unwrap();
            assert_eq!(loaded.pools[0].compression, codec);
            assert_eq!(loaded.pools[0].pending_compression, Some(CompressionCodec::None));
        }
    }

    #[test]
    fn registered_pool_loads_legacy_fields_and_defaults_compression() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("gui-config.json");
        let mut legacy =
            serde_json::to_value(config_with_saved_paths(temp.path(), "legacy")).unwrap();
        let pool = legacy["pools"][0].as_object_mut().unwrap();
        assert!(pool.remove("compression").is_some());
        pool.insert("usb_speed_limit_percent".into(), serde_json::json!(24));
        pool.insert("auto_tier_enabled".into(), serde_json::json!(true));
        pool.insert("batch_file_deletes".into(), serde_json::json!(false));
        pool.insert("destage_limit_mbps".into(), serde_json::json!(480));
        legacy.as_object_mut().unwrap().remove("config_version");
        fs::write(&path, serde_json::to_vec(&legacy).unwrap()).unwrap();

        let restored = AppConfig::load(&path).unwrap();

        assert_eq!(restored.pools[0].compression, CompressionCodec::None);
        for codec in ["lz4", "zstd"] {
            legacy["pools"][0]["compression"] = serde_json::json!(codec);
            fs::write(&path, serde_json::to_vec(&legacy).unwrap()).unwrap();
            assert_eq!(
                AppConfig::load(&path).unwrap().pools[0].compression,
                CompressionCodec::None
            );
        }
    }

    #[test]
    fn loads_legacy_config_from_usbpool_when_winusbpool_config_is_missing() {
        // The requested directory rename must retain registered pools and saved paths from
        // existing installations when their new winusbpool config file does not exist.
        let temp = tempfile::tempdir().unwrap();
        let legacy_path = temp.path().join("usbpool").join(CONFIG_FILE);
        let new_path = temp.path().join("winusbpool").join(CONFIG_FILE);
        let legacy = config_with_saved_paths(temp.path(), "legacy");
        legacy.save(&legacy_path).unwrap();

        assert!(!new_path.exists());
        let restored = AppConfig::load(&new_path).unwrap();

        assert_eq!(restored.pool_root, legacy.pool_root);
        assert_eq!(restored.mount_root, legacy.mount_root);
        assert_eq!(restored.backup_root, legacy.backup_root);
        assert_eq!(restored.pools.len(), 1);
        assert_eq!(restored.pools[0].pool_id, "legacy-pool");
        assert_eq!(restored.pools[0].meta_dir, legacy.pools[0].meta_dir);
        let volume = restored.volume_record("VOLUME-GUID").unwrap();
        assert_eq!(
            volume.managed_mount_path,
            Some(temp.path().join("legacy-managed-mount"))
        );
        assert_eq!(volume.last_pool_id.as_deref(), Some("legacy-pool"));
        assert_eq!(volume.last_member_id, Some(3));

        // Saving through the new path after loading keeps the migrated settings usable there.
        restored.save(&new_path).unwrap();
        assert!(new_path.exists());
        let saved_at_new_path = AppConfig::load(&new_path).unwrap();
        assert_eq!(saved_at_new_path.pools[0].pool_id, "legacy-pool");
        assert_eq!(
            saved_at_new_path
                .volume_record("volume-guid")
                .unwrap()
                .managed_mount_path,
            Some(temp.path().join("legacy-managed-mount"))
        );
    }

    #[test]
    fn existing_winusbpool_config_takes_precedence_over_legacy_config() {
        // When both locations contain settings, the renamed location is authoritative so a
        // stale legacy file cannot override changes saved after the directory move.
        let temp = tempfile::tempdir().unwrap();
        let legacy_path = temp.path().join("usbpool").join(CONFIG_FILE);
        let new_path = temp.path().join("winusbpool").join(CONFIG_FILE);
        config_with_saved_paths(temp.path(), "legacy")
            .save(&legacy_path)
            .unwrap();
        let current = config_with_saved_paths(temp.path(), "current");
        current.save(&new_path).unwrap();

        let restored = AppConfig::load(&new_path).unwrap();

        assert_eq!(restored.theme, "current");
        assert_eq!(restored.pool_root, current.pool_root);
        assert_eq!(restored.pools[0].pool_id, "current-pool");
        assert_eq!(
            restored
                .volume_record("volume-guid")
                .unwrap()
                .managed_mount_path,
            Some(temp.path().join("current-managed-mount"))
        );
    }

    #[test]
    fn metadata_backup_preferences_load_legacy_config_and_round_trip() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("gui-config.json");
        fs::write(&path, r#"{"theme":"dark"}"#).unwrap();

        let mut config = AppConfig::load(&path).unwrap();
        assert_eq!(config.theme, "dark");
        assert!(!config.backup_metadata_on_unmount);
        assert!(!config.auto_backup_metadata_while_mounted);
        for (on_unmount, while_mounted) in [(true, false), (false, true)] {
            config.backup_metadata_on_unmount = on_unmount;
            config.auto_backup_metadata_while_mounted = while_mounted;
            config.save(&path).unwrap();
            let restored = AppConfig::load(&path).unwrap();
            assert_eq!(restored.backup_metadata_on_unmount, on_unmount);
            assert_eq!(restored.auto_backup_metadata_while_mounted, while_mounted);
        }
    }

    #[test]
    fn migrates_legacy_close_action() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("gui-config.json");
        for (raw, expected) in [
            (r#"{"minimize_to_tray":false,"theme":"dark"}"#, "exit"),
            (r#"{"minimize_to_tray":true,"theme":"dark"}"#, "tray"),
            (
                r#"{"minimize_to_tray":false,"close_action":"tray","theme":"dark"}"#,
                "tray",
            ),
        ] {
            fs::write(&path, raw).unwrap();
            let config = AppConfig::load(&path).unwrap();
            assert_eq!(config.close_action, expected);
            assert_eq!(config.theme, "dark");
            config.save(&path).unwrap();
            let serialized: serde_json::Value =
                serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
            assert_eq!(serialized["close_action"], expected);
            assert!(serialized.get("minimize_to_tray").is_none());
        }
    }

    #[test]
    fn registry_preserves_original_letter_across_switches() {
        let mut config = AppConfig::default();
        config.record("Volume", Some('X'), "old").managed_mount_path = Some("mount".into());
        config.record("volume", Some('Y'), "new").last_member_id = Some(2);
        let encoded = serde_json::to_vec(&config).unwrap();
        let restored: AppConfig = serde_json::from_slice(&encoded).unwrap();
        let volume = restored.volume_record("VOLUME").unwrap();
        assert_eq!(volume.original_drive_letter, Some('X'));
        assert_eq!(volume.last_member_id, Some(2));
        assert_eq!(volume.last_label, "new");
    }
    #[test]
    fn gui_hub_power_config_uses_normalized_keys_and_defaults_to_off() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("gui-config.json");
        assert!(HubSettings::load_best_effort(&path)
            .hub_external_power
            .is_empty());
        for contents in [
            r#"{"theme":"dark"}"#,
            r#"{"hub_external_power":{"hub":"on"}}"#,
            "{",
        ] {
            fs::write(&path, contents).unwrap();
            let config = HubSettings::load_best_effort(&path);
            assert!(config.hub_external_power.is_empty());
            assert!(config.volume_hub_overrides.is_empty());
        }
        fs::write(
            &path,
            r#"{"hub_external_power":{" hub A ":true,"hub B":false},"volume_hub_overrides":{"volume-a":"HUB B"}}"#,
        )
        .unwrap();
        let config = HubSettings::load_best_effort(&path);
        assert_eq!(
            config.hub_external_power,
            BTreeMap::from([("HUB A".to_owned(), true), ("HUB B".to_owned(), false)])
        );
        assert_eq!(
            config.volume_hub_overrides,
            BTreeMap::from([("volume-a".into(), "HUB B".into())])
        );
    }

    #[test]
    fn hub_protection_fields_default_for_legacy_configs_and_round_trip() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("gui-config.json");
        fs::write(&path, r#"{"theme":"dark"}"#).unwrap();
        for settings in [
            HubSettings::load_best_effort(&path),
            AppConfig::load(&path).unwrap().hub_settings(),
            serde_json::from_str::<HubSettings>("{}").unwrap(),
        ] {
            assert!(settings.hub_power_protection_enabled);
            assert!(settings.hub_switch_cooldown_ms.is_empty());
            assert!(!settings.hub_flush_on_switch);
            assert!(settings.auto_recover_on_reconnect);
        }

        fs::write(
            &path,
            r#"{
            "hub_power_protection_enabled":false,
            "hub_switch_cooldown_ms":{" Hub A ":900,"hub a":40," Hub B ":0," ":30},
            "hub_flush_on_switch":true,
            "auto_recover_on_reconnect":false
        }"#,
        )
        .unwrap();
        let mut config = AppConfig::load(&path).unwrap();
        let settings = config.hub_settings();
        assert_eq!(HubSettings::load_best_effort(&path), settings);
        assert_eq!(
            settings.hub_switch_cooldown_ms,
            BTreeMap::from([("HUB A".into(), 500), ("HUB B".into(), 0)])
        );
        assert!(!settings.hub_power_protection_enabled);
        assert!(settings.hub_flush_on_switch);
        assert!(!settings.auto_recover_on_reconnect);
        config.hub_switch_cooldown_ms.insert(" hub c ".into(), 700);
        config.save(&path).unwrap();
        let saved: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(saved["hub_switch_cooldown_ms"]["HUB C"], 500);
        assert!(saved["hub_switch_cooldown_ms"].get(" hub c ").is_none());
    }

    #[test]
    fn gui_hub_write_limits_normalize_clamp_and_round_trip() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("gui-config.json");
        std::fs::write(
            &path,
            r#"{"hub_write_limits":{" Hub A ":3,"hub a":0," Hub B ":25," Hub C ":0," ":4}}"#,
        )
        .unwrap();
        let config = HubSettings::load_best_effort(&path);
        assert_eq!(
            config.hub_write_limits,
            BTreeMap::from([("HUB A".into(), 3), ("HUB B".into(), 16)])
        );

        let saved = serde_json::json!({ "hub_write_limits": config.hub_write_limits });
        std::fs::write(&path, serde_json::to_vec(&saved).unwrap()).unwrap();
        assert_eq!(
            HubSettings::load_best_effort(&path).hub_write_limits,
            config.hub_write_limits
        );
    }

    #[test]
    fn best_effort_reads_legacy_config_and_defaults_only_malformed_fields() {
        let dir = tempfile::tempdir().unwrap();
        let legacy = dir.path().join("usbpool");
        fs::create_dir(&legacy).unwrap();
        fs::write(
            legacy.join(CONFIG_FILE),
            r#"{
                "hub_external_power": [],
                "hub_write_limits": {" hub a ": 17},
                "volume_hub_overrides": {" VOLUME-A ": " hub a ", " ": "hub b"},
                "pools": false
            }"#,
        )
        .unwrap();

        let current = dir.path().join(APP_DATA_DIR).join(CONFIG_FILE);
        let settings = HubSettings::load_best_effort(&current);
        assert!(settings.hub_external_power.is_empty());
        assert_eq!(
            settings.hub_write_limits,
            BTreeMap::from([("HUB A".into(), 16)])
        );
        assert_eq!(
            settings.volume_hub_overrides,
            BTreeMap::from([("volume-a".into(), "HUB A".into())])
        );
    }
}
