use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs,
    io::{self, Write},
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use usbpool_core::{config::APP_DATA_DIR, CacheMode, CompressionCodec, RaidMode};
use usbpool_win::protection::default_meta_root;
use usbpool_win::volumes::{default_backup_root, default_mount_root};

use crate::{fallible, Result};

const CONFIG_FILE: &str = "gui-config.json";
pub(crate) const MIB: u64 = 1024 * 1024;

pub fn default_ram_cache_mb() -> u64 {
    usbpool_core::DEFAULT_RAM_CACHE_BYTES / MIB
}

pub fn default_cache_mb() -> u64 {
    usbpool_core::DEFAULT_MAX_CACHE_BYTES / MIB
}

pub fn default_usb_speed_limit_percent() -> u8 {
    usbpool_core::DEFAULT_USB_SPEED_LIMIT_PERCENT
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
    pub cache_mode: CacheMode,
    #[serde(default = "default_ram_cache_mb")]
    pub ram_cache_mb: u64,
    #[serde(default = "default_cache_mb")]
    pub cache_mb: u64,
    pub compression: CompressionCodec,
    #[serde(default = "default_usb_speed_limit_percent")]
    pub usb_speed_limit_percent: u8,
    pub auto_tier_enabled: bool,
    #[serde(default)]
    pub batch_file_deletes: bool,
    #[serde(default)]
    pub group_delete_sync: bool,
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
pub struct GuiConfig {
    pub pool_root: PathBuf,
    pub mount_root: PathBuf,
    pub backup_root: PathBuf,
    pub theme: String,
    pub language: String,
    pub close_action: String,
    #[serde(default, skip_serializing)]
    minimize_to_tray: Option<bool>,
    pub launch_on_startup: bool,
    pub pools: Vec<RegisteredPool>,
    pub volume_registry: BTreeMap<String, ManagedVolumeRecord>,
    #[serde(default)]
    pub hub_external_power: BTreeMap<String, bool>,
    #[serde(default)]
    pub volume_hub_overrides: BTreeMap<String, String>,
    #[serde(default)]
    pub verified_defender_paths: BTreeSet<String>,
}

impl Default for GuiConfig {
    fn default() -> Self {
        Self {
            pool_root: default_meta_root(),
            mount_root: default_mount_root(),
            backup_root: default_backup_root(),
            theme: "system".into(),
            language: "auto".into(),
            close_action: "ask".into(),
            minimize_to_tray: None,
            launch_on_startup: false,
            pools: Vec::new(),
            volume_registry: BTreeMap::new(),
            hub_external_power: BTreeMap::new(),
            volume_hub_overrides: BTreeMap::new(),
            verified_defender_paths: BTreeSet::new(),
        }
    }
}

impl GuiConfig {
    pub fn path() -> Result<PathBuf> {
        env::var_os("LOCALAPPDATA")
            .filter(|path| !path.is_empty())
            .map(|path| PathBuf::from(path).join(APP_DATA_DIR).join(CONFIG_FILE))
            .ok_or_else(|| "LOCALAPPDATA is unavailable".into())
    }

    pub fn load(path: &Path) -> Result<Self> {
        let contents = fs::read(path).or_else(|error| {
            if error.kind() == io::ErrorKind::NotFound
                && path.ends_with(Path::new(APP_DATA_DIR).join(CONFIG_FILE))
            {
                if let Some(parent) = path.parent() {
                    return fs::read(parent.with_file_name("usbpool").join(CONFIG_FILE));
                }
            }
            Err(error)
        });
        match contents {
            Ok(bytes) => {
                let raw: serde_json::Value = fallible(serde_json::from_slice(&bytes))?;
                let has_close_action = raw.get("close_action").is_some();
                let mut config: Self = fallible(serde_json::from_value(raw))?;
                if let Some(minimize) = config.minimize_to_tray.take() {
                    if !has_close_action {
                        config.close_action = if minimize { "tray" } else { "exit" }.into();
                    }
                }
                for (hub_id, powered) in std::mem::take(&mut config.hub_external_power) {
                    config.set_hub_external_power(&hub_id, powered);
                }
                for (volume_guid, hub_id) in std::mem::take(&mut config.volume_hub_overrides) {
                    config.set_volume_hub_override(&volume_guid, Some(&hub_id));
                }
                Ok(config)
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Self::default()),
            Err(error) => Err(error.to_string()),
        }
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        let parent = path.parent().ok_or("Missing configuration directory")?;
        fallible(fs::create_dir_all(parent))?;
        let mut temp = fallible(tempfile::NamedTempFile::new_in(parent))?;
        fallible(serde_json::to_writer_pretty(&mut temp, self))?;
        fallible(temp.flush())?;
        fallible(temp.as_file().sync_all())?;
        fallible(temp.persist(path))?;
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

    pub fn set_volume_hub_override(&mut self, volume_guid: &str, hub_id: Option<&str>) {
        let key = volume_guid.trim().to_ascii_lowercase();
        match hub_id.map(str::trim).filter(|id| !id.is_empty()) {
            Some(id) => self.volume_hub_overrides.insert(key, id.to_ascii_uppercase()),
            None => self.volume_hub_overrides.remove(&key),
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config_with_saved_paths(root: &Path, label: &str) -> GuiConfig {
        let mut config = GuiConfig::default();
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
            cache_mode: CacheMode::WriteBack,
            ram_cache_mb: default_ram_cache_mb(),
            cache_mb: default_cache_mb(),
            compression: CompressionCodec::Zstd,
            usb_speed_limit_percent: 24,
            auto_tier_enabled: true,
            batch_file_deletes: false,
            group_delete_sync: false,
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
        let mut config = GuiConfig::load(&path).unwrap();
        assert_eq!(config.theme, "system");
        assert_eq!(config.language, "auto");
        assert_eq!(config.close_action, "ask");
        config.save(&path).unwrap();
        config.theme = "light".into();
        config.language = "en".into();
        config.close_action = "tray".into();
        config.save(&path).unwrap();
        let restored = GuiConfig::load(&path).unwrap();
        assert_eq!(restored.theme, "light");
        assert_eq!(restored.language, "en");
        assert_eq!(restored.close_action, "tray");
    }

    #[test]
    fn legacy_config_defaults_hub_external_power_to_off() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("gui-config.json");
        fs::write(&path, r#"{"theme":"dark"}"#).unwrap();

        for config in [GuiConfig::default(), GuiConfig::load(&path).unwrap()] {
            assert!(config.hub_external_power.is_empty());
            assert!(!config.hub_has_external_power("USB hub"));
        }
    }

    #[test]
    fn hub_external_power_normalizes_keys_and_round_trips() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("gui-config.json");
        fs::write(&path, r#"{"hub_external_power":{" Hub A ":true}}"#).unwrap();
        let mut config = GuiConfig::load(&path).unwrap();
        assert!(config.hub_has_external_power(" hub a "));

        config.set_hub_external_power("hub A", false);
        config.set_hub_external_power(" Hub B ", true);
        config.save(&path).unwrap();

        let expected = BTreeMap::from([("HUB A".to_owned(), false), ("HUB B".to_owned(), true)]);
        let saved: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(saved["hub_external_power"], serde_json::json!(expected));
        let restored = GuiConfig::load(&path).unwrap();
        assert_eq!(restored.hub_external_power, expected);
        assert!(!restored.hub_has_external_power("HUB a"));
        assert!(restored.hub_has_external_power(" hub b "));
    }

    #[test]
    fn manual_volume_hub_config_normalizes_ids_and_clears_assignments() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join(CONFIG_FILE);
        fs::write(&path, "{}").unwrap();
        assert!(GuiConfig::load(&path)
            .unwrap()
            .volume_hub_overrides
            .is_empty());
        fs::write(
            &path,
            r#"{"volume_hub_overrides":{" Volume-A ":" Hub A ","volume-b":"  "}}"#,
        )
        .unwrap();
        let mut config = GuiConfig::load(&path).unwrap();
        assert_eq!(
            config.volume_hub_overrides,
            BTreeMap::from([("volume-a".into(), "HUB A".into())])
        );
        config.set_volume_hub_override(" VOLUME-A", Some("hub B "));
        config.set_volume_hub_override("volume-b", Some("hub C"));
        config.set_volume_hub_override(" Volume-B ", None);
        config.save(&path).unwrap();
        let mut config = GuiConfig::load(&path).unwrap();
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

        let mut restored = GuiConfig::load(&path).unwrap();
        assert_eq!(restored.pools[0].mount_mode, MountMode::Disk);
        restored.pools[0].mount_mode = MountMode::Network;
        restored.save(&path).unwrap();
        let saved: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(saved["pools"][0]["mount_mode"], "network");
        assert_eq!(
            GuiConfig::load(&path).unwrap().pools[0].mount_mode,
            MountMode::Network
        );
    }

    #[test]
    fn legacy_pool_config_defaults_cache_sizes_to_512_and_4096_mib() {
        // Older gui-config.json files predate the cache controls; loading them must preserve
        // the established 512 MiB RAM and 4096 MiB local cache defaults for each pool.
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("gui-config.json");
        let mut legacy = serde_json::to_value(config_with_saved_paths(temp.path(), "legacy"))
            .unwrap();
        let pool = legacy["pools"][0].as_object_mut().unwrap();
        assert!(pool.remove("ram_cache_mb").is_some());
        assert!(pool.remove("cache_mb").is_some());
        fs::write(&path, serde_json::to_vec(&legacy).unwrap()).unwrap();

        let restored = GuiConfig::load(&path).unwrap();

        assert_eq!(restored.pools[0].ram_cache_mb, 512);
        assert_eq!(restored.pools[0].cache_mb, 4096);
    }

    #[test]
    fn legacy_registered_pool_without_raid_mode_loads_with_unknown_mode() {
        // GUI configs created before RAID selection have no raid_mode key; they must remain
        // loadable and represent that unknown saved mode without assuming a manifest value.
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("gui-config.json");
        let mut legacy = serde_json::to_value(config_with_saved_paths(temp.path(), "legacy"))
            .unwrap();
        assert!(legacy["pools"][0]
            .as_object_mut()
            .unwrap()
            .remove("raid_mode")
            .is_some());
        fs::write(&path, serde_json::to_vec(&legacy).unwrap()).unwrap();

        let restored = GuiConfig::load(&path).unwrap();

        assert_eq!(restored.pools[0].raid_mode, None);
    }

    #[test]
    fn legacy_destage_limit_config_defaults_usb_speed_limit_to_one_hundred_percent() {
        // Legacy gui-config.json pools may contain destage_limit_mbps without the newer USB
        // speed field; loading one must apply the unrestricted 100% default for compatibility.
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("gui-config.json");
        let mut legacy = serde_json::to_value(config_with_saved_paths(temp.path(), "legacy"))
            .unwrap();
        let pool = legacy["pools"][0].as_object_mut().unwrap();
        assert!(pool.remove("usb_speed_limit_percent").is_some());
        pool.insert("destage_limit_mbps".into(), serde_json::json!(480));
        fs::write(&path, serde_json::to_vec(&legacy).unwrap()).unwrap();

        let restored = GuiConfig::load(&path).unwrap();

        assert_eq!(restored.pools[0].usb_speed_limit_percent, 100);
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
        let restored = GuiConfig::load(&new_path).unwrap();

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
        let saved_at_new_path = GuiConfig::load(&new_path).unwrap();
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

        let restored = GuiConfig::load(&new_path).unwrap();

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
            let config = GuiConfig::load(&path).unwrap();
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
        let mut config = GuiConfig::default();
        config.record("Volume", Some('X'), "old").managed_mount_path = Some("mount".into());
        config.record("volume", Some('Y'), "new").last_member_id = Some(2);
        let encoded = serde_json::to_vec(&config).unwrap();
        let restored: GuiConfig = serde_json::from_slice(&encoded).unwrap();
        let volume = restored.volume_record("VOLUME").unwrap();
        assert_eq!(volume.original_drive_letter, Some('X'));
        assert_eq!(volume.last_member_id, Some(2));
        assert_eq!(volume.last_label, "new");
    }
}
