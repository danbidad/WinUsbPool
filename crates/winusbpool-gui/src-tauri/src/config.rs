use std::{
    collections::BTreeMap,
    env, fs,
    io::Write,
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use usbpool_core::{CacheMode, CompressionCodec};
use usbpool_win::volumes::{default_backup_root, default_mount_root};

use crate::{fallible, Result};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RegisteredPool {
    pub pool_id: String,
    pub name: String,
    pub meta_dir: PathBuf,
    pub mount_point: String,
    pub auto_mount: bool,
    pub cache_mode: CacheMode,
    pub compression: CompressionCodec,
    pub destage_limit_mbps: u32,
    pub auto_tier_enabled: bool,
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
    pub mount_root: PathBuf,
    pub backup_root: PathBuf,
    pub theme: String,
    pub minimize_to_tray: bool,
    pub launch_on_startup: bool,
    pub pools: Vec<RegisteredPool>,
    pub volume_registry: BTreeMap<String, ManagedVolumeRecord>,
}

impl Default for GuiConfig {
    fn default() -> Self {
        Self {
            mount_root: default_mount_root(),
            backup_root: default_backup_root(),
            theme: "dark".into(),
            minimize_to_tray: true,
            launch_on_startup: false,
            pools: Vec::new(),
            volume_registry: BTreeMap::new(),
        }
    }
}

impl GuiConfig {
    pub fn path() -> Result<PathBuf> {
        env::var_os("LOCALAPPDATA")
            .filter(|path| !path.is_empty())
            .map(|path| PathBuf::from(path).join("usbpool").join("gui-config.json"))
            .ok_or_else(|| "LOCALAPPDATA is unavailable".into())
    }

    pub fn load(path: &Path) -> Result<Self> {
        match fs::read(path) {
            Ok(bytes) => fallible(serde_json::from_slice(&bytes)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_round_trip_replaces_existing_file() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("gui-config.json");
        let mut config = GuiConfig::load(&path).unwrap();
        assert_eq!(config.theme, "dark");
        config.save(&path).unwrap();
        config.theme = "light".into();
        config.save(&path).unwrap();
        assert_eq!(GuiConfig::load(&path).unwrap().theme, "light");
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
