use std::{collections::BTreeMap, fs, path::Path};

use usbpool_core::{CacheMode, CompressionCodec, FORMAT_VERSION_V6};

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
        reserve_percent: None,
        cache_mode: CacheMode::WriteBack,
        ram_cache_mb: default_ram_cache_mb(),
        cache_mb: default_cache_mb(),
        // v6.1 contract: the only codec is `none`, and the USB speed limit /
        // auto-tier / batch-delete settings are gone from RegisteredPool.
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
fn hub_write_limits_normalize_clamp_and_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("gui-config.json");
    fs::write(
        &path,
        r#"{"hub_write_limits":{" Hub A ":3,"hub a":0," Hub B ":25," Hub C ":0," ":4}}"#,
    )
    .unwrap();
    let mut config = GuiConfig::load(&path).unwrap();
    assert_eq!(config.hub_write_limit(" hub a "), 3);
    assert_eq!(config.hub_write_limit("hub b"), 16);
    assert_eq!(config.hub_write_limit("hub c"), 1);

    config.set_hub_write_limit("hub a", None);
    config.set_hub_write_limit(" hub d ", Some(20));
    config.set_hub_write_limit("hub d", Some(0));
    config.save(&path).unwrap();
    let expected = BTreeMap::from([("HUB B".into(), 16), ("HUB D".into(), 16)]);
    assert_eq!(GuiConfig::load(&path).unwrap().hub_write_limits, expected);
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
    assert!(legacy["pools"][0]
        .as_object_mut()
        .unwrap()
        .remove("reserve_percent")
        .is_some());
    assert_eq!(legacy["pools"][0]["mount_mode"], "disk");
    assert!(legacy["pools"][0]
        .as_object_mut()
        .unwrap()
        .remove("mount_mode")
        .is_some());
    fs::write(&path, serde_json::to_vec(&legacy).unwrap()).unwrap();

    let mut restored = GuiConfig::load(&path).unwrap();
    assert_eq!(restored.pools[0].mount_mode, MountMode::Disk);
    assert_eq!(restored.pools[0].reserve_percent, None);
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
    let mut legacy = serde_json::to_value(config_with_saved_paths(temp.path(), "legacy")).unwrap();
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
    let mut legacy = serde_json::to_value(config_with_saved_paths(temp.path(), "legacy")).unwrap();
    assert!(legacy["pools"][0]
        .as_object_mut()
        .unwrap()
        .remove("raid_mode")
        .is_some());
    legacy["pools"][0]["group_delete_sync"] = serde_json::json!(true);
    fs::write(&path, serde_json::to_vec(&legacy).unwrap()).unwrap();

    let restored = GuiConfig::load(&path).unwrap();

    assert_eq!(restored.pools[0].raid_mode, None);
    assert!(serde_json::to_value(restored).unwrap()["pools"][0]
        .get("group_delete_sync")
        .is_none());
}

#[test]
fn legacy_pool_fields_are_ignored_and_compression_defaults_to_none() {
    // v6.1 contract: legacy gui-config.json pools may still carry the removed
    // fields (destage_limit_mbps, usb_speed_limit_percent, auto_tier_enabled,
    // batch_file_deletes) and the removed codecs; loading must ignore them
    // and default compression to `none` (the only v6.1 codec).
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("gui-config.json");
    let mut legacy = serde_json::to_value(config_with_saved_paths(temp.path(), "legacy")).unwrap();
    legacy.as_object_mut().unwrap().remove("config_version");
    let pool = legacy["pools"][0].as_object_mut().unwrap();
    pool.remove("compression");
    pool.insert("destage_limit_mbps".into(), serde_json::json!(480));
    pool.insert("usb_speed_limit_percent".into(), serde_json::json!(24));
    pool.insert("auto_tier_enabled".into(), serde_json::json!(true));
    pool.insert("batch_file_deletes".into(), serde_json::json!(false));
    fs::write(&path, serde_json::to_vec(&legacy).unwrap()).unwrap();

    let restored = GuiConfig::load(&path).unwrap();
    assert_eq!(restored.pools[0].compression, CompressionCodec::None);

    for codec in ["lz4", "zstd"] {
        legacy["pools"][0]["compression"] = serde_json::json!(codec);
        fs::write(&path, serde_json::to_vec(&legacy).unwrap()).unwrap();
        assert_eq!(
            GuiConfig::load(&path).unwrap().pools[0].compression,
            CompressionCodec::None,
            "removed codec {codec} must load as none"
        );
    }

    // Resaving drops the legacy fields entirely.
    let saved = serde_json::to_value(GuiConfig::load(&path).unwrap()).unwrap();
    for removed in [
        "destage_limit_mbps",
        "usb_speed_limit_percent",
        "auto_tier_enabled",
        "batch_file_deletes",
    ] {
        assert!(
            saved["pools"][0].get(removed).is_none(),
            "legacy field {removed} must not round-trip"
        );
    }
    assert_eq!(saved["pools"][0]["compression"], "none");
    assert_eq!(
        FORMAT_VERSION_V6, 6,
        "v6.1 format marker used by GUI registration"
    );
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
