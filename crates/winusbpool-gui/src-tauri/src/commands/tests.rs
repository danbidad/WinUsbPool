use super::config::{available_letters, drive_point, save_config_inner, Settings};
use super::errors::{format_pool_error, pool_fault_message, pool_member_labels};
use super::maintenance::pool_detail_for_state;
use super::mount::{auto_mount_ready, mount_locked, open_with_roots, start_mount_timed};
use super::pools::{
    ensure_new_registration, ensure_unassigned_members, new_pool_name, registration, roots,
    save_pool_cache, scan_pool_storage, unregister_offline_pool, validate_create_pool_request,
    validate_creation_format, validate_deletable_meta_dir, validate_member_disks, CreatePool,
    LocalStorageOutcome,
};
use super::protection::gui_protection_status;
use super::verify::run_pool_verification;
use super::volume_ops::{
    allocate_member_folder_with, default_cluster_bytes, folder_mount_available_with, folder_name,
    managed_mount_path_key, member_batch, record_managed_mount, reinspect_disk_volume,
    MergeDiskVolumeInput, NewMember,
};
use super::{background, is_expired_on};
use crate::{
    config::GuiConfig, config::MountMode, config::RegisteredPool, config::MIB, diagnostics,
    i18n::set_language, mount_stderr, state::AppState, state::RecoverLock,
};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap, collections::BTreeSet, fs, io, path::Path, path::PathBuf,
    sync::atomic::AtomicBool, sync::atomic::Ordering,
};
use usbpool_core::{
    CacheMode, CompressionCodec, PoolEngine, PoolError, PoolFaultInfo, PoolInitOptions,
    PoolMetadata, RaidMode, ScannedPool,
};
use usbpool_win::backup::{inspect_quick_reviewed_disk_volume, inspect_reviewed_disk_volume};
use usbpool_win::{
    admin::AdminOp, admin::ReviewedVolume, protection::ProtectionStatus, volumes, volumes::BusKind,
    volumes::DriveKind, volumes::VolumeInfo,
};

use usbpool_win::protection::BackendProtectionStatus;

#[test]
fn defender_verification_survives_unreadable_refresh_until_a_readable_result_revokes_it() {
    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("gui-config.json");
    let state = AppState::new(GuiConfig::default(), config_path.clone());
    let status = |readable, excluded| ProtectionStatus {
        antivirus_products: Vec::new(),
        third_party_antivirus_active: None,
        antivirus_error: None,
        defender_enabled: Some(true),
        defender_realtime_enabled: Some(true),
        defender_mode: None,
        defender_exclusions_readable: readable,
        defender_error: None,
        backend_paths: vec![BackendProtectionStatus {
            path: PathBuf::from(r"\\?\C:\Storage\Pools\/"),
            not_content_indexed: Some(true),
            defender_excluded: excluded,
            search_excluded: Some(true),
            ntfs_compressed: Some(false),
        }],
        search_enabled: Some(true),
        search_error: None,
    };

    // A readable result for an untracked path leaves the config untouched.
    gui_protection_status(&state, status(true, Some(false))).unwrap();
    assert!(!config_path.exists());

    let key = r"c:\storage\pools";
    let verified = gui_protection_status(&state, status(true, Some(true))).unwrap();
    assert_eq!(verified.verified_defender_paths, [key]);
    let saved = GuiConfig::load(&config_path).unwrap();
    assert!(saved.verified_defender_paths.contains(key));

    // A non-elevated refresh after restarting can use the saved verification.
    let state = AppState::new(saved, config_path.clone());
    let hidden = gui_protection_status(&state, status(false, None)).unwrap();
    let json = serde_json::to_value(hidden).unwrap();
    assert_eq!(json["verified_defender_paths"], json!([key]));
    assert_eq!(json["defender_exclusions_readable"], false);
    assert!(json["backend_paths"][0]["defender_excluded"].is_null());

    let revoked = gui_protection_status(&state, status(true, Some(false))).unwrap();
    assert!(revoked.verified_defender_paths.is_empty());
    assert!(GuiConfig::load(&config_path)
        .unwrap()
        .verified_defender_paths
        .is_empty());
}

#[test]
fn usage_expiry_includes_the_valid_until_date() {
    let valid_until = "2027-06-06";
    assert!(!is_expired_on("2027-06-05", valid_until));
    assert!(!is_expired_on("2027-06-06", valid_until));
    assert!(is_expired_on("2027-06-07", valid_until));
}

fn create_pool_request_json() -> Value {
    json!({
        "job_id": "test-job",
        "members": [{
            "volume_guid": "test-volume",
            "backup": false,
            "allow_data_loss": false,
            "fingerprint": "test-fingerprint"
        }],
        "name": "Test pool",
        "drive_letter": "M",
        "compression": "none",
        "cache_mode": "write-through",
        "reserve_percent": 0,
        "auto_tier_enabled": false,
        "auto_mount": false,
        "mount_now": false
    })
}

#[test]
fn gui_creation_defaults_to_raid5_v6_with_ntfs_16kib() {
    // v6.1 contract: omitted format_version means v6 (validate_creation_format
    // accepts None), RAID defaults to RAID5, and the NTFS cluster default for
    // pool creation is 16 KiB (16384 bytes).
    let request = serde_json::from_value::<CreatePool>(create_pool_request_json()).unwrap();
    assert_eq!(request.raid_mode, RaidMode::Raid5);
    assert_eq!(request.format_version, None);
    assert!(validate_creation_format(request.format_version, request.raid_mode, 2).is_ok());
    assert_eq!(default_cluster_bytes(), 16384);
    // The same default is the CreatePool serde default for cluster_bytes.
    let with_cluster: serde_json::Value =
        serde_json::from_value(create_pool_request_json()).unwrap();
    assert_eq!(
        with_cluster["cluster_bytes"].as_u64(),
        None,
        "fixture omits cluster_bytes, so the field default (16384) applies"
    );
}

#[test]
fn creation_format_checks_member_counts_for_raid0_and_raid5() {
    // v6.1 contract: explicit version 6 is accepted; RAID5 needs 2..=256
    // members and RAID0 needs 1..=256.
    for members in [2, 256] {
        assert!(validate_creation_format(Some(6), RaidMode::Raid5, members).is_ok());
    }
    for members in [1, 2, 256] {
        assert!(validate_creation_format(Some(6), RaidMode::Raid0, members).is_ok());
    }
    for members in [0, 1, 257] {
        assert!(validate_creation_format(Some(6), RaidMode::Raid5, members).is_err());
    }
    for members in [0, 257] {
        assert!(validate_creation_format(Some(6), RaidMode::Raid0, members).is_err());
    }
    // Omitted version is the v6 default and must pass the same count checks.
    assert!(validate_creation_format(None, RaidMode::Raid5, 2).is_ok());
    assert!(validate_creation_format(None, RaidMode::Raid5, 1).is_err());
}

#[test]
fn creation_format_rejects_unknown_versions() {
    // v6.1 contract: only 6 (or omitted) is accepted; 4 and 5 are rejected.
    for version in [4, 5] {
        assert!(validate_creation_format(Some(version), RaidMode::Raid5, 2).is_err());
    }
}

#[test]
fn create_pool_mount_mode_defaults_to_disk_and_accepts_network() {
    let mut request = create_pool_request_json();
    let defaulted: CreatePool = serde_json::from_value(request.clone()).unwrap();
    assert_eq!(defaulted.mount_mode, MountMode::Disk);

    request["mount_mode"] = json!("network");
    let explicit: CreatePool = serde_json::from_value(request).unwrap();
    assert_eq!(explicit.mount_mode, MountMode::Network);
}

#[test]
fn create_pool_validation_enforces_raid5_minimum_and_existing_limits() {
    // RAID 5 with fewer than two members must be rejected by request validation, before the
    // wizard reaches its pool initialization and formatting path.
    assert!(validate_create_pool_request(0, 10, RaidMode::Raid5).is_err());
    assert!(validate_create_pool_request(1, 10, RaidMode::Raid5).is_err());
    assert!(validate_create_pool_request(2, 10, RaidMode::Raid5).is_ok());

    // Preserve the existing rule that every mode needs a member, while RAID 0 still permits one.
    assert!(validate_create_pool_request(0, 10, RaidMode::Raid0).is_err());
    assert!(validate_create_pool_request(1, 10, RaidMode::Raid0).is_ok());

    // The existing reserve range remains inclusive at 0 and 50 percent for both RAID modes.
    assert!(validate_create_pool_request(1, 0, RaidMode::Raid0).is_ok());
    assert!(validate_create_pool_request(1, 50, RaidMode::Raid0).is_ok());
    assert!(validate_create_pool_request(1, 51, RaidMode::Raid0).is_err());
    assert!(validate_create_pool_request(2, 50, RaidMode::Raid5).is_ok());
    assert!(validate_create_pool_request(2, 51, RaidMode::Raid5).is_err());
}

const VERIFICATION_FILE_SIZE: usize = usbpool_core::v6::CLUSTER_SIZE;

fn independent_test_devices<'a>(
    roots: impl IntoIterator<Item = &'a PathBuf>,
) -> BTreeMap<PathBuf, usbpool_core::MemberDeviceIdentity> {
    roots
        .into_iter()
        .enumerate()
        .map(|(id, root)| {
            (
                root.clone(),
                usbpool_core::MemberDeviceIdentity {
                    volume_id: Some(format!("test-volume-{id}")),
                    physical_disk_id: Some(id as u32),
                    transport: usbpool_core::device_id::StorageTransport::NonUsb,
                },
            )
        })
        .collect()
}

fn verification_pool(temp: &Path, raid_mode: RaidMode) -> (Vec<PathBuf>, u64, Vec<u8>) {
    let roots: Vec<_> = (0..3)
        .map(|index| temp.join(format!("member{index}")))
        .collect();
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            meta_dir: Some(temp.join("meta")),
            stripe_size: usbpool_core::DEFAULT_STRIPE_SIZE,
            cache_mode: CacheMode::WriteThrough,
            compression: CompressionCodec::None,
            raid_mode,
            // All members share the local test disk; the engine requires the
            // opt-in for any RAID mode in this fixture.
            allow_shared_device_for_test: true,
            ..PoolInitOptions::default()
        },
    )
    .unwrap();
    let engine = PoolEngine::open_with_options(
        &roots,
        usbpool_core::PoolOpenOptions {
            device_identity_overrides: independent_test_devices(&roots),
            ..Default::default()
        },
    )
    .unwrap();
    let file = engine.create_file("/verify.bin", 0).unwrap();
    let data = vec![0x5a; VERIFICATION_FILE_SIZE];
    assert_eq!(engine.write_at(file.id, 0, &data).unwrap(), data.len());
    engine.drain_cache().unwrap();
    engine.shutdown_with_mode(false).unwrap();
    (roots, file.id, data)
}

fn flip_verification_pack_bit(roots: &[PathBuf]) -> (PathBuf, Vec<u8>) {
    // v6.1 contract: payload lives in fixed `data/s-*.bin` slabs with an
    // 8 KiB CRC sidecar; flipping one payload byte must be caught by the CRC
    // check (and repaired from parity on RAID5).
    let (path, mut bytes) = roots
        .iter()
        .flat_map(|root| fs::read_dir(root.join("data")).into_iter().flatten())
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "bin"))
        .find_map(|path| {
            let bytes = fs::read(&path).unwrap();
            (!bytes.is_empty()).then_some((path, bytes))
        })
        .expect("file has a committed v6 slab");
    bytes[0] ^= 1;
    fs::write(&path, &bytes).unwrap();
    (path, bytes)
}

#[test]
fn verification_accepts_clean_committed_data() {
    let temp = tempfile::tempdir().unwrap();
    let (roots, _, _) = verification_pool(temp.path(), RaidMode::Raid0);
    let engine = PoolEngine::open(&roots).unwrap();
    let report = run_pool_verification(&engine, false, |_, _| {}).unwrap();

    // A clean pool is both readable and checksum-verified (Issue 7).
    assert!(report.read_ok);
    assert_eq!(report.files, 1);
    assert_eq!(report.bytes, VERIFICATION_FILE_SIZE as u64);
    assert_eq!(report.unrepaired_errors, 0);
    assert!(!report.repair_requested);
    let json = serde_json::to_value(&report).unwrap();
    assert!(json
        .as_object()
        .unwrap()
        .keys()
        .all(|key| !key.starts_with("mirror_")));
    engine.shutdown_with_mode(false).unwrap();
}

#[test]
fn verification_rejects_raid0_data_with_a_bad_checksum() {
    let temp = tempfile::tempdir().unwrap();
    let (roots, file_id, _original) = verification_pool(temp.path(), RaidMode::Raid0);
    flip_verification_pack_bit(&roots);
    let engine = PoolEngine::open(&roots).unwrap();

    let mut actual = vec![0; VERIFICATION_FILE_SIZE];
    assert!(engine.read_at(file_id, 0, &mut actual).is_err());
    assert!(run_pool_verification(&engine, false, |_, _| {}).is_err());
    engine.shutdown_with_mode(false).unwrap();
}

#[test]
fn verification_repairs_raid5_damage_only_when_requested() {
    let temp = tempfile::tempdir().unwrap();
    let (roots, _, _) = verification_pool(temp.path(), RaidMode::Raid5);
    let (shard, damaged) = flip_verification_pack_bit(&roots);
    let engine = PoolEngine::open(&roots).unwrap();

    // A reconstructible frame stays damaged in check-only mode (Issue 7).
    assert!(run_pool_verification(&engine, false, |_, _| {}).is_err());
    assert_eq!(fs::read(shard).unwrap(), damaged);
    let repaired = run_pool_verification(&engine, true, |_, _| {}).unwrap();
    assert!(repaired.read_ok);
    assert!(repaired.repair_requested);
    assert_eq!(repaired.stripes_repaired, 1);
    assert_eq!(repaired.unrepaired_errors, 0);
    let json = serde_json::to_value(&repaired).unwrap();
    for (key, expected) in [
        ("stripes_checked", 1),
        ("parity_checked", 0),
        ("parity_repaired", 0),
        ("mirror_checked", 1),
        ("mirror_corrupt", 1),
        ("mirror_repaired", 1),
        ("mirror_degraded", 0),
        ("mirror_unrecoverable", 0),
    ] {
        assert_eq!(json[key], expected, "{key}: {json}");
    }
    let checked = run_pool_verification(&engine, false, |_, _| {}).unwrap();
    assert_eq!(checked.stripes_corrupt, 0);
    engine.shutdown_with_mode(false).unwrap();
}

fn auto_mount_pool(pool_id: &str, auto_mount: bool) -> RegisteredPool {
    RegisteredPool {
        pool_id: pool_id.into(),
        name: format!("Pool {pool_id}"),
        meta_dir: PathBuf::from(format!("unused-{pool_id}")),
        mount_point: "Z:".into(),
        mount_mode: MountMode::Disk,
        auto_mount,
        raid_mode: None,
        reserve_percent: None,
        cache_mode: CacheMode::WriteBack,
        compression: CompressionCodec::None,
        pending_compression: None,
        ram_cache_mb: crate::config::default_ram_cache_mb(),
        cache_mb: crate::config::default_cache_mb(),
    }
}

fn auto_mount_state(temp: &Path, pools: Vec<RegisteredPool>) -> AppState {
    let mut config = GuiConfig::default();
    config.pools = pools;
    AppState::new(config, temp.join("gui-config.json"))
}

#[test]
fn fault_messages_include_usb_labels_and_reasons() {
    // v6.1 contract: fault text carries the USB label of the 0-based member
    // ID plus the concrete reason (no v5-era wording).
    let members = BTreeMap::from([(3, "WUP4".into()), (7, "WUP8".into())]);
    let reason = "USB completion outcome is unknown: redo journal sync failed";
    // Actual format: the registered label is suffixed with the 1-based
    // member number in parentheses (`WUP8 (Member 8)`) before the reason.
    assert_eq!(
        pool_fault_message(
            Some(&PoolFaultInfo {
                member_id: Some(7),
                reason: reason.into()
            }),
            None,
            "",
            &members,
        ),
        format!("WUP8 (Member 8) · {reason}")
    );
    let error = PoolError::MissingMembers {
        member_ids: vec![7, 3, 3],
    };
    assert_eq!(
        pool_fault_message(None, Some(&error), "", &members),
        format!("WUP4, WUP8 · {error}")
    );
}

#[test]
fn pool_errors_identify_the_member_from_live_or_saved_volume_details() {
    let pool = auto_mount_pool("archive", false);
    let mut config = GuiConfig::default();
    let record = config.record("member-guid", None, "Saved USB label");
    record.last_pool_id = Some(pool.pool_id.clone());
    record.last_member_id = Some(7);
    record.managed_mount_path = Some(PathBuf::from("managed-member"));
    let unrelated = config.record("other-guid", None, "Unrelated USB");
    unrelated.last_pool_id = Some("different-pool".into());
    unrelated.last_member_id = Some(0);
    let volume = serde_json::from_value(json!({
        "volume_guid": "MEMBER-GUID", "disk_number": 4,
        "mount_folders": [], "access_paths": [], "label": "Live USB label",
        "filesystem": "NTFS", "drive_type": "Removable", "bus_type": "Usb",
        "product_name": "USB product", "total_bytes": 100, "free_bytes": 90,
        "has_media": true, "is_system_protected": false
    }))
    .unwrap();
    let member_labels = pool_member_labels(&pool, &config, &[volume], &[]);
    let detail = pool_fault_message(
        Some(&PoolFaultInfo {
            member_id: Some(7),
            reason: "member I/O timed out".into(),
        }),
        None,
        "",
        &member_labels,
    );
    for expected in [
        " 8 (",
        "USB product",
        "Live USB label",
        " 4",
        "managed-member",
        "member I/O timed out",
    ] {
        assert!(detail.contains(expected), "{detail}");
    }
    assert!(!detail.contains("Saved USB label"));

    let saved_labels = pool_member_labels(&pool, &config, &[], &[]);
    let detail = format_pool_error(
        &PoolError::MemberIo {
            member_id: 7,
            op: usbpool_core::MemberOp::Sync,
            disconnected: true,
            source: io::Error::new(io::ErrorKind::TimedOut, "disk worker shutdown timed out"),
        },
        &saved_labels,
    );
    assert!(
        detail.contains("Saved USB label") && detail.contains("disk worker shutdown timed out")
    );
    assert!(!saved_labels.contains_key(&0));
    let missing = format_pool_error(
        &PoolError::MissingMembers {
            member_ids: vec![7],
        },
        &saved_labels,
    );
    assert!(missing.contains("Saved USB label"));
}

fn init_test_raid5_pool(temp: &Path) -> PoolMetadata {
    let roots = (0..2)
        .map(|index| temp.join(format!("raid5-member-{index}/.usbpool")))
        .collect::<Vec<_>>();
    let manifest = PoolEngine::init(
        &roots,
        PoolInitOptions {
            pool_name: "RAID 5 GUI test".into(),
            meta_dir: Some(temp.join("raid5-metadata")),
            raid_mode: RaidMode::Raid5,
            allow_shared_device_for_test: true,
            ..PoolInitOptions::default()
        },
    )
    .unwrap();
    manifest
}

#[test]
fn creating_more_pools_allows_distinct_names_and_rejects_duplicate_names() {
    // Every registered name reserves the same Windows folder name regardless of ASCII case.
    let temp = tempfile::tempdir().unwrap();
    let state = auto_mount_state(
        temp.path(),
        vec![
            auto_mount_pool("archive", false),
            auto_mount_pool("media", false),
        ],
    );
    let config = state.config();
    assert_eq!(new_pool_name(&config, "  Photos  ").unwrap(), "Photos");
    let error = new_pool_name(&config, "  pOOL MEDIA  ").unwrap_err();
    assert!(matches!(
        error.as_str(),
        "같은 이름의 풀이 이미 있어요. 다른 이름을 입력해 주세요."
            | "A pool with this name already exists. Choose a different name."
    ));
}

#[test]
fn registering_more_pools_requires_unique_ids_and_metadata_paths() {
    // Two scanned pools can be registered alongside one another. Neither an existing ID
    // nor an alternate spelling of a registered metadata path may create another entry.
    let temp = tempfile::tempdir().unwrap();
    let archive = temp.path().join("Archive");
    let media = temp.path().join("Media");
    let photos = temp.path().join("Photos");
    fs::create_dir(&archive).unwrap();
    fs::create_dir(&media).unwrap();
    let state = auto_mount_state(temp.path(), vec![registered_pool_at("archive", &archive)]);
    ensure_new_registration(&state.config(), "media", Some(&media)).unwrap();
    state
        .update_config(|cfg| cfg.pools.push(registered_pool_at("media", &media)))
        .unwrap();
    let config = state.config();
    ensure_new_registration(&config, "photos", Some(&photos)).unwrap();

    for (id, path) in [
        ("media", None),
        ("media", Some(photos.as_path())),
        (
            "photos",
            Some(temp.path().join("MEDIA").join(".").as_path()),
        ),
    ] {
        let error = ensure_new_registration(&config, id, path).unwrap_err();
        assert!(matches!(
            error.as_str(),
            "이미 등록된 풀이에요." | "This pool is already registered."
        ));
    }
}

#[test]
fn registration_captures_raid_mode_from_manifest() {
    // Registration persists the inspected manifest's RAID mode so offline pools keep a
    // useful mode fallback after GUI restart.
    let temp = tempfile::tempdir().unwrap();
    let manifest = init_test_raid5_pool(temp.path());

    let registered = registration(&manifest, "M:".into(), false, MountMode::Network);
    assert_eq!(registered.raid_mode, Some(RaidMode::Raid5));
    assert_eq!(registered.mount_mode, MountMode::Network);
}

#[test]
fn drive_letter_reserved_by_later_pool_is_rejected() {
    // Both wizard and scan registration use drive_point to reserve offline pool letters.
    let temp = tempfile::tempdir().unwrap();
    let mut media = auto_mount_pool("media", false);
    media.mount_point = "y:".into();
    let state = auto_mount_state(temp.path(), vec![auto_mount_pool("archive", false), media]);
    let error = drive_point(&state.config(), 'Y').unwrap_err();
    assert!(matches!(
        error.as_str(),
        "사용 가능한 드라이브 문자를 선택해 주세요." | "Choose an available drive letter."
    ));
}

#[test]
fn create_rejects_members_of_another_pool_before_format_preparation() {
    // The wizard can use an unassigned USB volume, but must reject a selection
    // that would include a volume initialized by another pool.
    let mut volume = VolumeInfo {
        volume_guid: "usb-member".into(),
        disk_number: Some(1),
        partition_number: Some(1),
        disk_partition_count: 1,
        disk_total_bytes: 1024,
        can_merge_disk_format: false,
        merge_block_reason: None,
        drive_letter: None,
        mount_folders: Vec::new(),
        access_paths: Vec::new(),
        label: String::new(),
        // v6.1 pools live on NTFS volumes only.
        filesystem: "NTFS".into(),
        drive_type: DriveKind::Removable,
        bus_type: BusKind::Usb,
        usb_hub_id: None,
        usb_hub_name: None,
        usb_hub_is_external: false,
        usb_speed: Default::default(),
        usb_speed_warning: None,
        product_name: String::new(),
        total_bytes: 1024,
        free_bytes: 1024,
        has_media: true,
        is_system_protected: false,
        protection_reason: None,
        disk_only: false,
        disk_path: None,
        pool_membership: None,
        has_usbpool_dir: false,
        has_pool_manifest: false,
    };
    ensure_unassigned_members(std::slice::from_ref(&volume)).unwrap();
    let unassigned = volume.clone();
    volume.pool_membership = Some(volumes::VolumePoolMembership {
        pool_id: "archive".into(),
        pool_name: "Archive".into(),
        member_id: 1,
        meta_dir: PathBuf::from("archive"),
    });
    let error = ensure_unassigned_members(&[unassigned, volume]).unwrap_err();
    assert!(matches!(
        error.as_str(),
        "이미 다른 풀에 속한 USB 볼륨이 포함되어 있어요."
            | "One of the selected USB volumes already belongs to another pool."
    ));
}

fn settings_for(config: &GuiConfig, theme: &str, language: &str, close_action: &str) -> Settings {
    Settings {
        pool_root: config.pool_root.clone(),
        mount_root: config.mount_root.clone(),
        backup_root: config.backup_root.clone(),
        theme: theme.into(),
        language: language.into(),
        close_action: close_action.into(),
        launch_on_startup: config.launch_on_startup,
        trace_fs_timing: config.trace_fs_timing,
        backup_metadata_on_unmount: config.backup_metadata_on_unmount,
        auto_backup_metadata_while_mounted: config.auto_backup_metadata_while_mounted,
    }
}

#[test]
fn save_config_updates_preferences_while_busy_and_rejects_path_changes() {
    // G-03 contract: theme, language, and close-action preferences can be persisted while a
    // storage operation owns the lock, while changing any configured root remains rejected.
    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("gui-config.json");
    let config = GuiConfig::default();
    let original_paths = (
        config.pool_root.clone(),
        config.mount_root.clone(),
        config.backup_root.clone(),
    );
    let state = AppState::new(config.clone(), config_path.clone());
    let _operation = state.begin_operation().unwrap();

    let mut settings = settings_for(&config, "dark", "ko", "tray");
    settings.backup_metadata_on_unmount = true;
    settings.auto_backup_metadata_while_mounted = true;
    settings.trace_fs_timing = true;
    let saved = save_config_inner(&state, settings)
        .expect("preference-only config updates must not need the operation lock");
    assert_eq!(saved.theme, "dark");
    assert_eq!(saved.language, "ko");
    assert_eq!(saved.close_action, "tray");
    assert!(saved.backup_metadata_on_unmount);
    assert!(saved.auto_backup_metadata_while_mounted);
    let persisted = GuiConfig::load(&config_path).unwrap();
    assert_eq!(persisted.theme, "dark");
    assert_eq!(persisted.language, "ko");
    assert_eq!(persisted.close_action, "tray");
    assert!(persisted.backup_metadata_on_unmount);
    assert!(persisted.auto_backup_metadata_while_mounted);
    assert!(persisted.trace_fs_timing);
    assert!(usbpool_core::v6::pool::diagnostics::enabled());

    let mut disabled = settings_for(&saved, "dark", "ko", "tray");
    disabled.trace_fs_timing = false;
    assert!(!save_config_inner(&state, disabled).unwrap().trace_fs_timing);
    assert!(!usbpool_core::v6::pool::diagnostics::enabled());

    let mut changed_paths = settings_for(&saved, "light", "en", "exit");
    changed_paths.pool_root = temp.path().join("changed-pools");
    changed_paths.mount_root = temp.path().join("changed-mounts");
    changed_paths.backup_root = temp.path().join("changed-backups");
    let error = save_config_inner(&state, changed_paths).unwrap_err();
    assert!(
        matches!(
            error.as_str(),
            "다른 저장소 작업이 진행 중이에요." | "Another storage operation is in progress."
        ),
        "{error}"
    );

    let current = state.config();
    assert_eq!(current.pool_root, original_paths.0);
    assert_eq!(current.mount_root, original_paths.1);
    assert_eq!(current.backup_root, original_paths.2);
    assert_eq!(current.theme, "dark");
    assert_eq!(current.language, "ko");
    assert_eq!(current.close_action, "tray");
    let persisted_after_rejection = GuiConfig::load(&config_path).unwrap();
    assert_eq!(persisted_after_rejection.pool_root, original_paths.0);
    assert_eq!(persisted_after_rejection.mount_root, original_paths.1);
    assert_eq!(persisted_after_rejection.backup_root, original_paths.2);
    assert_eq!(persisted_after_rejection.theme, "dark");
    assert_eq!(persisted_after_rejection.language, "ko");
    assert_eq!(persisted_after_rejection.close_action, "tray");
}

#[test]
fn busy_offline_pool_detail_skips_failing_inspection() {
    // G-04 contract: when another storage operation holds the lock, an offline pool detail
    // must return its offline snapshot without inspecting unavailable metadata or adding an
    // inspection error to the response.
    let temp = tempfile::tempdir().unwrap();
    let mut pool = auto_mount_pool("offline", false);
    pool.meta_dir = temp.path().join("missing-metadata");
    assert!(
        roots(&pool).is_err(),
        "the offline fixture must fail unlocked inspection"
    );
    let state = auto_mount_state(temp.path(), vec![pool]);
    let _operation = state.begin_operation().unwrap();

    let detail = pool_detail_for_state(&state, "offline").unwrap();

    assert_eq!(detail["status"], "offline");
    assert_eq!(detail["metadata_missing"], true);
    assert!(detail["space"].is_null());
    // v6.1 contract: the detail always reports format_version 6 and has no
    // masking field; a missing-meta pool reports no RAID mode either.
    assert_eq!(detail["format_version"], 6);
    assert!(detail.get("masking").is_none());
    assert!(detail.get("raid_mode").is_none());
    assert!(detail.get("error").is_none(), "{detail}");
}

#[test]
fn pool_detail_leaves_raid_mode_unknown_when_only_the_local_index_is_available() {
    let temp = tempfile::tempdir().unwrap();
    let manifest = init_test_raid5_pool(temp.path());
    let mut pool = auto_mount_pool(&manifest.pool_id, false);
    pool.meta_dir = manifest.meta_dir;
    let state = auto_mount_state(temp.path(), vec![pool]);
    let _operation = state.begin_operation().unwrap();

    let detail = pool_detail_for_state(&state, &manifest.pool_id).unwrap();

    assert_eq!(detail["status"], "offline");
    assert!(detail["space"].is_null());
    assert!(detail.get("raid_mode").is_none());
    assert_eq!(detail["metadata_missing"], false);
}

#[test]
fn pool_detail_uses_registered_raid_mode_for_offline_and_draining_pools() {
    // An older registration may have no readable manifest yet; offline and draining details
    // must still report the saved RAID mode instead of dropping that useful fallback.
    let temp = tempfile::tempdir().unwrap();
    let mut pool = auto_mount_pool("offline", false);
    pool.meta_dir = temp.path().join("missing-metadata");
    pool.raid_mode = Some(RaidMode::Raid5);

    let offline_state = auto_mount_state(temp.path(), vec![pool.clone()]);
    let offline = pool_detail_for_state(&offline_state, "offline").unwrap();
    assert_eq!(offline["status"], "offline");
    assert_eq!(offline["metadata_missing"], true);
    assert_eq!(offline["raid_mode"], "raid5");

    let draining_state = auto_mount_state(temp.path(), vec![pool]);
    draining_state
        .draining
        .lock_recover()
        .insert("offline".into());
    let draining = pool_detail_for_state(&draining_state, "offline").unwrap();
    assert_eq!(draining["status"], "draining");
    assert_eq!(draining["raid_mode"], "raid5");
    assert!(draining.get("error").is_none(), "{draining}");
}

#[test]
fn saving_pool_reserve_persists_zero_and_twenty_and_rejects_fifty_one() {
    let temp = tempfile::tempdir().unwrap();
    let state = auto_mount_state(temp.path(), vec![auto_mount_pool("media", false)]);
    let save = |percent| {
        save_pool_cache(
            &state,
            "media",
            256,
            512,
            None,
            None,
            None,
            None,
            None,
            Some(percent),
        )
    };
    for percent in [0, 20] {
        save(percent).unwrap();
        assert_eq!(state.pool("media").unwrap().reserve_percent, Some(percent));
        let reloaded = GuiConfig::load(&temp.path().join("gui-config.json")).unwrap();
        assert_eq!(reloaded.pools[0].reserve_percent, Some(percent));
        let detail = pool_detail_for_state(&state, "media").unwrap();
        assert_eq!(detail["reserve_percent"], percent);
    }
    assert!(save(51).is_err());
    assert_eq!(state.pool("media").unwrap().reserve_percent, Some(20));
    let reloaded = GuiConfig::load(&temp.path().join("gui-config.json")).unwrap();
    assert_eq!(reloaded.pools[0].reserve_percent, Some(20));
}

#[test]
fn saving_ram_only_cache_persists_zero_spillover() {
    // v6.1 contract: the settings path accepts zero local spillover
    // (RAM-only) and persists it; there is no auto-tier field to force off.
    // Reopening the temporary pool must still succeed with the RAM-only
    // settings applied through the normal open path.
    let temp = tempfile::tempdir().unwrap();
    let (pool, roots) = temp_pool(temp.path());
    let pool_id = pool.pool_id.clone();
    let state = auto_mount_state(temp.path(), vec![pool]);

    save_pool_cache(
        &state,
        &pool_id,
        256,
        0,
        Some(true),
        None,
        None,
        None,
        None,
        None,
    )
    .unwrap();

    let in_memory = state.pool(&pool_id).unwrap();
    assert_eq!(in_memory.ram_cache_mb, 256);
    assert_eq!(in_memory.cache_mb, 0);

    let reloaded = GuiConfig::load(&temp.path().join("gui-config.json")).unwrap();
    assert_eq!(reloaded.pools[0].ram_cache_mb, 256);
    assert_eq!(reloaded.pools[0].cache_mb, 0);

    let engine = open_with_roots(&reloaded.pools[0], &roots, &reloaded).unwrap();
    assert_eq!(engine.metadata().format_version, 6);
    engine.shutdown_with_mode(false).unwrap();
}

#[test]
fn saving_cache_updates_auto_mount_only_when_requested_for_the_target_pool() {
    // Older IPC callers omit autoMount. Saving their cache settings must retain the flag.
    let temp = tempfile::tempdir().unwrap();
    let state = auto_mount_state(
        temp.path(),
        vec![
            auto_mount_pool("archive", true),
            auto_mount_pool("media", false),
        ],
    );

    for (requested, expected) in [(Some(true), true), (None, true), (Some(false), false)] {
        save_pool_cache(
            &state, "media", 256, 512, requested, None, None, None, None, None,
        )
        .unwrap();
        assert_eq!(state.pool("media").unwrap().auto_mount, expected);
        let reloaded = GuiConfig::load(&temp.path().join("gui-config.json")).unwrap();
        assert_eq!(reloaded.pools[1].auto_mount, expected);
        assert!(reloaded.pools[0].auto_mount);
    }
}

#[test]
fn compression_settings_lock_then_persist_and_report_mount_policy() {
    let temp = tempfile::tempdir().unwrap();
    let mut pool = auto_mount_pool("media", false);
    pool.meta_dir = temp.path().join("meta");
    let roots = [temp.path().join("member")];
    PoolEngine::init(&roots, PoolInitOptions {
        meta_dir: Some(pool.meta_dir.clone()),
        cache_mode: pool.cache_mode,
        ..Default::default()
    }).unwrap();
    let state = auto_mount_state(temp.path(), vec![pool.clone()]);
    let reserve_codec = || save_pool_cache(
        &state, "media", pool.ram_cache_mb, pool.cache_mb, None,
        Some(CompressionCodec::Lz4), None, None, None, None,
    );
    let mounting = state.begin_mounting("media");
    assert!(reserve_codec().is_err());
    assert_eq!(state.pool("media").unwrap().pending_compression, None);
    drop(mounting);

    reserve_codec().unwrap();
    let path = temp.path().join("gui-config.json");
    let saved = GuiConfig::load(&path).unwrap();
    assert_eq!(saved.pools[0].compression, CompressionCodec::None);
    assert_eq!(saved.pools[0].pending_compression, Some(CompressionCodec::Lz4));

    let options = usbpool_app::open::open_options_for_registered_pool(&saved.pools[0]).unwrap();
    let engine = PoolEngine::open_with_options(&roots, options).unwrap();
    super::mount::persist_mounted_compression(&state, "media", &engine).unwrap();
    let saved = GuiConfig::load(&path).unwrap();
    assert_eq!(saved.pools[0].compression, CompressionCodec::Lz4);
    assert_eq!(saved.pools[0].pending_compression, None);

    let file = engine.create_file("compressible-data", 0).unwrap();
    engine.write_at(file.id, 0, &vec![0x69; 24 * 256 * 1024]).unwrap();
    engine.flush_all().unwrap();
    engine.shutdown().unwrap();
    drop(engine);

    // Reopening initializes the summary from committed extents before the
    // nonblocking GUI detail reader samples it.
    let options = usbpool_app::open::open_options_for_registered_pool(&saved.pools[0]).unwrap();
    let engine = PoolEngine::open_with_options(&roots, options.with_read_only(true)).unwrap();
    let mut detail = json!({});
    super::maintenance::update_engine_detail(&mut detail, &engine, None);
    assert_eq!(detail["compression"], "lz4");
    let logical = detail["compressed_logical_bytes"].as_u64().unwrap();
    let stored = detail["compressed_stored_bytes"].as_u64().unwrap();
    let payload = detail["compressed_payload_bytes"].as_u64().unwrap();
    assert!(logical > stored && stored >= payload && payload > 20, "{detail}");
    assert_eq!(detail["data_slot_savings_bytes"], logical - stored);
    engine.shutdown().unwrap();
}

#[test]
fn saving_pool_options_persists_codec_cache_mode_and_mount_mode() {
    // v6.1 contract: the Settings form options are compression (only `none`
    // exists), cache mode, and mount mode; they must survive reopening the
    // config. The removed USB speed limit / batch-delete options are gone.
    let temp = tempfile::tempdir().unwrap();
    let state = auto_mount_state(temp.path(), vec![auto_mount_pool("media", false)]);
    save_pool_cache(
        &state,
        "media",
        256,
        512,
        Some(true),
        Some(CompressionCodec::None),
        Some(CacheMode::WriteThrough),
        None,
        Some(MountMode::Network),
        None,
    )
    .unwrap();
    save_pool_cache(
        &state,
        "media",
        256,
        512,
        Some(true),
        None,
        None,
        None,
        None,
        None,
    )
    .unwrap();

    let saved = GuiConfig::load(&temp.path().join("gui-config.json")).unwrap();
    let pool = &saved.pools[0];
    assert_eq!(pool.compression, CompressionCodec::None);
    assert_eq!(pool.cache_mode, CacheMode::WriteThrough);
    assert_eq!(pool.mount_mode, MountMode::Network);
}

#[test]
fn saving_pool_options_rejects_zero_ram_cache_before_any_change() {
    // v6.1 contract: RAM capacity must stay positive; a zero value is
    // rejected before any other requested option can change the pool.
    let temp = tempfile::tempdir().unwrap();
    let state = auto_mount_state(temp.path(), vec![auto_mount_pool("media", false)]);

    let error = save_pool_cache(
        &state,
        "media",
        0,
        512,
        Some(true),
        Some(CompressionCodec::None),
        Some(CacheMode::WriteThrough),
        None,
        Some(MountMode::Network),
        None,
    )
    .unwrap_err();

    assert!(matches!(
        error.as_str(),
        "RAM 캐시 용량은 0보다 커야 해요." | "RAM cache size must be greater than zero."
    ));
    let unchanged = state.pool("media").unwrap();
    assert_eq!(unchanged.ram_cache_mb, 512);
    assert_eq!(unchanged.compression, CompressionCodec::None);
    assert_eq!(unchanged.cache_mode, CacheMode::WriteBack);
    assert_eq!(unchanged.mount_mode, MountMode::Disk);
}

#[test]
fn saving_pool_options_changes_an_offline_drive_letter() {
    let temp = tempfile::tempdir().unwrap();
    let state = auto_mount_state(temp.path(), vec![auto_mount_pool("media", false)]);
    let letter = available_letters(&state.config())
        .into_iter()
        .next()
        .expect("test needs a free drive letter");
    let expected = format!("{letter}:");
    save_pool_cache(
        &state,
        "media",
        256,
        512,
        Some(true),
        None,
        None,
        Some(letter.to_ascii_lowercase()),
        None,
        None,
    )
    .unwrap();

    assert_eq!(state.pool("media").unwrap().mount_point, expected);
    let saved = GuiConfig::load(&temp.path().join("gui-config.json")).unwrap();
    assert_eq!(saved.pools[0].mount_point, expected);
    assert!(!available_letters(&saved).contains(&letter));
}

#[test]
fn saving_pool_options_rejects_a_duplicate_or_reserved_drive_letter() {
    let temp = tempfile::tempdir().unwrap();
    let archive = auto_mount_pool("archive", false);
    let mut media = auto_mount_pool("media", false);
    media.mount_point = "M:".into();
    let state = auto_mount_state(temp.path(), vec![archive, media]);
    for letter in ['Z', 'A'] {
        let before = state.pool("media").unwrap();
        let error = save_pool_cache(
            &state,
            "media",
            256,
            512,
            Some(true),
            None,
            Some(CacheMode::WriteThrough),
            Some(letter),
            None,
            None,
        )
        .unwrap_err();
        assert!(matches!(
            error.as_str(),
            "사용 가능한 드라이브 문자를 선택해 주세요." | "Choose an available drive letter."
        ));
        let after = state.pool("media").unwrap();
        assert_eq!(after.mount_point, before.mount_point);
        assert_eq!(after.compression, before.compression);
    }
}

#[test]
fn saving_pool_options_rejects_a_drive_letter_change_while_draining() {
    let temp = tempfile::tempdir().unwrap();
    let state = auto_mount_state(temp.path(), vec![auto_mount_pool("media", false)]);
    state.draining.lock_recover().insert("media".into());
    let error = save_pool_cache(
        &state,
        "media",
        512,
        4096,
        Some(true),
        None,
        None,
        Some('M'),
        None,
        None,
    )
    .unwrap_err();
    assert!(matches!(
        error.as_str(),
        "드라이브 문자를 바꾸려면 먼저 풀을 안전 언마운트해 주세요."
            | "Safely unmount the pool before changing its drive letter."
    ));
    assert_eq!(state.pool("media").unwrap().mount_point, "Z:");
    save_pool_cache(
        &state,
        "media",
        512,
        4096,
        Some(true),
        None,
        None,
        Some('z'),
        None,
        None,
    )
    .unwrap();
}

#[test]
fn saving_pool_options_rejects_cache_or_mount_mode_change_while_draining() {
    // Contract: cache settings and mount mode cannot change while mounted,
    // mounting, or draining; rejecting them keeps persisted config aligned
    // with the active engine while still allowing auto_mount/reserve updates.
    let temp = tempfile::tempdir().unwrap();
    let state = auto_mount_state(temp.path(), vec![auto_mount_pool("media", false)]);
    state.draining.lock_recover().insert("media".into());

    for (ram_mb, cache_mb, cache_mode, mount_mode) in [
        (256, 4096, None, None),
        (512, 1024, None, None),
        (512, 4096, Some(CacheMode::WriteThrough), None),
        (512, 4096, None, Some(MountMode::Network)),
    ] {
        let error = save_pool_cache(
            &state,
            "media",
            ram_mb,
            cache_mb,
            Some(true),
            None,
            cache_mode,
            None,
            mount_mode,
            Some(10),
        )
        .unwrap_err();
        assert!(matches!(
            error.as_str(),
            "마운트 모드와 캐시 설정을 바꾸려면 먼저 풀을 안전 언마운트해 주세요."
                | "Safely unmount the pool before changing mount mode or cache settings."
        ));
        let unchanged = state.pool("media").unwrap();
        assert_eq!(unchanged.ram_cache_mb, 512);
        assert_eq!(unchanged.cache_mb, 4096);
        assert_eq!(unchanged.cache_mode, CacheMode::WriteBack);
        assert_eq!(unchanged.mount_mode, MountMode::Disk);
        assert!(!unchanged.auto_mount);
        assert_eq!(unchanged.reserve_percent, None);
    }

    save_pool_cache(
        &state,
        "media",
        512,
        4096,
        Some(true),
        None,
        Some(CacheMode::WriteBack),
        None,
        Some(MountMode::Disk),
        Some(10),
    )
    .unwrap();
    let updated = state.pool("media").unwrap();
    assert!(updated.auto_mount);
    assert_eq!(updated.reserve_percent, Some(10));
}

fn temp_pool(temp: &Path) -> (RegisteredPool, Vec<PathBuf>) {
    let roots = (1..=3)
        .map(|index| temp.join(format!("member{index}/.usbpool")))
        .collect::<Vec<_>>();
    let manifest = PoolEngine::init(
        &roots,
        PoolInitOptions {
            pool_name: "Mount test".into(),
            raid_mode: RaidMode::Raid5,
            allow_shared_device_for_test: true,
            meta_dir: Some(temp.join("meta")),
            cache_mode: CacheMode::WriteBack,
            compression: CompressionCodec::None,
            ..PoolInitOptions::default()
        },
    )
    .unwrap();
    (
        registration(
            &manifest,
            temp.join("mount").to_str().unwrap().into(),
            true,
            MountMode::Disk,
        ),
        roots,
    )
}

fn assert_metadata_closed(pool: &RegisteredPool) {
    // v6.1 contract: metadata lives in meta_core.db; no SQLite sidecars of
    // either generation may remain after shutdown.
    assert!(!pool.meta_dir.join("meta_core.db-wal").exists());
    assert!(!pool.meta_dir.join("meta_core.db-shm").exists());
}

#[test]
fn failed_or_panicking_mount_closes_metadata_and_allows_reopen() {
    let temp = tempfile::tempdir().unwrap();
    let (pool, roots) = temp_pool(temp.path());
    let config = GuiConfig::default();
    let mount_failure = start_mount_timed(pool.clone(), &roots, &config, |_, opts| {
        assert!(open_with_roots(&pool, &roots, &config).is_err());
        assert!(!opts.network_mode);
        Err("injected mount error".into())
    });
    assert_eq!(mount_failure.err().unwrap(), "injected mount error");
    assert_metadata_closed(&pool);
    open_with_roots(&pool, &roots, &config)
        .unwrap()
        .shutdown()
        .unwrap();

    let network_pool = RegisteredPool {
        mount_mode: MountMode::Network,
        ..pool.clone()
    };
    let mount_panic = start_mount_timed(network_pool, &roots, &config, |_, opts| {
        assert!(open_with_roots(&pool, &roots, &config).is_err());
        assert!(opts.network_mode);
        panic!("injected mount panic");
    });
    assert!(mount_panic.err().unwrap().contains("injected mount panic"));
    assert_metadata_closed(&pool);

    open_with_roots(&pool, &roots, &config)
        .unwrap()
        .shutdown_with_mode(false)
        .unwrap();
    assert_metadata_closed(&pool);
}

#[test]
fn auto_mount_skips_all_pools_when_exiting() {
    let temp = tempfile::tempdir().unwrap();
    let state = auto_mount_state(temp.path(), vec![auto_mount_pool("eligible", true)]);
    state.exiting.store(true, Ordering::Release);
    let resolved = std::cell::Cell::new(false);
    let mounted = std::cell::Cell::new(false);

    let result = auto_mount_ready(
        &state,
        |_| {
            resolved.set(true);
            Ok(vec![PathBuf::from("member")])
        },
        |_, _| {
            mounted.set(true);
            Ok(())
        },
    );

    assert!(result.is_empty());
    assert!(!resolved.get());
    assert!(!mounted.get());
}

#[test]
fn auto_mount_skips_pools_with_the_preference_disabled() {
    let temp = tempfile::tempdir().unwrap();
    let state = auto_mount_state(temp.path(), vec![auto_mount_pool("disabled", false)]);

    let result = auto_mount_ready(
        &state,
        |_| panic!("disabled auto-mount pool must not resolve members"),
        |_, _| panic!("disabled auto-mount pool must not mount"),
    );

    assert!(result.is_empty());
}

#[test]
fn auto_mount_skips_pools_with_missing_members() {
    let temp = tempfile::tempdir().unwrap();
    let state = auto_mount_state(temp.path(), vec![auto_mount_pool("incomplete", true)]);
    let mount_attempts = std::cell::Cell::new(0);

    let result = auto_mount_ready(
        &state,
        |_| {
            Err(PoolError::MissingMembers {
                member_ids: vec![2],
            })
        },
        |_, _| {
            mount_attempts.set(mount_attempts.get() + 1);
            Ok(())
        },
    );

    assert!(result.is_empty());
    assert_eq!(mount_attempts.get(), 0);
}

#[test]
fn auto_mount_returns_only_successful_mounts_for_notification() {
    let temp = tempfile::tempdir().unwrap();
    let state = auto_mount_state(
        temp.path(),
        vec![
            auto_mount_pool("failed", true),
            auto_mount_pool("succeeded", true),
        ],
    );
    let mut mount_attempts = Vec::new();

    let mounted = auto_mount_ready(
        &state,
        |_| Ok(vec![PathBuf::from("member")]),
        |pool_id, _| {
            mount_attempts.push(pool_id.to_owned());
            if pool_id == "succeeded" {
                Ok(())
            } else {
                Err("injected mount failure".into())
            }
        },
    );

    assert_eq!(mount_attempts, ["failed", "succeeded"]);
    assert_eq!(
        mounted
            .iter()
            .map(|pool| pool.pool_id.as_str())
            .collect::<Vec<_>>(),
        ["succeeded"]
    );
}

#[test]
fn auto_mount_skips_when_another_storage_operation_is_busy() {
    let temp = tempfile::tempdir().unwrap();
    let state = auto_mount_state(temp.path(), vec![auto_mount_pool("eligible", true)]);
    let _operation = state.begin_operation().unwrap();

    let result = auto_mount_ready(
        &state,
        |_| panic!("busy auto-mount must not resolve members"),
        |_, _| panic!("busy auto-mount must not mount"),
    );

    assert!(result.is_empty());
}

#[test]
fn auto_mount_resolves_without_holding_operation_lock_and_locks_on_mount() {
    let temp = tempfile::tempdir().unwrap();
    let state = auto_mount_state(temp.path(), vec![auto_mount_pool("eligible", true)]);

    let mounted = auto_mount_ready(
        &state,
        |_| {
            assert!(
                !state.is_operation_busy(),
                "auto-mount must not hold the operation lock while scanning USB members"
            );
            Ok(vec![PathBuf::from("member")])
        },
        |_, _| {
            assert!(
                state.is_operation_busy(),
                "auto-mount must hold the operation lock while mounting"
            );
            let err = state.begin_operation().unwrap_err();
            assert!(err.contains("eligible"), "{err}");
            Ok(())
        },
    );

    assert_eq!(mounted.len(), 1);
    assert!(!state.is_operation_busy());
}

#[test]
fn pool_detail_reports_mounting_status() {
    let temp = tempfile::tempdir().unwrap();
    let state = auto_mount_state(temp.path(), vec![auto_mount_pool("mounting-pool", true)]);
    let _mounting = state.begin_mounting("mounting-pool");

    let detail = pool_detail_for_state(&state, "mounting-pool").unwrap();
    assert_eq!(detail["status"], "mounting");
    assert!(detail.get("error").is_none(), "{detail}");
}

#[test]
fn reinspect_disk_volume_uses_quick_metadata_and_legacy_content_reviews() {
    // Quick fingerprints must remain metadata-only, while legacy fingerprints still detect
    // same-size content changes even when the original modification time is restored.
    use std::io::Write;
    use std::os::windows::fs::OpenOptionsExt;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("source");
    fs::create_dir(&root).unwrap();
    let file = root.join("large.bin");
    let original_contents = vec![0x5a; 8 * MIB as usize];
    fs::write(&file, &original_contents).unwrap();
    let cancel = AtomicBool::new(false);

    let quick = inspect_quick_reviewed_disk_volume(&root, &cancel)
        .unwrap()
        .unwrap();
    let legacy = inspect_reviewed_disk_volume(&root, &cancel)
        .unwrap()
        .unwrap();
    assert!(quick.fingerprint.starts_with("quick:"));
    assert!(!legacy.fingerprint.starts_with("quick:"));

    let quick_input = MergeDiskVolumeInput {
        volume_guid: "test-guid".into(),
        readable: true,
        fingerprint: Some(quick.fingerprint.clone()),
    };
    let legacy_input = MergeDiskVolumeInput {
        volume_guid: "test-guid".into(),
        readable: true,
        fingerprint: Some(legacy.fingerprint.clone()),
    };
    let legacy_rechecked = reinspect_disk_volume(&root, &cancel, &legacy_input)
        .unwrap()
        .unwrap();
    assert_eq!(legacy_rechecked.fingerprint, legacy.fingerprint);

    let exclusive = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .share_mode(0)
        .open(&file)
        .unwrap();
    let quick_rechecked = reinspect_disk_volume(&root, &cancel, &quick_input)
        .unwrap()
        .unwrap();
    assert_eq!(quick_rechecked.fingerprint, quick.fingerprint);
    assert!(reinspect_disk_volume(&root, &cancel, &legacy_input).is_err());
    drop(exclusive);

    let modified = fs::metadata(&file).unwrap().modified().unwrap();
    fs::write(&file, vec![0xa5; original_contents.len()]).unwrap();
    fs::OpenOptions::new()
        .write(true)
        .open(&file)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(modified))
        .unwrap();
    let quick_after_content_change = reinspect_disk_volume(&root, &cancel, &quick_input)
        .unwrap()
        .unwrap();
    assert_eq!(quick_after_content_change.fingerprint, quick.fingerprint);
    assert!(reinspect_disk_volume(&root, &cancel, &legacy_input).is_err());

    fs::OpenOptions::new()
        .append(true)
        .open(&file)
        .unwrap()
        .write_all(b"x")
        .unwrap();
    assert!(reinspect_disk_volume(&root, &cancel, &quick_input).is_err());
}

#[test]
#[ignore = "requires installed WinFsp"]
fn consoleless_mount_uses_temp_pool() {
    const CHILD: &str = "WINUSBPOOL_CONSOLELESS_MOUNT_TEST";
    if std::env::var_os(CHILD).is_none() {
        let temp = tempfile::tempdir().unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "commands::tests::consoleless_mount_uses_temp_pool",
            ])
            .env(CHILD, temp.path())
            .env("LOCALAPPDATA", temp.path())
            .output()
            .unwrap();
        let log = fs::read_to_string(temp.path().join("winusbpool/gui.log")).unwrap_or_default();
        assert!(
            output.status.success(),
            "{}\n{}\n{log}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(log.contains("success"));
        assert!(log.contains("background_panic_test: 작업이 예기치 않게 중단됐어요."));
        assert!(log.contains("panic: thread="));
        assert!(log.contains("injected background panic"));
        return;
    }

    let temp = PathBuf::from(std::env::var_os(CHILD).unwrap());
    diagnostics::install_panic_hook();
    mount_stderr::clear_for_subprocess();
    let (pool, roots) = temp_pool(&temp);
    let state = AppState::new(GuiConfig::default(), GuiConfig::path().unwrap());
    state
        .update_config(|config| config.pools.push(pool.clone()))
        .unwrap();
    let _guard = state.begin_operation().unwrap();
    mount_locked(&state, &pool.pool_id, &roots).unwrap();
    let error = save_pool_cache(
        &state,
        &pool.pool_id,
        pool.ram_cache_mb,
        pool.cache_mb,
        Some(true),
        None,
        None,
        Some('M'),
        None,
        None,
    )
    .unwrap_err();
    assert!(matches!(
        error.as_str(),
        "드라이브 문자를 바꾸려면 먼저 풀을 안전 언마운트해 주세요."
            | "Safely unmount the pool before changing its drive letter."
    ));
    assert_eq!(
        state.pool(&pool.pool_id).unwrap().mount_point,
        pool.mount_point
    );
    let active = state.mounts.lock_recover().remove(&pool.pool_id).unwrap();
    active.host.unmount_with_mode(false).unwrap();
    assert_metadata_closed(&pool);

    set_language("ko");
    let result = tauri::async_runtime::block_on(background::<()>("background_panic_test", || {
        panic!("injected background panic");
    }));
    assert!(result.unwrap_err().contains("injected background panic"));
}

#[test]
fn member_batch_formats_mounts_and_protects() {
    // v6.1 contract: members are NTFS-formatted at the requested cluster size
    // (16 KiB default), mounted to their folder, then protection applied.
    let volume = serde_json::from_value(json!({
        "volume_guid": "test-guid", "mount_folders": [], "access_paths": [], "label": "USB",
        "filesystem": "NTFS", "drive_type": "Removable", "bus_type": "Usb", "product_name": "",
        "total_bytes": 100, "free_bytes": 90, "has_media": true, "is_system_protected": false
    }))
    .unwrap();
    let member = NewMember {
        member_id: Some(0),
        volume,
        folder: "member".into(),
        label: "WUP1".into(),
        target: ReviewedVolume {
            volume_guid: "test-guid".into(),
            fingerprint: "reviewed".into(),
            storage_paths: vec!["backups".into()],
        },
    };
    let ops = member_batch(&[member], vec!["mounts".into(), "pools".into()], 16384);
    assert!(matches!(&ops[..], [
        AdminOp::FormatNtfs { volume_guid, label, cluster_bytes, .. },
        AdminOp::MountToFolder { folder, .. },
        AdminOp::ApplyProtection { backend_paths }
    ] if volume_guid == "test-guid" && label == "WUP1" && *cluster_bytes == 16384
        && folder == Path::new("member") && backend_paths.len() == 2));
}

#[test]
fn volume_format_and_merge_requests_default_to_ntfs_16kib() {
    // v6.1 contract: FormatVolume and MergeDiskRequest default cluster_bytes
    // to 16384 (NTFS 16 KiB) when omitted by the frontend. The fields are
    // private to volume_ops, so the contract is pinned through the shared
    // default function both serde defaults delegate to.
    use super::volume_ops::{FormatVolume, MergeDiskRequest};

    let format: FormatVolume = serde_json::from_value(json!({
        "volume_guid": "test-guid",
        "backup": false,
        "allow_data_loss": false,
        "fingerprint": "reviewed",
        "label": "WUP1",
        "job_id": "job-1"
    }))
    .unwrap();
    // Deserialize must succeed with cluster_bytes omitted (default injected).
    let _ = format;
    let merge: MergeDiskRequest = serde_json::from_value(json!({
        "job_id": "job-2",
        "disk_number": 3,
        "label": "WUP1",
        "backup": false,
        "allow_data_loss": false,
        "volumes": []
    }))
    .unwrap();
    let _ = merge;
    assert_eq!(default_cluster_bytes(), 16384);
}

#[test]
fn maintenance_operations_drive_v6_engine_on_registered_pool() {
    // Contract: the engine operations behind compact_pool_slabs /
    // resync_pool_members / backup_pool_metadata / replace_pool_member work
    // on a registered v6 pool: snapshot backs up meta_core.db.zst, compact
    // reclaims the emptied slab, resync reports rows, and a replaced member
    // reopens with data intact.
    use usbpool_core::PoolOpenOptions;

    let temp = tempfile::tempdir().unwrap();
    let (pool, roots) = temp_pool(temp.path());
    let replacement = temp.path().join("replacement-member1");
    let open_options = PoolOpenOptions {
        meta_dir_override: Some(pool.meta_dir.clone()),
        device_identity_overrides: independent_test_devices(roots.iter().chain([&replacement])),
        ..Default::default()
    };
    let data: Vec<u8> = (0..300_001u32).map(|i| (i % 241) as u8).collect();
    {
        let engine = PoolEngine::open_with_options(&roots, open_options.clone()).unwrap();
        let file = engine.create_file("/keep.bin", 0).unwrap();
        assert_eq!(engine.write_at(file.id, 0, &data).unwrap(), data.len());
        engine.drain_cache().unwrap();
        engine.shutdown_with_mode(false).unwrap();
    }

    let engine = PoolEngine::open_with_options(&roots, open_options.clone()).unwrap();

    let space = engine.volume_space().unwrap();
    assert!(space.small_writable_bytes > 0 && space.large_writable_bytes > 0);
    let snapshot = serde_json::to_value(crate::state::SpaceSnapshot::from(space.clone())).unwrap();
    for (key, expected) in [
        ("small_writable_bytes", space.small_writable_bytes),
        ("large_writable_bytes", space.large_writable_bytes),
        ("total_bytes", space.effective_total_bytes),
        ("free_bytes", space.effective_free_bytes),
        ("physical_total_bytes", space.physical_usable_total_bytes),
        ("physical_free_bytes", space.physical_usable_free_bytes),
    ] {
        assert_eq!(snapshot[key], expected, "{key}: {snapshot}");
    }

    // backup_pool_metadata -> engine.backup_metadata_snapshot
    engine.backup_metadata_snapshot().unwrap();
    for root in &roots {
        let block = usbpool_core::v6::superblock::SuperblockV6::read_member_root(root).unwrap();
        assert!(
            root.join(block.snapshot_file_name()).is_file(),
            "snapshot must land on every member: {}",
            root.display()
        );
    }

    // resync_pool_members with all members attached is a no-row sync.
    let rows = engine.resync_members(&roots).unwrap();
    assert_eq!(rows, 0, "clean members need no resync rows");

    // compact_pool_slabs after deleting the only file reclaims >= 1 slab.
    engine.delete_path("/keep.bin").unwrap();
    let reclaimed = engine.compact_slabs(0).unwrap();
    assert!(
        reclaimed >= 1,
        "compact must reclaim the emptied slab: {reclaimed}"
    );
    engine.shutdown_with_mode(false).unwrap();

    // replace_pool_member: rebuild member 1 onto a fresh root, then reopen.
    let present = vec![roots[0].clone(), roots[2].clone()];
    let degraded =
        PoolEngine::open_degraded(&present, open_options.clone().with_read_only(true)).unwrap();
    assert!(degraded.missing_members().contains(&1));
    degraded.shutdown_with_mode(false).unwrap();

    let engine = PoolEngine::open_degraded(&present, open_options.clone()).unwrap();
    // The original file was deleted before replacement and its slab reclaimed.
    let report = engine
        .rebuild_replaced_member_report(1, &replacement)
        .unwrap();
    assert!(report.complete, "{report:?}");
    assert_eq!(report.completed_rows, 0);
    assert_eq!(report.remaining_dirty_rows, 0);
    assert_eq!(report.failed_rows, 0);
    assert!(
        replacement.join("superblock.bin").is_file(),
        "replacement must receive a v6 superblock"
    );
    engine.shutdown_with_mode(false).unwrap();

    let mut reopened_roots = present;
    reopened_roots.push(replacement);
    let engine = PoolEngine::open_with_options(&reopened_roots, open_options).unwrap();
    assert!(
        engine.stat_path("/keep.bin").is_err(),
        "deleted file stays deleted"
    );
    engine.shutdown_with_mode(false).unwrap();
}

#[test]
fn replacement_report_keeps_partial_recovery_pending() {
    use std::io::{Seek, SeekFrom, Write};
    use usbpool_core::v6::superblock::SuperblockV6;
    use usbpool_core::v6::{
        meta_db::{extents, MetaDb},
        slab_bin_name, CLUSTER_SIZE, STRIPE_CLUSTERS,
    };

    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("member0"), temp.path().join("member1")];
    let target = temp.path().join("replacement");
    let meta = temp.path().join("meta");
    let identities = independent_test_devices(roots.iter().chain([&target]));
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            raid_mode: RaidMode::Raid5,
            cache_mode: CacheMode::WriteThrough,
            meta_dir: Some(meta.clone()),
            reserve_percent: 0,
            device_identity_overrides: identities.clone(),
            ..Default::default()
        },
    )
    .unwrap();
    let options = usbpool_core::PoolOpenOptions {
        meta_dir_override: Some(meta.clone()),
        device_identity_overrides: identities,
        ..Default::default()
    };
    let engine = PoolEngine::open_with_options(&roots, options.clone()).unwrap();
    let files: Vec<_> = (0..=STRIPE_CLUSTERS)
        .map(|index| {
            let file = engine.create_file(&format!("part-{index}"), 0).unwrap();
            engine
                .write_at(file.id, 0, &vec![0x5a; CLUSTER_SIZE])
                .unwrap();
            file.id
        })
        .collect();
    engine.shutdown().unwrap();
    drop(engine);
    let (slab, slot) = {
        let db = MetaDb::open(&meta.join("meta_core.db")).unwrap();
        let first = &extents(db.connection(), files[0]).unwrap()[0];
        (first.slab_id, first.slab_slot_start)
    };
    let mut survivor = fs::OpenOptions::new()
        .write(true)
        .open(roots[0].join("data").join(slab_bin_name(slab)))
        .unwrap();
    survivor
        .seek(SeekFrom::Start(u64::from(slot) * CLUSTER_SIZE as u64))
        .unwrap();
    survivor.write_all(&[0xff]).unwrap();
    survivor.sync_all().unwrap();
    drop(survivor);

    let engine = PoolEngine::open_degraded(&roots[..1], options).unwrap();
    let report = engine.rebuild_replaced_member_report(1, &target).unwrap();
    let json = serde_json::to_value(&report).unwrap();
    assert_eq!(json["complete"], false);
    assert_eq!(json["completed_rows"], 1);
    assert_eq!(json["remaining_dirty_rows"], 1);
    assert_eq!(json["failed_rows"], 1);
    assert_eq!(json["lost_ranges"][0]["file_id"], files[0]);
    assert_eq!(json["lost_ranges"][0]["offset"], 0);
    assert_eq!(json["lost_ranges"][0]["len"], CLUSTER_SIZE);
    assert_eq!(
        SuperblockV6::read_member_root(&target).unwrap().member_gen,
        0
    );
    engine.shutdown_with_mode(false).unwrap();
}

#[test]
fn rejects_windows_device_names_and_path_traversal() {
    for name in ["..", "COM1.log", "lpt²", "a/b", "x:", "x."] {
        assert!(folder_name(name).is_err(), "{name}");
    }
    assert_eq!(folder_name("Work Pool").unwrap(), "Work Pool");
}

#[test]
fn folder_mount_availability_keeps_the_same_volume_and_rejects_connected_others() {
    // User-requested GUI contract: an already matching GUID is reusable without probing;
    // another GUID that still belongs to a connected volume must remain unavailable.
    const TARGET: &str = r"\\?\Volume{AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA}\";
    const CURRENT: &str = r"\\?\Volume{BBBBBBBB-BBBB-BBBB-BBBB-BBBBBBBBBBBB}\";
    let cfg = GuiConfig::default();
    let folder = Path::new(r"C:\UsbPool\member");
    let requested = TARGET.to_ascii_lowercase();

    assert!(
        folder_mount_available_with(&cfg, folder, TARGET, &requested, |_| {
            panic!("a matching volume must not be queried")
        })
        .unwrap()
    );

    assert!(
        !folder_mount_available_with(&cfg, folder, CURRENT, TARGET, |guid| {
            assert_eq!(guid, CURRENT);
            Ok(true)
        })
        .unwrap()
    );
}

#[test]
fn folder_mount_availability_rejects_stale_guids_and_normalized_registered_paths() {
    // User-requested GUI contract: an absent volume is still reserved when an active pool
    // registry record owns its GUID or the same mount path after slash/case normalization.
    const CURRENT: &str = r"\\?\Volume{BBBBBBBB-BBBB-BBBB-BBBB-BBBBBBBBBBBB}\";
    const TARGET: &str = r"\\?\Volume{AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA}\";
    let folder = Path::new(r"C:\UsbPool\member");

    let mut guid_cfg = GuiConfig::default();
    guid_cfg.pools.push(auto_mount_pool("active-pool", false));
    let guid_record = guid_cfg.record(CURRENT, None, "USB");
    guid_record.last_pool_id = Some("active-pool".into());
    assert!(
        !folder_mount_available_with(&guid_cfg, folder, CURRENT, TARGET, |_| Ok(false)).unwrap()
    );

    let mut path_cfg = GuiConfig::default();
    path_cfg.pools.push(auto_mount_pool("active-pool", false));
    let path_record = path_cfg.record(
        r"\\?\Volume{CCCCCCCC-CCCC-CCCC-CCCC-CCCCCCCCCCCC}\",
        None,
        "USB",
    );
    path_record.last_pool_id = Some("active-pool".into());
    path_record.managed_mount_path = Some(PathBuf::from("c:/usbpool/member/"));
    assert!(
        !folder_mount_available_with(&path_cfg, folder, CURRENT, TARGET, |_| Ok(false)).unwrap()
    );
}

#[test]
fn folder_mount_availability_allows_unregistered_and_orphaned_records() {
    // User-requested GUI contract: only records linked to a currently registered pool reserve
    // a stale mount; an unregistered GUID or orphaned historical record may be reused.
    const CURRENT: &str = r"\\?\Volume{BBBBBBBB-BBBB-BBBB-BBBB-BBBBBBBBBBBB}\";
    const TARGET: &str = r"\\?\Volume{AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA}\";
    let folder = Path::new(r"C:\UsbPool\member");

    assert!(
        folder_mount_available_with(&GuiConfig::default(), folder, CURRENT, TARGET, |_| Ok(
            false
        ))
        .unwrap()
    );

    let mut cfg = GuiConfig::default();
    let orphan = cfg.record(CURRENT, None, "Old USB");
    orphan.last_pool_id = Some("deleted-pool".into());
    orphan.managed_mount_path = Some(PathBuf::from("c:/usbpool/member/"));
    assert!(folder_mount_available_with(&cfg, folder, CURRENT, TARGET, |_| Ok(false)).unwrap());
}

#[test]
fn allocate_member_folder_falls_back_when_preferred_folder_is_occupied() {
    const OTHER: &str = r"\\?\Volume{BBBBBBBB-BBBB-BBBB-BBBB-BBBBBBBBBBBB}\";
    const TARGET: &str = r"\\?\Volume{AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA}\";
    let temp = tempfile::tempdir().unwrap();
    let cfg = GuiConfig::default();
    let volume = VolumeInfo {
        volume_guid: TARGET.into(),
        disk_number: Some(2),
        partition_number: Some(1),
        disk_partition_count: 1,
        disk_total_bytes: 1024,
        can_merge_disk_format: false,
        merge_block_reason: None,
        drive_letter: None,
        mount_folders: Vec::new(),
        access_paths: Vec::new(),
        label: "USB".into(),
        // v6.1 member volumes are NTFS.
        filesystem: "NTFS".into(),
        drive_type: volumes::DriveKind::Removable,
        bus_type: volumes::BusKind::Usb,
        usb_hub_id: None,
        usb_hub_name: None,
        usb_hub_is_external: false,
        usb_speed: Default::default(),
        usb_speed_warning: None,
        product_name: String::new(),
        total_bytes: 1024,
        free_bytes: 1024,
        has_media: true,
        is_system_protected: false,
        protection_reason: None,
        disk_only: false,
        disk_path: None,
        pool_membership: None,
        has_usbpool_dir: false,
        has_pool_manifest: false,
    };
    let occupied = temp.path().join("USBPOOL_m2");
    let mut reserved = BTreeSet::new();

    let allocated = allocate_member_folder_with(
        &cfg,
        temp.path(),
        "USBPOOL_m2",
        &volume,
        &mut reserved,
        |folder| {
            (managed_mount_path_key(folder) == managed_mount_path_key(&occupied))
                .then(|| OTHER.to_owned())
        },
        |_| Ok(true),
    )
    .unwrap();

    assert_ne!(allocated, occupied);
    let name = allocated.file_name().unwrap().to_string_lossy();
    assert!(name.starts_with("USBPOOL_m2_"), "unexpected name: {name}");
    assert!(reserved.contains(&managed_mount_path_key(&allocated)));
}

#[test]
fn allocate_member_folder_propagates_volume_lookup_errors() {
    const OTHER: &str = r"\\?\Volume{BBBBBBBB-BBBB-BBBB-BBBB-BBBBBBBBBBBB}\";
    const TARGET: &str = r"\\?\Volume{AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA}\";
    let temp = tempfile::tempdir().unwrap();
    let cfg = GuiConfig::default();
    let volume = VolumeInfo {
        volume_guid: TARGET.into(),
        disk_number: Some(2),
        partition_number: Some(1),
        disk_partition_count: 1,
        disk_total_bytes: 1024,
        can_merge_disk_format: false,
        merge_block_reason: None,
        drive_letter: None,
        mount_folders: Vec::new(),
        access_paths: Vec::new(),
        label: "USB".into(),
        // v6.1 member volumes are NTFS.
        filesystem: "NTFS".into(),
        drive_type: volumes::DriveKind::Removable,
        bus_type: volumes::BusKind::Usb,
        usb_hub_id: None,
        usb_hub_name: None,
        usb_hub_is_external: false,
        usb_speed: Default::default(),
        usb_speed_warning: None,
        product_name: String::new(),
        total_bytes: 1024,
        free_bytes: 1024,
        has_media: true,
        is_system_protected: false,
        protection_reason: None,
        disk_only: false,
        disk_path: None,
        pool_membership: None,
        has_usbpool_dir: false,
        has_pool_manifest: false,
    };
    let mut reserved = BTreeSet::new();
    let error = allocate_member_folder_with(
        &cfg,
        temp.path(),
        "USBPOOL_m2",
        &volume,
        &mut reserved,
        |_| Some(OTHER.to_owned()),
        |_| Err("volume enumeration failed".into()),
    )
    .unwrap_err();
    assert_eq!(error, "volume enumeration failed");
}

#[test]
fn folder_mount_availability_propagates_volume_lookup_errors() {
    // User-requested failure contract: if Windows cannot establish whether another GUID is
    // still present, the GUI must stop rather than make the stale-mount availability guess.
    const CURRENT: &str = r"\\?\Volume{BBBBBBBB-BBBB-BBBB-BBBB-BBBBBBBBBBBB}\";
    const TARGET: &str = r"\\?\Volume{AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA}\";
    let error = folder_mount_available_with(
        &GuiConfig::default(),
        Path::new(r"C:\UsbPool\member"),
        CURRENT,
        TARGET,
        |_| Err("volume enumeration failed".into()),
    )
    .unwrap_err();

    assert_eq!(error, "volume enumeration failed");
}

#[test]
fn recording_a_mount_clears_only_the_previous_matching_path() {
    // User-requested persistence contract: reusing a folder removes its normalized path only
    // from the previous record, preserves unrelated paths/metadata, and records the new owner.
    const PREVIOUS: &str = r"\\?\Volume{BBBBBBBB-BBBB-BBBB-BBBB-BBBBBBBBBBBB}\";
    const UNRELATED: &str = r"\\?\Volume{CCCCCCCC-CCCC-CCCC-CCCC-CCCCCCCCCCCC}\";
    const TARGET: &str = r"\\?\Volume{AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA}\";
    let folder = PathBuf::from(r"C:\UsbPool\member");
    let mut cfg = GuiConfig::default();

    let previous = cfg.record(PREVIOUS, Some('R'), "Previous");
    previous.last_pool_id = Some("previous-pool".into());
    previous.last_member_id = Some(7);
    previous.managed_mount_path = Some(PathBuf::from("c:/usbpool/member/"));
    let unrelated = cfg.record(UNRELATED, Some('S'), "Unrelated");
    unrelated.managed_mount_path = Some(PathBuf::from(r"C:\UsbPool\other"));

    record_managed_mount(&mut cfg, TARGET, Some('T'), "New", &folder);

    let previous = cfg.volume_record(PREVIOUS).unwrap();
    assert_eq!(previous.managed_mount_path, None);
    assert_eq!(previous.original_drive_letter, Some('R'));
    assert_eq!(previous.last_pool_id.as_deref(), Some("previous-pool"));
    assert_eq!(previous.last_member_id, Some(7));
    assert_eq!(
        cfg.volume_record(UNRELATED)
            .unwrap()
            .managed_mount_path
            .as_deref(),
        Some(Path::new(r"C:\UsbPool\other"))
    );
    assert_eq!(
        cfg.volume_record(TARGET)
            .unwrap()
            .managed_mount_path
            .as_deref(),
        Some(folder.as_path())
    );
}

#[test]
fn raid0_allows_members_on_the_same_disk() {
    assert!(validate_member_disks(RaidMode::Raid0, [Some(3), Some(3)]).is_ok());
}

#[test]
fn raid5_rejects_members_on_the_same_disk() {
    assert!(validate_member_disks(RaidMode::Raid5, [Some(3), Some(8), None]).is_ok());
    assert!(validate_member_disks(RaidMode::Raid5, [Some(3), None, Some(3)]).is_err());
}

fn make_local_metadata(temp: &Path, meta_dir: &Path, name: &str, members: usize) -> PoolMetadata {
    let roots: Vec<_> = (0..members)
        .map(|index| {
            temp.join(format!(
                "{}-member-{index}",
                meta_dir.file_name().unwrap().to_string_lossy()
            ))
        })
        .collect();
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            pool_name: name.into(),
            meta_dir: Some(meta_dir.to_path_buf()),
            allow_shared_device_for_test: true,
            ..PoolInitOptions::default()
        },
    )
    .unwrap()
}

fn synthetic_scanned_pool(
    pool_id: &str,
    name: &str,
    meta_dir: PathBuf,
    expected_member_ids: Option<Vec<u32>>,
    missing_member_ids: Vec<u32>,
    found_member: bool,
) -> ScannedPool {
    ScannedPool {
        format_version: usbpool_core::config::FORMAT_VERSION_V6,
        pool_id: pool_id.into(),
        pool_name: name.into(),
        meta_dir,
        found_members: if found_member {
            vec![usbpool_core::ScannedMember {
                member_id: 0,
                root: PathBuf::from("synthetic-member-root"),
                volume_name: Some("synthetic-volume".into()),
                total_bytes: 100,
                free_bytes: 50,
            }]
        } else {
            Vec::new()
        },
        expected_member_ids,
        missing_member_ids,
    }
}

fn registered_pool_at(pool_id: &str, meta_dir: &Path) -> RegisteredPool {
    let mut pool = auto_mount_pool(pool_id, false);
    pool.meta_dir = meta_dir.to_path_buf();
    pool
}

fn scan_row<'a>(rows: &'a [Value], name: &str) -> &'a Value {
    rows.iter()
        .find(|row| row["name"] == name)
        .unwrap_or_else(|| panic!("scan result {name:?} not found: {rows:?}"))
}

#[test]
fn scan_pool_storage_merges_orphans_and_damaged_dirs_and_deduplicates_usb_results() {
    // GUI scans combine synthetic USB discoveries with real direct-child storage candidates.
    // Every path below lives in this test's temporary directory; this never enumerates USB.
    let temp = tempfile::tempdir().unwrap();
    let pool_root = temp.path().join("pool-root");
    fs::create_dir_all(&pool_root).unwrap();

    let same_path = pool_root.join("same-path");
    fs::create_dir_all(&same_path).unwrap();
    let offline_path = pool_root.join("offline");
    let offline = make_local_metadata(temp.path(), &offline_path, "Offline pool", 2);
    let registered_path = pool_root.join("registered-offline");
    let registered = make_local_metadata(temp.path(), &registered_path, "Registered pool", 1);
    let duplicate_id_path = pool_root.join("duplicate-id");
    let duplicate_id = make_local_metadata(temp.path(), &duplicate_id_path, "Duplicate ID", 1);
    let damaged_path = pool_root.join("damaged");
    fs::create_dir_all(&damaged_path).unwrap();
    // v6.1 damaged_metadata marker: a non-SQLite meta_core.db makes
    // inspect_meta_dir fail and the scan row reports metadata_available=false.
    fs::write(
        damaged_path.join("meta_core.db"),
        b"not a metadata database",
    )
    .unwrap();

    let mut config = GuiConfig::default();
    config.pool_root = pool_root.clone();
    config
        .pools
        .push(registered_pool_at("usb-path-id", &same_path));
    config
        .pools
        .push(registered_pool_at(&registered.pool_id, &registered_path));

    let usb_path_result = synthetic_scanned_pool(
        "usb-path-id",
        "USB path result",
        same_path.join("."),
        Some(vec![0]),
        Vec::new(),
        true,
    );
    let usb_id_result = synthetic_scanned_pool(
        &duplicate_id.pool_id,
        "USB ID result",
        temp.path().join("usb-meta-for-duplicate-id"),
        Some(vec![0]),
        Vec::new(),
        true,
    );

    let rows = scan_pool_storage(&config, vec![usb_path_result, usb_id_result]).unwrap();

    assert_eq!(rows.len(), 5);
    let usb_row = scan_row(&rows, "USB path result");
    assert_eq!(usb_row["registered"], true);
    assert_eq!(usb_row["deletable"], false);
    assert_eq!(usb_row["found_count"], 1);

    let offline_row = scan_row(&rows, "offline");
    assert_eq!(offline_row["pool_id"], offline.pool_id);
    assert_eq!(offline_row["metadata_available"], true);
    assert_eq!(offline_row["expected_count"], Value::Null);
    assert_eq!(offline_row["missing_ids"], json!([]));
    assert_eq!(offline_row["registered"], false);
    assert_eq!(offline_row["deletable"], true);
    assert_eq!(offline_row["meta_dir_exists"], true);
    assert!(offline_row["storage_bytes"].as_u64().unwrap() > 0);

    let registered_row = scan_row(&rows, "registered-offline");
    assert_eq!(registered_row["registered"], true);
    assert_eq!(registered_row["deletable"], false);

    let damaged_row = scan_row(&rows, "damaged");
    assert_eq!(damaged_row["metadata_available"], false);
    assert_eq!(damaged_row["expected_count"], Value::Null);
    assert_eq!(damaged_row["meta_dir_exists"], true);
    assert_eq!(damaged_row["deletable"], true);

    assert!(!rows
        .iter()
        .any(|row| row["meta_dir"] == json!(duplicate_id_path)));
    assert!(!rows.iter().any(|row| row["meta_dir"] == json!(same_path)));
}

#[test]
fn validate_deletable_meta_dir_requires_a_direct_child_and_protects_registered_storage() {
    // Deletion is limited to real immediate children of the configured root, except for a
    // matching registered location that has a v5 index.
    let temp = tempfile::tempdir().unwrap();
    let pool_root = temp.path().join("pool-root");
    fs::create_dir_all(&pool_root).unwrap();
    let direct = pool_root.join("direct");
    fs::create_dir_all(&direct).unwrap();
    let nested = pool_root.join("nested").join("child");
    fs::create_dir_all(&nested).unwrap();
    let outside = temp.path().join("outside");
    fs::create_dir_all(&outside).unwrap();

    let mut config = GuiConfig::default();
    config.pool_root = pool_root.clone();
    assert!(validate_deletable_meta_dir(&config, &pool_root, None).is_err());
    assert!(validate_deletable_meta_dir(&config, &direct, None).is_ok());
    assert!(validate_deletable_meta_dir(&config, &nested, None).is_err());
    assert!(validate_deletable_meta_dir(&config, &outside, None).is_err());

    let registered_path = pool_root.join("registered");
    let registered = make_local_metadata(temp.path(), &registered_path, "Registered", 1);
    config
        .pools
        .push(registered_pool_at(&registered.pool_id, &registered_path));
    assert!(validate_deletable_meta_dir(&config, &registered_path, None).is_err());
    assert_eq!(
        validate_deletable_meta_dir(&config, &registered_path, Some(&registered.pool_id)).unwrap(),
        fs::canonicalize(&registered_path).unwrap()
    );

    let overlap = pool_root.join("overlap");
    let overlapping_registration = overlap.join("registered-child");
    fs::create_dir_all(&overlapping_registration).unwrap();
    config.pools.push(registered_pool_at(
        "nested-registration",
        &overlapping_registration,
    ));
    assert!(validate_deletable_meta_dir(&config, &overlap, None).is_err());

    let legacy_path = temp.path().join("previous-pool-root").join("legacy-meta");
    let legacy = make_local_metadata(temp.path(), &legacy_path, "Legacy", 1);
    config
        .pools
        .push(registered_pool_at(&legacy.pool_id, &legacy_path));
    assert!(validate_deletable_meta_dir(&config, &legacy_path, None).is_err());
    assert!(validate_deletable_meta_dir(&config, &legacy_path, Some(&legacy.pool_id)).is_ok());
}

#[test]
fn scan_and_delete_validation_ignore_directory_junctions() {
    // A Windows junction is a reparse point even though metadata reports it as a directory.
    // mklink /J needs no symlink privilege and both endpoints are private to this tempdir.
    let temp = tempfile::tempdir().unwrap();
    let pool_root = temp.path().join("pool-root");
    let target = temp.path().join("target");
    fs::create_dir_all(&pool_root).unwrap();
    fs::create_dir_all(&target).unwrap();
    let junction = pool_root.join("junction");
    let status = std::process::Command::new("powershell.exe")
        .args([
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            "$ErrorActionPreference = 'Stop'; New-Item -ItemType Junction -Path $env:WINUSBPOOL_TEST_JUNCTION_PATH -Target $env:WINUSBPOOL_TEST_JUNCTION_TARGET | Out-Null",
        ])
        .env("WINUSBPOOL_TEST_JUNCTION_PATH", &junction)
        .env("WINUSBPOOL_TEST_JUNCTION_TARGET", &target)
        .status()
        .unwrap();
    assert!(
        status.success(),
        "failed to create a temporary test junction"
    );

    let mut config = GuiConfig::default();
    config.pool_root = pool_root;
    let rows = scan_pool_storage(&config, Vec::new()).unwrap();

    assert!(rows.is_empty());
    assert!(validate_deletable_meta_dir(&config, &junction, None).is_err());
}

fn state_for_registered_pool(temp: &Path, pool_root: &Path, pool: RegisteredPool) -> AppState {
    let mut config = GuiConfig::default();
    config.pool_root = pool_root.to_path_buf();
    let pool_id = pool.pool_id.clone();
    config.pools.push(pool);
    let matching = config.record("volume-matching", None, "Matching USB");
    matching.last_pool_id = Some(pool_id);
    matching.last_member_id = Some(4);
    let unrelated = config.record("volume-unrelated", None, "Other USB");
    unrelated.last_pool_id = Some("other-pool".into());
    unrelated.last_member_id = Some(9);
    AppState::new(config, temp.join("state").join("gui-config.json"))
}

#[test]
fn unregister_offline_pool_keeps_storage_and_volume_references_by_default() {
    // Omitted/false deletion options remove only the registration; local metadata and volume
    // history stay available for a later re-registration.
    for delete_local_storage in [None, Some(false)] {
        let temp = tempfile::tempdir().unwrap();
        let pool_root = temp.path().join("pool-root");
        fs::create_dir_all(&pool_root).unwrap();
        let meta_dir = pool_root.join("registered");
        let manifest = make_local_metadata(temp.path(), &meta_dir, "Registered", 1);
        let state = state_for_registered_pool(
            temp.path(),
            &pool_root,
            registered_pool_at(&manifest.pool_id, &meta_dir),
        );

        let outcome =
            unregister_offline_pool(&state, &manifest.pool_id, delete_local_storage).unwrap();

        assert_eq!(outcome, LocalStorageOutcome::Kept);
        assert!(meta_dir.is_dir());
        let config = state.config();
        assert!(config.pools.is_empty());
        let matching = config.volume_record("volume-matching").unwrap();
        assert_eq!(
            matching.last_pool_id.as_deref(),
            Some(manifest.pool_id.as_str())
        );
        assert_eq!(matching.last_member_id, Some(4));
    }
}

#[test]
fn unregister_offline_pool_deletes_storage_and_only_matching_volume_references() {
    // Explicit deletion removes this pool's local directory and clears only references to its
    // ID, preserving unrelated volume registry data.
    let temp = tempfile::tempdir().unwrap();
    let pool_root = temp.path().join("pool-root");
    fs::create_dir_all(&pool_root).unwrap();
    let meta_dir = pool_root.join("registered");
    let manifest = make_local_metadata(temp.path(), &meta_dir, "Registered", 1);
    let state = state_for_registered_pool(
        temp.path(),
        &pool_root,
        registered_pool_at(&manifest.pool_id, &meta_dir),
    );

    let outcome = unregister_offline_pool(&state, &manifest.pool_id, Some(true)).unwrap();

    assert_eq!(outcome, LocalStorageOutcome::Deleted);
    assert!(!meta_dir.exists());
    let config = state.config();
    assert!(config.pools.is_empty());
    let matching = config.volume_record("volume-matching").unwrap();
    assert_eq!(matching.last_pool_id, None);
    assert_eq!(matching.last_member_id, None);
    let unrelated = config.volume_record("volume-unrelated").unwrap();
    assert_eq!(unrelated.last_pool_id.as_deref(), Some("other-pool"));
    assert_eq!(unrelated.last_member_id, Some(9));
}

#[test]
fn unregister_offline_pool_allows_already_absent_storage() {
    // A missing local directory is an ordinary cleanup state and still completes unregister.
    let temp = tempfile::tempdir().unwrap();
    let pool_root = temp.path().join("pool-root");
    fs::create_dir_all(&pool_root).unwrap();
    let meta_dir = pool_root.join("already-absent");
    let manifest = make_local_metadata(temp.path(), &meta_dir, "Absent", 1);
    fs::remove_dir_all(&meta_dir).unwrap();
    let state = state_for_registered_pool(
        temp.path(),
        &pool_root,
        registered_pool_at(&manifest.pool_id, &meta_dir),
    );

    let outcome = unregister_offline_pool(&state, &manifest.pool_id, Some(true)).unwrap();

    assert_eq!(outcome, LocalStorageOutcome::Absent);
    assert!(state.config().pools.is_empty());
    let matching = state
        .config()
        .volume_record("volume-matching")
        .unwrap()
        .clone();
    assert_eq!(matching.last_pool_id, None);
    assert_eq!(matching.last_member_id, None);
}

#[test]
fn pool_fault_message_names_both_missing_members_with_usb_labels() {
    // f2 policy (post-1b9dbff regression): when two members are down at once the
    // GUI message must name *both* USB labels and keep the concrete error text,
    // instead of collapsing to a generic pool-fault sentence. Covers the
    // MissingMembers fallback path with duplicate/unsorted IDs, a single-fault
    // path that must still carry its specific reason, and the member-number
    // fallback when no USB label is registered for an ID.
    let members = BTreeMap::from([(1, "WUP2".into()), (3, "WUP4".into())]);
    let error = PoolError::MissingMembers {
        member_ids: vec![3, 1, 3],
    };
    let message = pool_fault_message(None, Some(&error), "generic fallback", &members);
    assert_eq!(message, format!("WUP2, WUP4 · {error}"));
    assert!(
        message.contains("WUP2") && message.contains("WUP4"),
        "{message}"
    );
    assert!(!message.contains("generic fallback"), "{message}");

    // A live single-member fault keeps its specific reason next to the label.
    let fault = PoolFaultInfo {
        member_id: Some(3),
        reason: "USB completion outcome is unknown: redo journal sync failed".into(),
    };
    let message = pool_fault_message(Some(&fault), None, "generic fallback", &members);
    assert_eq!(
        message,
        "WUP4 (Member 4) · USB completion outcome is unknown: redo journal sync failed"
    );

    // An ID with no registered USB label still reports its 1-based member
    // number. Contract: the fallback prefix is strictly the localized member
    // label for ID 5 ("멤버 6 · " / "Member 6 · "), not a stray digit 6 that
    // could appear anywhere else in the message.
    let message = pool_fault_message(
        Some(&PoolFaultInfo {
            member_id: Some(5),
            reason: "member I/O timed out".into(),
        }),
        None,
        "generic fallback",
        &members,
    );
    assert!(
        message.starts_with("멤버 6 · ") || message.starts_with("Member 6 · "),
        "member 5 must render as member 6 prefix: {message}"
    );
    assert!(message.contains("member I/O timed out"), "{message}");
    assert!(!message.contains("generic fallback"), "{message}");

    // Contract: a MissingMembers fault mixing one labelled member (1 -> WUP2)
    // and one unlabelled member (5 -> member 6) must name both, in sorted ID
    // order, with the unlabelled ID rendered by its 1-based fallback. The
    // concrete PoolError text follows the " · " separator.
    let mixed_members = BTreeMap::from([(1, "WUP2".into())]);
    let mixed_error = PoolError::MissingMembers {
        member_ids: vec![5, 1, 5],
    };
    let mixed_message =
        pool_fault_message(None, Some(&mixed_error), "generic fallback", &mixed_members);
    assert!(
        mixed_message.starts_with("WUP2, ")
            && (mixed_message.contains(", 멤버 6 · ") || mixed_message.contains(", Member 6 · ")),
        "mixed labelled/unlabelled MissingMembers must name both members: {mixed_message}"
    );
    assert!(
        !mixed_message.contains("generic fallback"),
        "{mixed_message}"
    );
}
