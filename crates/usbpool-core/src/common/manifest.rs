use super::durable_fs::{member_path_io, rename_durable, resolve_roots};
use super::flight::member_io_with_context;
use crate::config::{default_ram_cache_bytes, default_usb_speed_limit_percent, FORMAT_VERSION_V5};
use crate::config::{
    validate_options, validate_ram_cache, validate_speed_limit_percent, validate_stage_cache,
    validate_v5_geometry,
};
use crate::device_id::inspect_member_devices_with_overrides;
use crate::PayloadMask;
use crate::{
    AutoTierConfig, CacheMode, CompressionCodec, DeviceFaultDomainReport, MemberDeviceIdentity,
    MemberState, PoolError, RaidMode, Result,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs, io,
    path::{Path, PathBuf},
};
use uuid::Uuid;

pub(crate) const MANIFEST_NAME: &str = "pool.json";
pub(crate) const MANIFEST_TEMP: &str = "pool.json.tmp";
#[derive(Deserialize, Serialize)]
struct ManifestFile {
    format_version: u32,
    pool_id: String,
    pool_name: String,
    member_id: u32,
    stripe_size: usize,
    raid_mode: RaidMode,
    created_at_unix_ms: i64,
    meta_dir: PathBuf,
    cache_mode: CacheMode,
    #[serde(default = "default_ram_cache_bytes")]
    ram_cache_bytes: u64,
    /// Local spillover limit in bytes. Zero disables local spillover during normal operation.
    max_cache_bytes: u64,
    compression: CompressionCodec,
    compression_level: i32,
    destage_grace_secs: u64,
    reserve_percent: u8,
    #[serde(default)]
    destage_limit_mbps: u32,
    /// Sustained read and write speed for USB 3.x members. 100 disables the limit.
    #[serde(default = "default_usb_speed_limit_percent")]
    usb_speed_limit_percent: u8,
    destage_cooldown_ms: u64,
    auto_tier: AutoTierConfig,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    payload_mask_key: Option<String>,
    commit_schema: u16,
    member_ids: Vec<u32>,
    genesis_sha256: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PoolManifest {
    pub format_version: u32,
    pub pool_id: String,
    pub pool_name: String,
    pub member_id: u32,
    pub stripe_size: usize,
    pub raid_mode: RaidMode,
    pub created_at_unix_ms: i64,
    pub meta_dir: PathBuf,
    pub cache_mode: CacheMode,
    pub ram_cache_bytes: u64,
    /// Local spillover limit in bytes. Zero disables local spillover during normal operation.
    pub max_cache_bytes: u64,
    pub compression: CompressionCodec,
    pub compression_level: i32,
    pub destage_grace_secs: u64,
    pub reserve_percent: u8,
    pub destage_limit_mbps: u32,
    /// Sustained read and write speed for USB 3.x members. 100 disables the limit.
    pub usb_speed_limit_percent: u8,
    pub destage_cooldown_ms: u64,
    pub auto_tier: AutoTierConfig,
    pub payload_mask_key: Option<String>,
    pub commit_schema: u16,
    pub member_ids: Vec<u32>,
    pub genesis_sha256: String,
}

pub(crate) fn read_manifest(reader: impl io::Read) -> Result<PoolManifest> {
    let json: serde_json::Value = serde_json::from_reader(reader)?;
    let version = json
        .get("format_version")
        .and_then(serde_json::Value::as_number)
        .filter(|version| version.is_i64() || version.is_u64())
        .ok_or_else(|| PoolError::InvalidConfig("manifest has no valid format version".into()))?;
    if version.as_u64() != Some(u64::from(FORMAT_VERSION_V5)) {
        return Err(PoolError::UnsupportedFormat(format!(
            "pool version {version}"
        )));
    }
    let file: ManifestFile = serde_json::from_value(json)?;
    PoolManifest::try_from(file)
}

impl<'de> Deserialize<'de> for PoolManifest {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        Self::try_from(ManifestFile::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

impl Serialize for PoolManifest {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        ManifestFile::from(self).serialize(serializer)
    }
}

impl TryFrom<ManifestFile> for PoolManifest {
    type Error = PoolError;

    fn try_from(file: ManifestFile) -> Result<Self> {
        validate_format(file.format_version)?;
        Ok(Self {
            format_version: file.format_version,
            pool_id: file.pool_id,
            pool_name: file.pool_name,
            member_id: file.member_id,
            stripe_size: file.stripe_size,
            raid_mode: file.raid_mode,
            created_at_unix_ms: file.created_at_unix_ms,
            meta_dir: file.meta_dir,
            cache_mode: file.cache_mode,
            ram_cache_bytes: file.ram_cache_bytes,
            max_cache_bytes: file.max_cache_bytes,
            compression: file.compression,
            compression_level: file.compression_level,
            destage_grace_secs: file.destage_grace_secs,
            reserve_percent: file.reserve_percent,
            destage_limit_mbps: file.destage_limit_mbps,
            usb_speed_limit_percent: file.usb_speed_limit_percent,
            destage_cooldown_ms: file.destage_cooldown_ms,
            auto_tier: file.auto_tier,
            payload_mask_key: file.payload_mask_key,
            commit_schema: file.commit_schema,
            member_ids: file.member_ids,
            genesis_sha256: file.genesis_sha256,
        })
    }
}

impl From<&PoolManifest> for ManifestFile {
    fn from(manifest: &PoolManifest) -> Self {
        Self {
            format_version: manifest.format_version,
            pool_id: manifest.pool_id.clone(),
            pool_name: manifest.pool_name.clone(),
            member_id: manifest.member_id,
            stripe_size: manifest.stripe_size,
            raid_mode: manifest.raid_mode,
            created_at_unix_ms: manifest.created_at_unix_ms,
            meta_dir: manifest.meta_dir.clone(),
            cache_mode: manifest.cache_mode,
            ram_cache_bytes: manifest.ram_cache_bytes,
            max_cache_bytes: manifest.max_cache_bytes,
            compression: manifest.compression,
            compression_level: manifest.compression_level,
            destage_grace_secs: manifest.destage_grace_secs,
            reserve_percent: manifest.reserve_percent,
            destage_limit_mbps: manifest.destage_limit_mbps,
            usb_speed_limit_percent: manifest.usb_speed_limit_percent,
            destage_cooldown_ms: manifest.destage_cooldown_ms,
            auto_tier: manifest.auto_tier.clone(),
            payload_mask_key: manifest.payload_mask_key.clone(),
            commit_schema: manifest.commit_schema,
            member_ids: manifest.member_ids.clone(),
            genesis_sha256: manifest.genesis_sha256.clone(),
        }
    }
}

pub(crate) fn hold_manifest(path: &Path) -> std::io::Result<fs::File> {
    hold_manifest_with_access(path, false)
}

pub(crate) fn hold_manifest_with_access(path: &Path, read_only: bool) -> std::io::Result<fs::File> {
    let mut options = fs::OpenOptions::new();
    options.read(true).write(!read_only);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_SHARE_READ;

        // Permit inspection while excluding another writer or removal of the manifest.
        options.share_mode(FILE_SHARE_READ);
    }
    let file = options.open(path)?;
    #[cfg(unix)]
    file.try_lock()?;
    Ok(file)
}

pub(crate) type MemberRoot = (u32, PathBuf, MemberState);
pub(crate) type ManifestRoot = (PoolManifest, PathBuf);
pub(crate) fn write_manifest(root: &Path, manifest: &PoolManifest) -> Result<()> {
    let id = manifest.member_id;
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(root.join(MANIFEST_TEMP))
        .map_err(|err| member_io_with_context(id, crate::MemberOp::Manifest, err))?;
    serde_json::to_writer_pretty(&mut file, &ManifestFile::from(manifest)).map_err(|error| {
        if error.is_io() {
            member_io_with_context(id, crate::MemberOp::Manifest, error.into())
        } else {
            error.into()
        }
    })?;
    file.sync_all()
        .map_err(|err| member_io_with_context(id, crate::MemberOp::Manifest, err))?;
    drop(file);
    rename_durable(&root.join(MANIFEST_TEMP), &root.join(MANIFEST_NAME), false)
        .map_err(|err| member_io_with_context(id, crate::MemberOp::Manifest, err))?;
    #[cfg(unix)]
    fs::File::open(root)
        .and_then(|directory| directory.sync_all())
        .map_err(|err| member_io_with_context(id, crate::MemberOp::Sync, err))?;
    Ok(())
}

pub(crate) fn load_rebuild_members(input: &[PathBuf]) -> Result<(Vec<ManifestRoot>, Vec<PathBuf>)> {
    let roots = resolve_roots(input, false)?;
    let mut manifests = Vec::with_capacity(roots.len());
    for root in &roots {
        let path = root.join(MANIFEST_NAME);
        let bytes = fs::read(&path).map_err(|error| member_path_io(&path, error))?;
        manifests.push(read_manifest(bytes.as_slice())?);
    }
    validate_manifest_set_with_roots(&manifests, true, &roots)?;
    let mut members: Vec<_> = manifests.into_iter().zip(roots.iter().cloned()).collect();
    members.sort_unstable_by_key(|(manifest, _)| manifest.member_id);
    Ok((members, roots))
}

pub(crate) fn preflight_init_owner(root: &Path) -> Result<()> {
    let path = root.join(MANIFEST_NAME);
    match fs::symlink_metadata(&path) {
        Ok(info) if info.is_file() => {
            read_manifest(fs::File::open(&path)?)?;
            return Err(PoolError::AlreadyExists);
        }
        Ok(_) => return Err(PoolError::AlreadyExists),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    reject_existing(
        root,
        &[
            MANIFEST_TEMP,
            crate::v5::LOG_NAME,
            crate::v5::MAINTENANCE_MARKER,
            crate::v5::MAINTENANCE_JOURNAL,
        ],
    )?;
    match fs::symlink_metadata(root.join("data")) {
        Ok(info) if info.is_dir() => {
            if fs::read_dir(root.join("data"))?
                .next()
                .transpose()?
                .is_some()
            {
                return Err(PoolError::AlreadyExists);
            }
        }
        Ok(_) => return Err(PoolError::AlreadyExists),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

pub(crate) fn preflight_init_meta(root: &Path) -> Result<()> {
    reject_existing(
        root,
        &[
            crate::v5::INDEX_NAME,
            crate::v5::STAGE_NAME,
            crate::v5::MAINTENANCE_MARKER,
            crate::v5::MAINTENANCE_JOURNAL,
        ],
    )
}

fn reject_existing(root: &Path, names: &[&str]) -> Result<()> {
    for name in names {
        match fs::symlink_metadata(root.join(name)) {
            Ok(_) => return Err(PoolError::AlreadyExists),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}
pub(crate) fn pool_device_report(
    roots: &[PathBuf],
    overrides: &BTreeMap<PathBuf, MemberDeviceIdentity>,
    raid_mode: RaidMode,
) -> DeviceFaultDomainReport {
    let required = required_physical_devices(raid_mode).max(2);
    let mut report = inspect_member_devices_with_overrides(roots, overrides, required);
    report.protection_fault_domain_satisfied &= report.shared_volume_groups.is_empty()
        && report.shared_physical_disk_groups.is_empty()
        && report.unidentifiable_members.is_empty();
    report
}

fn required_physical_devices(raid_mode: RaidMode) -> usize {
    if raid_mode == RaidMode::Raid5 {
        2
    } else {
        1
    }
}

pub(crate) fn topology_for_members(
    members: &[MemberRoot],
    overrides: &BTreeMap<PathBuf, MemberDeviceIdentity>,
    manifest: &PoolManifest,
) -> DeviceFaultDomainReport {
    let roots: Vec<_> = members.iter().map(|(_, root, _)| root.clone()).collect();
    pool_device_report(&roots, overrides, manifest.raid_mode)
}

pub(crate) fn validate_device_fault_domains(
    roots: &[PathBuf],
    overrides: &BTreeMap<PathBuf, MemberDeviceIdentity>,
    raid_mode: RaidMode,
    allow_shared_device_for_test: bool,
) -> Result<()> {
    let required = required_physical_devices(raid_mode);
    if required < 2 || allow_shared_device_for_test {
        return Ok(());
    }
    let report = pool_device_report(roots, overrides, raid_mode);
    if report.protection_fault_domain_satisfied {
        return Ok(());
    }
    Err(PoolError::InvalidConfig(format!(
        "protected pools require at least {required} independent physical devices and a unique, identified device for every member (found {} independent devices; shared volume groups: {:?}; shared physical disk groups: {:?}; unidentifiable members: {:?}). Use --allow-shared-device-for-test to override in tests",
        report.independent_physical_devices,
        report.shared_volume_groups,
        report.shared_physical_disk_groups,
        report.unidentifiable_members,
    )))
}

pub fn validate_manifests(manifests: &[PoolManifest]) -> Result<()> {
    validate_manifest_set(manifests, false)
}

pub(crate) fn validate_manifest_set(manifests: &[PoolManifest], partial: bool) -> Result<()> {
    validate_manifest_set_with_roots(manifests, partial, &[])
}

fn validate_manifest_set_with_roots(
    manifests: &[PoolManifest],
    partial: bool,
    roots: &[PathBuf],
) -> Result<()> {
    let first = manifests
        .first()
        .ok_or_else(|| PoolError::InvalidConfig("no members".into()))?;
    validate_format(first.format_version)?;
    if Uuid::parse_str(&first.pool_id)
        .ok()
        .and_then(|id| id.get_version())
        != Some(uuid::Version::Random)
    {
        return Err(PoolError::InvalidConfig("pool ID is not a UUID v4".into()));
    }
    let ids = &first.member_ids;
    let count = ids.len();
    validate_v5_geometry(count, first.stripe_size, first.raid_mode)?;
    if first.commit_schema != 1 {
        return Err(PoolError::UnsupportedFormat("v5 commit schema".into()));
    }
    let hash = &first.genesis_sha256;
    if !ids.iter().copied().eq(0..count as u32)
        || hash.len() != 64
        || !hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        || first.created_at_unix_ms.checked_mul(1_000_000).is_none()
    {
        return Err(PoolError::InvalidConfig(
            "invalid v5 manifest identity".into(),
        ));
    }
    validate_ram_cache(1, first.stripe_size, first.ram_cache_bytes)?;
    validate_stage_cache(1, first.stripe_size, first.max_cache_bytes)?;
    validate_options(
        first.compression,
        first.compression_level,
        first.reserve_percent,
        &first.auto_tier,
    )?;
    if first.meta_dir.as_os_str().is_empty() {
        return Err(PoolError::InvalidConfig(
            "metadata directory is empty".into(),
        ));
    }
    if let Some(key) = &first.payload_mask_key {
        PayloadMask::from_hex(key)?;
    }
    let mut seen = std::collections::BTreeSet::new();
    for member in manifests {
        validate_format(member.format_version)?;
        validate_options(
            member.compression,
            member.compression_level,
            member.reserve_percent,
            &member.auto_tier,
        )?;
        validate_speed_limit_percent(member.usb_speed_limit_percent)?;
        let mut expected = first.clone();
        expected.member_id = member.member_id;
        if *member != expected || member.member_id as usize >= count {
            return Err(PoolError::MemberMismatch(
                "inconsistent member manifests".into(),
            ));
        }
        if !seen.insert(member.member_id) {
            return Err(PoolError::DuplicateMember {
                member_id: member.member_id,
                paths: manifests
                    .iter()
                    .zip(roots)
                    .filter(|(candidate, _)| candidate.member_id == member.member_id)
                    .map(|(_, root)| root.clone())
                    .collect(),
            });
        }
    }
    if !partial && seen.len() < count {
        return Err(PoolError::MissingMembers {
            member_ids: ids.iter().copied().filter(|id| !seen.contains(id)).collect(),
        });
    }
    Ok(())
}

fn validate_format(version: u32) -> Result<()> {
    if version != FORMAT_VERSION_V5 {
        return Err(PoolError::UnsupportedFormat(format!(
            "pool version {version}"
        )));
    }
    Ok(())
}

pub(crate) fn encode_manifest(manifest: &PoolManifest) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec_pretty(&ManifestFile::from(manifest))?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{inspect_meta_dir, PoolEngine, PoolInitOptions};

    #[test]
    fn reads_existing_v5_manifest_and_inspects_index() {
        let dir = tempfile::tempdir().unwrap();
        let roots = [dir.path().join("member")];
        let meta_dir = dir.path().join("meta");
        let manifest = PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(meta_dir.clone()),
                ..Default::default()
            },
        )
        .unwrap();

        let path = roots[0].join(MANIFEST_NAME);
        let mut json: serde_json::Value =
            serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        json["pack_replication"] = serde_json::json!(2);
        let old_v5 = serde_json::to_vec(&json).unwrap();
        assert_eq!(
            serde_json::from_slice::<PoolManifest>(&old_v5).unwrap(),
            manifest
        );
        assert!(serde_json::to_value(&manifest)
            .unwrap()
            .get("pack_replication")
            .is_none());
        fs::write(&path, &old_v5).unwrap();
        assert_eq!(PoolEngine::open(&roots).unwrap().manifest(), &manifest);
        assert_eq!(fs::read(&path).unwrap(), old_v5);
        assert_eq!(
            inspect_meta_dir(&meta_dir).unwrap().pool_id,
            manifest.pool_id
        );
    }

    #[test]
    fn rejects_other_formats_before_touching_member_or_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let roots = [dir.path().join("member")];
        fs::create_dir(&roots[0]).unwrap();
        let path = roots[0].join(MANIFEST_NAME);
        let meta_dir = dir.path().join("meta");
        for bytes in [
            br#"{"format_version":4}"#.as_slice(),
            br#"{"format_version":18446744073709551615}"#,
        ] {
            fs::write(&path, bytes).unwrap();
            assert!(matches!(
                PoolEngine::open(&roots),
                Err(PoolError::UnsupportedFormat(_))
            ));
            assert!(matches!(
                PoolEngine::init(
                    &roots,
                    PoolInitOptions {
                        meta_dir: Some(meta_dir.clone()),
                        ..Default::default()
                    }
                ),
                Err(PoolError::UnsupportedFormat(_))
            ));
            assert_eq!(fs::read(&path).unwrap(), bytes);
            assert!(!meta_dir.exists());
        }
    }
}
