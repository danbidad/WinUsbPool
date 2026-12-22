mod info;
mod init;
mod maintenance;

pub(crate) use info::{info, scan};
pub(crate) use init::{init, InitOptions};
pub(crate) use maintenance::{compact, rebuild, replace_member, resync, scrub, snapshot_meta};

#[cfg(all(test, windows))]
pub(crate) use maintenance::run_replace_member;

use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};

use usbpool_core::device_id::StorageTransport;
use usbpool_core::{resolve_pool_members, MemberDeviceIdentity, PoolEngine, PoolOpenOptions};

#[cfg(windows)]
use crate::format::root_label;
use crate::format::{member_error, root_member_labels};
use crate::Result;

pub(crate) fn member_paths(
    meta: Option<&Path>,
    disks: &[PathBuf],
    extra_dirs: &[PathBuf],
) -> Result<Vec<PathBuf>> {
    match meta {
        Some(meta) => resolve_pool_members(meta, disks, extra_dirs)
            .map_err(|error| member_error(&error, &root_member_labels(disks)).into()),
        None if !disks.is_empty() => Ok(disks.to_vec()),
        None => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--meta <DIR> is required for automatic discovery when --disks is omitted",
        )
        .into()),
    }
}

pub(crate) fn test_device_identity_overrides<'a>(
    roots: impl IntoIterator<Item = &'a PathBuf>,
    allow_shared_device_for_test: bool,
) -> BTreeMap<PathBuf, MemberDeviceIdentity> {
    if !allow_shared_device_for_test {
        return BTreeMap::new();
    }
    roots
        .into_iter()
        .enumerate()
        .map(|(id, root)| {
            (
                root.clone(),
                MemberDeviceIdentity {
                    volume_id: Some(format!("test-volume-{id}")),
                    physical_disk_id: Some(id as u32),
                    transport: StorageTransport::NonUsb,
                },
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_device_overrides_require_opt_in_and_distinguish_roots() {
        let roots = ["member-a", "member-b", "member-c"].map(PathBuf::from);
        assert!(test_device_identity_overrides(&roots, false).is_empty());
        let overrides = test_device_identity_overrides(&roots, true);
        assert_eq!(overrides.len(), roots.len());
        for (id, root) in roots.iter().enumerate() {
            let identity = &overrides[root];
            assert_eq!(identity.volume_id, Some(format!("test-volume-{id}")));
            assert_eq!(identity.physical_disk_id, Some(id as u32));
            assert_eq!(identity.transport, StorageTransport::NonUsb);
        }
    }
}

pub(crate) fn open_engine(
    roots: &[PathBuf],
    options: PoolOpenOptions,
    degraded: bool,
    read_only: bool,
) -> Result<PoolEngine> {
    #[cfg(windows)]
    let result = usbpool_app::open::open_pool(roots, options, degraded, read_only);
    #[cfg(not(windows))]
    let result = if degraded {
        PoolEngine::open_degraded(roots, options.with_read_only(read_only))
    } else {
        PoolEngine::open_with_options(roots, options.with_read_only(read_only))
    };
    let engine = result.map_err(|error| member_error(&error, &root_member_labels(roots)))?;
    #[cfg(windows)]
    engine.set_io_flight_member_labels(
        engine
            .member_roots_with_ids()
            .into_iter()
            .map(|(id, root)| (id, root_label(&root)))
            .collect(),
    );
    Ok(engine)
}
