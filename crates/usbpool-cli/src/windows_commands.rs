use std::{
    fs::{self, File},
    io::{self, IsTerminal, Write},
    path::{Component, Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

use clap::{Args, Subcommand};
use usbpool_core::{MemberTarget, PoolManifest};
use usbpool_win::{
    admin::{run_admin_batch, AdminBatchRequest, AdminOp, AdminOpResult},
    backup::{
        backup_volume_data, inspect_existing_data, inspect_reviewed_data, BackupVerificationLevel,
    },
    mount_ops::{validate_exfat_format, verify_volume_before_format},
    protection::{default_meta_root, inspect_protection},
    volumes::{
        default_backup_root, default_mount_root, list_volumes, mount_point_volume_guid,
        resolve_volume,
    },
    WinError,
};

use crate::Result;

#[derive(Subcommand)]
pub(crate) enum VolumeCommand {
    /// List volumes, optionally including empty media readers.
    List {
        #[arg(long)]
        all: bool,
    },
    /// Count user files and folders on a volume.
    InspectData { target: String },
    /// Replace the volume's drive letter with a folder mount.
    ToFolder {
        target: String,
        #[arg(long, value_name = "DIR")]
        mount_root: Option<PathBuf>,
        #[arg(long)]
        name: Option<String>,
    },
    /// Assign a drive letter and remove managed folder mounts.
    ToLetter {
        target: String,
        #[arg(long, value_parser = drive_letter)]
        letter: Option<char>,
        #[arg(long, value_name = "DIR")]
        mount_root: Option<PathBuf>,
    },
    /// Back up user data and format a removable or USB volume as exFAT.
    Format {
        target: String,
        #[arg(long)]
        label: String,
        #[arg(long, default_value_t = 131_072)]
        cluster: u32,
        #[arg(long, value_name = "DIR", conflicts_with = "no_backup")]
        backup_dir: Option<PathBuf>,
        #[arg(long)]
        no_backup: bool,
        #[arg(long)]
        yes: bool,
    },
}

#[derive(Subcommand)]
pub(crate) enum ProtectCommand {
    /// Show Defender, antivirus, Windows Search, and NTFS compression status without elevation.
    Status(BackendPaths),
    /// Apply Defender and Windows Search exclusions and clear NTFS compression in backend folders.
    Apply(BackendPaths),
}

#[derive(Args)]
pub(crate) struct BackendPaths {
    #[arg(long, value_name = "DIR")]
    meta: Option<PathBuf>,
    #[arg(long, value_name = "DIR")]
    mount_root: Option<PathBuf>,
}

pub(crate) fn drive_letter(input: &str) -> std::result::Result<char, String> {
    match input.as_bytes() {
        [letter] if matches!(letter.to_ascii_uppercase(), b'C'..=b'Z') => {
            Ok(letter.to_ascii_uppercase().into())
        }
        _ => Err("expected one drive letter (C–Z)".into()),
    }
}

pub(crate) fn volume(command: VolumeCommand) -> Result<()> {
    match command {
        VolumeCommand::List { all } => {
            println!("{}", serde_json::to_string_pretty(&list_volumes(all)?)?)
        }
        VolumeCommand::InspectData { target } => {
            let info = resolve_volume(&target)?;
            let report = inspect_existing_data(Path::new(&info.volume_guid))?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        VolumeCommand::ToFolder {
            target,
            mount_root,
            name,
        } => {
            let info = resolve_volume(&target)?;
            info.ensure_mutable()?;
            let guid_short = info
                .volume_guid
                .split('{')
                .nth(1)
                .and_then(|guid| guid.get(..8))
                .ok_or_else(|| WinError::InvalidInput("volume is missing its GUID".into()))?;
            let name = name.unwrap_or_else(|| format!("volume-{guid_short}"));
            if !valid_folder_name(&name) {
                return Err(WinError::InvalidInput(
                    "mount name must be a single folder name".into(),
                )
                .into());
            }
            let mount_root = std::path::absolute(mount_root.unwrap_or_else(default_mount_root))?;
            let result = run_admin(AdminOp::MountToFolder {
                volume_guid: info.volume_guid,
                folder: mount_root.join(name),
            })?;
            if let AdminOpResult::MountToFolder(result) = result {
                println!("{}", serde_json::to_string_pretty(&result)?);
            } else {
                return Err(unexpected_response());
            }
        }
        VolumeCommand::ToLetter {
            target,
            letter,
            mount_root,
        } => {
            let info = resolve_volume(&target)?;
            info.ensure_mutable()?;
            let root = std::path::absolute(mount_root.unwrap_or_else(default_mount_root))?;
            restore_letter(info.volume_guid, letter, root)?;
        }
        VolumeCommand::Format {
            target,
            label,
            cluster,
            backup_dir,
            no_backup,
            yes,
        } => {
            format(&target, &label, cluster, backup_dir, no_backup, yes)?;
        }
    }
    Ok(())
}

fn valid_folder_name(name: &str) -> bool {
    let mut components = Path::new(name).components();
    matches!(components.next(), Some(Component::Normal(component)) if component == name)
        && components.next().is_none()
        && !name.ends_with(['.', ' '])
        && !name
            .chars()
            .any(|ch| ch.is_control() || r#"<>:"/\|?*"#.contains(ch))
}

fn format(
    target: &str,
    label: &str,
    cluster: u32,
    backup_dir: Option<PathBuf>,
    no_backup: bool,
    yes: bool,
) -> Result<()> {
    let info = resolve_volume(target)?;
    info.ensure_formattable()?;
    validate_exfat_format(label, cluster)?;
    if !yes && !(io::stdin().is_terminal() && io::stderr().is_terminal()) {
        return Err(WinError::InvalidInput(
            "format requires --yes when input or error output is not a terminal".into(),
        )
        .into());
    }
    let root = Path::new(&info.volume_guid);
    let data = inspect_reviewed_data(root, &AtomicBool::new(false))?;
    let approved_fingerprint = data.fingerprint.clone();
    let expected_counts = data.user_data_counts();
    if !yes {
        eprintln!(
            "Format {} ({}, {}) as exFAT? This erases the volume. {} user files, {} folders. {}",
            info.label,
            info.access_paths
                .first()
                .map_or(info.volume_guid.as_str(), String::as_str),
            crate::human_size(info.total_bytes),
            data.user_file_count,
            data.user_dir_count,
            if data.has_user_data && !no_backup {
                "A backup will run first."
            } else {
                "No backup will be made."
            },
        );
        eprint!("Type yes to continue: ");
        io::stderr().flush()?;
        let mut answer = String::new();
        io::stdin().read_line(&mut answer)?;
        if answer.trim() != "yes" {
            return Err(WinError::Cancelled.into());
        }
    }
    let backup_dir = backup_dir.unwrap_or_else(default_backup_root);
    let cancel = Arc::new(AtomicBool::new(false));
    if data.has_user_data && !no_backup {
        let ctrl_c = Arc::clone(&cancel);
        ctrlc::set_handler(move || ctrl_c.store(true, Ordering::Relaxed))?;
        let mut last_percent = None;
        let manifest = backup_volume_data(
            root,
            &info.volume_guid,
            &info.label,
            &backup_dir,
            &cancel,
            |progress| {
                let percent = if progress.total_bytes == 0 {
                    100
                } else {
                    u128::from(progress.copied_bytes) * 100 / u128::from(progress.total_bytes)
                };
                if last_percent != Some(percent) {
                    eprintln!("Backing up user data: {percent}%");
                    last_percent = Some(percent);
                }
            },
        )?;
        if cancel.load(Ordering::Relaxed) {
            return Err(WinError::Cancelled.into());
        }
        if manifest.source_fingerprint.as_deref() != Some(approved_fingerprint.as_str())
            || manifest.verification_level() != BackupVerificationLevel::ContentHashes
        {
            return Err(WinError::CommandFailed(
                "backup does not match the reviewed volume data; retry the format command".into(),
            )
            .into());
        }
        eprintln!("Backup verified at {}", manifest.backup_dir.display());
    }
    verify_volume_before_format(root, Some(expected_counts), Some(&approved_fingerprint))?;
    if cancel.load(Ordering::Relaxed) {
        return Err(WinError::Cancelled.into());
    }
    if !matches!(
        run_admin(AdminOp::FormatExfat {
            volume_guid: info.volume_guid,
            label: label.into(),
            cluster_bytes: cluster,
            expected_data: Some(expected_counts),
            expected_fingerprint: Some(approved_fingerprint),
            storage_paths: vec![default_meta_root(), default_mount_root(), backup_dir],
        })?,
        AdminOpResult::FormatExfat
    ) {
        return Err(unexpected_response());
    }
    println!("Formatted {target} as exFAT.");
    Ok(())
}

pub(crate) fn protect(command: ProtectCommand) -> Result<()> {
    let (paths, apply) = match command {
        ProtectCommand::Status(paths) => (paths, false),
        ProtectCommand::Apply(paths) => (paths, true),
    };
    let paths = [
        paths.meta.unwrap_or_else(default_meta_root),
        paths.mount_root.unwrap_or_else(default_mount_root),
    ]
    .iter()
    .map(std::path::absolute)
    .collect::<io::Result<Vec<_>>>()?;
    if apply {
        let AdminOpResult::ApplyProtection(report) = run_admin(AdminOp::ApplyProtection {
            backend_paths: paths,
        })?
        else {
            return Err(unexpected_response());
        };
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        println!(
            "{}",
            serde_json::to_string_pretty(&inspect_protection(&paths)?)?
        );
    }
    Ok(())
}

pub(crate) struct RemovedMemberVolume {
    guid: String,
    used_usbpool_dir: bool,
}

pub(crate) fn removed_member_volume(
    target: &MemberTarget,
    roots: &[PathBuf],
) -> Option<RemovedMemberVolume> {
    let root = match target {
        MemberTarget::Path(path) => path,
        MemberTarget::Id(id) => roots.iter().find(|root| {
            File::open(root.join("pool.json"))
                .ok()
                .and_then(|file| serde_json::from_reader::<_, PoolManifest>(file).ok())
                .is_some_and(|manifest| manifest.member_id == *id)
        })?,
    };
    let used_usbpool_dir = root
        .file_name()
        .is_some_and(|name| name.eq_ignore_ascii_case(".usbpool"));
    let volume_root = if used_usbpool_dir {
        root.parent()?
    } else {
        root
    };
    Some(RemovedMemberVolume {
        guid: mount_point_volume_guid(volume_root).ok()?,
        used_usbpool_dir,
    })
}

pub(crate) fn restore_removed_member(
    volume: RemovedMemberVolume,
    letter: Option<char>,
) -> Result<()> {
    let result = (|| {
        resolve_volume(&volume.guid)?.ensure_mutable()?;
        // Core deletes the retired member's data and manifest. Remove the container
        // only if empty, preserving any unrelated files.
        if volume.used_usbpool_dir {
            match fs::remove_dir(Path::new(&volume.guid).join(".usbpool")) {
                Ok(()) => {}
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::DirectoryNotEmpty
                    ) => {}
                Err(error) => return Err(error.into()),
            }
        }
        let root = std::path::absolute(default_mount_root())?;
        restore_letter(volume.guid, letter, root)
    })();
    result.map_err(|error| -> Box<dyn std::error::Error> {
        format!("member removal completed, but restoring normal volume access failed: {error}")
            .into()
    })
}

fn restore_letter(guid: String, letter: Option<char>, root: PathBuf) -> Result<()> {
    let AdminOpResult::RestoreDriveLetter(letter) = run_admin(AdminOp::RestoreDriveLetter {
        volume_guid: guid,
        preferred_letter: letter,
        managed_mount_root: root,
    })?
    else {
        return Err(unexpected_response());
    };
    println!("Volume is available at {letter}:\\");
    Ok(())
}

fn run_admin(op: AdminOp) -> Result<AdminOpResult> {
    let response = run_admin_batch(
        &std::env::current_exe()?,
        &AdminBatchRequest {
            operations: vec![op],
        },
    )?;
    match response.results.into_iter().next() {
        Some(AdminOpResult::Error(error)) => Err(error.into()),
        Some(result) => Ok(result),
        None => Err(unexpected_response()),
    }
}

fn unexpected_response() -> Box<dyn std::error::Error> {
    "admin helper returned an unexpected response".into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordinary_member_directory_does_not_trigger_volume_restoration() {
        let temp = tempfile::tempdir().unwrap();
        let member = temp.path().join(".usbpool");
        fs::create_dir(&member).unwrap();
        assert!(removed_member_volume(&MemberTarget::Path(member), &[]).is_none());
    }
}
