#![cfg(windows)]

//! CLI surface of the v6.1 commercialization matrix. The v6.1 engine fixes
//! the codec at `none` and the stripe at 256 KiB, so the surviving axes are
//! RAID mode x cache mode x RAM-only (zero local spillover) x member quota.
//! Each cell must init through the `usbpool` binary and be reported back by
//! `info` with the same v6 lines; the core/package suites own data
//! round-trip coverage. Supersedes the previous v5 matrix per plan T4.2.

use std::fs;
use std::io::ErrorKind;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

struct TestDir(PathBuf);

impl TestDir {
    fn new(tag: &str) -> Self {
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);

        loop {
            let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir()
                .join(format!("usbpool-matrix-{tag}-{}-{id}", std::process::id()));
            match fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("could not create {}: {error}", path.display()),
            }
        }
    }

    fn member(&self, index: usize) -> PathBuf {
        self.0.join(format!("member{index}"))
    }

    fn meta(&self) -> PathBuf {
        self.0.join("meta")
    }

    fn run<I, S>(&self, args: I) -> Output
    where
        I: IntoIterator<Item = S>,
        S: AsRef<std::ffi::OsStr>,
    {
        Command::new(env!("CARGO_BIN_EXE_usbpool"))
            .current_dir(&self.0)
            .args(args)
            .output()
            .unwrap()
    }

    fn disks(&self, indexes: &[usize]) -> String {
        indexes
            .iter()
            .map(|index| self.member(*index).display().to_string())
            .collect::<Vec<_>>()
            .join(",")
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn combined(output: &Output) -> String {
    format!(
        "{}{}",
        stdout(output),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn human_mib(mb: u64) -> String {
    human_bytes(mb * 1024 * 1024)
}

fn human_bytes(bytes: u64) -> String {
    let mut size = bytes as f64;
    for unit in ["B", "KiB", "MiB", "GiB", "TiB", "PiB"] {
        if size < 1024.0 || unit == "PiB" {
            return format!("{size:.2} {unit}");
        }
        size /= 1024.0;
    }
    unreachable!()
}

/// Run one `init` + `info` cell and assert the persisted v6 lines.
/// Contract: `--format-version 6` and compression `none` are the only
/// accepted values, `--cache-mb 0` reports the RAM-only L2 line, and a
/// member quota is echoed per pool. v6.1 has no mask or auto-tier concept,
/// so no such lines may appear.
fn run_cell(fixture: &TestDir, raid: &str, cache_mode: &str, cache_mb: u64, quota_mb: Option<u64>) {
    let members: &[usize] = if raid == "raid5" { &[0, 1, 2] } else { &[0, 1] };
    let disks = fixture.disks(members);
    let mut args: Vec<String> = vec![
        "init".into(),
        "--format-version".into(),
        "6".into(),
        "--mode".into(),
        raid.into(),
        "--disks".into(),
        disks.clone(),
        "--meta".into(),
        fixture.meta().display().to_string(),
        "--stripe-kb".into(),
        "256".into(),
        "--compression".into(),
        "none".into(),
        "--cache-mode".into(),
        cache_mode.into(),
        "--ram-cache-mb".into(),
        "8".into(),
        "--cache-mb".into(),
        cache_mb.to_string(),
        "--reserve-pct".into(),
        "0".into(),
        "--allow-shared-device-for-test".into(),
    ];
    if let Some(quota) = quota_mb {
        args.extend(["--member-quota-mb".into(), quota.to_string()]);
    }
    let init = fixture.run(args);
    assert!(init.status.success(), "init failed: {:?}", init);
    let init_stdout = stdout(&init);

    // v6.1 on-disk markers: superblock.bin per member, meta_core.db locally.
    for index in members {
        assert!(
            fixture.member(*index).join("superblock.bin").is_file(),
            "member {index} must carry a v6 superblock: {init_stdout}"
        );
    }
    assert!(
        fixture.meta().join("meta_core.db").is_file(),
        "local metadata must be the v6 meta_core.db: {init_stdout}"
    );

    let ram_line = "RAM L1 cache limit: 8.00 MiB".to_string();
    let l2_line = if cache_mb == 0 {
        "Local disk L2 cache limit: 0.00 B".to_string()
    } else {
        format!("Local disk L2 cache limit: {}", human_mib(cache_mb))
    };
    let quota_line = quota_mb.map(|mb| format!("Member quota: {}", human_bytes(mb * 1024 * 1024)));

    for expected in [
        "Format version: 6",
        "Compression: none",
        "Cluster size: 16 KiB",
        "Stripe size: 256 KiB",
    ] {
        assert!(
            init_stdout.contains(expected),
            "init missing {expected}: {init_stdout}"
        );
    }
    assert!(
        init_stdout.contains(&format!("Cache mode: {cache_mode}")),
        "init missing cache mode {cache_mode}: {init_stdout}"
    );
    assert!(
        init_stdout.contains(&ram_line),
        "init missing RAM line: {init_stdout}"
    );
    assert!(
        init_stdout.contains(&l2_line),
        "init missing L2 line {l2_line}: {init_stdout}"
    );
    if let Some(line) = &quota_line {
        assert!(
            init_stdout.contains(line),
            "init missing quota line {line}: {init_stdout}"
        );
    }

    let info = fixture.run([
        "info",
        "--disks",
        disks.as_str(),
        "--meta",
        fixture.meta().display().to_string().as_str(),
    ]);
    assert!(info.status.success(), "info failed: {:?}", info);
    let info_stdout = stdout(&info);
    for expected in [
        "Format version: 6".to_string(),
        "Compression: none".to_string(),
        format!("Mode: {raid}"),
        format!("Cache mode: {cache_mode}"),
        ram_line.clone(),
        l2_line.clone(),
    ] {
        assert!(
            info_stdout.contains(&expected),
            "info missing {expected}: {info_stdout}"
        );
    }
    let info = usbpool_core::PoolEngine::inspect_with_meta(
        &members
            .iter()
            .map(|&index| fixture.member(index))
            .collect::<Vec<_>>(),
        Some(&fixture.meta()),
    )
    .unwrap();
    let effective = format!(
        "Effective usable capacity: {} total, {} free",
        human_bytes(info.effective_total_bytes),
        human_bytes(info.effective_free_bytes),
    );
    let writable = format!(
        "Estimated writable capacity (shared space): {} small files / {} large sequential files",
        human_bytes(info.small_writable_bytes),
        human_bytes(info.large_writable_bytes),
    );
    assert!(
        info_stdout.lines().any(|line| line == effective),
        "{info_stdout}"
    );
    assert!(
        info_stdout.lines().any(|line| line == writable),
        "{info_stdout}"
    );
    if (info.effective_total_bytes, info.effective_free_bytes)
        != (
            info.physical_usable_total_bytes,
            info.physical_usable_free_bytes,
        )
    {
        let physical = format!(
            "Physical usable capacity: {} total, {} free",
            human_bytes(info.physical_usable_total_bytes),
            human_bytes(info.physical_usable_free_bytes),
        );
        assert!(
            info_stdout.lines().any(|line| line == physical),
            "{info_stdout}"
        );
    } else {
        assert!(
            !info_stdout.contains("Physical usable capacity:"),
            "{info_stdout}"
        );
    }
    if let Some(quota) = quota_mb {
        assert_eq!(
            info.physical_usable_total_bytes,
            quota * members.len() as u64 * 1024 * 1024
        );
    }
    if let Some(line) = &quota_line {
        assert!(
            info_stdout.contains(line),
            "info missing quota line {line}: {info_stdout}"
        );
    }
}

#[test]
fn cli_raid_cache_matrix_persists_and_reports_v6() {
    // Contract: raid0/raid5 x write-back/write-through must all init as
    // format 6 with compression none and be reported back by `info`.
    for raid in ["raid0", "raid5"] {
        for cache_mode in ["write-back", "write-through"] {
            let fixture = TestDir::new(&format!("{raid}-{cache_mode}"));
            run_cell(&fixture, raid, cache_mode, 512, None);
        }
    }
}

#[test]
fn cli_ram_only_and_member_quota_cells_persist() {
    // Contract: `--cache-mb 0` persists RAM-only (0.00 B L2 line) for both
    // RAID modes, and `--member-quota-mb` is echoed by init and info.
    for raid in ["raid0", "raid5"] {
        let fixture = TestDir::new(&format!("ramonly-{raid}"));
        run_cell(&fixture, raid, "write-back", 0, None);
    }
    let fixture = TestDir::new("quota-raid5");
    run_cell(&fixture, "raid5", "write-through", 512, Some(64));
}

#[test]
fn cli_two_missing_raid5_members_report_both_ids() {
    // Contract: `rebuild` against an empty RAID5 pool with two members
    // omitted succeeds as a metadata rebuild (no files were ever written, so
    // nothing is lost) and names *both* missing members with 1-based human
    // labels, not stop at the first — this is the CLI half of the
    // two-members-down policy (the exit-1 path is partial/lost data, covered
    // by rebuild_exit_codes).
    let fixture = TestDir::new("two-missing");
    let disks = fixture.disks(&[0, 1, 2, 3]);
    let init = fixture.run([
        "init",
        "--format-version",
        "6",
        "--mode",
        "raid5",
        "--disks",
        disks.as_str(),
        "--meta",
        fixture.meta().display().to_string().as_str(),
        "--stripe-kb",
        "256",
        "--compression",
        "none",
        "--cache-mode",
        "write-through",
        "--reserve-pct",
        "0",
        "--allow-shared-device-for-test",
    ]);
    assert!(init.status.success(), "init failed: {:?}", init);

    // Present only members 0 and 2; members 1 and 3 are "disconnected".
    let present = fixture.disks(&[0, 2]);
    let rebuilt = fixture.0.join("rebuilt-two-missing");
    let output = fixture.run([
        "rebuild",
        "--disks",
        present.as_str(),
        "--meta",
        rebuilt.display().to_string().as_str(),
    ]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "empty-pool rebuild must succeed: {output:?}"
    );
    let text = combined(&output);
    // Actual report contract: each missing member is printed with its
    // 1-based human label and 0-based ID (`Member 2 (ID 1, ...): missing`,
    // `Member 4 (ID 3, ...): missing`), and both must appear.
    assert!(
        text.contains("Member 2 (ID 1") && text.contains("Member 4 (ID 3"),
        "rebuild must name both missing members [1, 3] with 1-based labels: {text}"
    );
    assert!(
        text.contains("Lost bytes: 0") && text.contains("Partial files: 0"),
        "an empty pool loses nothing: {text}"
    );
}
