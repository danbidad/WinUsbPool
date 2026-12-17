#![cfg(windows)]

use std::ffi::OsStr;
use std::fs;
use std::io::ErrorKind;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);

        loop {
            let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir()
                .join(format!("usbpool-ram-cache-cli-{}-{id}", std::process::id()));
            match fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("could not create {}: {error}", path.display()),
            }
        }
    }

    fn member(&self) -> PathBuf {
        self.0.join("member")
    }

    fn meta(&self) -> PathBuf {
        self.0.join("meta")
    }

    fn run<I, S>(&self, args: I) -> Output
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        Command::new(env!("CARGO_BIN_EXE_usbpool"))
            .current_dir(&self.0)
            .args(args)
            .output()
            .unwrap()
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn init_args(fixture: &TestDir) -> Vec<String> {
    vec![
        "init".into(),
        "--format-version".into(),
        "4".into(),
        "--disks".into(),
        fixture.member().display().to_string(),
        "--meta".into(),
        fixture.meta().display().to_string(),
        "--no-mask".into(),
    ]
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

#[test]
fn init_defaults_to_512_mib_ram_l1_and_info_reports_both_cache_tiers() {
    // The CLI's omitted RAM setting must persist the 512 MiB contract, and info must expose both configured tiers.
    let fixture = TestDir::new();
    let init = fixture.run(init_args(&fixture));
    assert!(init.status.success(), "{init:?}");
    let init_stdout = stdout(&init);
    assert!(
        init_stdout.contains("RAM L1 cache limit: 512.00 MiB"),
        "{init_stdout}"
    );
    assert!(
        init_stdout.contains("Local disk L2 cache limit: 4.00 GiB"),
        "{init_stdout}"
    );

    let info = fixture.run([
        "info",
        "--disks",
        fixture.member().to_str().unwrap(),
        "--meta",
        fixture.meta().to_str().unwrap(),
    ]);
    assert!(info.status.success(), "{info:?}");
    let info_stdout = stdout(&info);
    assert!(
        info_stdout.contains("RAM L1 cache limit: 512.00 MiB"),
        "{info_stdout}"
    );
    assert!(
        info_stdout.contains("Local disk L2 cache limit: 4.00 GiB"),
        "{info_stdout}"
    );
}

#[test]
fn zero_local_cache_is_ram_only_and_auto_tiering_is_disabled() {
    // A zero L2 setting is supported for RAM-only pools and disables automatic tiering in the saved manifest.
    let fixture = TestDir::new();
    let mut args = init_args(&fixture);
    args.extend([
        "--ram-cache-mb".into(),
        "8".into(),
        "--cache-mb".into(),
        "0".into(),
    ]);
    let init = fixture.run(args);
    assert!(init.status.success(), "{init:?}");
    let init_stdout = stdout(&init);
    assert!(
        init_stdout.contains("RAM L1 cache limit: 8.00 MiB"),
        "{init_stdout}"
    );
    assert!(
        init_stdout.contains("Local disk L2 cache limit: 0 MiB (RAM-only)"),
        "{init_stdout}"
    );
    assert!(
        init_stdout.contains("Auto tiering: disabled"),
        "{init_stdout}"
    );

    let info = fixture.run([
        "info",
        "--disks",
        fixture.member().to_str().unwrap(),
        "--meta",
        fixture.meta().to_str().unwrap(),
    ]);
    assert!(info.status.success(), "{info:?}");
    let info_stdout = stdout(&info);
    assert!(
        info_stdout.contains("Local disk L2 cache limit: 0 MiB (RAM-only)"),
        "{info_stdout}"
    );
    assert!(
        info_stdout.contains("Auto tiering: disabled"),
        "{info_stdout}"
    );
}

#[test]
fn zero_ram_cache_is_rejected_while_mount_and_bench_expose_ram_option() {
    // RAM capacity must stay positive; the same RAM L1 option must remain discoverable on mount and bench.
    let fixture = TestDir::new();
    let mut args = init_args(&fixture);
    args.extend(["--ram-cache-mb".into(), "0".into()]);
    let init = fixture.run(args);
    assert!(
        !init.status.success(),
        "zero RAM cache unexpectedly succeeded"
    );
    assert!(
        String::from_utf8_lossy(&init.stderr).contains("invalid size in MiB"),
        "{init:?}"
    );

    for command in ["mount", "bench"] {
        let help = fixture.run([command, "--help"]);
        assert!(help.status.success(), "{help:?}");
        assert!(
            stdout(&help).contains("--ram-cache-mb"),
            "{command} help did not expose RAM L1 option: {}",
            stdout(&help)
        );
    }

    // A nonexistent temporary member makes mount stop before attaching any drive; reaching the open error proves both sizes parsed.
    let mount = fixture.run([
        "mount",
        "--disks",
        fixture.member().to_str().unwrap(),
        "--drive",
        "Z:",
        "--ram-cache-mb",
        "1",
        "--cache-mb",
        "0",
    ]);
    assert!(
        !mount.status.success(),
        "a missing member should prevent mounting"
    );
    assert!(
        !String::from_utf8_lossy(&mount.stderr).contains("invalid size in MiB"),
        "mount rejected valid RAM or zero L2 sizes before opening the missing member: {mount:?}"
    );
}

#[test]
fn benchmark_reports_ram_only_tier_capacity_from_cli_options() {
    // The pool benchmark exercises RAM-only initialization and reports the active L1 and disabled L2 capacities.
    let fixture = TestDir::new();
    fs::create_dir(fixture.member()).unwrap();
    fs::create_dir(fixture.meta()).unwrap();
    let output = fixture.run([
        "bench",
        "--disks",
        fixture.member().to_str().unwrap(),
        "--meta",
        fixture.meta().to_str().unwrap(),
        "--size-mb",
        "1",
        "--stripe-kb",
        "4",
        "--block-kb",
        "64",
        "--ram-cache-mb",
        "8",
        "--cache-mb",
        "0",
        "--compression",
        "none",
    ]);
    assert!(output.status.success(), "{output:?}");
    let output = stdout(&output);
    assert!(output.contains("RAM L1 cache: 8.00 MiB limit"), "{output}");
    assert!(
        output.contains("Local disk L2 cache: disabled (RAM-only)"),
        "{output}"
    );
    assert!(output.contains("Pending USB drain:"), "{output}");
}
