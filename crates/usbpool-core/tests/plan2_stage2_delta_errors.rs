use std::fs;
use std::path::{Path, PathBuf};

use usbpool_core::{
    rebuild_meta_from_members, CacheMode, PoolEngine, PoolInitOptions, PoolOpenOptions,
};

const CONTENT: &[u8] = b"content from the base snapshot";

struct Fixture {
    dir: tempfile::TempDir,
    roots: [PathBuf; 2],
    journal: String,
    file_id: u64,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let roots = [dir.path().join("member0"), dir.path().join("member1")];
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(dir.path().join("source")),
                payload_mask: false,
                cache_mode: CacheMode::WriteThrough,
                ..Default::default()
            },
        )
        .unwrap();
        let pool = PoolEngine::open(&roots).unwrap();
        let file_id = pool.create_file("old.bin", 0).unwrap().id;
        assert_eq!(pool.write_at(file_id, 0, CONTENT).unwrap(), CONTENT.len());
        pool.shutdown().unwrap();
        let pool = PoolEngine::open(&roots).unwrap();
        pool.rename("old.bin", "new.bin", false).unwrap();
        pool.shutdown_with_mode(false).unwrap();

        // Leave the member snapshots and journals as the only metadata evidence.
        for root in &roots {
            let log = root.join("data/file_meta.log");
            if log.exists() {
                fs::remove_file(log).unwrap();
            }
        }
        let journal = fs::read_dir(roots[1].join("meta_backups"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| name.starts_with("delta_"))
            .max()
            .expect("fast shutdown must publish a delta journal");
        let fixture = Self {
            dir,
            roots,
            journal,
            file_id,
        };
        assert_eq!(
            fs::read(fixture.journal_on(0)).unwrap(),
            fs::read(fixture.journal_on(1)).unwrap()
        );
        fixture
    }

    fn journal_on(&self, member: usize) -> PathBuf {
        self.roots[member].join("meta_backups").join(&self.journal)
    }

    fn corrupt_preferred_checksum(&self) {
        let path = self.journal_on(1);
        let mut bytes = fs::read(&path).unwrap();
        // The final four bytes are the checksum produced by the zstd writer.
        *bytes.last_mut().unwrap() ^= 1;
        fs::write(path, bytes).unwrap();
    }

    fn verify_latest_file(&self, target: &Path) {
        let pool = PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                meta_dir_override: Some(target.to_path_buf()),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(pool.stat_path("old.bin").is_err());
        assert_eq!(pool.stat_path("new.bin").unwrap().id, self.file_id);
        let mut contents = vec![0; CONTENT.len()];
        assert_eq!(
            pool.read_at(self.file_id, 0, &mut contents).unwrap(),
            CONTENT.len()
        );
        assert_eq!(contents, CONTENT);
        pool.shutdown_with_mode(false).unwrap();
    }
}

#[test]
fn checksum_damage_falls_back_to_the_other_members_replica() {
    let fixture = Fixture::new();
    fixture.corrupt_preferred_checksum();
    let target = fixture.dir.path().join("rebuilt");
    let report = rebuild_meta_from_members(&fixture.roots, &target, false).unwrap();
    assert_eq!(report.skipped_corrupt, 1);
    assert_eq!(report.unreadable_member_files, 0);
    assert!(report.unreadable_members.is_empty());
    fixture.verify_latest_file(&target);
}

#[test]
fn unreadable_backup_and_delta_are_counted_separately_from_a_bad_checksum() {
    let fixture = Fixture::new();
    fixture.corrupt_preferred_checksum();
    let base = &fixture.journal["delta_".len()..("delta_".len() + 16)];
    let higher = i64::MAX as u64 - 1;
    let backups = fixture.roots[1].join("meta_backups");
    fs::create_dir(backups.join(format!("meta_{higher:016x}.db.zst"))).unwrap();
    fs::create_dir(backups.join(format!("delta_{base}_{higher:016x}.jsonl.zst"))).unwrap();

    let target = fixture.dir.path().join("rebuilt");
    let report = rebuild_meta_from_members(&fixture.roots, &target, false).unwrap();
    assert_eq!(report.skipped_corrupt, 1);
    assert_eq!(report.unreadable_member_files, 2);
    assert_eq!(report.unreadable_members, vec![1]);
    fixture.verify_latest_file(&target);
}

#[cfg(windows)]
#[test]
fn windows_sharing_violation_is_a_source_read_failure() {
    use std::os::windows::fs::OpenOptionsExt;

    let fixture = Fixture::new();
    let lock = fs::OpenOptions::new()
        .read(true)
        .share_mode(0)
        .open(fixture.journal_on(1))
        .unwrap();
    let target = fixture.dir.path().join("rebuilt");
    let report = rebuild_meta_from_members(&fixture.roots, &target, false).unwrap();
    drop(lock);
    assert_eq!(report.skipped_corrupt, 0);
    assert_eq!(report.unreadable_member_files, 1);
    assert_eq!(report.unreadable_members, vec![1]);
    fixture.verify_latest_file(&target);
}
