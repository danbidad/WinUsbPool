use std::fs;
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::Connection;
use usbpool_core::{
    CacheMode, CompressionCodec, PoolEngine, PoolError, PoolInitOptions, PoolOpenOptions, RaidMode,
};

const STRIPE: usize = 256 * 1024;
const STRIPES: usize = 16;
const FRAME: usize = STRIPE + 32;

struct Fixture {
    roots: Vec<PathBuf>,
    metadata: PathBuf,
    _dir: tempfile::TempDir,
}

impl Fixture {
    fn new(members: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let roots: Vec<_> = (0..members)
            .map(|member| dir.path().join(format!("member{member}")))
            .collect();
        let metadata = dir.path().join("metadata");
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                meta_dir: Some(metadata.clone()),
                raid_mode: RaidMode::Raid5,
                allow_shared_device_for_test: true,
                cache_mode: CacheMode::WriteBack,
                stripe_size: STRIPE,
                reserve_percent: 0,
                compression: CompressionCodec::None,
                ..Default::default()
            },
        )
        .unwrap();
        Self {
            roots,
            metadata,
            _dir: dir,
        }
    }

    fn open(&self, slow_member: Option<usize>) -> PoolEngine {
        let mut options = PoolOpenOptions {
            destage_grace_ms: Some(60_000),
            auto_tier_enabled_override: Some(false),
            ..Default::default()
        };
        if let Some(member) = slow_member {
            options.usb3_member_roots.insert(self.roots[member].clone());
            options.usb_speed_limit_percent_override = Some(1);
            options.usb_speed_full_grace_ms_override = Some(0);
            options.usb_speed_ramp_ms_override = Some(0);
        }
        PoolEngine::open_with_retry_delays(&self.roots, options, vec![]).unwrap()
    }

    fn parity_path(&self, disk: usize) -> PathBuf {
        self.roots[disk].join("data").join("parity.par")
    }

    fn parity_lengths(&self) -> Vec<u64> {
        (0..self.roots.len())
            .map(|disk| match fs::metadata(self.parity_path(disk)) {
                Ok(meta) => meta.len(),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => 0,
                Err(err) => panic!("could not check member {disk} parity: {err}"),
            })
            .collect()
    }

    fn stage(&self, pool: &PoolEngine) -> (u64, Vec<u8>) {
        let id = pool.create_file("striped.bin", 0).unwrap().id;
        let data: Vec<_> = (0..STRIPES * STRIPE)
            .map(|offset| (offset.wrapping_mul(17) ^ (offset / 671) ^ (offset / STRIPE)) as u8)
            .collect();
        assert_eq!(pool.write_at(id, 0, &data).unwrap(), data.len());
        pool.flush_file(id).unwrap();
        assert_eq!(pool.stats().pending_stage_bytes, data.len() as u64);
        assert!(self.parity_lengths().iter().all(|&length| length == 0));
        (id, data)
    }
}

fn assert_read(pool: &PoolEngine, id: u64, expected: &[u8]) {
    let mut data = vec![0; expected.len()];
    assert_eq!(pool.read_at(id, 0, &mut data).unwrap(), expected.len());
    assert!(data == expected, "file bytes changed");
}

fn assert_clean(pool: &PoolEngine, groups: u64) {
    let report = pool.scrub_with_repair(false).unwrap();
    assert_eq!(report.parity_checked, groups);
    assert_eq!(report.stripes_corrupt, 0);
    assert_eq!(report.parity_corrupt, 0);
    assert!(report.errors.is_empty(), "{:?}", report.errors);
}

#[test]
fn other_members_write_parity_and_placement_remains_available_during_slow_io() {
    let fixture = Fixture::new(3);
    let slow = 0;
    let pool = fixture.open(Some(slow));
    let (_id, data) = fixture.stage(&pool);
    let started = Instant::now();
    let (overlap_at, placement_time, total, lengths) = thread::scope(|scope| {
        let drain = scope.spawn(|| pool.drain_cache());
        let deadline = started + Duration::from_secs(10);
        let (overlap_at, lengths) = loop {
            let lengths = fixture.parity_lengths();
            if lengths[slow] > 0
                && lengths[1..].iter().any(|&length| length > 0)
                && lengths.iter().sum::<u64>() == (8 * FRAME) as u64
                && pool.stats().disks[slow].pending_ops > 0
            {
                break (started.elapsed(), lengths);
            }
            assert!(
                Instant::now() < deadline && !drain.is_finished(),
                "healthy parity writes did not overlap the slowed member: {lengths:?}"
            );
            thread::sleep(Duration::from_millis(1));
        };

        let placement_started = Instant::now();
        // volume_space measures physical space directly. Updating the hub map
        // also acquires placement itself and probes the actual lock boundary.
        pool.set_member_hub_groups(Default::default());
        assert_eq!(pool.volume_space().unwrap().members.len(), 3);
        let placement_time = placement_started.elapsed();
        let during_io = pool.stats();
        assert!(during_io.disks[slow].pending_ops > 0);
        assert_eq!(during_io.pending_stage_bytes, data.len() as u64);
        drain.join().unwrap().unwrap();
        (overlap_at, placement_time, started.elapsed(), lengths)
    });
    assert_eq!(&lengths[1..], &fixture.parity_lengths()[1..]);
    assert_clean(&pool, 8);
    pool.shutdown().unwrap();
    eprintln!(
        "8 parity groups, 3 members, member 0 at 1%: healthy parity at {:?}, placement and volume queries {:?}, full drain {:?}",
        overlap_at, placement_time, total
    );
}

#[test]
fn offsets_follow_group_order_on_each_member_and_survive_reopen() {
    let fixture = Fixture::new(4);
    let pool = fixture.open(None);
    let (id, data) = fixture.stage(&pool);
    pool.drain_cache().unwrap();
    pool.shutdown().unwrap();

    let db = Connection::open(fixture.metadata.join("meta.db")).unwrap();
    let mut counts = [0; 4];
    let mut query = db
        .prepare("SELECT group_id, parity_disk, parity_offset FROM parity_groups ORDER BY group_id")
        .unwrap();
    let mut rows = query.query([]).unwrap();
    while let Some(row) = rows.next().unwrap() {
        let group: u64 = row.get(0).unwrap();
        let disk: usize = row.get(1).unwrap();
        let offset: usize = row.get(2).unwrap();
        assert_eq!(offset, counts[disk] * FRAME);
        let bytes = fs::read(fixture.parity_path(disk)).unwrap();
        assert_eq!(&bytes[offset..offset + 8], b"USBPAR1\0");
        assert_eq!(&bytes[offset + 8..offset + 16], &group.to_le_bytes());
        counts[disk] += 1;
    }
    assert_eq!(counts.iter().sum::<usize>(), 6);
    assert!(counts.iter().any(|&count| count > 1));

    let reopened = fixture.open(None);
    assert_read(&reopened, id, &data);
    assert_clean(&reopened, 6);
    reopened.shutdown().unwrap();
}

#[test]
fn partially_failed_parity_batch_keeps_staged_data_until_recovery() {
    let fixture = Fixture::new(3);
    let pool = fixture.open(None);
    let (id, data) = fixture.stage(&pool);
    let stage_path = fixture
        .metadata
        .join("stage")
        .join(format!("{:02x}", id & 0xff))
        .join(format!("{id:016x}.stg"));
    let staged = fs::read(&stage_path).unwrap();
    let blocked_parity = fixture.parity_path(0);
    fs::create_dir(&blocked_parity).unwrap();

    let error = pool.drain_cache().unwrap_err();
    assert!(
        matches!(error, PoolError::Io(_) | PoolError::OutOfSpace(_)),
        "{error}"
    );
    assert!(fixture.parity_lengths()[1..]
        .iter()
        .any(|&length| length > 0));
    assert_eq!(pool.stats().pending_stage_bytes, data.len() as u64);
    assert!(fs::read(&stage_path).unwrap() == staged);
    pool.shutdown_with_mode(false).unwrap();
    let published: u64 = Connection::open(fixture.metadata.join("meta.db"))
        .unwrap()
        .query_row("SELECT COUNT(*) FROM parity_groups", [], |row| row.get(0))
        .unwrap();
    assert_eq!(published, 0);
    fs::remove_dir(&blocked_parity).unwrap();

    let reopened = fixture.open(None);
    assert_eq!(reopened.stats().pending_stage_bytes, data.len() as u64);
    assert_read(&reopened, id, &data);
    reopened.drain_cache().unwrap();
    assert_eq!(reopened.stats().pending_stage_bytes, 0);
    assert_eq!(
        fixture.parity_lengths().iter().sum::<u64>(),
        (8 * FRAME) as u64
    );
    assert_clean(&reopened, 8);
    reopened.shutdown().unwrap();

    let on_members = fixture.open(None);
    assert_read(&on_members, id, &data);
    assert_clean(&on_members, 8);
    on_members.shutdown().unwrap();
}
