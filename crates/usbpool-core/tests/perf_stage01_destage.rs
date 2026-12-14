//! PLAN-performance.md 0·1단계의 배치 및 저장 보장을 임시 디렉터리에서 검증한다.
//! 전송 중 덮어쓰기는 pool.rs의 overwrite_during_destage_keeps_the_new_generation_dirty에서 검증한다.

use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tempfile::TempDir;
use usbpool_core::io::shard_path;
use usbpool_core::{
    CacheMode, CompressionCodec, PoolEngine, PoolInitOptions, PoolOpenOptions, PoolStatsSnapshot,
    RaidMode,
};

const STRIPE: usize = 4096;
const MIB: usize = 1024 * 1024;
const ENV_KEY: &str = "WINUSBPOOL_DESTAGE_BATCH_MIB";
static ENV_LOCK: Mutex<()> = Mutex::new(());

// 모든 테스트가 풀을 닫을 때까지 잠금을 보유한다. 실패로 unwind해도 이전 값을 복원한다.
struct BatchEnv {
    _lock: MutexGuard<'static, ()>,
    previous: Option<OsString>,
}

impl BatchEnv {
    fn lock() -> Self {
        Self {
            _lock: ENV_LOCK.lock().unwrap_or_else(|poison| poison.into_inner()),
            previous: std::env::var_os(ENV_KEY),
        }
    }

    fn set(&self, value: Option<&str>) {
        match value {
            Some(value) => std::env::set_var(ENV_KEY, value),
            None => std::env::remove_var(ENV_KEY),
        }
    }
}

impl Drop for BatchEnv {
    fn drop(&mut self) {
        match &self.previous {
            Some(value) => std::env::set_var(ENV_KEY, value),
            None => std::env::remove_var(ENV_KEY),
        }
    }
}

struct Fixture {
    _dir: TempDir,
    roots: Vec<PathBuf>,
}

impl Fixture {
    fn new(raid_mode: RaidMode, stripe_size: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let members = if raid_mode == RaidMode::Raid5 { 3 } else { 1 };
        let roots: Vec<_> = (0..members)
            .map(|i| dir.path().join(format!("member{i}")))
            .collect();
        PoolEngine::init(
            &roots,
            PoolInitOptions {
                raid_mode,
                stripe_size,
                compression: CompressionCodec::None,
                reserve_percent: 0,
                max_cache_bytes: 0,
                ram_cache_bytes: 64 * MIB as u64,
                meta_dir: Some(dir.path().join("ssd")),
                allow_shared_device_for_test: true,
                ..Default::default()
            },
        )
        .unwrap();
        Self { _dir: dir, roots }
    }

    fn open(&self, mode: CacheMode) -> PoolEngine {
        PoolEngine::open_with_options(
            &self.roots,
            PoolOpenOptions {
                cache_mode_override: Some(mode),
                // RAM 사용량도 배출 압력 기준 미만이다. 정상 배치를 유예해 명시적
                // drain/flush 또는 재개 시 SSD 복구 데이터만 선택되게 한다.
                destage_grace_ms: Some(u64::MAX),
                ..Default::default()
            },
        )
        .unwrap()
    }
}

fn payload(len: usize) -> Vec<u8> {
    // 스트라이프마다 다른 내용으로 순서 오류를 잡고, Zero 코덱과 tail을 피한다.
    (0..len).map(|i| (i % 251 + 1) as u8).collect()
}

fn write(pool: &PoolEngine, name: &str, data: &[u8]) -> u64 {
    let id = pool.create_file(name, 0).unwrap().id;
    assert_eq!(pool.write_at(id, 0, data).unwrap(), data.len());
    id
}

fn assert_read(pool: &PoolEngine, id: u64, expected: &[u8]) {
    let mut actual = vec![0; expected.len()];
    assert_eq!(pool.read_at(id, 0, &mut actual).unwrap(), expected.len());
    assert!(actual == expected, "file {id} contents differ");
}

#[track_caller]
fn assert_destage(stats: &PoolStatsSnapshot, batches: u64, drain_batches: u64, bytes: usize) {
    assert_eq!(stats.destage_batches, batches);
    assert_eq!(stats.destage_drain_batches, drain_batches);
    assert_eq!(stats.destaged_bytes, bytes as u64);
    assert_eq!(stats.destage_committed_bytes, stats.destaged_bytes);
    assert_eq!(stats.destage_superseded_bytes, 0);
    assert_eq!(stats.pending_dirty_stripes, 0);
}

/// 계약: drain은 4/8/16 MiB를 지원하고 미설정·무효 값은 4 MiB를 쓴다.
/// 배치 선택기는 바이트와 스트라이프 수를 함께 제한하므로 작은 스트라이프
/// 40개와 큰 스트라이프 9개로 두 제한을 각각 배치 수에서 확인한다.
#[test]
fn drain_enforces_stripe_and_byte_limits() {
    let env = BatchEnv::lock();
    for (stripe_size, stripes, cases) in [
        (
            STRIPE,
            40,
            &[
                (None, 3),
                (Some("4"), 3),
                (Some("8"), 2),
                (Some("16"), 1),
                (Some("32"), 3),
                (Some("garbage"), 3),
                (Some(""), 3),
            ][..],
        ),
        (MIB, 9, &[(Some("4"), 3), (Some("8"), 2), (Some("16"), 1)]),
    ] {
        let fixture = Fixture::new(RaidMode::Raid0, stripe_size);
        let data = payload(stripes * stripe_size);
        for (i, &(value, batches)) in cases.iter().enumerate() {
            env.set(value);
            let pool = fixture.open(CacheMode::WriteBack);
            let id = write(&pool, &format!("case-{i}.bin"), &data);
            assert_eq!(pool.stats().destage_batches, 0);
            pool.drain_cache().unwrap();
            let stats = pool.stats();
            assert_eq!(
                stats.destage_batches, batches,
                "stripe={stripe_size}, env={value:?}"
            );
            assert_destage(&stats, batches, batches, data.len());
            let [disk] = stats.disks.as_slice() else {
                panic!("expected one RAID0 member")
            };
            assert_eq!(disk.parity_sync_count, 0);
            assert_eq!(disk.parity_write_us, 0);
            assert_read(&pool, id, &data);
            pool.shutdown().unwrap();
        }
    }
}

/// 계약: 배치 한도는 open에서 저장된다. 열린 풀과 같은 풀을 다시 연 결과를
/// 비교해 drain이 환경변수를 다시 해석하면 잡아낼 수 있다.
#[test]
fn batch_limit_is_frozen_at_open() {
    let env = BatchEnv::lock();
    env.set(None);
    let fixture = Fixture::new(RaidMode::Raid0, STRIPE);
    let data = payload(40 * STRIPE);
    let pool = fixture.open(CacheMode::WriteBack);
    let first = write(&pool, "first.bin", &data);
    env.set(Some("16"));
    pool.drain_cache().unwrap();
    assert_destage(&pool.stats(), 3, 3, data.len());
    assert_read(&pool, first, &data);
    pool.shutdown().unwrap();

    let reopened = fixture.open(CacheMode::WriteBack);
    let second = write(&reopened, "second.bin", &data);
    reopened.drain_cache().unwrap();
    assert_destage(&reopened.stats(), 1, 1, data.len());
    assert_read(&reopened, second, &data);
    reopened.shutdown().unwrap();
}

/// 계약: 백그라운드 배치도 8 MiB/32 스트라이프를 적용하며 drain에는 집계되지 않는다.
/// 빠른 종료로 보존된 SSD 스트라이프는 stage를 끈 재개 시 한꺼번에 배출 후보가
/// 된다. 따라서 최초 배치 전에 쓰기가 끝나는 시간에 따라 배치 수가 달라지지 않는다.
#[test]
fn background_destage_uses_env_limit_without_drain_counter() {
    let env = BatchEnv::lock();
    env.set(Some("8"));
    let fixture = Fixture::new(RaidMode::Raid0, STRIPE);
    let data = payload(40 * STRIPE);
    let pool = fixture.open(CacheMode::WriteBack);
    let id = write(&pool, "data.bin", &data);
    pool.shutdown_with_mode(false).unwrap();

    let reopened = fixture.open(CacheMode::WriteBack);
    // 제한 시간은 진행이 멈출 때만 사용한다. 배치 경계는 SSD 복구 경로가 정한다.
    let deadline = Instant::now() + Duration::from_secs(30);
    let stats = loop {
        let stats = reopened.stats_snapshot(Duration::from_secs(3600));
        if stats.pending_dirty_stripes == 0 && stats.destage_committed_bytes >= data.len() as u64 {
            break stats;
        }
        assert!(!reopened.is_faulted(), "{:?}", reopened.last_fault());
        assert!(
            Instant::now() < deadline,
            "background destage did not commit: {stats:?}"
        );
        std::thread::sleep(Duration::from_millis(10));
    };
    assert_destage(&stats, 2, 0, data.len());
    assert_read(&reopened, id, &data);
    reopened.shutdown().unwrap();
}

/// 계약: stage를 끈 파일별 flush는 기존 4 MiB/16 스트라이프 한도를 유지한다.
/// 명시적으로 파일을 선택하는 경로에 확장된 drain 한도가 새지 않는지 확인한다.
#[test]
fn per_file_flush_keeps_fixed_batch_limit() {
    let env = BatchEnv::lock();
    env.set(Some("16"));
    let fixture = Fixture::new(RaidMode::Raid0, STRIPE);
    let pool = fixture.open(CacheMode::WriteBack);
    let data = payload(40 * STRIPE);
    let id = write(&pool, "data.bin", &data);
    pool.flush_file(id).unwrap();
    assert_destage(&pool.stats(), 3, 0, data.len());
    assert_read(&pool, id, &data);
    pool.shutdown().unwrap();
}

fn assert_member_syncs(fixture: &Fixture, id: u64, stats: &PoolStatsSnapshot) {
    assert_eq!(stats.disks.len(), fixture.roots.len());
    for (root, disk) in fixture.roots.iter().zip(&stats.disks) {
        let has_shard = shard_path(root, id).is_file();
        let has_parity = root.join("data/parity.par").is_file();
        assert_eq!(disk.bytes_written > 0, has_shard, "{root:?} shard write");
        assert_eq!(disk.shard_sync_count > 0, has_shard, "{root:?} shard sync");
        assert_eq!(
            disk.parity_sync_count > 0,
            has_parity,
            "{root:?} parity sync"
        );
    }
}

fn assert_raid5_integrity(pool: &PoolEngine, stripes: u64) {
    let report = pool.scrub_with_repair(false).unwrap();
    assert_eq!(report.stripes_checked, stripes);
    assert_eq!(report.parity_checked, stripes / 2);
    assert_eq!(
        report.stripes_corrupt + report.parity_corrupt,
        0,
        "{report:?}"
    );
    assert_eq!(report.parity_degraded, 0, "{report:?}");
    assert!(report.errors.is_empty(), "{report:?}");
}

/// 계약: WriteThrough는 확대 설정에서도 호출이 반환되기 전에 데이터와
/// 패리티를 동기화한다. RAID0 단일 멤버의 sync 수는 기존 배치 폭을,
/// RAID5의 멤버별 sync와 scrub은 별도 flush 없는 저장을 확인한다.
#[test]
fn write_through_ignores_env_and_is_synchronous() {
    let env = BatchEnv::lock();
    env.set(Some("16"));
    let data = payload(24 * STRIPE);
    for mode in [RaidMode::Raid0, RaidMode::Raid5] {
        let fixture = Fixture::new(mode, STRIPE);
        let pool = fixture.open(CacheMode::WriteThrough);
        let id = write(&pool, "data.bin", &data);
        let stats = pool.stats();
        assert_destage(&stats, 0, 0, 0);
        assert_member_syncs(&fixture, id, &stats);
        if mode == RaidMode::Raid0 {
            assert_eq!(stats.disks[0].shard_sync_count, 2, "16+8 stripe writes");
        } else {
            assert_raid5_integrity(&pool, 24);
        }
        assert_read(&pool, id, &data);
        pool.shutdown().unwrap();
    }
}

/// 계약: RAID5 WriteBack은 데이터·패리티 동기화 뒤 유효한 스트라이프만
/// 확정한다. 멤버별 완료 횟수, 두 통계 API의 카운터, scrub의 실제 멤버
/// 검증 결과로 중첩 쓰기의 저장 보장을 확인한다.
#[test]
fn raid5_destage_preserves_member_data_parity_and_accounting() {
    let env = BatchEnv::lock();
    env.set(None);
    let fixture = Fixture::new(RaidMode::Raid5, STRIPE);
    let pool = fixture.open(CacheMode::WriteBack);
    let data = payload(48 * STRIPE);
    let id = write(&pool, "data.bin", &data);

    pool.drain_cache().unwrap();
    let stats = pool.stats();
    assert_destage(&stats, 3, 3, data.len());
    assert_member_syncs(&fixture, id, &stats);
    assert_destage(
        &pool.stats_snapshot(Duration::from_secs(3600)),
        3,
        3,
        data.len(),
    );
    assert_read(&pool, id, &data);
    assert_raid5_integrity(&pool, 48);
    pool.shutdown().unwrap();
}
