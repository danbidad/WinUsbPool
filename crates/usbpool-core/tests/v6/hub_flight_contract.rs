// 크로스-크레이트 회귀 계약 (plan-02 §2.1 A.2 / §2.2 / §4 T7): 공개 API만으로
// (1) io-flight 전 이벤트 hub_id 존재, (2) 허브 쿨다운의 정확한 매핑·30ms/100ms
// 분기·protection_enabled=false 롤백, (3) `recover_wb_intents` 후
// `last_fault == None` 및 flight 미동결, (4) 장애 풀 비블로킹 상세 조회와 빠른 종료를
// 검증한다. 단위 테스트가 이미 검증한 내부 불변식(쿨다운 분기·버스트 배치 등)은
// `slab_io.rs`의 기존 테스트가 담당하며, 여기서는 공개 스냅샷에 남는 증거만 본다.
use std::time::{Duration, Instant};

use usbpool_core::config::InitialHubTopology;
use usbpool_core::{CacheMode, PoolOpenOptions};

use super::support::{make, read, Fixture, ROW};

fn open_with_topology(fx: &Fixture, topology: InitialHubTopology) -> usbpool_core::PoolEngine {
    usbpool_core::PoolEngine::open_with_options(
        &fx.roots,
        PoolOpenOptions {
            cache_mode_override: Some(CacheMode::WriteThrough),
            device_identity_overrides: fx.identities.clone(),
            initial_hub_topology: Some(topology),
            ..Default::default()
        },
    )
    .unwrap()
}

fn topology(cooldown_ms: u64, protection_enabled: bool) -> InitialHubTopology {
    InitialHubTopology {
        member_hub_groups: [
            (0, "T7-HUB".to_string()),
            (1, "T7-HUB".to_string()),
            (2, "T7-HUB".to_string()),
        ]
        .into_iter()
        .collect(),
        hub_limits: [("T7-HUB".to_string(), 1usize)].into_iter().collect(),
        hub_switch_cooldown_ms: [("T7-HUB".to_string(), cooldown_ms)]
            .into_iter()
            .collect(),
        protection_enabled,
        flush_on_switch: false,
    }
}

/// (1) 계약: `open()` 구간 io-flight의 모든 이벤트가 hub_id를 가져야 한다
/// (plan-02 §2.1 A.4, T2a Done 기준 "open() 중 io-flight 전 이벤트 hub_id != None").
#[test]
fn open_traces_every_member_io_with_its_hub() {
    let fx = Fixture::new(3, 64 * 1024 * 1024);
    let pool = open_with_topology(&fx, topology(200, true));
    let expected = vec![0x5a_u8; 3 * ROW];
    let file = make(&pool, "hub-trace", &expected);
    assert_eq!(read(&pool, file), expected);

    let snapshot = pool.io_flight_snapshot();
    assert!(
        !snapshot.events.is_empty(),
        "open/write should have recorded member I/O"
    );
    for event in &snapshot.events {
        assert!(
            event.hub_id.is_some(),
            "event seq={} member={} op={} missing hub_id",
            event.seq,
            event.member_id,
            event.op
        );
    }
    pool.shutdown_with_mode(true).unwrap();
}

/// (2a) 계약: 테스트 픽스처의 전 멤버가 단일 허브에 속하므로, 멤버 전환 시
/// 설정 쿨다운(200ms)만큼 throttle이 기록되어야 한다 (plan-02 §2.1 A.2).
#[test]
fn same_hub_member_switch_records_the_configured_cooldown() {
    let fx = Fixture::new(3, 64 * 1024 * 1024);
    let pool = open_with_topology(&fx, topology(200, true));
    let data = vec![0x42_u8; ROW];
    let file = make(&pool, "cool", &data);
    pool.flush_all().unwrap();

    let snapshot = pool.io_flight_snapshot();
    let max_throttle = snapshot
        .events
        .iter()
        .map(|event| event.throttle_ms)
        .max()
        .unwrap_or(0);
    assert!(
        max_throttle >= 190,
        "member switch on one hub must wait the configured 200ms cooldown (recorded max throttle {max_throttle}ms)"
    );
    let _ = file;
    pool.shutdown_with_mode(true).unwrap();
}

/// (2b) 계약: 쿨다운 30ms가 실제로는 heavy(min(2×30, 200)=60ms)로 연장되는 것을
/// 고정한다 — 실제 구현(`slab_io.rs:503-510`)에는 최소값 하한이 없고
/// Delete/Create/100ms heavy 시 무조건 2배 연장된다(auto_recovered 문서의
/// "50ms 미만 연장 없음"은 구현과 다르므로 이 분기를 근거로 남긴다).
#[test]
fn small_cooldown_is_extended_by_heavy_io() {
    let fx = Fixture::new(3, 64 * 1024 * 1024);
    let pool = open_with_topology(&fx, topology(30, true));
    let data = vec![0x43_u8; ROW];
    let _ = make(&pool, "cool30", &data);
    pool.flush_all().unwrap();

    let snapshot = pool.io_flight_snapshot();
    let max_throttle = snapshot
        .events
        .iter()
        .map(|event| event.throttle_ms)
        .max()
        .unwrap_or(0);
    assert!(
        (50..=90).contains(&max_throttle),
        "30ms cooldown must be doubled by heavy I/O to ~60ms (recorded max throttle {max_throttle}ms)"
    );
    pool.shutdown_with_mode(true).unwrap();
}

/// (2c) 계약: 연속 heavy I/O가 100ms를 넘으면 쿨다운이 다음 전환에서 연장되어야 한다
/// (plan-02 §2.1 A.2의 적응형 연장: `eff = min(cooldown*2, 250ms)`).
#[test]
fn heavy_io_extends_the_next_switch_cooldown() {
    let fx = Fixture::new(3, 64 * 1024 * 1024);
    let pool = open_with_topology(&fx, topology(60, true));
    const SLAB_BYTES: usize = 4 * 1024 * 1024;
    let big = vec![0x44_u8; SLAB_BYTES];
    let _ = make(&pool, "heavy", &big);
    pool.flush_all().unwrap();

    let snapshot = pool.io_flight_snapshot();
    let max_throttle = snapshot
        .events
        .iter()
        .map(|event| event.throttle_ms)
        .max()
        .unwrap_or(0);
    assert!(
        max_throttle > 60,
        "sustained heavy I/O (>=100ms) must extend the next switch cooldown beyond 60ms (recorded max throttle {max_throttle}ms)"
    );
    pool.shutdown_with_mode(true).unwrap();
}

/// (2d) 계약: `protection_enabled = false`이면 쿨다운이 즉시 롤백되어
/// 멤버 전환 시 throttle이 기록되지 않아야 한다 (plan-02 §2.1 A.2 롤백 플래그).
#[test]
fn disabled_protection_skips_switch_cooldown() {
    let fx = Fixture::new(3, 64 * 1024 * 1024);
    let pool = open_with_topology(&fx, topology(200, false));
    let data = vec![0x45_u8; ROW];
    let _ = make(&pool, "noprot", &data);
    pool.flush_all().unwrap();

    let snapshot = pool.io_flight_snapshot();
    let max_throttle = snapshot
        .events
        .iter()
        .map(|event| event.throttle_ms)
        .max()
        .unwrap_or(0);
    assert!(
        max_throttle <= 10,
        "protection disabled must not wait on member switch (recorded max throttle {max_throttle}ms)"
    );
    pool.shutdown_with_mode(true).unwrap();
}

/// (3) 계약: `recover_wb_intents`/`synchronize_member_rows` 복구 완료 뒤에는
/// 스퓨리어스 fault가 남아 있지 않아 `last_fault() == None`이고 flight 링 버퍼가
/// 동결되지 않아야 한다 (plan-02 §2.2). 내부 단위 테스트
/// (`pool/mod.rs`의 `recovering_dirty_rows_preserves_the_unfrozen_recorder`)와
/// 같은 시나리오를 공개 API로 재검증한다.
#[test]
fn wb_recovery_keeps_last_fault_clear_and_flight_unfrozen() {
    let fx = Fixture::new(3, 64 * 1024 * 1024);
    let pool = fx.open();
    let data = vec![0x5a_u8; ROW];
    let file = make(&pool, "wbrec", &data);
    pool.flush_all().unwrap();
    drop(pool);

    // 실제 재오픈이 recover_wb_intents 경로를 거치게 한다 (intent가 있는 상태로 종료했으므로).
    let pool = open_with_topology(&fx, topology(60, true));
    assert_eq!(pool.last_fault(), None);
    assert!(pool.io_flight_snapshot().fault_reason.is_none());
    assert!(pool
        .take_diagnostic_snapshot_if_due(Duration::from_secs(30), 5)
        .is_none());
    assert_eq!(read(&pool, file), data);
    pool.shutdown_with_mode(true).unwrap();
}

/// (4) 계약: 장애(미완료 동기화) 풀도 비블로킹 조회가 블로킹 없이 응답하고,
/// `shutdown_with_mode(false)`가 빠르게 끝나는 동안 좀비가 남지 않아 재오픈이
/// 가능해야 한다 (plan-02 §2.3 C.1/C.2). `missing_members` 중 1개가 누락된
/// degraded 오픈은 `is_faulted=false`이나 `degraded_resync_needed=true`여야 한다.
#[test]
fn faulted_pool_detail_is_nonblocking_and_shuts_down_fast() {
    let fx = Fixture::new(3, 64 * 1024 * 1024);
    let pool = fx.open();
    let data = vec![0x46_u8; ROW];
    let _ = make(&pool, "faulty", &data);
    pool.flush_all().unwrap();
    drop(pool);

    let missing = 1;
    let degraded = fx.degraded(missing);
    // 블로킹 API와 비블로킹 API가 같은 degraded 판정을 반환해야 한다.
    assert!(degraded.is_faulted_nonblocking() == degraded.is_faulted());
    assert!(degraded.degraded_resync_needed_nonblocking());
    assert!(!degraded.is_faulted());
    assert_eq!(degraded.last_fault_nonblocking(), None);

    let started = Instant::now();
    let stats = degraded.stats_nonblocking();
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "stats_nonblocking must not block on a faulted pool"
    );
    assert!(stats.disks.len() >= 2);

    let started = Instant::now();
    degraded.shutdown_with_mode(false).unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "fast shutdown must complete without hanging on workers"
    );

    // 빠른 종료 뒤 좀비가 남아 있으면 재오픈이 Busy로 거부된다 (plan-02 §2.3 C.1).
    let reopened = fx.open();
    reopened.shutdown_with_mode(true).unwrap();
}
