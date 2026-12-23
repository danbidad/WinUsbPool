// 크로스-크레이트 회귀 계약 (plan-02 §2.1 A.4 / §4 T7) — fail-safe 주입의
// "공개 오픈 경로 → io-flight hub_id" 연동.
//
// 배경: fail-safe 배정은 `hub_policy`(open.rs:61-127)가 `member_volume`로
// 멤버 루트를 볼륨 GUID와 매칭할 때만 일어난다. `member_volume`은 경로에서
// `\\?\Volume{...}`를 찾거나 `GetVolumeNameForVolumeMountPointW`로 실제 볼륨
// GUID를 조회하므로, tempfile 같은 평범한 디렉터리 경로에서는 볼륨이 매칭되지
// 않아 fail-safe가 주입되지 않는 것이 **정상 동작**이다. GUID 폴더명을 루트로
// 쓰면 `PoolEngine::init`이 InvalidPath를 낸다(실제로 확인함). 따라서 이
// 시나리오는 실 볼륨이 있어야만 검증 가능하고, 자동 테스트로는 단위 테스트
// (`crates/usbpool-app/src/open.rs:301`)가 계약을 고정한다.
//
// 여기서 고정하는 것은 그 반대 계약이다: GUID 매칭이 없는 멤버는 fail-safe에
// 들어가지 않으므로 오픈 구간 io-flight 이벤트의 hub_id가 `None`일 수 있다.
// 즉 "모든 이벤트 hub_id != None"은 토폴로지가 주입된 경우에만 성립한다
// (plan-02 §2.1 A.4의 전제). 이 경계를 두어 fail-safe 미적용이 회귀해도
// 조용히 통과하지 않게 한다.
use usbpool_app::open::open_pool_with_volumes;
use usbpool_app::settings::HubSettings;
use usbpool_core::{CacheMode, PoolEngine, PoolInitOptions, PoolOpenOptions};
use usbpool_win::volumes::{BusKind, DriveKind, VolumeInfo};

fn volume(id: u32, bus: BusKind, drive: DriveKind) -> VolumeInfo {
    serde_json::from_value(serde_json::json!({
        "volume_guid": format!("\\\\?\\Volume{{00000000-0000-0000-0000-{id:012x}}}\\"),
        "mount_folders": [],
        "access_paths": [],
        "label": format!("member-{id}"),
        "filesystem": "NTFS",
        "drive_type": drive,
        "bus_type": bus,
        "product_name": "",
        "total_bytes": 0,
        "free_bytes": 0,
        "has_media": true,
        "is_system_protected": false
    }))
    .unwrap()
}

#[test]
fn members_without_guid_match_receive_no_failsafe_hub() {
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("member-0"), temp.path().join("member-1")];
    PoolEngine::init(
        &roots,
        PoolInitOptions {
            meta_dir: Some(temp.path().join("meta")),
            cache_mode: CacheMode::WriteThrough,
            reserve_percent: 0,
            ..Default::default()
        },
    )
    .unwrap();

    // 볼륨 목록의 GUID와 루트 경로가 일치하지 않으므로 fail-safe가 주입되지 않는다.
    let volumes = [
        volume(10, BusKind::Usb, DriveKind::Fixed),
        volume(11, BusKind::Usb, DriveKind::Fixed),
    ];
    let settings = HubSettings::default();
    let (engine, _) = open_pool_with_volumes(
        &roots,
        PoolOpenOptions::default(),
        false,
        false,
        &settings,
        &volumes,
    )
    .unwrap();

    let snapshot = engine.io_flight_snapshot();
    assert!(
        !snapshot.events.is_empty(),
        "open should have recorded member I/O"
    );
    for event in &snapshot.events {
        assert_eq!(
            event.hub_id, None,
            "without GUID match no fail-safe hub must be injected \
             (seq={} member={} op={})",
            event.seq,
            event.member_id,
            event.op
        );
    }
    engine.shutdown_with_mode(true).unwrap();
}
