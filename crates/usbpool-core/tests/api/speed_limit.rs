use std::fs;

use usbpool_core::{
    PoolEngine, PoolError, PoolInitOptions, PoolOpenOptions, DEFAULT_USB_SPEED_LIMIT_PERCENT,
};

// Every member stores the same configured percentage, which survives a reopen.
#[test]
fn speed_limit_percent_is_saved_and_must_agree_across_members() {
    let dir = tempfile::tempdir().unwrap();
    let roots = [dir.path().join("member0"), dir.path().join("member1")];
    let manifest = PoolEngine::init(
        &roots,
        PoolInitOptions {
            meta_dir: Some(dir.path().join("ssd")),
            usb_speed_limit_percent: 37,
            ..PoolInitOptions::default()
        },
    )
    .unwrap();

    assert_eq!(manifest.usb_speed_limit_percent, 37);
    for root in &roots {
        let json: serde_json::Value =
            serde_json::from_slice(&fs::read(root.join("pool.json")).unwrap()).unwrap();
        assert_eq!(json["usb_speed_limit_percent"], 37);
    }

    let pool = PoolEngine::open_with_options(&roots, PoolOpenOptions::default()).unwrap();
    assert_eq!(pool.manifest().usb_speed_limit_percent, 37);
    pool.shutdown_with_mode(false).unwrap();

    let path = roots[1].join("pool.json");
    let mut json: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    json["usb_speed_limit_percent"] = 38.into();
    fs::write(path, serde_json::to_vec(&json).unwrap()).unwrap();
    assert!(matches!(
        PoolEngine::open(&roots),
        Err(PoolError::MemberMismatch(_))
    ));
}

// Both initialization and mount overrides enforce the same percentage range.
#[test]
fn speed_limit_percent_must_be_between_one_and_one_hundred() {
    let dir = tempfile::tempdir().unwrap();
    let roots = [dir.path().join("member")];
    let init = PoolInitOptions {
        meta_dir: Some(dir.path().join("ssd")),
        ..PoolInitOptions::default()
    };
    for percent in [0, 101] {
        let result = PoolEngine::init(
            &roots,
            PoolInitOptions {
                usb_speed_limit_percent: percent,
                ..init.clone()
            },
        );

        assert!(
            matches!(result, Err(PoolError::InvalidConfig(message)) if message.contains("USB speed limit percent")),
            "percentage {percent} should be rejected"
        );
    }
    PoolEngine::init(&roots, init).unwrap();
    for percent in [0, 101] {
        let result = PoolEngine::open_with_options(
            &roots,
            PoolOpenOptions {
                usb_speed_limit_percent_override: Some(percent),
                ..PoolOpenOptions::default()
            },
        );
        assert!(
            matches!(result, Err(PoolError::InvalidConfig(message)) if message.contains("USB speed limit percent")),
            "override {percent} should be rejected"
        );
    }
}

// Old manifests without a percentage remain unrestricted when reopened.
#[test]
fn manifest_without_speed_limit_percent_defaults_to_unlimited() {
    let dir = tempfile::tempdir().unwrap();
    let roots = [dir.path().join("member")];
    let manifest = PoolEngine::init(
        &roots,
        PoolInitOptions {
            meta_dir: Some(dir.path().join("ssd")),
            ..PoolInitOptions::default()
        },
    )
    .unwrap();
    assert_eq!(
        manifest.usb_speed_limit_percent,
        DEFAULT_USB_SPEED_LIMIT_PERCENT
    );

    let manifest_path = roots[0].join("pool.json");
    let mut json: serde_json::Value =
        serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
    assert!(json
        .as_object_mut()
        .unwrap()
        .remove("usb_speed_limit_percent")
        .is_some());
    fs::write(&manifest_path, serde_json::to_vec(&json).unwrap()).unwrap();

    let pool = PoolEngine::open_with_options(&roots, PoolOpenOptions::default()).unwrap();
    assert_eq!(
        pool.manifest().usb_speed_limit_percent,
        DEFAULT_USB_SPEED_LIMIT_PERCENT
    );
    pool.shutdown_with_mode(false).unwrap();
}
