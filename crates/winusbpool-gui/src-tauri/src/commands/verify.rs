use super::errors::{describe_engine_error, format_pool_error, pool_member_labels};
use super::mount::open_registered_engine;
use super::pools::{offline, roots};
use super::{background_logged, require_unexpired};
use crate::{i18n::is_ko, i18n::t, state::AppState, Result};
use serde::Serialize;
use serde_json::{json, Value};
use std::{
    borrow::Cow,
    collections::{BTreeMap, VecDeque},
    time::Duration,
    time::Instant,
};
use tauri::{AppHandle, Manager};
use usbpool_core::{NodeKind, PoolEngine, RaidMode, ScrubOptions};
use usbpool_win::volumes;

#[derive(Debug, Serialize)]
pub(super) struct PoolVerificationReport {
    pub(super) files: u64,
    pub(super) bytes: u64,
    pub(super) read_ok: bool,
    read_error: Option<String>,
    stripes_checked: u64,
    pub(super) stripes_corrupt: u64,
    pub(super) stripes_repaired: u64,
    parity_checked: u64,
    parity_corrupt: u64,
    parity_repaired: u64,
    parity_degraded: u64,
    #[serde(flatten)]
    mirror: Option<MirrorVerificationStats>,
    errors: Vec<String>,
    pub(super) repair_requested: bool,
    pub(super) unrepaired_errors: u64,
}

#[derive(Debug, Serialize)]
struct MirrorVerificationStats {
    mirror_checked: u64,
    mirror_corrupt: u64,
    mirror_repaired: u64,
    mirror_degraded: u64,
    mirror_unrecoverable: u64,
}

#[cfg(test)]
pub(super) fn run_pool_verification(
    engine: &PoolEngine,
    repair: bool,
    mut on_progress: impl FnMut(&str, u64),
) -> std::result::Result<PoolVerificationReport, String> {
    run_pool_verification_with_job(
        engine,
        repair,
        &BTreeMap::new(),
        &std::sync::atomic::AtomicBool::new(false),
        |phase, bytes, _| on_progress(phase, bytes),
        || Ok(()),
    )
}

fn run_pool_verification_with_job(
    engine: &PoolEngine,
    repair: bool,
    labels: &BTreeMap<u32, String>,
    cancel: &std::sync::atomic::AtomicBool,
    mut on_progress: impl FnMut(&str, u64, bool),
    check_cancelled: impl Fn() -> Result<()>,
) -> Result<PoolVerificationReport> {
    let read_phase = t("파일 읽기 검사", "Checking file readability");
    on_progress(&read_phase, 0, true);
    let mut dirs = VecDeque::new();
    let mut read_errors = Vec::new();
    match engine.stat_path("/") {
        Ok(root) => dirs.push_back(root.id),
        Err(error) => read_errors.push(describe_engine_error(&error, engine, labels)),
    }
    let mut buffer = vec![0; 1024 * 1024];
    let (mut files, mut bytes) = (0_u64, 0_u64);
    let mut last = Instant::now();
    while let Some(id) = dirs.pop_front() {
        check_cancelled()?;
        let entries = match engine.list_dir_by_id(id) {
            Ok(entries) => entries,
            Err(error) => {
                let cause = describe_engine_error(&error, engine, labels);
                read_errors.push(format!("ID {id} · {cause}"));
                continue;
            }
        };
        for entry in entries {
            check_cancelled()?;
            if entry.kind == NodeKind::Directory {
                dirs.push_back(entry.id);
                continue;
            }
            let mut offset = 0;
            while offset < entry.size {
                check_cancelled()?;
                let error = match engine.read_at(entry.id, offset, &mut buffer) {
                    Ok(0) => t("파일을 끝까지 읽을 수 없어요.", "Unexpected end of file."),
                    Ok(read) => {
                        offset += read as u64;
                        bytes += read as u64;
                        if last.elapsed() >= Duration::from_millis(200) {
                            on_progress(&read_phase, bytes, true);
                            last = Instant::now();
                        }
                        continue;
                    }
                    Err(error) => Cow::Owned(describe_engine_error(&error, engine, labels)),
                };
                read_errors.push(format!("{} (ID {}) · {error}", entry.name, entry.id));
                break;
            }
            files += u64::from(offset == entry.size);
        }
    }
    let read_ok = read_errors.is_empty();
    let read_error = (!read_ok).then(|| read_errors.join(" / "));
    let readability_summary = || {
        let status = if read_ok {
            t("읽기 정상", "Read OK")
        } else {
            t("읽기 실패", "Read failed")
        };
        let mut summary = if is_ko() {
            format!("{status} · {files}개 · {bytes}바이트")
        } else {
            format!("{status} · {files} files · {bytes} bytes")
        };
        if let Some(error) = &read_error {
            summary.push_str(&format!(" · {error}"));
        }
        summary
    };

    check_cancelled()?;
    on_progress(
        &t(
            "데이터·패리티 체크섬 검사",
            "Checking data and parity checksums",
        ),
        0,
        true,
    );
    let scrub = engine
        .scrub_cancellable(ScrubOptions { repair }, cancel)
        .map_err(|error| {
            let error = describe_engine_error(&error, engine, labels);
            let status = t("체크섬 검사 실패", "Checksum check failed");
            format!("{}\n{status} · {error}", readability_summary())
        })?;
    check_cancelled()?;
    let stripes_unrepaired = scrub.stripes_corrupt.saturating_sub(scrub.stripes_repaired);
    let parity_unrepaired = scrub.parity_corrupt.saturating_sub(scrub.parity_repaired);
    let unrepaired_errors = (scrub.errors.len() as u64)
        .max(stripes_unrepaired)
        .max(parity_unrepaired)
        .max(scrub.mirror_unrecoverable)
        + u64::from(!read_ok);
    let has_mirror = engine.metadata().raid_mode == RaidMode::Raid5;
    if unrepaired_errors > 0 {
        let row_summary = |label: &str, checked, corrupt, repaired| {
            format!(
                "{label} · {} {checked} · {} {corrupt} · {} {repaired}",
                t("검사", "Checked"),
                t("손상", "Corrupt"),
                t("수리", "Repaired")
            )
        };
        let mut lines = vec![
            readability_summary(),
            row_summary(
                &t("전체 행", "All rows"),
                scrub.stripes_checked,
                scrub.stripes_corrupt,
                scrub.stripes_repaired,
            ),
            format!(
                "{} · {} {}",
                row_summary(
                    &t("패리티", "Parity"),
                    scrub.parity_checked,
                    scrub.parity_corrupt,
                    scrub.parity_repaired,
                ),
                t("보호 저하", "Degraded"),
                scrub.parity_degraded,
            ),
        ];
        if has_mirror {
            lines.push(format!(
                "{} · {} {} · {} {}",
                row_summary(
                    &t("미러", "Mirror"),
                    scrub.mirror_checked,
                    scrub.mirror_corrupt,
                    scrub.mirror_repaired,
                ),
                t("보호 저하", "Degraded"),
                scrub.mirror_degraded,
                t("복구 불가", "Unrecoverable"),
                scrub.mirror_unrecoverable,
            ));
        }
        lines.extend(scrub.errors);
        return Err(lines.join("\n"));
    }

    Ok(PoolVerificationReport {
        files,
        bytes,
        read_ok,
        read_error,
        stripes_checked: scrub.stripes_checked,
        stripes_corrupt: scrub.stripes_corrupt,
        stripes_repaired: scrub.stripes_repaired,
        parity_checked: scrub.parity_checked,
        parity_corrupt: scrub.parity_corrupt,
        parity_repaired: scrub.parity_repaired,
        parity_degraded: scrub.parity_degraded,
        mirror: has_mirror.then_some(MirrorVerificationStats {
            mirror_checked: scrub.mirror_checked,
            mirror_corrupt: scrub.mirror_corrupt,
            mirror_repaired: scrub.mirror_repaired,
            mirror_degraded: scrub.mirror_degraded,
            mirror_unrecoverable: scrub.mirror_unrecoverable,
        }),
        errors: scrub.errors,
        repair_requested: repair,
        unrepaired_errors,
    })
}

#[tauri::command]
pub async fn verify_pool(
    app: AppHandle,
    pool_id: String,
    job_id: String,
    repair: Option<bool>,
) -> Result<Value> {
    require_unexpired()?;
    background_logged(
        app.clone(),
        "verify_pool",
        [
            t("풀 검사를 시작했어요.", "Checking pool."),
            t("풀 검사를 완료했어요.", "Pool check completed."),
            t("풀 검사 실패", "Pool check failed"),
        ],
        move || {
            let state = app.state::<AppState>();
            let job = state.job(job_id)?;
            let _guard = state.begin_operation()?;
            let pool = offline(&state, &pool_id)?;
            job.progress(
                &app,
                &t("풀 구조 검사", "Checking pool structure"),
                0,
                0,
                true,
            );
            job.check()?;
            let config = state.config();
            let inventory = volumes::list_volumes(true).unwrap_or_default();
            let labels = pool_member_labels(&pool, &config, &inventory, &[]);
            let member_roots = roots(&pool).map_err(|error| format_pool_error(&error, &labels))?;
            let repair = repair.unwrap_or(false);
            let (engine, _) =
                open_registered_engine(&pool, &member_roots, &config, &inventory, false, !repair)
                    .map_err(|error| match error {
                    usbpool_app::AppError::Pool(error) => format_pool_error(&error, &labels),
                    error => error.to_string(),
                })?;
            let labels =
                pool_member_labels(&pool, &config, &inventory, &engine.member_roots_with_ids());
            engine.set_io_flight_member_labels(labels.clone());
            let result = run_pool_verification_with_job(
                &engine,
                repair,
                &labels,
                &job.cancel,
                |phase, bytes, cancellable| job.progress(&app, phase, bytes, 0, cancellable),
                || job.check(),
            );
            let close = engine
                .shutdown_with_mode(false)
                .map_err(|error| describe_engine_error(&error, &engine, &labels));
            result.and_then(|report| close.map(|()| json!(report)))
        },
    )
    .await
}
