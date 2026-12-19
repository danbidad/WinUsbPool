use super::mount::open_with_roots;
use super::pools::{offline, roots};
use super::{background_logged, require_unexpired};
use crate::{fallible, i18n::is_ko, i18n::t, state::AppState, Result};
use serde::Serialize;
use serde_json::{json, Value};
use std::{borrow::Cow, collections::VecDeque, time::Duration, time::Instant};
use tauri::{AppHandle, Manager};
use usbpool_core::{NodeKind, PoolEngine, PoolOpenOptions};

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
    errors: Vec<String>,
    pub(super) repair_requested: bool,
    pub(super) unrepaired_errors: u64,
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
        |phase, bytes, _| on_progress(phase, bytes),
        || Ok(()),
    )
}

fn run_pool_verification_with_job(
    engine: &PoolEngine,
    repair: bool,
    mut on_progress: impl FnMut(&str, u64, bool),
    check_cancelled: impl Fn() -> Result<()>,
) -> Result<PoolVerificationReport> {
    let read_phase = t("파일 읽기 검사", "Checking file readability");
    on_progress(&read_phase, 0, true);
    let mut dirs = VecDeque::new();
    let mut read_errors = Vec::new();
    match engine.stat_path("/") {
        Ok(root) => dirs.push_back(root.id),
        Err(error) => read_errors.push(error.to_string()),
    }
    let mut buffer = vec![0; 1024 * 1024];
    let (mut files, mut bytes) = (0_u64, 0_u64);
    let mut last = Instant::now();
    while let Some(id) = dirs.pop_front() {
        check_cancelled()?;
        let entries = match engine.list_dir_by_id(id) {
            Ok(entries) => entries,
            Err(error) => {
                read_errors.push(format!("ID {id} · {error}"));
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
                    Err(error) => Cow::Owned(error.to_string()),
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
            "프레임·패리티·팩 체크섬 검사",
            "Checking frame, parity, and pack checksums",
        ),
        0,
        false,
    );
    let scrub = engine.scrub_with_repair(repair).map_err(|error| {
        let status = t("체크섬 검사 실패", "Checksum check failed");
        format!("{}\n{status} · {error}", readability_summary())
    })?;
    let stripes_unrepaired = scrub.stripes_corrupt - scrub.stripes_repaired;
    let parity_unrepaired = scrub.parity_corrupt - scrub.parity_repaired;
    let unrepaired_errors = (scrub.errors.len() as u64)
        .max(stripes_unrepaired + parity_unrepaired)
        .max(scrub.v5.as_ref().map_or(0, |v5| {
            u64::from(v5.status != usbpool_core::v5::RecoveryStatus::Complete)
        }))
        + u64::from(!read_ok);
    if unrepaired_errors > 0 {
        let (stripes, parity) = (
            (scrub.stripes_corrupt, scrub.stripes_repaired),
            (scrub.parity_corrupt, scrub.parity_repaired),
        );
        let checksum_summary = if is_ko() {
            format!(
                "체크섬 · 데이터 블록 손상 {}건 (수리 {}건) · 패리티 손상 {}건 (수리 {}건)",
                stripes.0, stripes.1, parity.0, parity.1,
            )
        } else {
            format!(
                "Checksums · data blocks corrupt {} (repaired {}) · parity corrupt {} (repaired {})",
                stripes.0, stripes.1, parity.0, parity.1,
            )
        };
        let mut summary = format!("{}\n{checksum_summary}", readability_summary());
        if !scrub.errors.is_empty() {
            summary.push('\n');
            summary.push_str(&scrub.errors.join(" / "));
        }
        return Err(summary);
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
            let member_roots = fallible(roots(&pool))?;
            let repair = repair.unwrap_or(false);
            let engine = if !repair {
                fallible(PoolEngine::open_with_options(
                    &member_roots,
                    PoolOpenOptions {
                        meta_dir_override: Some(pool.meta_dir.clone()),
                        ..Default::default()
                    }
                    .with_read_only(true),
                ))?
            } else {
                open_with_roots(&pool, &member_roots, &state.config())?
            };
            let result = run_pool_verification_with_job(
                &engine,
                repair,
                |phase, bytes, cancellable| job.progress(&app, phase, bytes, 0, cancellable),
                || job.check(),
            );
            let close = fallible(engine.shutdown_with_mode(false));
            result.and_then(|report| close.map(|()| json!(report)))
        },
    )
    .await
}
