import { desktop, call } from './api';
import { state, telemetry, histories, drains, diagnosticsDialog, browserVolumes, benchmarkResults, storageActionsInFlight, storageActionKey } from './state';
import { t, setLocale } from './i18n';
import { badge, html, errorText, element, toast, protectionIssues, poolStatus } from './components';
import type { CompanionHubs, Config, PoolDetail, Volume, VolumeBenchmarkResult, VolumeBenchmarkProgress, VolumeBenchmarkRun, Protection, ChkdskBatchSummary, Settings } from './types';
import { applyTheme, render, renderDiagnostics, syncProtectionBanner, selectRegisteredPool, snapshot } from './render';
import { benchmarkable, hubWriteLimit, setCompanionHubInspection, volumeName } from './views/catalog';
import { mountRequests, recoveryJobs, recoveryBlocked } from './views/dashboard';
import { runPreviewBenchmark } from './preview';
import { showResultDialog, updatesDialog, info, activityMarkup, poolSettingsDialog, scanDialog, switchDialog, formatDialog, confirm, mergeDiskDialog, replaceMemberDialog, maintenanceDialog, rebuildMetadataDialog, formatPoolDialog, unregisterDialog } from './dialogs';

export async function refreshDetails(timeoutMs = 12_000): Promise<void> {
  if (!desktop) return;
  const seq = ++state.detailRequest;
  const deadline = performance.now() + timeoutMs;
  const previousHubPower = state.config.hub_external_power;
  const previousHubWriteLimits = state.config.hub_write_limits;
  const previousHubOverrides = state.config.volume_hub_overrides;
  const next = await call<Config>('get_config', undefined, timeoutMs);
  if (seq !== state.detailRequest) return;
  state.config = {
    ...next,
    hub_external_power: previousHubPower === state.config.hub_external_power ? next.hub_external_power : state.config.hub_external_power,
    hub_write_limits: previousHubWriteLimits === state.config.hub_write_limits ? next.hub_write_limits : state.config.hub_write_limits,
    volume_hub_overrides: previousHubOverrides === state.config.volume_hub_overrides
      ? next.volume_hub_overrides : state.config.volume_hub_overrides,
  };
  state.configReady = true;
  setLocale(next.language, state.systemLanguage);
  applyTheme();
  if (!next.pools.some(p => p.pool_id === state.selected)) state.selected = next.pools[0]?.pool_id ?? '';
  for (const id of state.details.keys()) {
    if (!next.pools.some(pool => pool.pool_id === id)) {
      state.details.delete(id);
      recoveryBlocked.delete(id);
      recoveryJobs.delete(id);
    }
  }
  for (const id of new Set([...telemetry.keys(), ...histories.keys()])) {
    if (!next.pools.some(pool => pool.pool_id === id)) {
      telemetry.delete(id);
      histories.delete(id);
      state.pausedHistories?.delete(id);
    }
  }
  render();
  if (diagnosticsDialog.open) renderDiagnostics();
  await Promise.all(next.pools.map(async ({ pool_id: id }) => {
    const previousSample = telemetry.get(id);
    try {
      const detail = await call<PoolDetail>('get_pool_detail', { poolId: id },
        timeoutMs === 12_000 ? timeoutMs : Math.max(1, deadline - performance.now()));
      if (seq !== state.detailRequest) return;
      state.details.set(id, detail);
      if (detail.status !== 'mounted') telemetry.delete(id);
      else if (previousSample && telemetry.get(id) === previousSample) {
        telemetry.set(id, {
          ...previousSample,
          faulted: detail.faulted ?? previousSample.faulted,
          host_lost: detail.host_lost,
          tainted: detail.tainted,
          tainted_reason: detail.tainted_reason,
          recovering: detail.recovering,
          degraded_resync_needed: detail.degraded_resync_needed,
        });
      }
      if (detail.status === 'offline') {
        histories.delete(id);
        state.pausedHistories?.delete(id);
      }
      render();
      if (diagnosticsDialog.open) renderDiagnostics();
    } catch (error) {
      if (seq === state.detailRequest) report(error);
    }
  }));
}

async function refreshCompanionHubs(seq: number): Promise<void> {
  try {
    const hubs = await call<CompanionHubs>('inspect_companion_hubs');
    if (seq !== state.volumeRequest) return;
    setCompanionHubInspection(hubs);
  } catch (error) {
    if (seq !== state.volumeRequest) return;
    setCompanionHubInspection(undefined, errorText(error));
  }
  if (state.view === 'volumes') render();
}

async function refreshVolumes(): Promise<void> {
  if (!desktop) {
    state.volumes = state.showEmpty ? browserVolumes : browserVolumes.filter(v => v.has_media);
    render();
    return;
  }
  const seq = ++state.volumeRequest;
  void refreshCompanionHubs(seq);
  const [next, available] = await Promise.all([
    call<Volume[]>('list_volumes', { includeEmptyReaders: state.showEmpty }), call<string[]>('get_available_drive_letters'),
  ]);
  if (seq !== state.volumeRequest) return;
  state.volumes = next;
  state.letters = [...available].reverse();
  render();
  if (diagnosticsDialog.open) renderDiagnostics();
  try {
    const saved = await call<VolumeBenchmarkResult[]>('list_volume_benchmarks');
    if (seq === state.volumeRequest && storeBenchmarks(saved) && state.view === 'volumes') render();
  } catch (error) {
    if (seq === state.volumeRequest) {
      report(t(`벤치마크 결과를 불러오지 못했어요. ${errorText(error)}`, `Could not load benchmark results. ${errorText(error)}`));
    }
  }
}

export function storeBenchmarks(results: VolumeBenchmarkResult[]): boolean {
  let updated = false;
  for (const result of results) {
    const key = result.volume_guid.trim().toLowerCase();
    const previous = benchmarkResults.get(key);
    if (previous && previous.tested_at_unix_ms >= result.tested_at_unix_ms) continue;
    benchmarkResults.set(key, result);
    updated = true;
  }
  return updated;
}

export function updateBenchmark(progress: VolumeBenchmarkProgress): void {
  const run = state.benchmarkRun;
  if (!run || (run.progress && run.progress.run_id !== progress.run_id)) return;
  if (progress.result) storeBenchmarks([progress.result]);
  run.progress = progress;
  if (progress.stage === 'error' && progress.error) {
    const label = progress.label || progress.volume_guid;
    report(`${label} · ${progress.error}`);
  }
  if (state.view === 'volumes') {
    render();
    const status = document.getElementById('benchmarkProgressText');
    if (status && progress.stage !== 'error') {
      element('jobStatus').textContent = status.innerText.trim();
    }
  }
}

async function runBenchmark(key?: string): Promise<void> {
  if (state.benchmarkRun) return;
  const targets = state.volumes.filter(volume => benchmarkable(volume) && (key === undefined || volume.volume_guid === key));
  if (!targets.length) return;
  const volumeGuids = targets.map(volume => volume.volume_guid);
  const run: VolumeBenchmarkRun = { volumeGuids, stopping: false };
  state.benchmarkRun = run;
  if (!desktop) state.previewBenchmarkAbort = new AbortController();
  render();
  try {
    const results = state.previewBenchmarkAbort
      ? await runPreviewBenchmark(targets, state.previewBenchmarkAbort.signal, updateBenchmark)
      : await call<VolumeBenchmarkResult[]>('benchmark_volumes', { volumeGuids });
    storeBenchmarks(results);
  } finally {
    if (run.progress?.stage === 'cancelled') {
      toast(t('벤치마크를 중지했어요.', 'Benchmark stopped.'), 'amber');
    }
    state.benchmarkRun = undefined;
    state.previewBenchmarkAbort = undefined;
    if (state.view === 'volumes') render();
  }
}

async function stopBenchmark(): Promise<void> {
  const run = state.benchmarkRun;
  if (!run || run.stopping) return;
  run.stopping = true;
  render();
  try {
    if (state.previewBenchmarkAbort) state.previewBenchmarkAbort.abort();
    else await call<void>('cancel_volume_benchmark');
  } catch (error) {
    run.stopping = false;
    if (state.benchmarkRun === run && state.view === 'volumes') render();
    throw error;
  }
}

async function refreshProtection(): Promise<void> {
  if (!desktop || state.protectionApplying || state.chkdskRunning) return;
  const request = ++state.protectionRequest;
  try {
    const next = await call<Protection>('inspect_protection');
    if (request !== state.protectionRequest) return;
    state.protection = next;
  } catch (error) {
    if (request === state.protectionRequest) throw error;
    return;
  }
  syncProtectionBanner();
  if (diagnosticsDialog.open) renderDiagnostics();
}

async function applyProtection(): Promise<void> {
  if (!desktop || state.protectionApplying || state.chkdskRunning) return;
  state.protectionRequest++;
  state.protectionApplying = true;
  syncProtectionBanner();
  try {
    const next = await call<Protection>('apply_protection');
    state.protection = next;
    const { unregistered, defenderUnverified } = protectionIssues(next);
    const searchError = next.search_enabled !== false && next.search_error;
    const defenderError = next.defender_realtime_enabled !== false && next.defender_error;
    const compressionUnverified = next.backend_paths.some(path => path.ntfs_compressed == null);
    if (searchError || defenderError || unregistered.length || defenderUnverified || compressionUnverified) {
      showResultDialog(t('보호 규칙 적용 결과', 'Protection rule results'),
        t('일부 보호 규칙을 적용하거나 확인하지 못했어요. 상세 진단을 확인해 주세요.',
          'Some protection rules could not be applied or verified. See Details.'), { tone: 'warning' });
    } else {
      showResultDialog(t('보호 규칙 적용 완료', 'Protection rules applied'),
        t('보호 규칙을 적용했어요.', 'Protection rules applied.'), { tone: 'ok' });
    }
  } catch (error) {
    showResultDialog(t('보호 규칙 적용 실패', 'Protection rule application failed'), errorText(error), { tone: 'error' });
  } finally {
    state.protectionApplying = false;
    syncProtectionBanner();
    if (diagnosticsDialog.open) renderDiagnostics();
  }
}

async function repairDirtyVolumes(): Promise<void> {
  if (!desktop || state.chkdskRunning || state.protectionApplying) return;
  state.protectionRequest++;
  state.chkdskRunning = true;
  syncProtectionBanner();
  const completedTitle = t('USB 파일시스템 복구 완료', 'USB filesystem repair completed');
  const failedTitle = t('USB 파일시스템 복구 실패', 'USB filesystem repair failed');
  try {
    const summary = await call<ChkdskBatchSummary>('repair_dirty_volumes');
    state.protection = summary.protection;
    const failures = summary.outcomes.filter(o => !o.succeeded).map(o => {
      const name = `${o.label || o.pool_name} #${o.member_id + 1}`;
      if (o.error) return `${name}: ${o.error}`;
      return o.exit_code != null ? `${name} (chkdsk ${o.exit_code})` : name;
    });
    if (failures.length || summary.remount_errors.length) {
      showResultDialog(failedTitle, [...failures, ...summary.remount_errors].join('; '), { tone: 'error' });
    } else if (summary.left_unmounted_pools.length) {
      showResultDialog(completedTitle, t('복구가 완료되었어요. 다음 풀을 수동으로 다시 마운트해 주세요.',
        'Repair completed. Remount these pools manually.'), {
        detail: summary.left_unmounted_pools.join(', '), tone: 'warning',
      });
    } else {
      showResultDialog(completedTitle, t('USB 파일시스템 검사·복구(chkdsk)를 완료했어요.',
        'USB filesystem check and repair (chkdsk) completed.'), { tone: 'ok' });
    }
  } catch (error) {
    showResultDialog(failedTitle, errorText(error), { tone: 'error' });
  } finally {
    state.chkdskRunning = false;
    syncProtectionBanner();
    if (diagnosticsDialog.open) renderDiagnostics();
    await refreshDetails().catch(() => {});
    await refreshVolumes().catch(() => {});
  }
}

export function report(error: unknown, persistent = false): void {
  const message = errorText(error);
  element('jobStatus').textContent = message;
  toast(message, 'coral', persistent);
}

export async function refresh(): Promise<void> {
  const results = await Promise.allSettled([refreshDetails(), refreshVolumes(), refreshProtection()]);
  for (const result of results) if (result.status === 'rejected') report(result.reason);
}

export async function save(settings: Settings, preserveDraft: boolean, recovery?: {
  hubPowerProtectionEnabled: boolean;
  hubSwitchCooldownMs: Record<string, number>;
  hubFlushOnSwitch: boolean;
  autoRecoverOnReconnect: boolean;
}): Promise<void> {
  if (state.savingSettings) return;
  state.savingSettings = true;
  state.detailRequest++;
  if (recovery) render();
  try {
    state.config = desktop ? await call<Config>('save_config', { settings }) : { ...state.config, ...settings };
    if (desktop && recovery) {
      state.config = await call<Config>('set_recovery_and_hub_settings', recovery);
    }
    setLocale(state.config.language, state.systemLanguage);
    applyTheme();
    if (!preserveDraft) state.settingsDirty = false;
    if (diagnosticsDialog.open) renderDiagnostics();
    void refreshProtection().catch(report);
  } finally {
    state.detailRequest++;
    state.savingSettings = false;
    render();
  }
}

function startDrain(id: string, fastMode: boolean): void {
  drains.set(id, {
    pool_id: id, total_bytes: 0, remaining_bytes: 0, done: false, job_id: null, cancellable: false,
    phase: fastMode ? t('로컬에 저장하는 중…', 'Saving locally…') : t('언마운트를 준비하는 중…', 'Preparing to unmount…'),
  });
}

export async function action(name: string, key: string): Promise<void> {
  const pool = state.details.get(key || state.selected);
  const volume = state.volumes.find(v => v.volume_guid === key);
  switch (name) {
    case 'exit-app': await call('exit_app'); break;
    case 'select-pool': state.selected = key; render(); break;
    case 'new-pool':
      state.creatingPool = true;
      render(true, false);
      await refreshVolumes();
      break;
    case 'cancel-create':
      state.creatingPool = false;
      render(true, false);
      break;
    case 'pause':
      state.pausedHistories = state.pausedHistories ? undefined : new Map([...histories].map(([id, points]) => [id, [...points]]));
      render();
      break;
    case 'updates':
      updatesDialog({ currentVersion: state.currentVersion, validUntil: state.validUntil, expired: state.expired, desktop });
      break;
    case 'activity':
      info(t('작업 기록', 'Activity'), `<div id="activityEntries">${activityMarkup(state.logs)}</div>`);
      break;
    case 'diagnostics':
      renderDiagnostics();
      diagnosticsDialog.showModal();
      element('diagnosticsClose').focus();
      await refreshProtection();
      break;
    case 'dump-io-flight': {
      if (!desktop || state.dumpingIoFlight) break;
      state.dumpingIoFlight = true;
      render();
      try {
        const results = await call<{ pool_name: string; path: string | null; error: string | null }[]>(
          'dump_io_flight', undefined, 60_000);
        const saved = results.filter(result => result.path !== null).length;
        const title = saved === results.length ? t('I/O 기록 저장 완료', 'I/O logs saved')
          : saved ? t('일부 I/O 기록 저장 실패', 'Some I/O logs could not be saved')
            : t('I/O 기록 저장 실패', 'Could not save I/O logs');
        info(title, `<ul>${results.map(({ pool_name, path, error }) => {
          const filename = path?.split(/[\\/]/).pop();
          return `<li><strong>${html(pool_name)}${filename ? ` · ${html(filename)}` : ''}</strong>
            <div class="path">${html(path ?? error ?? '')}</div></li>`;
        }).join('')}</ul>`);
      } catch (error) {
        showResultDialog(t('I/O 기록 저장 실패', 'Could not save I/O logs'),
          errorText(error), { tone: 'error' });
      } finally {
        state.dumpingIoFlight = false;
        render();
      }
      break;
    }
    case 'toggle-empty': state.showEmpty = !state.showEmpty; await refreshVolumes(); break;
    case 'toggle-hub-power': {
      const current = Boolean(state.config.hub_external_power?.[key]);
      const next = !current;
      if (desktop) {
        state.config = await call<Config>('set_hub_external_power', { hubId: key, powered: next });
        const limit = hubWriteLimit(state.config.hub_write_limits?.[key]);
        toast(next
          ? t('허브 별도 전원 공급을 켰어요. 이 허브의 동시 쓰기 제한을 해제했어요.', 'External hub power enabled. Concurrent write limit removed for this hub.')
          : t(`허브 별도 전원 공급을 껐어요. 이 허브의 동시 쓰기를 최대 ${limit}개로 제한해요.`, `External hub power disabled. Concurrent writes on this hub are limited to ${limit}.`), 'emerald');
      } else {
        state.config.hub_external_power = { ...state.config.hub_external_power, [key]: next };
      }
      render();
      break;
    }
    case 'refresh-volumes': await refreshVolumes(); break;
    case 'benchmark-volume': await runBenchmark(key); break;
    case 'benchmark-all': if (state.benchmarkRun) await stopBenchmark(); else await runBenchmark(); break;
    case 'refresh-protection': await refreshProtection(); break;
    case 'mount': {
      mountRequests.add(key);
      render();
      await call('mount_pool', { poolId: key });
      const detail = state.details.get(key);
      if (detail) state.details.set(key, { ...detail, status: 'mounted', faulted: false, error: undefined });
      recoveryBlocked.delete(key);
      toast(t('풀을 마운트했어요.', 'Pool mounted.'), 'emerald');
      break;
    }
    case 'unmount': {
      const status = poolStatus(snapshot(key));
      const fastMode = status === 'faulted' || status === 'host_lost';
      startDrain(key, fastMode);
      render();
      try {
        await call('unmount_pool', { poolId: key, fastMode });
        toast(t('풀을 언마운트했어요.', 'Pool unmounted.'), 'emerald');
      } catch (error) {
        drains.delete(key);
        throw error;
      }
      break;
    }
    case 'unmount-all': {
      if (!desktop) break;
      const targets = state.config.pools.map(p => p.pool_id)
        .filter(id => state.details.get(id)?.status === 'mounted' && !drains.has(id));
      for (const id of targets) startDrain(id, false);
      render();
      try {
        await call('unmount_all_pools', { fastMode: false });
        showResultDialog(t('전체 언마운트 완료', 'Unmount all completed'),
          t('모든 풀을 언마운트했어요.', 'All pools were unmounted.'));
      } catch (error) {
        for (const id of targets) drains.delete(id);
        showResultDialog(t('일괄 언마운트 실패', 'Unable to unmount all pools'), errorText(error), { tone: 'error' });
      }
      break;
    }
    case 'pool-settings': {
      const target = state.config.pools.find(p => p.pool_id === (key || state.selected));
      const detail = target ? state.details.get(target.pool_id) : undefined;
      if (!target || drains.has(target.pool_id) || (detail?.status !== 'offline' && detail?.status !== 'mounted')) break;
      poolSettingsDialog(target, state.letters, !desktop, detail.status === 'mounted', detail.reserve_percent);
      break;
    }
    case 'scan': if (desktop) await scanDialog(refresh, selectRegisteredPool); else info(t('기존 풀 스캔', 'Scan for existing pools'),
      `<p>${t('데스크톱 앱에서 연결된 USB를 스캔할 수 있어요.', 'Use the desktop app to scan connected USB devices.')}</p>`); break;
    case 'folder':
    case 'restore': {
      const membership = volume?.pool_membership;
      if (membership && state.config.pools.some(p => p.pool_id === membership.pool_id) &&
        (drains.has(membership.pool_id) || state.details.get(membership.pool_id)?.status !== 'offline')) {
        toast(t('소속 풀을 먼저 안전 언마운트해 주세요.', 'Safely unmount the owning pool first.'), 'amber');
        return;
      }
      if (volume) switchDialog(volume, name === 'folder', refresh);
      break;
    }
    case 'format':
      if (volume) formatDialog(volume, state.config, refresh);
      break;
    case 'reset-assignment': {
      const membership = volume?.pool_membership;
      if (!desktop || !volume || !membership) break;
      const title = t('할당 해제', 'Release assignment');
      if (state.config.pools.some(p => p.pool_id === membership.pool_id)) {
        info(title, `<p>${t('대시보드에서 풀을 등록 해제한 뒤 다시 시도해 주세요.',
          'Unregister the pool from the dashboard and try again.')}</p>`);
        break;
      }
      confirm(title, t(
        `${volumeName(volume)}의 풀 할당을 해제할까요? 기존 풀 데이터는 같은 USB에 보관됩니다. 이 볼륨이 필요한 기존 풀은 열 수 없게 될 수 있어요.`,
        `Release ${volumeName(volume)} from its pool? Existing pool data will be kept on the same USB volume. The original pool may require this member to open.`,
      ), title, async () => {
        await call('reset_volume_assignment', {
          volumeGuid: key, poolId: membership.pool_id, memberId: membership.member_id,
        });
        await refresh();
        showResultDialog(title, t('볼륨의 할당을 해제했어요.', 'Volume assignment released.'));
      }, { keepOpen: true });
      break;
    }
    case 'delete-usbpool': {
      if (!desktop || !volume?.has_usbpool_dir) break;
      const title = t('.usbpool 삭제', 'Delete .usbpool');
      confirm(title, t(
        `${volumeName(volume)}의 .usbpool을 삭제할까요? 이 볼륨의 기존 .usbpool 데이터가 영구 삭제돼요.`,
        `Delete .usbpool from ${volumeName(volume)}? Existing .usbpool data on this volume will be permanently deleted.`,
      ), title, async () => {
        try {
          await call('delete_volume_usbpool_dir', { volumeGuid: key });
          await refresh();
          showResultDialog(title, t('.usbpool을 삭제했어요.', 'Deleted .usbpool.'));
        } catch (error) {
          showResultDialog(t('.usbpool 삭제 실패', 'Failed to delete .usbpool'), errorText(error), { tone: 'error' });
        }
      }, { keepOpen: true });
      break;
    }
    case 'merge-disk': {
      if (!desktop || !key) break;
      const diskNumber = Number(key);
      const diskVolumes = state.volumes.filter(v => v.disk_number === diskNumber);
      if (!diskVolumes.some(v => v.can_merge_disk_format)) {
        toast(t('디스크 상태가 바뀌었어요. 볼륨 목록을 새로 고쳐요.', 'Disk status changed. Refreshing the volume list.'), 'amber');
        void refreshVolumes().catch(report);
      }
      await mergeDiskDialog(diskNumber, diskVolumes, state.config, refresh);
      break;
    }
    case 'replace-member':
      if (pool?.status === 'offline' && pool.raid_mode === 'raid5') replaceMemberDialog(pool, state.volumes, refresh);
      break;
    case 'compact':
    case 'resync':
    case 'backup-meta':
    case 'verify':
      if (pool?.status === 'offline') maintenanceDialog(pool, name, refresh);
      break;
    case 'rebuild-metadata':
      if (pool?.metadata_missing) rebuildMetadataDialog(pool, refresh);
      break;
    case 'format-pool': {
      const target = state.config.pools.find(p => p.pool_id === (key || state.selected));
      if (!desktop || !target || drains.has(target.pool_id) || poolStatus(snapshot(target.pool_id)) !== 'offline') break;
      formatPoolDialog(target, refresh);
      break;
    }
    case 'unregister':
      if (pool) unregisterDialog(pool, refresh);
      break;
    case 'repair-dirty-volumes': {
      const dirty = state.protection?.dirty_volumes ?? [];
      const mounted = [...new Set(dirty.filter(m => m.is_pool_mounted).map(m => m.pool_name))];
      if (mounted.length) confirm(t('USB 파일시스템 복구', 'Repair USB filesystem'),
        `${t('다음 풀을 먼저 안전 언마운트한 뒤 관리자 권한(UAC)으로 chkdsk를 실행합니다. 정상 복구 후 자동으로 다시 마운트됩니다', 'The following pools will be safely unmounted and repaired after UAC approval. They will be automatically remounted after successful repair')}: ${mounted.join(', ')}`,
        t('복구', 'Repair'), repairDirtyVolumes, { keepOpen: true });
      else await repairDirtyVolumes();
      break;
    }
    case 'register-protection':
      await applyProtection();
      break;
    case 'apply-protection':
      confirm(t('보호 규칙 일괄 적용', 'Apply protection rules'),
        t('저장소에 Defender 및 Windows Search 제외 규칙을 적용하고 NTFS 압축을 해제합니다. 관리자 승인이 필요해요.',
          'Applies Defender and Windows Search exclusions and disables NTFS compression in storage folders. Administrator approval is required.'),
        t('적용', 'Apply'), applyProtection, { keepOpen: true });
      break;
  }
}

export async function setVolumeHub(control: HTMLSelectElement): Promise<void> {
  const lock = storageActionKey('set-volume-hub', control.dataset.key ?? '');
  if (storageActionsInFlight.has(lock)) {
    control.value = control.querySelector<HTMLOptionElement>('option[selected]')?.value ?? '';
    toast(t('진행 중인 저장소 작업이 끝난 뒤 다시 시도해 주세요.', 'Wait for the active storage operation to finish.'), 'amber');
    return;
  }
  const volumeGuids: string[] = JSON.parse(control.dataset.guids!);
  const hubId = control.value || null;
  storageActionsInFlight.add(lock);
  try {
    if (desktop) {
      const next = await call<Config>('set_volume_hub_overrides', { volumeGuids, hubId });
      state.config.volume_hub_overrides = next.volume_hub_overrides;
    } else {
      const overrides = { ...state.config.volume_hub_overrides };
      for (const guid of volumeGuids) {
        const key = guid.trim().toLowerCase();
        if (hubId) overrides[key] = hubId;
        else delete overrides[key];
      }
      state.config.volume_hub_overrides = overrides;
    }
  } finally {
    storageActionsInFlight.delete(lock);
    render();
  }
}

export async function setHubWriteLimit(control: HTMLSelectElement): Promise<void> {
  const hubId = control.dataset.key!;
  const lock = storageActionKey('set-hub-write-limit', hubId);
  if (storageActionsInFlight.has(lock)) {
    control.value = String(hubWriteLimit(state.config.hub_write_limits?.[hubId]));
    toast(t('진행 중인 저장소 작업이 끝난 뒤 다시 시도해 주세요.', 'Wait for the active storage operation to finish.'), 'amber');
    return;
  }
  const limit = Number(control.value);
  storageActionsInFlight.add(lock);
  try {
    if (desktop) {
      const next = await call<Config>('set_hub_write_limit', { hubId, maxConcurrent: limit });
      state.config.hub_write_limits = next.hub_write_limits;
    } else {
      state.config.hub_write_limits = { ...state.config.hub_write_limits, [hubId]: limit };
    }
    toast(t(`이 허브의 동시 쓰기를 최대 ${limit}개로 설정했어요.`,
      `Concurrent writes on this hub are limited to ${limit}.`), 'emerald');
  } finally {
    storageActionsInFlight.delete(lock);
    render();
  }
}
