import './styles.css';
import { call, desktop, on, windowAction } from './api';
import { badge, element, errorText, html, poolStatus, protectionIssues, size, toast } from './components';
import { activityMarkup, builder, closeChoice, confirm, formatDialog, formatPoolDialog, info, maintenanceDialog, mergeDiskDialog,
  poolSettingsDialog, rebuildMetadataDialog, replaceMemberDialog, reviewPool, scanDialog, showJob, showResultDialog, showUpdateProgress,
  switchDialog, unregisterDialog,
  updateBuilder, updateDialogInfo, updatesDialog } from './dialogs';
import { languageOptions, setLocale, t, themeOptions } from './i18n';
import { previewBenchmarks, previewConfig, previewDetails, previewHistory, previewProtection, previewTelemetry, previewVolumes,
  runPreviewBenchmark } from './preview';
import { benchmarkable, hubWriteLimit, volumeName, volumesView } from './views/catalog';
import { renderCreatePoolDashboard, renderDashboard, renderProtectionBanner, updateDashboard, updateThroughput, type Dashboard } from './views/dashboard';
import { protectionView, settingsView } from './views/preferences';
import type { ChkdskBatchSummary, Config, Drain, Job, Language, LogEntry, PoolDetail, PoolSnapshot, Protection, RegisteredPool, Settings, Telemetry, Theme, Throughput,
  UpdateProgressEvent, View, Volume, VolumeBenchmarkProgress, VolumeBenchmarkResult, VolumeBenchmarkRun } from './types';

const previewParams = new URLSearchParams(location.search);
const emptyPreview = !desktop && previewParams.has('empty');
const forcedPreviewExpiry = !desktop && previewParams.has('expired');
let currentVersion = '—';
let validUntil = desktop ? '—' : __VALID_UNTIL__;
let reportedExpired = false;
let expired = forcedPreviewExpiry || (!desktop && localTodayYmd() > validUntil);
const removeMembership = (volume: Volume) => ({ ...volume, pool_membership: null });
const browserVolumes = emptyPreview ? previewVolumes.map(removeMembership) : previewVolumes;
const initial: Config = {
  pool_root: '', mount_root: '', backup_root: '', theme: 'system', language: 'auto', close_action: 'ask',
  launch_on_startup: false, backup_metadata_on_unmount: false, auto_backup_metadata_while_mounted: false,
  pools: [], volume_registry: {},
};
let config = desktop ? initial : { ...previewConfig, pools: emptyPreview ? [] : previewConfig.pools };
let volumes: Volume[] = desktop ? [] : browserVolumes.filter(v => v.has_media);
const benchmarkResults = new Map<string, VolumeBenchmarkResult>();
let benchmarkRun: VolumeBenchmarkRun | undefined;
let previewBenchmarkAbort: AbortController | undefined;
if (!desktop) storeBenchmarks(previewBenchmarks);
let letters = desktop ? [] : ['Z', 'Y', 'X', 'W'].filter(letter => !config.pools.some(p => p.mount_point === letter + ':'));
let details = new Map<string, PoolDetail>();
const telemetry = new Map<string, Telemetry>();
const histories = new Map<string, Throughput[]>();
const drains = new Map<string, Drain>();
let logs: LogEntry[] = [];
let protection: Protection | undefined = desktop ? undefined : previewProtection;
let protectionRequest = 0;
let protectionApplying = false;
let chkdskRunning = false;
let winfspError: string | null = null;
let systemLanguage = navigator.language;
let view: View = 'dashboard';
let selected = config.pools[0]?.pool_id ?? '';
let creatingPool = false;
let showEmpty = false;
let pausedHistories: Map<string, Throughput[]> | undefined;
let settingsDirty = false;
let configReady = !desktop;
let detailRequest = 0;
let volumeRequest = 0;
const pathTimers = new Map<string, number>();
const pathChecks = new Map<string, number>();
let refreshTimer: number | undefined;
const storageActions = new Set([
  'mount', 'unmount', 'unmount-all', 'scan', 'folder', 'restore', 'format', 'merge-disk',
  'replace-member', 'reset-assignment', 'delete-usbpool', 'compact', 'resync', 'backup-meta', 'verify', 'rebuild-metadata', 'format-pool', 'unregister', 'apply-protection',
  'register-protection', 'repair-dirty-volumes', 'toggle-hub-power',
]);
let storageActionInFlight = false;
let savingSettings = false;
const media = matchMedia('(prefers-color-scheme: dark)');
const diagnosticsDialog = element<HTMLDialogElement>('diagnostics');
const stage = element('stage');

function localTodayYmd(): string {
  const now = new Date();
  return [String(now.getFullYear()).padStart(4, '0'), now.getMonth() + 1, now.getDate()]
    .map(value => String(value).padStart(2, '0')).join('-');
}

function expiryMessage(): string {
  return t(
    `사용 기한(${validUntil})이 종료되었습니다. 업데이트 버튼을 눌러 새 버전을 확인해 주세요.`,
    `The usage period (${validUntil}) has expired. Click Updates to check for a new version.`,
  );
}

function refreshExpiry(): void {
  const next = forcedPreviewExpiry || reportedExpired || (validUntil !== '—' && localTodayYmd() > validUntil);
  if (next === expired) return;
  expired = next;
  const updatesOpen = updateDialogInfo({ currentVersion, validUntil, expired });
  if (expired) {
    const menu = document.getElementById('poolActionMenu');
    if (menu) setPoolMenuOpen(menu, false);
    for (const id of ['confirmDialog', 'dialog', 'diagnostics']) {
      if (id === 'dialog' && updatesOpen) continue;
      const dialog = element<HTMLDialogElement>(id);
      if (dialog.open) dialog.close();
    }
  }
  render(false, !expired);
  if (expired) {
    stage.scrollTo(0, 0);
    stage.closest('.frame')?.scrollTo(0, 0);
  }
}

function disableControls(container: HTMLElement): void {
  for (const control of container.querySelectorAll<HTMLButtonElement | HTMLInputElement | HTMLSelectElement>('button, input, select')) {
    control.disabled = true;
  }
}

if (!desktop && !emptyPreview) {
  details = new Map(previewDetails.map(detail => [detail.pool.pool_id, detail]));
  histories.set(selected, previewHistory);
  telemetry.set(selected, previewTelemetry);
}

function applyTheme(): void {
  document.documentElement.dataset.theme = config.theme === 'system' ? (media.matches ? 'dark' : 'light') : config.theme;
}
media.addEventListener('change', applyTheme);

function draftForm(id: string): HTMLFormElement | null {
  return document.querySelector<HTMLFormElement>('#' + id);
}

const navigationIcons: Record<View, string> = {
  dashboard: '<path d="M3 15V9m5 6V4m5 11v-4m5 4V6"/>',
  volumes: '<rect x="5" y="6" width="10" height="12" rx="2"/><path d="M7 6V2h6v4m-4 5h2"/>',
  settings: '<circle cx="10" cy="10" r="3"/><path d="M10 2v2m0 12v2M2 10h2m12 0h2M4 4l2 2m8 8 2 2m0-12-2 2m-8 8-2 2"/>',
};

function shell(): void {
  const names: Record<View, string> = {
    dashboard: t('대시보드', 'Dashboard'), volumes: t('USB 볼륨', 'USB volumes'), settings: t('설정', 'Settings'),
  };
  const navigation = element('navigation');
  if (navigation.dataset.locale !== document.documentElement.lang) {
    navigation.dataset.locale = document.documentElement.lang;
    navigation.innerHTML = (Object.keys(names) as View[]).map(key => `<button type="button" data-view="${key}" aria-label="${names[key]}" title="${names[key]}">
      <span class="icon" aria-hidden="true"><svg viewBox="0 0 20 20">${navigationIcons[key]}</svg></span>
      <span class="nav-caption">${names[key]}</span></button>`).join('');
    navigation.setAttribute('aria-label', t('주 탐색', 'Main navigation'));
  }
  for (const item of navigation.querySelectorAll<HTMLButtonElement>('button')) {
    if (item.dataset.view === view) item.setAttribute('aria-current', 'page');
    else item.removeAttribute('aria-current');
  }
  const theme = element<HTMLSelectElement>('theme');
  theme.innerHTML = themeOptions(config.theme);
  theme.setAttribute('aria-label', t('테마', 'Theme'));
  const language = element<HTMLSelectElement>('language');
  language.innerHTML = languageOptions(config.language);
  language.setAttribute('aria-label', t('언어', 'Language'));
  element('validityLabel').textContent = t('사용 기한', 'Valid until');
  const validity = element('validity');
  validity.textContent = validUntil;
  validity.classList.toggle('is-expired', expired);
  validity.closest('.release-info')?.classList.toggle('is-expired', expired);
  element('updateLabel').textContent = t('업데이트', 'Updates');
  const expiredBanner = element('expiredBanner');
  const message = expired ? expiryMessage() : '';
  expiredBanner.hidden = !expired;
  if (expiredBanner.textContent !== message) expiredBanner.textContent = message;
  if (expired) document.documentElement.dataset.expired = 'true';
  else delete document.documentElement.dataset.expired;
  navigation.inert = stage.inert = expired;
  theme.disabled = language.disabled = element<HTMLButtonElement>('quitApp').disabled = expired;
  if (expired) disableControls(navigation);
  else for (const control of navigation.querySelectorAll('button')) control.disabled = false;
  const preview = element('previewNote');
  preview.hidden = desktop;
  preview.textContent = t('브라우저 미리보기 · 장치 작업은 데스크톱 앱에서 실행', 'Browser preview · device operations run in the desktop app');
  element('diagnosticsTitle').textContent = t('보호 및 진단', 'Protection and diagnostics');
  element('diagnosticsClose').textContent = t('닫기', 'Close');
  element('quitApp').textContent = t('완전 종료', 'Quit app');
  element('quitApp').title = t('모든 풀을 안전하게 언마운트하고 앱을 종료합니다.', 'Safely unmount all pools and quit the app.');
  const labels = [t('최소화', 'Minimize'), t('최대화 또는 복원', 'Maximize or restore'), t('닫기', 'Close')];
  document.querySelectorAll<HTMLButtonElement>('[data-window]').forEach((control, i) => {
    control.title = labels[i];
    control.setAttribute('aria-label', labels[i]);
  });
}

function snapshot(id: string): PoolSnapshot {
  return { detail: details.get(id), sample: telemetry.get(id), drain: drains.get(id) };
}

function dashboard(): Dashboard {
  return {
    pools: config.pools, selected, snapshot, ...snapshot(selected),
    history: (pausedHistories ?? histories).get(selected) ?? [], paused: !!pausedHistories, volumes, preview: !desktop, winfspError,
    protection, protectionApplying, chkdskRunning,
  };
}

function selectRegisteredPool(pool: RegisteredPool): void {
  selected = pool.pool_id;
  creatingPool = false;
}

function positionPoolMenu(menu: HTMLElement): void {
  const anchor = menu.parentElement?.getBoundingClientRect();
  const frame = menu.closest('.frame')?.getBoundingClientRect();
  if (!anchor || !frame) return;
  const above = anchor.top - frame.top;
  const below = frame.bottom - anchor.bottom;
  const gap = 5;
  const opensUp = menu.scrollHeight + gap + 2 > below && above > below;
  menu.classList.toggle('opens-up', opensUp);
  menu.style.maxHeight = `${Math.max(0, (opensUp ? above : below) - gap)}px`;
}

function setPoolMenuOpen(menu: HTMLElement, open: boolean, restoreFocus = false): void {
  menu.hidden = !open;
  if (open) positionPoolMenu(menu);
  const trigger = menu.parentElement?.querySelector<HTMLButtonElement>('.pool-menu-trigger');
  trigger?.setAttribute('aria-expanded', String(open));
  if (restoreFocus) trigger?.focus({ preventScroll: true });
}

function render(focusHeading = false, preserveDraft = true): void {
  shell();
  const oldBuilder = draftForm('builderForm');
  const draft = preserveDraft && oldBuilder ? new FormData(oldBuilder) : undefined;
  if (draft && oldBuilder?.querySelector('details[open]')) draft.set('advanced-open', '');
  const focusedMenu = stage.querySelector<HTMLElement>('#poolActionMenu:focus-within');
  if (focusedMenu) setPoolMenuOpen(focusedMenu, false, !expired && !focusHeading);
  const current = document.activeElement;
  const focus = !focusHeading && current instanceof HTMLElement && stage.contains(current)
    ? { id: current.id, name: current.getAttribute('name'), value: current instanceof HTMLInputElement ? current.value : null,
      type: current.getAttribute('type'), action: current.dataset.action, key: current.dataset.key,
      guid: current.dataset.guid } : null;
  if (view === 'dashboard') {
    const data = dashboard();
    stage.innerHTML = !configReady ? `<p role="status">${t('풀 상태를 확인 중이에요…', 'Checking pool status…')}</p>`
      : config.pools.length && !creatingPool ? renderDashboard(data)
      : renderCreatePoolDashboard(builder(config, volumes, letters, !desktop, draft), config.pools.length > 0, data);
    updateDashboard(data);
    updateThroughput(data);
    const creation = draftForm('builderForm');
    if (creation) updateBuilder(creation, volumes);
  } else if (view === 'volumes') {
    const comparisonScroll = stage.querySelector('.benchmark-table-wrap')?.scrollLeft ?? 0;
    stage.innerHTML = volumesView(volumes, showEmpty, !desktop, config.pools, snapshot,
      config.hub_external_power ?? {}, config.hub_write_limits ?? {}, config.volume_hub_overrides ?? {},
      benchmarkResults, benchmarkRun);
    stage.querySelector('.benchmark-table-wrap')?.scrollTo(comparisonScroll, 0);
  } else {
    const old = draftForm('settingsForm');
    const values = preserveDraft && settingsDirty && old ? new FormData(old) : null;
    stage.innerHTML = settingsView(config, !desktop);
    const next = draftForm('settingsForm')!;
    if (values) {
      for (const item of next.elements) {
        if (item instanceof HTMLInputElement && item.type === 'checkbox') item.checked = values.has(item.name);
        else if ((item instanceof HTMLInputElement || item instanceof HTMLSelectElement) && !['theme', 'language'].includes(item.name)) {
          item.value = String(values.get(item.name) ?? '');
        }
      }
    }
    const data = new FormData(next);
    validatePath('poolRootBadge', String(data.get('pool_root') ?? ''));
    validatePath('ntfsBadge', String(data.get('mount_root') ?? ''));
  }
  if (expired) {
    disableControls(stage);
    return;
  }
  if (focusHeading) {
    const heading = stage.querySelector('h1') ?? stage;
    heading.tabIndex = -1;
    heading.focus();
    stage.closest('.frame')?.scrollTo(0, 0);
  } else if (focus) {
    const matchValue = focus.type === 'checkbox' || focus.type === 'radio';
    const next = [...stage.querySelectorAll<HTMLElement>('button, input, select, summary, [tabindex="0"]')].find(item =>
      (focus.id && item.id === focus.id) ||
      (focus.name && item.getAttribute('name') === focus.name &&
        (!matchValue || focus.value === (item as HTMLInputElement).value)) ||
      (focus.action && item.dataset.action === focus.action && item.dataset.key === focus.key && item.dataset.guid === focus.guid) ||
      (current?.tagName === 'SUMMARY' && item.tagName === 'SUMMARY'));
    next?.focus({ preventScroll: true });
  }
}

function validatePath(badgeId: 'ntfsBadge' | 'poolRootBadge', path: string): void {
  if (!desktop || expired) return;
  const seq = (pathChecks.get(badgeId) ?? 0) + 1;
  pathChecks.set(badgeId, seq);
  window.clearTimeout(pathTimers.get(badgeId));
  const status = document.getElementById(badgeId);
  if (!status) return;
  status.textContent = t('NTFS 확인 중…', 'Checking for NTFS…');
  pathTimers.set(badgeId, window.setTimeout(async () => {
    if (expired) return;
    try {
      await call<void>('validate_mount_root', { path });
      if (seq === pathChecks.get(badgeId)) status.innerHTML = badge(t('NTFS 확인', 'NTFS confirmed'), 'emerald');
    } catch (error) {
      if (seq === pathChecks.get(badgeId)) status.textContent = errorText(error);
    }
  }, 200));
}

function renderDiagnostics(): void {
  const current = details.get(selected);
  element('diagnosticsBody').innerHTML = protectionView(
    protection, current, !desktop,
  );
}

async function refreshDetails(): Promise<void> {
  if (!desktop) return;
  const seq = ++detailRequest;
  const previousHubPower = config.hub_external_power;
  const previousHubWriteLimits = config.hub_write_limits;
  const previousHubOverrides = config.volume_hub_overrides;
  const next = await call<Config>('get_config');
  const results = await Promise.all(next.pools.map(async p => {
    try {
      return await call<PoolDetail>('get_pool_detail', { poolId: p.pool_id });
    } catch (error) {
      return { ...details.get(p.pool_id), pool: p, error: errorText(error), space: null } satisfies PoolDetail;
    }
  }));
  if (seq !== detailRequest) return;
  config = {
    ...next,
    hub_external_power: previousHubPower === config.hub_external_power ? next.hub_external_power : config.hub_external_power,
    hub_write_limits: previousHubWriteLimits === config.hub_write_limits ? next.hub_write_limits : config.hub_write_limits,
    volume_hub_overrides: previousHubOverrides === config.volume_hub_overrides
      ? next.volume_hub_overrides : config.volume_hub_overrides,
  };
  configReady = true;
  setLocale(next.language, systemLanguage);
  applyTheme();
  details = new Map(results.map(result => [result.pool.pool_id, result]));
  if (!next.pools.some(p => p.pool_id === selected)) selected = next.pools[0]?.pool_id ?? '';
  for (const id of new Set([...telemetry.keys(), ...histories.keys()])) {
    const current = details.get(id);
    if (current?.status !== 'mounted' && !drains.has(id)) telemetry.delete(id);
    if (!current || current.status === 'offline') {
      histories.delete(id);
      pausedHistories?.delete(id);
    }
  }
  render();
  if (diagnosticsDialog.open) renderDiagnostics();
}

async function refreshVolumes(): Promise<void> {
  if (!desktop) {
    volumes = showEmpty ? browserVolumes : browserVolumes.filter(v => v.has_media);
    render();
    return;
  }
  const seq = ++volumeRequest;
  const [next, available] = await Promise.all([
    call<Volume[]>('list_volumes', { includeEmptyReaders: showEmpty }), call<string[]>('get_available_drive_letters'),
  ]);
  if (seq !== volumeRequest) return;
  volumes = next;
  letters = [...available].reverse();
  if (view !== 'settings') render();
  if (diagnosticsDialog.open) renderDiagnostics();
  try {
    const saved = await call<VolumeBenchmarkResult[]>('list_volume_benchmarks');
    if (seq === volumeRequest && storeBenchmarks(saved) && view === 'volumes') render();
  } catch (error) {
    if (seq === volumeRequest) {
      report(t(`벤치마크 결과를 불러오지 못했어요. ${errorText(error)}`, `Could not load benchmark results. ${errorText(error)}`));
    }
  }
}

function storeBenchmarks(results: VolumeBenchmarkResult[]): boolean {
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

function updateBenchmark(progress: VolumeBenchmarkProgress): void {
  const run = benchmarkRun;
  if (!run || (run.progress && run.progress.run_id !== progress.run_id)) return;
  if (progress.result) storeBenchmarks([progress.result]);
  run.progress = progress;
  if (progress.stage === 'error' && progress.error) {
    const label = progress.label || progress.volume_guid;
    report(`${label} · ${progress.error}`);
  }
  if (view === 'volumes') {
    render();
    const status = document.getElementById('benchmarkProgressText');
    if (status && progress.stage !== 'error') {
      element('jobStatus').textContent = status.innerText.trim();
    }
  }
}

async function runBenchmark(key?: string): Promise<void> {
  if (benchmarkRun) return;
  const targets = volumes.filter(volume => benchmarkable(volume) && (key === undefined || volume.volume_guid === key));
  if (!targets.length) return;
  const volumeGuids = targets.map(volume => volume.volume_guid);
  const run: VolumeBenchmarkRun = { volumeGuids, stopping: false };
  benchmarkRun = run;
  if (!desktop) previewBenchmarkAbort = new AbortController();
  render();
  try {
    const results = previewBenchmarkAbort
      ? await runPreviewBenchmark(targets, previewBenchmarkAbort.signal, updateBenchmark)
      : await call<VolumeBenchmarkResult[]>('benchmark_volumes', { volumeGuids });
    storeBenchmarks(results);
  } finally {
    if (run.progress?.stage === 'cancelled') {
      toast(t('벤치마크를 중지했어요.', 'Benchmark stopped.'), 'amber');
    }
    benchmarkRun = undefined;
    previewBenchmarkAbort = undefined;
    if (view === 'volumes') render();
  }
}

async function stopBenchmark(): Promise<void> {
  const run = benchmarkRun;
  if (!run || run.stopping) return;
  run.stopping = true;
  render();
  try {
    if (previewBenchmarkAbort) previewBenchmarkAbort.abort();
    else await call<void>('cancel_volume_benchmark');
  } catch (error) {
    run.stopping = false;
    if (benchmarkRun === run && view === 'volumes') render();
    throw error;
  }
}

function syncProtectionBanner(): void {
  const banner = view === 'dashboard' ? document.getElementById('protectionBanner') : null;
  if (!banner) return;
  const focused = document.activeElement;
  const focusedAction = focused instanceof HTMLButtonElement && banner.contains(focused) ? focused.dataset.action : undefined;
  banner.outerHTML = renderProtectionBanner(protection, !desktop, protectionApplying, chkdskRunning);
  if (expired) disableControls(element('protectionBanner'));
  if (focusedAction) {
    const buttons = [...element('protectionBanner').querySelectorAll<HTMLButtonElement>('button:enabled')];
    (buttons.find(button => button.dataset.action === focusedAction) ?? buttons[0])?.focus({ preventScroll: true });
  }
}

async function refreshProtection(): Promise<void> {
  if (!desktop || protectionApplying || chkdskRunning) return;
  const request = ++protectionRequest;
  try {
    const next = await call<Protection>('inspect_protection');
    if (request !== protectionRequest) return;
    protection = next;
  } catch (error) {
    if (request === protectionRequest) throw error;
    return;
  }
  syncProtectionBanner();
  if (diagnosticsDialog.open) renderDiagnostics();
}

async function applyProtection(): Promise<void> {
  if (!desktop || protectionApplying || chkdskRunning) return;
  protectionRequest++;
  protectionApplying = true;
  syncProtectionBanner();
  try {
    const next = await call<Protection>('apply_protection');
    protection = next;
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
    protectionApplying = false;
    syncProtectionBanner();
    if (diagnosticsDialog.open) renderDiagnostics();
  }
}

async function repairDirtyVolumes(): Promise<void> {
  if (!desktop || chkdskRunning || protectionApplying) return;
  protectionRequest++;
  chkdskRunning = true;
  syncProtectionBanner();
  const completedTitle = t('USB 파일시스템 복구 완료', 'USB filesystem repair completed');
  const failedTitle = t('USB 파일시스템 복구 실패', 'USB filesystem repair failed');
  try {
    const summary = await call<ChkdskBatchSummary>('repair_dirty_volumes');
    protection = summary.protection;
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
    chkdskRunning = false;
    syncProtectionBanner();
    if (diagnosticsDialog.open) renderDiagnostics();
    await refreshDetails().catch(() => {});
    await refreshVolumes().catch(() => {});
  }
}

function report(error: unknown, persistent = false): void {
  const message = errorText(error);
  element('jobStatus').textContent = message;
  toast(message, 'coral', persistent);
}

async function refresh(): Promise<void> {
  const results = await Promise.allSettled([refreshDetails(), refreshVolumes(), refreshProtection()]);
  for (const result of results) if (result.status === 'rejected') report(result.reason);
}

async function save(settings: Settings, preserveDraft: boolean): Promise<void> {
  if (savingSettings) return;
  savingSettings = true;
  detailRequest++;
  try {
    config = desktop ? await call<Config>('save_config', { settings }) : { ...config, ...settings };
    detailRequest++;
    setLocale(config.language, systemLanguage);
    applyTheme();
    if (!preserveDraft) settingsDirty = false;
    render();
    if (diagnosticsDialog.open) renderDiagnostics();
    void refreshProtection().catch(report);
  } finally {
    savingSettings = false;
  }
}

async function action(name: string, key: string): Promise<void> {
  const pool = details.get(key || selected);
  const volume = volumes.find(v => v.volume_guid === key);
  switch (name) {
    case 'exit-app': await call('exit_app'); break;
    case 'select-pool': selected = key; render(); break;
    case 'new-pool':
      creatingPool = true;
      render(true, false);
      await refreshVolumes();
      break;
    case 'cancel-create':
      creatingPool = false;
      render(true, false);
      break;
    case 'pause':
      pausedHistories = pausedHistories ? undefined : new Map([...histories].map(([id, points]) => [id, [...points]]));
      render();
      break;
    case 'updates':
      updatesDialog({ currentVersion, validUntil, expired, desktop });
      break;
    case 'activity':
      info(t('작업 기록', 'Activity'), `<div id="activityEntries">${activityMarkup(logs)}</div>`);
      break;
    case 'diagnostics':
      renderDiagnostics();
      diagnosticsDialog.showModal();
      element('diagnosticsClose').focus();
      await refreshProtection();
      break;
    case 'toggle-empty': showEmpty = !showEmpty; await refreshVolumes(); break;
    case 'toggle-hub-power': {
      const current = Boolean(config.hub_external_power?.[key]);
      const next = !current;
      if (desktop) {
        config = await call<Config>('set_hub_external_power', { hubId: key, powered: next });
        const limit = hubWriteLimit(config.hub_write_limits?.[key]);
        toast(next
          ? t('허브 별도 전원 공급을 켰어요. 이 허브의 동시 쓰기 제한을 해제했어요.', 'External hub power enabled. Concurrent write limit removed for this hub.')
          : t(`허브 별도 전원 공급을 껐어요. 이 허브의 동시 쓰기를 최대 ${limit}개로 제한해요.`, `External hub power disabled. Concurrent writes on this hub are limited to ${limit}.`), 'emerald');
      } else {
        config.hub_external_power = { ...config.hub_external_power, [key]: next };
      }
      render();
      break;
    }
    case 'refresh-volumes': await refreshVolumes(); break;
    case 'benchmark-volume': await runBenchmark(key); break;
    case 'benchmark-all': if (benchmarkRun) await stopBenchmark(); else await runBenchmark(); break;
    case 'refresh-protection': await refreshProtection(); break;
    case 'mount':
      try {
        await call('mount_pool', { poolId: key });
        toast(t('풀을 마운트했어요.', 'Pool mounted.'), 'emerald');
      } finally {
        await refreshDetails();
      }
      break;
    case 'unmount':
      try {
        await call('unmount_pool', { poolId: key, fastMode: false });
        toast(t('풀을 언마운트했어요.', 'Pool unmounted.'), 'emerald');
      } finally {
        await refreshDetails();
      }
      break;
    case 'unmount-all':
      if (!desktop) break;
      try {
        await call('unmount_all_pools', { fastMode: false });
        toast(t('모든 풀을 안전하게 언마운트했어요.', 'All pools safely unmounted.'), 'emerald');
      } finally {
        await refreshDetails().catch(report);
      }
      break;
    case 'pool-settings': {
      const target = config.pools.find(p => p.pool_id === (key || selected));
      const detail = target ? details.get(target.pool_id) : undefined;
      if (!target || drains.has(target.pool_id) || (detail?.status !== 'offline' && detail?.status !== 'mounted')) break;
      poolSettingsDialog(target, letters, !desktop, detail.status === 'mounted', detail.reserve_percent);
      break;
    }
    case 'scan': if (desktop) await scanDialog(refresh, selectRegisteredPool); else info(t('기존 풀 스캔', 'Scan for existing pools'),
      `<p>${t('데스크톱 앱에서 연결된 USB를 스캔할 수 있어요.', 'Use the desktop app to scan connected USB devices.')}</p>`); break;
    case 'folder':
    case 'restore': {
      const membership = volume?.pool_membership;
      if (membership && config.pools.some(p => p.pool_id === membership.pool_id) &&
        (drains.has(membership.pool_id) || details.get(membership.pool_id)?.status !== 'offline')) {
        toast(t('소속 풀을 먼저 안전 언마운트해 주세요.', 'Safely unmount the owning pool first.'), 'amber');
        return;
      }
      if (volume) switchDialog(volume, name === 'folder', refresh);
      break;
    }
    case 'format':
      if (volume) formatDialog(volume, config, refresh);
      break;
    case 'reset-assignment': {
      const membership = volume?.pool_membership;
      if (!desktop || !volume || !membership) break;
      const title = t('할당 해제', 'Release assignment');
      if (config.pools.some(p => p.pool_id === membership.pool_id)) {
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
      const diskVolumes = volumes.filter(v => v.disk_number === diskNumber);
      if (!diskVolumes.some(v => v.can_merge_disk_format)) {
        toast(t('디스크 상태가 바뀌었어요. 볼륨 목록을 새로 고쳐요.', 'Disk status changed. Refreshing the volume list.'), 'amber');
        void refreshVolumes().catch(report);
      }
      await mergeDiskDialog(diskNumber, diskVolumes, config, refresh);
      break;
    }
    case 'replace-member':
      if (pool?.status === 'offline' && pool.raid_mode === 'raid5') replaceMemberDialog(pool, volumes, refresh);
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
      const target = config.pools.find(p => p.pool_id === (key || selected));
      if (!desktop || !target || drains.has(target.pool_id) || poolStatus(snapshot(target.pool_id)) !== 'offline') break;
      formatPoolDialog(target, refresh);
      break;
    }
    case 'unregister':
      if (pool) unregisterDialog(pool, refresh);
      break;
    case 'repair-dirty-volumes': {
      const dirty = protection?.dirty_volumes ?? [];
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

// Capture before dialog handlers and native link or form actions.
for (const type of ['click', 'change', 'input', 'submit']) {
  document.addEventListener(type, event => {
    refreshExpiry();
    if (!expired) return;
    if (type === 'click' && event.target instanceof Element &&
      event.target.closest('#updateLabel, .win-controls button[data-window], #dialog [data-dialog-close]')) return;
    event.preventDefault();
    event.stopImmediatePropagation();
  }, { capture: true });
}

document.addEventListener('click', event => {
  if (!(event.target instanceof Element)) return;
  const control = event.target.closest<HTMLButtonElement>('button');
  const menu = document.getElementById('poolActionMenu');
  if (menu && control?.dataset.action === 'toggle-pool-menu' && !control.disabled) {
    setPoolMenuOpen(menu, menu.hidden);
    if (!menu.hidden) menu.querySelector<HTMLButtonElement>('.pool-menu-item:enabled')?.focus();
    return;
  }
  if (menu && !menu.hidden) {
    const menuItem = !!control && !control.disabled && menu.contains(control);
    if (menuItem || !event.target.closest('.pool-menu-wrap')) setPoolMenuOpen(menu, false, menuItem);
  }
  if (!control || control.disabled) return;
  const { view: nav, action: name, key = '', window: command } = control.dataset;
  if (nav) {
    if (view !== nav || creatingPool) {
      view = nav as View;
      creatingPool = false;
      settingsDirty = false;
      render(true, false);
    }
    return;
  }
  if (command) {
    void windowAction(command).catch(report);
    return;
  }
  if (name === 'cancel-job') {
    control.disabled = true;
    void call('cancel_job', { jobId: key }).then(() => {
      element('jobStatus').textContent = t('취소를 요청했어요.', 'Cancellation requested.');
    }).catch(error => {
      control.disabled = false;
      report(error);
    });
    return;
  }
  if (!name) return;
  const storageAction = storageActions.has(name);
  if (storageAction && storageActionInFlight) {
    toast(t('진행 중인 저장소 작업이 끝난 뒤 다시 시도해 주세요.', 'Wait for the active storage operation to finish.'), 'amber');
    return;
  }
  if (storageAction) storageActionInFlight = true;
  void action(name, key).catch(error => report(error, name === 'mount')).finally(() => {
    if (storageAction) storageActionInFlight = false;
  });
});

document.addEventListener('keydown', event => {
  const { key, target } = event;
  if (key !== 'Escape' && key !== 'ArrowDown' && key !== 'ArrowUp') return;
  refreshExpiry();
  const menu = document.getElementById('poolActionMenu');
  if (expired || !menu) return;
  if (key === 'Escape') {
    if (menu.hidden) return;
    event.preventDefault();
    setPoolMenuOpen(menu, false, true);
    return;
  }
  if (!(target instanceof Element) || !target.closest('.pool-menu-wrap')) return;
  const items = [...menu.querySelectorAll<HTMLButtonElement>('.pool-menu-item:enabled')];
  if (!items.length) return;
  event.preventDefault();
  if (menu.hidden) setPoolMenuOpen(menu, true);
  const current = items.findIndex(item => item === target);
  const next = key === 'ArrowDown' ? (current + 1) % items.length : (current <= 0 ? items.length - 1 : current - 1);
  items[next].focus();
});

document.addEventListener('focusout', event => {
  if (!(event.target instanceof Element)) return;
  const wrap = event.target.closest('.pool-menu-wrap');
  if (!wrap || (event.relatedTarget instanceof Node && wrap.contains(event.relatedTarget))) return;
  const menu = wrap.querySelector<HTMLElement>('#poolActionMenu:not([hidden])');
  if (menu) setPoolMenuOpen(menu, false);
});

window.addEventListener('resize', () => {
  const menu = document.querySelector<HTMLElement>('#poolActionMenu:not([hidden])');
  if (menu) positionPoolMenu(menu);
});

element('diagnosticsClose').addEventListener('click', () => diagnosticsDialog.close());

async function setVolumeHub(control: HTMLSelectElement): Promise<void> {
  if (storageActionInFlight) {
    control.value = control.querySelector<HTMLOptionElement>('option[selected]')?.value ?? '';
    toast(t('진행 중인 저장소 작업이 끝난 뒤 다시 시도해 주세요.', 'Wait for the active storage operation to finish.'), 'amber');
    return;
  }
  const volumeGuids: string[] = JSON.parse(control.dataset.guids!);
  const hubId = control.value || null;
  storageActionInFlight = true;
  try {
    if (desktop) {
      const next = await call<Config>('set_volume_hub_overrides', { volumeGuids, hubId });
      config.volume_hub_overrides = next.volume_hub_overrides;
    } else {
      const overrides = { ...config.volume_hub_overrides };
      for (const guid of volumeGuids) {
        const key = guid.trim().toLowerCase();
        if (hubId) overrides[key] = hubId;
        else delete overrides[key];
      }
      config.volume_hub_overrides = overrides;
    }
  } finally {
    storageActionInFlight = false;
    render();
  }
}

async function setHubWriteLimit(control: HTMLSelectElement): Promise<void> {
  const hubId = control.dataset.key!;
  if (storageActionInFlight) {
    control.value = String(hubWriteLimit(config.hub_write_limits?.[hubId]));
    toast(t('진행 중인 저장소 작업이 끝난 뒤 다시 시도해 주세요.', 'Wait for the active storage operation to finish.'), 'amber');
    return;
  }
  const limit = Number(control.value);
  storageActionInFlight = true;
  try {
    if (desktop) {
      const next = await call<Config>('set_hub_write_limit', { hubId, maxConcurrent: limit });
      config.hub_write_limits = next.hub_write_limits;
    } else {
      config.hub_write_limits = { ...config.hub_write_limits, [hubId]: limit };
    }
    toast(t(`이 허브의 동시 쓰기를 최대 ${limit}개로 설정했어요.`,
      `Concurrent writes on this hub are limited to ${limit}.`), 'emerald');
  } finally {
    storageActionInFlight = false;
    render();
  }
}

document.addEventListener('change', event => {
  const control = event.target;
  if ((control instanceof HTMLInputElement || control instanceof HTMLSelectElement) && control.form?.id === 'builderForm') {
    updateBuilder(control.form, volumes);
    element('builderError').textContent = '';
  }
  if (!(control instanceof HTMLSelectElement)) return;
  if (control.dataset.action === 'set-hub-write-limit') {
    void setHubWriteLimit(control).catch(report);
    return;
  }
  if (control.dataset.action === 'set-volume-hub') {
    void setVolumeHub(control).catch(error => report(error));
    return;
  }
  const theme = control.id === 'theme' || control.id === 'settingsTheme';
  if (theme || control.id === 'language' || control.id === 'settingsLanguage') {
    const next = theme ? { ...config, theme: control.value as Theme } : { ...config, language: control.value as Language };
    void save(next, true).catch(error => {
      shell();
      const settingsTheme = document.querySelector<HTMLSelectElement>('#settingsTheme');
      const settingsLanguage = document.querySelector<HTMLSelectElement>('#settingsLanguage');
      if (settingsTheme) settingsTheme.value = config.theme;
      if (settingsLanguage) settingsLanguage.value = config.language;
      report(error);
    });
  }
});

document.addEventListener('input', event => {
  const control = event.target;
  if (!(control instanceof HTMLInputElement || control instanceof HTMLSelectElement)) return;
  if (control.form?.id === 'settingsForm' && !['theme', 'language'].includes(control.name)) {
    settingsDirty = true;
    if (control.name === 'mount_root') validatePath('ntfsBadge', control.value);
    else if (control.name === 'pool_root') validatePath('poolRootBadge', control.value);
  }
  if (control.form?.id === 'builderForm') {
    updateBuilder(control.form, volumes);
    element('builderError').textContent = '';
  }
});

document.addEventListener('submit', event => {
  const form = event.target;
  if (!(form instanceof HTMLFormElement)) return;
  const data = new FormData(form);
  if (form.id === 'builderForm') {
    event.preventDefault();
    if (!desktop || storageActionInFlight) return;
    const errorRegion = form.querySelector<HTMLElement>('#builderError')!;
    errorRegion.textContent = '';
    try {
      reviewPool(data, config, volumes, refresh, selectRegisteredPool);
    } catch (error) {
      errorRegion.textContent = errorText(error);
    }
  } else if (form.id === 'settingsForm') {
    event.preventDefault();
    if (!desktop) return;
    void save({
      pool_root: String(data.get('pool_root') ?? '').trim(),
      mount_root: String(data.get('mount_root') ?? '').trim(),
      backup_root: String(data.get('backup_root') ?? '').trim(),
      theme: config.theme, language: config.language, close_action: data.get('close_action') as Settings['close_action'],
      launch_on_startup: data.has('launch_on_startup'),
      backup_metadata_on_unmount: data.has('backup_metadata_on_unmount'),
      auto_backup_metadata_while_mounted: data.has('auto_backup_metadata_while_mounted'),
    }, false).then(() => toast(t('설정을 저장했어요.', 'Settings saved.'), 'emerald')).catch(report);
  }
});

function queueRefresh(): void {
  window.clearTimeout(refreshTimer);
  refreshTimer = window.setTimeout(() => { void refresh(); }, 120);
}

async function connect(): Promise<void> {
  await Promise.all([
    on<Telemetry>('pool://telemetry', sample => {
      if (drains.has(sample.pool_id) || details.get(sample.pool_id)?.status === 'draining') return;
      const previous = poolStatus(snapshot(sample.pool_id));
      telemetry.set(sample.pool_id, sample);
      const showPoolDashboard = view === 'dashboard' && !creatingPool;
      if ((showPoolDashboard || view === 'volumes') && config.pools.some(p => p.pool_id === sample.pool_id) &&
        previous !== poolStatus(snapshot(sample.pool_id))) {
        render();
      } else if (showPoolDashboard) {
        updateDashboard(dashboard(), sample.pool_id);
      }
    }),
    on<Throughput>('pool://throughput', sample => {
      if (drains.has(sample.pool_id) || details.get(sample.pool_id)?.status === 'draining') return;
      const points = histories.get(sample.pool_id) ?? [];
      points.push(sample);
      if (points.length > 60) points.shift();
      histories.set(sample.pool_id, points);
      if (view === 'dashboard' && !creatingPool && !pausedHistories && sample.pool_id === selected) {
        updateThroughput(dashboard());
      }
    }),
    on<Drain>('pool://drain-progress', drain => {
      const id = drain.pool_id;
      const first = !drains.has(id);
      if (first || drain.done) detailRequest++;
      if (drain.done) {
        drains.delete(id);
        telemetry.delete(id);
        histories.delete(id);
        pausedHistories?.delete(id);
        const detail = details.get(id);
        if (detail) details.set(id, { ...detail, status: 'offline', faulted: false });
        element('jobStatus').textContent = drain.phase;
        queueRefresh();
      } else {
        drains.set(id, drain);
        element('jobStatus').textContent = `${drain.phase} · ${size(drain.remaining_bytes)}`;
      }
      const showPoolDashboard = view === 'dashboard' && !creatingPool;
      if ((showPoolDashboard || view === 'volumes') && (first || drain.done)) {
        render();
      } else if (showPoolDashboard) {
        updateDashboard(dashboard(), id);
        if (expired) disableControls(stage);
      }
      if ((first || drain.done) && diagnosticsDialog.open) renderDiagnostics();
    }),
    on<Job>('job://progress', job => {
      element('jobStatus').textContent = job.phase;
      showJob(job);
    }),
    on('pool://changed', queueRefresh),
    on('usb://devices-changed', queueRefresh),
    on<VolumeBenchmarkProgress>('volume://benchmark-progress', updateBenchmark),
    on<{ pool_id: string; message: string }>('pool://fault', payload => {
      const detail = details.get(payload.pool_id);
      if (detail?.status === 'mounted') {
        details.set(payload.pool_id, { ...detail, faulted: true, error: payload.message });
      }
      report(payload.message);
      if (view === 'dashboard' && !creatingPool) render();
    }),
    on<string>('app://error', report),
    on<UpdateProgressEvent>('app://update-progress', showUpdateProgress),
    on('app://close-requested', closeChoice),
    on<LogEntry>('app://log', log => {
      logs.push(log);
      if (logs.length > 500) logs.shift();
      const list = document.getElementById('activityEntries');
      if (list) list.innerHTML = activityMarkup(logs);
    }),
  ]);
  const startup = await Promise.allSettled([
    call<{ version: string; build_time: string; valid_until: string; expired: boolean; system_language: string; winfsp_error: string | null }>('get_app_info').then(app => {
      setBrandMeta(app.version, app.build_time);
      systemLanguage = app.system_language;
      winfspError = app.winfsp_error;
      validUntil = app.valid_until;
      reportedExpired = app.expired;
      refreshExpiry();
      updateDialogInfo({ currentVersion, validUntil, expired });
      shell();
    }),
    call<LogEntry[]>('get_logs').then(current => { logs = current; }),
  ]);
  for (const result of startup) if (result.status === 'rejected') report(result.reason);
  await refresh();
}

function setBrandMeta(version: string, buildTime: string) {
  currentVersion = version;
  const versionText = 'v' + version;
  element('version').textContent = versionText;
  element('buildTime').textContent = buildTime;
}

document.querySelector<HTMLElement>('.win-controls')!.hidden = !desktop;
element('quitApp').hidden = !desktop;
setLocale(config.language, systemLanguage);
applyTheme();
render();
window.setInterval(refreshExpiry, 1000);
if (desktop) void connect().catch(report);
else void import('../../src-tauri/tauri.conf.json').then(({ default: metadata }) => {
  setBrandMeta(metadata.version, __BUILD_TIME__);
  updateDialogInfo({ currentVersion, validUntil, expired });
});
