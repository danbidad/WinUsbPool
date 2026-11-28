import './styles.css';
import { call, desktop, on, windowAction } from './api';
import { badge, element, errorText, percent, size, toast } from './components';
import { chooseVolume, confirm, formatDialog, maintenanceDialog, removeDialog, scanDialog, showJob, switchDialog, wizard } from './dialogs';
import { previewConfig, previewDetail, previewHistory, previewVolumes } from './preview';
import { formattable, poolsView, volumesView } from './views/catalog';
import { renderDashboard, updateDashboard, type Dashboard } from './views/dashboard';
import { protectionView, settingsView } from './views/preferences';
import type { Config, Drain, Job, PoolDetail, Protection, Settings, Telemetry, Theme, View, Volume } from './types';

const initial: Config = {
  mount_root: '', backup_root: '', theme: 'dark', minimize_to_tray: true, launch_on_startup: false,
  pools: [], volume_registry: {},
};
let config = desktop ? initial : previewConfig;
let volumes: Volume[] = desktop ? [] : previewVolumes.filter(v => v.has_media);
let details = new Map<string, PoolDetail>();
const telemetry = new Map<string, Telemetry>();
const histories = new Map<string, Telemetry[]>();
const drains = new Map<string, Drain>();
const verification = new Map<string, string>();
let protection: Protection | undefined;
let view: View = 'dashboard';
let selected = desktop ? '' : previewConfig.pools[0].pool_id;
let showEmpty = false;
let paused = false;
let settingsDirty = false;
let detailRequest = 0;
let volumeRequest = 0;
let latestPathCheck = 0;
let pathTimer: number | undefined;
let refreshTimer: number | undefined;
let actionInFlight = false;

if (!desktop) {
  details.set(selected, previewDetail);
  histories.set(selected, previewHistory);
  telemetry.set(selected, previewHistory.at(-1)!);
}

function setTheme(theme: Theme): void {
  document.documentElement.dataset.theme = theme;
  element('themeToggleLabel').textContent = theme === 'dark' ? '라이트 모드' : '다크 모드';
  const moon = '<path d="M13.5 9.8A5.8 5.8 0 0 1 6.2 2.5a5.8 5.8 0 1 0 7.3 7.3Z" stroke="currentColor" stroke-width="1.4" stroke-linejoin="round"/>';
  const sun = '<circle cx="8" cy="8" r="3" stroke="currentColor" stroke-width="1.4"/><path d="M8 1v2m0 10v2M1 8h2m10 0h2M3 3l1.4 1.4m7.2 7.2L13 13m0-10-1.4 1.4m-7.2 7.2L3 13" stroke="currentColor" stroke-width="1.4"/>';
  element('themeIcon').innerHTML = theme === 'dark' ? sun : moon;
}

function dashboard(): Dashboard {
  return {
    pools: config.pools, selected, detail: details.get(selected), sample: telemetry.get(selected),
    history: histories.get(selected) ?? [], paused, drain: drains.get(selected), protection, volumes, preview: !desktop,
  };
}

function sidebar(): void {
  const data = dashboard();
  const pool = config.pools.find(pool => pool.pool_id === selected);
  const count = volumes.filter(v => v.has_media).length;
  const space = data.sample?.space ?? data.detail?.space;
  const raw = (space?.total_bytes ?? 0) + (space?.reserved_bytes ?? 0);
  const used = space ? Math.max(0, space.total_bytes - space.free_bytes) : undefined;
  const mounted = data.detail?.status === 'mounted';
  element('sbPoolName').textContent = pool?.name ?? '등록된 풀 없음';
  element('sbPoolStateText').textContent = data.sample?.faulted ? '연결 오류' :
    data.drain ? '드레인 중' : mounted ? '마운트 활성' : pool ? '오프라인' : '연결 대기';
  element('sbDrivePlate').textContent = pool?.mount_point ?? '—';
  element('sbDrivePlate').classList.toggle('is-offline', !mounted);
  element('sbBarUsed').style.width = `${percent(used ?? 0, raw)}%`;
  element('sbBarOp').style.width = `${percent(space?.reserved_bytes ?? 0, raw)}%`;
  element('sbCapUsed').textContent = size(used);
  element('sbCapTotal').textContent = `/ ${size(space?.total_bytes)}`;
  element('sbStageVal').textContent = size(data.sample?.pending_stage_bytes);
  element('sbMask').textContent = data.detail?.masking == null ? '—' : data.detail.masking ? '활성' : '해제';
  element('navDashBadge').textContent = mounted ? pool?.mount_point ?? 'ON' : 'OFF';
  element('navDashBadge').classList.toggle('nav-badge--ok', mounted);
  element('navVolBadge').textContent = String(count);
  element('navPoolBadge').textContent = String(config.pools.length);
  element('sbUsbCount').textContent = `${count}대`;
}

function render(preserveScroll = true): void {
  sidebar();
  const stage = element('stage');
  const top = preserveScroll ? stage.firstElementChild?.scrollTop ?? 0 : 0;
  const current = details.get(selected);
  const result = verification.get(selected);
  const markup = view === 'dashboard' ? renderDashboard(dashboard()) :
    view === 'volumes' ? volumesView(volumes, showEmpty, !desktop) :
    view === 'pools' ? poolsView(config.pools, selected, details, !desktop, result) :
    view === 'protection' ? protectionView(protection, current, !desktop, result) :
    settingsView(config, details, !desktop);
  stage.innerHTML = `<section class="view-pane is-active" aria-label="${view}">
    ${!desktop ? '<div class="preview-note">브라우저 미리보기 · 예시 데이터 · 장치 작업은 데스크톱 앱에서 실행해요.</div>' : ''}
    ${markup}</section>`;
  stage.firstElementChild?.scrollTo(0, top);
  if (view === 'dashboard') updateDashboard(dashboard());
  if (view === 'settings') validatePath(config.mount_root);
  for (const item of document.querySelectorAll<HTMLButtonElement>('[data-view]')) {
    const active = item.dataset.view === view;
    item.classList.toggle('is-active', active);
    if (active) item.setAttribute('aria-current', 'page');
    else item.removeAttribute('aria-current');
  }
}

function renderAfterRefresh(): void {
  if (view === 'settings' && settingsDirty) sidebar();
  else render();
}

function validatePath(path: string): void {
  if (!desktop) return;
  const seq = ++latestPathCheck;
  window.clearTimeout(pathTimer);
  const status = document.getElementById('ntfsBadge');
  if (!status) return;
  status.textContent = 'NTFS 확인 중…';
  pathTimer = window.setTimeout(async () => {
    try {
      await call<void>('validate_mount_root', { path });
      if (seq === latestPathCheck) status.innerHTML = badge('NTFS 확인', 'emerald');
    } catch (err) {
      if (seq === latestPathCheck) {
        status.textContent = errorText(err);
        status.className = 'inline-error';
      }
    }
  }, 200);
}

async function refreshDetails(): Promise<void> {
  if (!desktop) return;
  const seq = ++detailRequest;
  const next = await call<Config>('get_config');
  const results = await Promise.all(next.pools.map(p => call<PoolDetail>('get_pool_detail', { poolId: p.pool_id })));
  if (seq !== detailRequest) return;
  config = next;
  setTheme(next.theme);
  details = new Map(results.map(result => [result.pool.pool_id, result]));
  if (!next.pools.some(p => p.pool_id === selected)) selected = next.pools[0]?.pool_id ?? '';
  for (const [id, current] of details) {
    if (current.status !== 'mounted') telemetry.delete(id);
    if (current.status === 'offline') histories.delete(id);
  }
  renderAfterRefresh();
}

async function refreshVolumes(): Promise<void> {
  if (!desktop) {
    volumes = showEmpty ? previewVolumes : previewVolumes.filter(v => v.has_media);
    render();
    return;
  }
  const seq = ++volumeRequest;
  const next = await call<Volume[]>('list_volumes', { includeEmptyReaders: showEmpty });
  if (seq !== volumeRequest) return;
  volumes = next;
  if (view === 'volumes' || view === 'dashboard') render();
  else sidebar();
}

async function refreshProtection(): Promise<void> {
  if (!desktop) return;
  protection = await call<Protection>('inspect_protection');
  if (view === 'protection' || view === 'dashboard') render();
}

function report(error: unknown): void {
  const message = errorText(error);
  element('jobStatus').textContent = message;
  toast(message, 'coral');
}

async function refresh(): Promise<void> {
  const results = await Promise.allSettled([refreshDetails(), refreshVolumes()]);
  for (const result of results) if (result.status === 'rejected') report(result.reason);
}

function selectPool(id: string): void {
  selected = id;
  render();
}

function navigate(next: View): void {
  if (view === next) return;
  view = next;
  settingsDirty = false;
  render(false);
  if (view === 'protection' && !protection) void refreshProtection().catch(report);
}

async function save(settings: Settings): Promise<void> {
  config = desktop ? await call<Config>('save_config', { settings }) : { ...config, ...settings };
  setTheme(config.theme);
  settingsDirty = false;
  render();
}

async function action(name: string, key: string): Promise<void> {
  const pool = details.get(key || selected);
  const v = volumes.find(volume => volume.volume_guid === key);
  const offlinePools = config.pools.filter(p => {
    const detail = details.get(p.pool_id);
    return detail?.status === 'offline' && !detail.error;
  });
  switch (name) {
    case 'go': navigate(key as View); break;
    case 'select-pool': selectPool(key); break;
    case 'pause': paused = !paused; render(); break;
    case 'theme': {
      const draft = view === 'settings' && settingsDirty ? document.querySelector<HTMLFormElement>('#settingsForm') : null;
      if (draft) {
        config = desktop ? await call<Config>('save_config', { settings: { ...config, theme: key } }) :
          { ...config, theme: key as Theme };
        setTheme(config.theme);
        for (const control of draft.querySelectorAll<HTMLButtonElement>('[data-action=theme]'))
          control.classList.toggle('btn--primary', control.dataset.key === key);
      } else await save({ ...config, theme: key as Theme });
      break;
    }
    case 'toggle-empty': showEmpty = !showEmpty; await refreshVolumes(); break;
    case 'refresh-volumes': await refreshVolumes(); break;
    case 'refresh-protection': await refreshProtection(); break;
    case 'mount':
      await call('mount_pool', { poolId: key });
      toast('풀을 마운트했어요.', 'emerald');
      await refreshDetails();
      break;
    case 'unmount':
      if (view !== 'dashboard') {
        selected = key;
        navigate('dashboard');
      }
      try {
        await call('unmount_pool', { poolId: key, fastMode: false });
        toast('풀을 언마운트했어요.', 'emerald');
      } finally {
        await refreshDetails();
      }
      break;
    case 'explore': await call('open_in_explorer', { poolId: key }); break;
    case 'scan': await scanDialog(refresh); break;
    case 'new-pool':
      await wizard(config, volumes, refresh, p => { selected = p.pool_id; });
      break;
    case 'folder':
    case 'restore':
      if (v) switchDialog(v, name === 'folder', refresh);
      break;
    case 'format':
      if (v) await formatDialog(v, config, [], undefined, refresh);
      break;
    case 'add':
    case 'add-to-pool':
      if (!offlinePools.length) {
        toast('사용 가능한 오프라인 풀을 먼저 준비해 주세요.', 'amber');
        break;
      }
      if (name === 'add' && v) await formatDialog(v, config, offlinePools, selected, refresh);
      else chooseVolume(volumes.filter(formattable), volume => formatDialog(volume, config, offlinePools, key, refresh));
      break;
    case 'remove': {
      const current = details.get(selected);
      if (current) removeDialog(current, Number(key), refresh);
      break;
    }
    case 'rebalance':
    case 'verify':
      if (pool) maintenanceDialog(pool, name === 'verify', refresh, message => verification.set(pool.pool.pool_id, message));
      break;
    case 'unregister':
      if (pool) confirm('풀 등록 해제', `${pool.pool.name}을 앱 목록에서 제거해요. 저장된 데이터는 유지돼요.`, '등록 해제', async () => {
        await call('unregister_pool', { poolId: key });
        await refresh();
      });
      break;
    case 'apply-protection':
      confirm('보호 규칙 일괄 적용', '저장소 폴더에 Defender 및 Windows Search 제외 규칙을 추가해요. 관리자 승인이 필요해요.',
        '적용', async () => {
          protection = await call<Protection>('apply_protection');
          render();
          toast('보호 상태를 새로 조회했어요.', 'emerald');
        });
      break;
    case 'copy-path':
    case 'copy-all': {
      const text = name === 'copy-path' ? key : protection?.backend_paths.map(p => p.path).join('\r\n') ?? '';
      if (text) {
        await navigator.clipboard.writeText(text);
        toast('제외 경로를 복사했어요.');
      }
      break;
    }
    case 'exit': await call('exit_app'); break;
  }
}

document.addEventListener('click', event => {
  if (!(event.target instanceof Element)) return;
  const control = event.target.closest<HTMLButtonElement>('button');
  if (!control || control.disabled) return;
  const { view: nav, action: name, key = '', window: command } = control.dataset;
  if (nav) return navigate(nav as View);
  if (command) {
    void windowAction(command).catch(report);
    return;
  }
  if (name === 'cancel-job') {
    control.disabled = true;
    void call('cancel_job', { jobId: key }).then(() => {
      element('jobStatus').textContent = '취소 요청을 보냈어요.';
    }).catch(report);
    return;
  }
  if (!name || actionInFlight) return;
  actionInFlight = true;
  void action(name, key).catch(report).finally(() => { actionInFlight = false; });
});

element('themeToggleBtn').addEventListener('click', () => {
  void action('theme', config.theme === 'dark' ? 'light' : 'dark').catch(report);
});
document.addEventListener('change', event => {
  if (event.target instanceof HTMLSelectElement && event.target.id === 'dashboardPoolSelect') selectPool(event.target.value);
});
document.addEventListener('input', event => {
  if (event.target instanceof HTMLInputElement && event.target.form?.id === 'settingsForm') {
    settingsDirty = true;
    if (event.target.name === 'mount_root') validatePath(event.target.value);
  }
});
document.addEventListener('submit', event => {
  if (!(event.target instanceof HTMLFormElement) || event.target.id !== 'settingsForm') return;
  event.preventDefault();
  const data = new FormData(event.target);
  void save({
    mount_root: String(data.get('mount_root') ?? '').trim(),
    backup_root: String(data.get('backup_root') ?? '').trim(), theme: config.theme,
    minimize_to_tray: data.has('minimize_to_tray'), launch_on_startup: data.has('launch_on_startup'),
  }).then(() => toast('설정을 저장했어요.', 'emerald')).catch(report);
});

function queueRefresh(): void {
  window.clearTimeout(refreshTimer);
  refreshTimer = window.setTimeout(() => { void refresh(); }, 120);
}

async function connect(): Promise<void> {
  await Promise.all([
    on<Telemetry>('pool://telemetry', sample => {
      if (drains.has(sample.pool_id)) return;
      telemetry.set(sample.pool_id, sample);
      if (!paused) {
        const points = histories.get(sample.pool_id) ?? [];
        points.push(sample);
        if (points.length > 60) points.shift();
        histories.set(sample.pool_id, points);
      }
      if (sample.pool_id === selected) {
        sidebar();
        if (view === 'dashboard') updateDashboard(dashboard());
      }
    }),
    on<Drain>('pool://drain-progress', drain => {
      if (drain.done) {
        drains.delete(drain.pool_id);
        queueRefresh();
      } else {
        drains.set(drain.pool_id, drain);
        telemetry.delete(drain.pool_id);
        element('jobStatus').textContent = `${drain.phase} · ${size(drain.remaining_bytes)}`;
      }
      if (view === 'dashboard' && selected === drain.pool_id) updateDashboard(dashboard());
      if (drain.done) element('jobStatus').textContent = '드레인 작업 종료';
    }),
    on<Job>('job://progress', job => {
      element('jobStatus').textContent = job.phase;
      showJob(job);
    }),
    on('pool://changed', queueRefresh),
    on<string>('usb://devices-changed', event => {
      const message = event === 'Arrival' ? 'USB 장치 연결 감지' : event === 'Removed' ? 'USB 장치 분리 감지' : '볼륨 변경 감지';
      element('hotplugStatus').textContent = message;
      queueRefresh();
    }),
    on<string>('pool://fault', id => report(`${config.pools.find(p => p.pool_id === id)?.name ?? id} · USB 멤버 연결 또는 I/O 오류`)),
    on<string>('app://error', report),
  ]);
  await refresh();
  void refreshProtection().catch(report);
}

element('connection').textContent = desktop ? 'WinFsp · 로컬 백엔드' : '브라우저 미리보기';
element('hotplugStatus').textContent = desktop ? 'USB 장치 감시' : '예시 데이터';
for (const windowButton of document.querySelectorAll<HTMLButtonElement>('[data-window]')) windowButton.disabled = !desktop;
setTheme(config.theme);
render(false);
if (desktop) void connect().catch(report);
