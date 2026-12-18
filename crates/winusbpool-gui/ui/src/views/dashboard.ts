import { badge, button, driveBadge, effectiveDefenderExcluded, empty, header, html, ntfsCompressionBadge, percent, poolBadge, poolStatus, protectionCoverage, protectionIssues, size } from '../components';
import { t } from '../i18n';
import { volumeName, volumePaths } from './catalog';
import type { Drain, PoolSnapshot, Protection, RegisteredPool, Space, Telemetry, Volume } from '../types';

export type Dashboard = PoolSnapshot & {
  pools: RegisteredPool[];
  selected: string;
  snapshot: (id: string) => PoolSnapshot;
  history: Telemetry[];
  paused: boolean;
  volumes: Volume[];
  preview: boolean;
  winfspError: string | null;
  protection?: Protection;
  protectionApplying: boolean;
  chkdskRunning: boolean;
};

const activity = () => button(t('작업 기록', 'Activity'), 'activity', '', 'mini');

const scan = () => button(t('기존 풀 스캔', 'Scan for existing pools'), 'scan');
const autoMount = (pool: RegisteredPool) => pool.auto_mount
  ? `<span class="auto-pill">${t('자동 마운트', 'Auto-mount')}</span>` : '';

function raidBadge(pool: RegisteredPool, detail: PoolSnapshot['detail']): string {
  const version = detail?.format_version ? ' · v' + detail.format_version : '';
  switch (detail?.raid_mode ?? pool.raid_mode) {
    case 'raid0': return badge('RAID 0' + version);
    case 'raid5': return badge('RAID 5' + version);
    default: return badge(t('RAID 설정 정보 없음', 'RAID configuration unavailable'));
  }
}

function poolMenuItem(label: string, action: string, key: string, disabled = false, danger = false): string {
  return `<button type="button" role="menuitem" class="pool-menu-item${danger ? ' danger' : ''}"
    data-action="${action}" data-key="${html(key)}" tabindex="-1" ${disabled ? 'disabled' : ''}>${html(label)}</button>`;
}

function volumeReason(reason: string): string {
  const reasons: Record<string, string> = {
    dirty_bit: t('볼륨 오류 플래그(dirty bit) 감지', 'Volume dirty bit set'),
    scan_needed: t('검사 필요', 'Scan needed'),
    spot_fix_needed: t('부분 복구 필요', 'Spot fix needed'),
    full_repair_needed: t('전체 복구 필요', 'Full repair needed'),
    unhealthy: t('비정상 상태', 'Unhealthy'),
    warning: t('경고 상태', 'Warning'),
  };
  return reasons[reason] ?? reason;
}
export function renderProtectionBanner(protection: Protection | undefined, preview: boolean, applying: boolean, chkdskRunning = false): string {
  const dirtyVolumes = protection?.dirty_volumes ?? [];
  const hasDirty = dirtyVolumes.length > 0;
  const { unregistered, defenderUnverified, defenderUnverifiedPaths } = protectionIssues(protection);
  const thirdParty = protection?.antivirus_products.filter(p => !p.is_defender) ?? [];
  const searchInactive = protection?.search_enabled === false;
  const defenderInactive = protection?.defender_realtime_enabled === false;
  const defenderMissing = (path: Protection['backend_paths'][number]) =>
    !defenderInactive && effectiveDefenderExcluded(protection, path) === false;
  const hasExclusionMissing = unregistered.some(path => path.search_excluded === false || defenderMissing(path));
  const hasCompressed = unregistered.some(path => path.ntfs_compressed === true);
  const needsExclusions = hasExclusionMissing || defenderUnverified;
  const needsProtection = needsExclusions || hasCompressed;
  const warning = needsProtection || thirdParty.length > 0 || hasDirty;
  const action = hasCompressed && needsExclusions
    ? (applying ? t('보호 규칙 적용 중…', 'Applying protection rules…') : t('보호 규칙 적용', 'Apply protection rules'))
    : hasCompressed
      ? (applying ? t('NTFS 압축 해제 중…', 'Disabling NTFS compression…') : t('NTFS 압축 해제', 'Disable NTFS compression'))
      : (applying ? t('등록 중…', 'Registering…') : t('제외 경로 등록', 'Register exclusions'));
  const missingMessage = hasExclusionMissing && hasCompressed
    ? t('다음 경로에서 누락된 제외 규칙을 등록하거나 NTFS 압축을 해제해야 합니다.',
      'Register missing exclusions or disable NTFS compression as indicated for each path below.')
    : hasCompressed
      ? t('다음 경로의 NTFS 압축을 해제해야 합니다.', 'Disable NTFS compression for the following paths.')
      : t('다음 경로를 Windows 제외 목록에 등록해야 합니다.', 'Register the following paths as Windows exclusions.');
  const paths = protection?.backend_paths ?? [];
  const avNames = thirdParty.map(p =>
    p.active ? p.display_name : `${p.display_name} (${t('비활성', 'Inactive')})`).join(', ');
  const status = (coverage: boolean | null, offLabel?: string) => {
    if (!protection) return badge(t('확인 중', 'Checking'));
    if (offLabel) return badge(offLabel);
    if (coverage === true) return badge(t('예외 등록됨', 'Exclusion registered'), 'emerald');
    if (coverage === false) return badge(t('예외 미등록', 'Exclusion missing'), 'amber');
    return badge(t('확인 불가', 'Unknown'));
  };
  const notes = [
    [t('USB 파일시스템', 'USB filesystem'), protection?.volume_health_error],
    ['Windows Search', searchInactive ? undefined : protection?.search_error],
    ['Windows Defender', defenderInactive ? undefined : protection?.defender_error],
  ].filter(([, message]) => message);

  return `<section id="protectionBanner" class="protection-banner${warning ? ' is-warning' : ''}" aria-label="${t('저장소 보호 상태', 'Storage protection status')}">
    <div class="protection-banner-head">
      <div class="protection-checks" role="status">
        <span class="protection-check">Windows Search ${status(protectionCoverage(protection, 'search_excluded'),
          searchInactive ? t('서비스 꺼짐', 'Off') : undefined)}</span>
        <span class="protection-check">Windows Defender ${status(protectionCoverage(protection, 'defender_excluded'),
          defenderInactive ? t('실시간 꺼짐', 'Off') : undefined)}</span>
        <span class="protection-check">${t('NTFS 압축', 'NTFS compression')} ${protection
          ? ntfsCompressionBadge(protectionCoverage(protection, 'ntfs_uncompressed')) : badge(t('확인 중', 'Checking'))}</span>
        <span class="protection-check">${t('USB 파일시스템', 'USB filesystem')} ${hasDirty
          ? badge(t(`chkdsk 필요 (${dirtyVolumes.length})`, `chkdsk needed (${dirtyVolumes.length})`), 'amber')
          : protection?.volume_health_checked === true || (preview && protection?.volume_health_checked === undefined)
            ? badge(t('정상', 'Healthy'), 'emerald')
            : protection?.volume_health_error
              ? badge(t('확인 불가', 'Unknown'))
              : badge(t('확인 중', 'Checking'))}</span>
        ${thirdParty.length ? `<span class="protection-check">${t('서드파티 AV', 'Third-party AV')} ${badge(avNames, 'amber')}</span>` : ''}
      </div>
      <div class="actions">
        ${hasDirty ? button(chkdskRunning ? t('chkdsk 복구 중…', 'Running chkdsk…') : t('chkdsk 자동 복구', 'Repair with chkdsk'), 'repair-dirty-volumes', '', 'mini primary', preview || applying || chkdskRunning) : ''}
        ${needsProtection ? button(action, 'register-protection', '', 'mini primary', preview || applying || chkdskRunning) : ''}
        ${button(t('상세 진단', 'Details'), 'diagnostics', '', 'mini')}
      </div>
    </div>
    ${hasDirty ? `<div class="protection-warning">
      <p>${t('다음 USB 멤버 볼륨에 파일시스템 검사(chkdsk)가 필요합니다. 버튼을 누르면 관리자 권한(UAC)으로 자동 검사·복구를 실행합니다.', 'The following USB member volumes need a filesystem check (chkdsk). Click the button to run automatic repair with administrator privileges (UAC).')}</p>
      <ul class="protection-missing-list">${dirtyVolumes.map(m => `<li>${html(m.label || t(`USB 멤버 ${m.member_id + 1}`, `USB member ${m.member_id + 1}`))} #${m.member_id + 1} · ${html(m.pool_name)} · ${html(m.drive_letter ? `${m.drive_letter}:` : m.filesystem)} · ${html(volumeReason(m.reason_code))}</li>`).join('')}</ul>
      ${dirtyVolumes.some(m => m.is_pool_mounted) ? `<p>${t('실행 시 마운트된 풀은 먼저 안전 언마운트되며, 정상 복구 후 자동으로 다시 마운트됩니다.', 'Mounted pools will be safely unmounted first and automatically remounted after a successful repair.')}</p>` : ''}
    </div>` : ''}
    ${thirdParty.length ? `<div class="protection-warning">
      <p>${t(
        `서드파티 안티바이러스(${html(avNames)})가 감지되었습니다. 해당 백신 설정에서 아래 경로를 검사 예외로 직접 등록해 주세요.`,
        `Third-party antivirus detected (${html(avNames)}). Add the following paths to your antivirus exclusions manually.`)}</p>
      ${paths.length ? `<ul class="protection-missing-list">${paths.map(path =>
        `<li><span class="path">${html(path.path)}</span></li>`).join('')}</ul>` : ''}
    </div>` : ''}
    ${unregistered.length ? `<div class="protection-warning">
      <p>${missingMessage}</p>
      <ul class="protection-missing-list">${unregistered.map(path => {
        const missing = [
          path.search_excluded === false ? 'Search' : '',
          defenderMissing(path) ? 'Defender' : '',
          path.ntfs_compressed === true ? t('NTFS 압축', 'NTFS compression') : '',
        ].filter(Boolean).join(' · ');
        return `<li><span class="path">${html(path.path)}</span> <span class="small">${missing}</span></li>`;
      }).join('')}</ul>
    </div>` : ''}
    ${defenderUnverified ? `<div class="protection-warning">
      <p>${t(
        '관리자 권한 없이 다음 경로의 Defender 제외 여부를 확인할 수 없습니다. 제외 경로를 등록해 주세요.',
        'Defender exclusions for the following paths could not be verified without administrator privileges. Register these paths.')}</p>
      <ul class="protection-missing-list">${defenderUnverifiedPaths.map(path =>
        `<li><span class="path">${html(path.path)}</span></li>`).join('')}</ul>
    </div>` : ''}
    ${notes.map(([service, message]) => `<p class="protection-note small muted">${service} · ${html(message)}</p>`).join('')}
  </section>`;
}

export function renderCreatePoolDashboard(builder: string, hasPools: boolean,
  { protection, preview, protectionApplying, chkdskRunning }: Pick<Dashboard, 'protection' | 'preview' | 'protectionApplying' | 'chkdskRunning'>): string {
  const description = t('USB를 선택해 풀을 만들거나 기존 풀을 검색하세요.', 'Select USB volumes to create a pool or scan for an existing pool.');
  if (!hasPools) return renderProtectionBanner(protection, preview, protectionApplying, chkdskRunning) +
    header(t('대시보드', 'Dashboard'), description, activity() + scan()) + builder;
  return button(t('← 대시보드로 돌아가기', '← Back to dashboard'), 'cancel-create', '', 'back-link') +
    header(t('새 풀 만들기', 'Create a pool'), description, scan()) + builder;
}

const poolSpace = ({ sample, detail }: PoolSnapshot) => sample?.space ?? detail?.space;
const usedBytes = (space: Space) => Math.max(0, space.total_bytes - space.free_bytes);
const speed = (value?: number | null): string =>
  value == null ? '—' : `${value.toFixed(value > 0 && value < 0.1 ? 2 : 1)} MB/s`;
const drainPercent = (drain: Drain) => drain.total_bytes
  ? percent(drain.total_bytes - drain.remaining_bytes, drain.total_bytes) : 100;

function mountedCount(data: Dashboard): number {
  return data.pools.filter(pool => {
    const { detail, drain } = data.snapshot(pool.pool_id);
    return detail?.status === 'mounted' && !drain;
  }).length;
}

function renderPoolStrip(data: Dashboard): string {
  return `<section class="pool-strip-section" aria-labelledby="registeredPools">
    <header class="strip-bar">
      <div class="strip-summary">
        <h2 id="registeredPools">${t('등록된 USB 풀', 'Registered USB pools')} (${data.pools.length})</h2>
        <span class="muted small mono" id="poolStripSummary"></span>
      </div>
      ${mountedCount(data) >= 2 ? button(t('모두 안전 언마운트', 'Safely unmount all'), 'unmount-all', '', 'mini', data.preview) : ''}
    </header>
    <div class="pool-strip">${data.pools.map(pool => {
      const id = pool.pool_id;
      const snapshot = data.snapshot(id);
      const status = poolStatus(snapshot);
      const isSelected = id === data.selected;
      const canUnmount = snapshot.detail?.status === 'mounted' && status !== 'draining';
      const quick = [
        canUnmount ? button(t('안전 언마운트', 'Safely unmount'), 'unmount', id, 'mini', data.preview) : '',
        status === 'offline' ? button(t('마운트', 'Mount'), 'mount', id, 'mini primary', data.preview || !!data.winfspError) : '',
        status === 'mounting' ? `<span class="pool-card-progress">${t('마운트 중…', 'Mounting…')}</span>` : '',
        status === 'draining' ? '<span class="pool-card-progress mono" data-drain-progress></span>' : '',
      ].join('');
      return `<article class="pool-card ${isSelected ? 'is-selected' : ''} ${status}" data-pool-id="${html(id)}">
        <div class="pool-card-top">
          ${driveBadge(pool, status)}
          <div class="pool-card-title">
            <button type="button" class="pool-card-select" data-action="select-pool" data-key="${html(id)}"
              aria-pressed="${isSelected}" aria-controls="poolWorkspace" title="${html(pool.name)}">${html(pool.name)}</button>
            <div class="pool-card-badges">${raidBadge(pool, snapshot.detail)}${poolBadge(status)}${autoMount(pool)}</div>
          </div>
        </div>
        <div class="pool-card-cap">
          <div class="pool-card-cap-row mono"><span data-capacity></span><span class="muted" data-free></span></div>
          <div class="track" aria-hidden="true"><span data-used-bar></span><span class="reserve"></span></div>
        </div>
        <div class="pool-card-foot"><span class="small muted" data-members></span><div class="pool-card-quick">${quick}</div></div>
      </article>`;
    }).join('')}
      <button type="button" class="pool-card-add" data-action="new-pool">
        <span class="add-circle" aria-hidden="true">+</span><span>${t('새 풀 만들기', 'Create a pool')}</span>
      </button>
    </div>
  </section>`;
}

export function renderDashboard(data: Dashboard): string {
  const { detail, volumes, selected, pools, preview, winfspError } = data;
  const pool = pools.find(entry => entry.pool_id === selected)!;
  const status = poolStatus(data);
  const mounted = status === 'mounted';
  const mounting = status === 'mounting';
  const draining = status === 'draining';
  const faulted = status === 'faulted';
  const offline = status === 'offline';
  const canEditSettings = !preview && !draining && !mounting && (detail?.status === 'offline' || detail?.status === 'mounted');
  const canUnmount = !draining && !mounting && detail?.status === 'mounted';
  const canRebuildMetadata = !!detail?.metadata_missing && detail.status === 'offline';
  const canMaintain = !preview && offline && !detail?.maintenance_pending;
  const menuLabel = t('풀 작업 메뉴', 'Pool actions');
  const members = poolSpace(data)?.members ?? [];
  const detectedVolumes = !members.length
    ? volumes.filter(volume => volume.pool_membership?.pool_id === pool.pool_id)
    : [];
  const branches = members.map(member => {
    const volume = volumes.find(v => v.pool_membership?.pool_id === pool.pool_id && v.pool_membership.member_id === member.member_id);
    const removing = member.state === 'removing';
    const missing = faulted && !volume && member.total_bytes === 0;
    return `<li data-member-id="${member.member_id}"><div class="device ${missing ? 'is-missing' : ''}"><span class="device-icon" aria-hidden="true">▤</span>
      <div><strong>${html(volume ? volumeName(volume) : t(`USB 멤버 ${member.member_id + 1}`, `USB member ${member.member_id + 1}`))}</strong>
        <span class="path muted">${html(volume ? volumePaths(volume).join(' · ') || member.root : member.root)}</span></div>
      <div class="device-meter">
        <div class="track" aria-hidden="true"><span></span><span class="reserve"></span></div>
        <span class="mono small muted" data-member-capacity></span></div>
      ${missing ? badge(t('장치 누락', 'Missing device'), 'coral') : removing ? badge(t('대피 재개 가능', 'Evacuation can resume'), 'amber') :
        volume ? badge(t('연결됨', 'Connected'), 'emerald') : badge(t('연결 확인', 'Check connection'), 'amber')}
      ${members.length > (detail?.raid_mode === 'raid5' ? 2 : 1) ? button(removing ? t('대피 계속', 'Resume evacuation') : t('멤버 제거', 'Remove member'),
        'remove', String(member.member_id), 'mini danger', !canMaintain) : ''}
    </div></li>`;
  }).join('');
  const detectedBranches = detectedVolumes.map(volume => `<li><div class="device">
    <span class="device-icon" aria-hidden="true">▤</span>
    <div><strong>${html(volumeName(volume))}</strong>
      <span class="path muted">${html(volumePaths(volume).join(' · ') || volume.volume_guid)}</span></div>
    ${badge(t('연결됨', 'Connected'), 'emerald')}
    ${button(t('멤버 제거', 'Remove member'), 'remove', String(volume.pool_membership?.member_id), 'mini danger',
      preview || detail?.status !== 'offline')}
  </div></li>`).join('');
  return renderProtectionBanner(data.protection, preview, data.protectionApplying, data.chkdskRunning) +
    header(t('대시보드', 'Dashboard'), t('여러 USB 풀의 연결 상태, 용량, 실시간 처리량을 한곳에서 관리하세요.',
    'Manage your USB pools, capacity, and live throughput in one place.'),
    scan() + button(t('+ 새 풀 만들기', '+ Create a pool'), 'new-pool', '', 'primary')) +
    renderPoolStrip(data) + `
    <div class="detail-workspace" id="poolWorkspace">
    <section class="panel tree-panel" aria-labelledby="poolTitle">
      <header class="pool-context-bar">
        <div class="pool-context-identity">
          ${driveBadge(pool, status)}
          <div class="pool-context-title">
            <div class="pool-context-title-row"><h2 id="poolTitle">${html(pool.name)}</h2>${raidBadge(pool, detail)}${poolBadge(status)}${autoMount(pool)}
              ${pool.mount_mode === 'network' ? badge(t('네트워크 드라이브', 'Network drive')) : ''}</div>
            <span class="pool-context-sub mono path">${html(pool.mount_point)}\\ · ${html(pool.compression)} · ${html(pool.cache_mode)}</span>
          </div>
        </div>
        <div class="actions pool-context-actions">
          ${button(canUnmount ? t('안전 언마운트', 'Safely unmount') : mounting ? t('마운트 중…', 'Mounting…') : t('마운트', 'Mount'),
            canUnmount ? 'unmount' : 'mount', selected, canUnmount || canRebuildMetadata ? '' : 'primary', preview || mounting || (!canUnmount && (!offline || !!winfspError || !!detail?.maintenance_pending)))}
          ${canRebuildMetadata ? button(t('메타데이터 재구성', 'Rebuild metadata'), 'rebuild-metadata', selected, 'primary', preview) : ''}
          <div class="pool-menu-wrap">
            <button type="button" class="button pool-menu-trigger" data-action="toggle-pool-menu"
              aria-haspopup="menu" aria-expanded="false" aria-controls="poolActionMenu"
              aria-label="${menuLabel}" title="${menuLabel}">⋯</button>
            <div class="pool-menu" id="poolActionMenu" role="menu" aria-label="${menuLabel}" hidden>
              ${poolMenuItem(t('풀 설정', 'Pool settings'), 'pool-settings', selected, !canEditSettings)}
              ${poolMenuItem(t('멤버 추가·교체', 'Add or replace member'), 'add-to-pool', selected, !canMaintain)}
              ${poolMenuItem(t('작업 기록', 'Activity'), 'activity', '')}
              ${poolMenuItem(t('무결성 검사', 'Verify integrity'), 'verify', selected, !canMaintain)}
              ${poolMenuItem(t('리밸런스', 'Rebalance'), 'rebalance', selected, !canMaintain)}
              ${detail?.maintenance_pending ? poolMenuItem(t('유지보수 재개', 'Resume maintenance'), 'resume-maintenance', selected, preview) : ''}
              <hr class="pool-menu-sep" role="separator">
              ${poolMenuItem(t('풀 포맷', 'Format pool'), 'format-pool', selected, !canMaintain, true)}
              ${poolMenuItem(t('등록 해제', 'Unregister'), 'unregister', selected,
                preview || draining || detail?.status !== 'offline' || !!detail?.maintenance_pending, true)}
            </div>
          </div>
        </div>
      </header>
      <div id="drainRegion"></div>
      ${mounting ? `<p class="pool-banner notice" role="status">${t('USB 멤버를 확인하고 풀을 마운트하고 있어요.', 'Checking USB members and mounting the pool.')}</p>` : ''}
      ${winfspError ? `<p class="pool-banner notice warning" role="alert">${t('WinFsp를 초기화할 수 없어요.', 'WinFsp could not initialize.')} ${html(winfspError)}</p>` : ''}
      ${faulted ? `<p class="pool-banner pool-error" role="alert">${html(detail?.error || t('USB 연결 또는 I/O 오류를 확인해 주세요.', 'Check the USB connection and I/O status.'))}</p>` : ''}
      <dl class="summary kpi-6" id="capacitySummary"></dl>
      <div class="section-bar"><h3>${t('멤버 USB', 'Member USB devices')}</h3></div>
      <div class="panel-body">
        ${branches || detectedBranches ? `<ul class="tree-branches">${branches || detectedBranches}</ul>`
          : empty(t('표시할 멤버 정보가 없어요.', 'Member details are unavailable.'))}
      </div>
    </section>
      <section class="panel chart-panel">
        <header class="panel-head"><div><h2>${t('읽기 및 쓰기 처리량', 'Read and write throughput')}</h2>
          <p class="muted small">${t('최근 60초', 'Last 60 seconds')} · MB/s</p></div>
          ${button(data.paused ? t('그래프 재개', 'Resume graph') : t('그래프 일시정지', 'Pause graph'), 'pause', '', 'mini', !mounted)}
        </header>
        <div class="panel-body">${mounted ? `<div class="chart-layout" role="img" aria-label="${t('최근 60초의 처리량 (MB/s)', 'Throughput during the past 60 seconds (MB/s)')}">
          <div class="chart-y" id="chartY" aria-hidden="true"></div>
          <svg class="chart-svg" id="scope" viewBox="0 0 600 160" preserveAspectRatio="none" aria-hidden="true"></svg>
          <div class="chart-x" aria-hidden="true">${[60, 50, 40, 30, 20, 10, 0].map((seconds, i) => `<span style="--tick:${i * 100 / 6}%">${seconds}s</span>`).join('')}</div>
          </div>
          <div class="legend">
            <span><i class="key" style="color:var(--read)"></i>${t('읽기', 'Read')}
              <strong class="mono legend-value" data-rate="read">—</strong></span>
            <span><i class="key" style="color:var(--write)"></i>${t('쓰기', 'Write')}
              <strong class="mono legend-value" data-rate="write">—</strong></span>
            <span><i class="key dashed" style="color:var(--transfer)"></i>${t('USB 쓰기', 'USB write')}
              <strong class="mono legend-value" data-rate="usb">—</strong></span>
          </div>` : empty(faulted ? t('장치 연결 또는 풀 오류를 해결하면 처리량을 표시합니다.',
            'Throughput is unavailable while the pool has a device or I/O error.') :
            t('풀을 마운트하면 처리량을 표시합니다.', 'Mount the pool to see throughput.'))}</div>
        <dl class="summary throughput-summary" id="throughputSummary"></dl>
      </section>
    </div>`;
}

function drawScope(scope: Element, history: Telemetry[]): void {
  const keys = ['read_mbps', 'write_mbps', 'destage_mbps'] as const;
  const palette = ['read', 'write', 'transfer'];
  const peak = Math.max(0.04, ...history.flatMap(entry => keys.map(key => entry[key])));
  const magnitude = 10 ** Math.floor(Math.log10(peak / 4));
  const step = Math.ceil(peak / (4 * magnitude)) * magnitude;
  const top = 4 * step;
  const ticks = Array.from({ length: 5 }, (_, i) => top - i * step);
  document.getElementById('chartY')!.innerHTML = ticks.map(value => `<span>${Number(value.toPrecision(6))}</span>`).join('');
  const gridY = ticks.map((_, i) => `<path d="M0 ${i * 40}H600"/>`).join('');
  const gridX = Array.from({ length: 7 }, (_, i) => `<path d="M${i * 100} 0V160"/>`).join('');
  const traces = keys.map((key, lane) => {
    const points = history.map((sample, i) => {
      const x = 600 - (history.length - 1 - i) * 600 / 59;
      return `${x.toFixed(1)},${(160 - 160 * sample[key] / top).toFixed(1)}`;
    });
    if (points.length === 1) points.unshift(`599,${points[0].split(',')[1]}`);
    return `<polyline points="${points.join(' ')}" fill="none" stroke="var(--${palette[lane]})"
      stroke-width="1.7" vector-effect="non-scaling-stroke" ${lane === 2 ? 'stroke-dasharray="6 4"' : ''}/>`;
  }).join('');
  scope.innerHTML = `<g class="scope-gridlines">${gridY}${gridX}</g>${traces}`;
}

function summary(values: Array<[string, string, string?]>): string {
  return values.map(([label, value, wide]) =>
    `<div${wide ? ` class="${wide}"` : ''}><dt>${label}</dt><dd>${value}</dd></div>`).join('');
}

function updatePoolStrip(data: Dashboard, changedPool?: string): void {
  const stripSummary = document.getElementById('poolStripSummary');
  if (!stripSummary) return;
  let free: number | undefined;
  for (const card of document.querySelectorAll<HTMLElement>('.pool-card[data-pool-id]')) {
    const id = card.dataset.poolId!;
    const snapshot = data.snapshot(id);
    const space = poolSpace(snapshot);
    if (space) free = (free ?? 0) + space.free_bytes;
    if (changedPool && changedPool !== id) continue;
    const used = space ? usedBytes(space) : undefined;
    const usedPercent = percent(used ?? 0, space?.total_bytes ?? 0);
    const reservePercent = space ? Math.min(100 - usedPercent,
      percent(space.reserved_bytes, space.physical_total_bytes + space.reserved_bytes)) : 0;
    card.querySelector('[data-capacity]')!.textContent = `${size(used)} / ${size(space?.total_bytes)}`;
    card.querySelector('[data-free]')!.textContent = t(`여유 ${size(space?.free_bytes)}`, `Free ${size(space?.free_bytes)}`);
    card.querySelector('[data-members]')!.textContent = t(`멤버 ${space?.members.length ?? '—'}대`, `${space?.members.length ?? '—'} members`);
    card.querySelector<HTMLElement>('[data-used-bar]')!.style.width = usedPercent + '%';
    card.querySelector<HTMLElement>('.reserve')!.style.width = reservePercent + '%';
    const progress = card.querySelector('[data-drain-progress]');
    if (progress) progress.textContent = snapshot.drain ? `${Math.floor(drainPercent(snapshot.drain))}%` : '—';
  }
  const mounted = mountedCount(data);
  stripSummary.textContent = t(`${mounted}개 마운트됨 · 총 가용 ${size(free)}`, `${mounted} mounted · ${size(free)} total free`);
}

export function updateDashboard(data: Dashboard, changedPool?: string): void {
  updatePoolStrip(data, changedPool);
  if (changedPool && changedPool !== data.selected) return;
  const capacity = document.getElementById('capacitySummary');
  const throughput = document.getElementById('throughputSummary');
  const region = document.getElementById('drainRegion');
  if (!capacity || !throughput || !region) return;
  const { sample, detail, drain } = data;
  const rates = {
    read: speed(sample?.read_mbps),
    write: speed(sample?.write_mbps),
    usb: speed(sample?.destage_mbps),
  };
  for (const [key, value] of Object.entries(rates)) {
    const legendValue = document.querySelector(`.legend [data-rate="${key}"]`);
    if (legendValue) legendValue.textContent = value;
  }
  const pool = data.pools.find(entry => entry.pool_id === data.selected);
  const ramOnly = sample ? sample.stage_cache_cap_bytes === 0 : pool?.cache_mb === 0;
  const ramCache = sample
    ? `${size(sample.ram_dirty_bytes + sample.ram_tail_bytes + sample.ram_clean_bytes)} / ${size(sample.ram_cache_cap_bytes)}`
    : pool ? `${pool.ram_cache_mb} MiB` : '—';
  const diskCache = ramOnly ? t('RAM 전용 (비활성)', 'RAM-only (disabled)')
    : sample ? `${size(sample.pending_stage_bytes)} / ${size(sample.stage_cache_cap_bytes)}`
    : pool ? `${pool.cache_mb} MiB` : '—';
  const space = poolSpace(data);
  for (const member of space?.members ?? []) {
    const row = document.querySelector(`#poolWorkspace [data-member-id="${member.member_id}"]`);
    if (!row) continue;
    const [usedBar, reserveBar] = row.querySelectorAll<HTMLElement>('.track span');
    const used = percent(member.total_bytes - member.free_bytes, member.total_bytes);
    usedBar.style.width = used + '%';
    reserveBar.style.width = Math.min(100 - used, percent(member.reserved_bytes, member.total_bytes)) + '%';
    const missing = row.querySelector('.is-missing');
    row.querySelector('[data-member-capacity]')!.textContent =
      `${size(missing ? null : member.total_bytes)} · ${t('여유', 'Free')} ${size(missing ? null : member.usable_free_bytes)}`;
  }
  const reserved = detail?.reserve_percent;
  const saved = sample?.compression_saved_bytes;
  const compressedOrig = sample?.compressed_original_bytes ?? 0;
  const compressionText = compressedOrig > 0 && saved != null
    ? `${size(saved)} <small>/ ${size(compressedOrig)} (${Math.round((saved / compressedOrig) * 100)}%)</small>`
    : size(saved);
  const capacityRows: Array<[string, string, string?]> = [
    [t('풀 총용량', 'Pool capacity'), size(space?.total_bytes)],
    [t('사용 중', 'Used'), size(space ? usedBytes(space) : undefined)],
    [t('가용 여유', 'Free'), size(space?.free_bytes)],
    [t('수명 보호 예약', 'Endurance reserve'), `${size(space?.reserved_bytes)}${reserved == null ? '' : ` <small>${reserved}%</small>`}`],
    [t('압축 절감량', 'Compression savings'), compressionText],
    [t('USB 쓰기 대기', 'Pending USB writes'), size(drain?.remaining_bytes ?? sample?.pending_drain_bytes)],
  ];
  if (space && (space.physical_total_bytes !== space.total_bytes || space.physical_free_bytes !== space.free_bytes)) {
    capacityRows.push([t('물리 가용 용량', 'Usable physical capacity'),
      `${size(space.physical_total_bytes)} · ${t('여유', 'Free')} ${size(space.physical_free_bytes)}`, 'is-wide']);
  }
  capacity.innerHTML = summary(capacityRows);
  throughput.innerHTML = summary([
    [`${t('RAM 캐시 (L1)', 'RAM cache (L1)')}${sample ? ` · <span class="mono">${t('히트', 'Hits')} ${sample.ram_clean_hits.toLocaleString(document.documentElement.lang)}</span>` : ''}`, ramCache],
    [t('로컬 디스크 캐시 (L2)', 'Local disk cache (L2)'), diskCache],
    [t('SSD 핫 티어', 'SSD hot tier'), size(ramOnly ? 0 : sample?.hot_tier_bytes)],
    [t('대기 중인 스트라이프', 'Pending stripes'), String(sample?.pending_dirty_stripes ?? '—')],
    [t('미패킹 꼬리 조각', 'Pending tails'), size(sample?.pending_tail_bytes)],
  ]);
  if (drain) {
    const job = drain.cancellable ? drain.job_id ?? '' : '';
    if (!region.firstElementChild || region.dataset.job !== job) {
      region.dataset.job = job;
      region.innerHTML = `<div class="pool-banner notice warning">
        <div class="pool-banner-body"><strong>${t('안전 언마운트 중', 'Safely unmounting')}</strong>
          <span class="small mono" data-phase role="status"></span>
          <progress max="100" aria-label="${t('언마운트 진행률', 'Unmount progress')}"></progress></div>
        ${job ? button(t('로컬에 비상 저장 후 언마운트', 'Save locally and unmount'), 'cancel-job', job, 'mini danger') : ''}
        </div>`;
    }
    region.querySelector('[data-phase]')!.textContent = `${drain.phase} · ${size(drain.remaining_bytes)} / ${size(drain.total_bytes)}`;
    region.querySelector('progress')!.value = drainPercent(drain);
  } else region.replaceChildren();
  const scope = document.getElementById('scope');
  if (scope && (!data.paused || !changedPool)) drawScope(scope, data.history);
}
