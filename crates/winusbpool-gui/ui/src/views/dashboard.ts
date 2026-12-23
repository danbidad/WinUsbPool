import { badge, button, driveBadge, effectiveDefenderExcluded, empty, header, html, ntfsCompressionBadge, percent, poolBadge, poolStatus, protectionCoverage, protectionIssues, size } from '../components';
import { t, unmountLabel } from '../i18n';
import { volumeName, volumePaths } from './catalog';
import type { Drain, Job, PoolRecoveryEvent, PoolSnapshot, Protection, RegisteredPool, Space, Throughput, Volume } from '../types';

export const mountRequests = new Set<string>();
export const recoveryJobs = new Map<string, Job>();
export const recoveryBlocked = new Map<string, PoolRecoveryEvent>();

export type Dashboard = PoolSnapshot & {
  pools: RegisteredPool[];
  selected: string;
  snapshot: (id: string) => PoolSnapshot;
  history: Throughput[];
  paused: boolean;
  volumes: Volume[];
  preview: boolean;
  winfspError: string | null;
  protection?: Protection;
  protectionApplying: boolean;
  chkdskRunning: boolean;
};

const throughputSeries = [
  { key: 'file_read_mbps', color: 'read', usb: false, label: () => t('파일 읽기', 'File read') },
  { key: 'file_write_mbps', color: 'write', usb: false, label: () => t('파일 쓰기', 'File write') },
  { key: 'usb_read_mbps', color: 'usb-read', usb: true, label: () => t('USB 읽기', 'USB read') },
  { key: 'usb_write_mbps', color: 'usb-write', usb: true, label: () => t('USB 쓰기', 'USB write') },
] as const;

const activity = () => button(t('작업 기록', 'Activity'), 'activity', '', 'mini');

const scan = () => button(t('기존 풀 스캔', 'Scan for existing pools'), 'scan');
const autoMount = (pool: RegisteredPool) => pool.auto_mount
  ? `<span class="auto-pill">${t('자동 마운트', 'Auto-mount')}</span>` : '';

function raidBadge(pool: RegisteredPool, detail: PoolSnapshot['detail']): string {
  switch (detail?.raid_mode ?? pool.raid_mode) {
    case 'raid0': return badge('RAID 0');
    case 'raid5': return badge('RAID 5');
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
      const mounting = status === 'mounting' || mountRequests.has(id);
      const canUnmount = snapshot.detail?.status === 'mounted' && status !== 'draining';
      const emergency = status === 'faulted' || status === 'host_lost';
      const quick = [
        canUnmount ? button(unmountLabel(emergency), 'unmount', id, emergency ? 'mini danger' : 'mini', data.preview) : '',
        status === 'draining' ? button(unmountLabel(false), 'unmount', id, 'mini', true) : '',
        !mounting && (status === 'offline' || status === 'tainted')
          ? button(t('마운트', 'Mount'), 'mount', id, 'mini primary', data.preview || !!data.winfspError || status === 'tainted') : '',
        mounting ? `<span class="pool-card-progress" role="status">${t('마운트 중…', 'Mounting…')}</span>` : '',
        status === 'draining' ? '<span class="pool-card-progress mono" data-drain-progress></span>' : '',
      ].join('');
      return `<article class="pool-card ${isSelected ? 'is-selected' : ''} ${status}" data-pool-id="${html(id)}">
        <div class="pool-card-top">
          ${driveBadge(pool, status)}
          <div class="pool-card-title">
            <button type="button" class="pool-card-select" data-action="select-pool" data-key="${html(id)}"
              aria-pressed="${isSelected}" aria-controls="poolWorkspace" title="${html(pool.name)}">${html(pool.name)}</button>
            <div class="pool-card-badges">${raidBadge(pool, snapshot.detail)}${poolBadge(mounting ? 'mounting' : status)}${recoveryJobs.has(id) && status !== 'recovering' ? poolBadge('recovering') : ''}${autoMount(pool)}</div>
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
  const mounted = detail?.status === 'mounted' && status !== 'draining';
  const mounting = status === 'mounting' || mountRequests.has(selected);
  const draining = status === 'draining';
  const faulted = status === 'faulted' || status === 'host_lost';
  const tainted = data.sample?.tainted ?? detail?.tainted;
  const recovering = data.sample?.recovering ?? detail?.recovering;
  const degraded = data.sample?.degraded_resync_needed ?? detail?.degraded_resync_needed;
  const blocked = recoveryBlocked.get(selected);
  const offline = status === 'offline';
  const canEditSettings = !preview && !draining && !mounting && !recovering && (detail?.status === 'offline' || detail?.status === 'mounted');
  const canUnmount = !draining && !mounting && detail?.status === 'mounted';
  const canRebuildMetadata = !!detail?.metadata_missing && detail.status === 'offline';
  const canMaintain = !preview && !draining && !tainted && !recovering && detail?.status === 'offline' && !detail.metadata_missing;
  const menuLabel = t('풀 작업 메뉴', 'Pool actions');
  const members = poolSpace(data)?.members ?? [];
  const detectedVolumes = !members.length
    ? volumes.filter(volume => volume.pool_membership?.pool_id === pool.pool_id)
    : [];
  const memberDisplay = (id: number, volume: Volume | undefined, connectionError = false) => {
    const memberStatus = detail?.member_statuses?.find(s => s.member_id === id);
    const stale = !!memberStatus?.connected && memberStatus.stale;
    const missing = memberStatus ? !memberStatus.connected : !!detail?.missing_member_ids?.includes(id);
    const generations = memberStatus
      ? t(
        `멤버 세대 ${memberStatus.member_gen ?? '?'} / 풀 세대 ${memberStatus.pool_gen}`,
        `Member gen ${memberStatus.member_gen ?? '?'} / Pool gen ${memberStatus.pool_gen}`,
      )
      : '';
    const reason = stale
      ? `${generations} · ${t('USB는 연결되어 있지만 이전 세대 상태라 멤버 재동기화가 필요해요.', 'Connected, but behind the pool generation. Run Resync members.')}`
      : missing
        ? t('볼륨이 연결되지 않았어요. USB 케이블·허브 연결을 확인해 주세요.', 'The volume is not connected. Check the USB cable and hub.')
          + (memberStatus?.member_gen != null ? ` · ${generations}` : '')
        : connectionError
          ? t('풀 장애 이후 Windows 볼륨 정보나 용량을 읽지 못했어요.', 'Windows volume information or capacity could not be read after the pool fault.')
          : !volume
            ? t('엔진에 열려 있지만 현재 Windows 볼륨 목록에서 매칭되지 않았어요.', 'Open in the engine, but not matched in the current Windows volume list.')
            : '';
    const label = stale
      ? badge(t('재동기화 필요', 'Resync required'), 'amber')
      : missing
        ? badge(t('장치 누락', 'Missing device'), 'coral')
        : connectionError
          ? badge(t('연결 오류', 'Connection error'), 'coral')
          : !volume
            ? badge(t('연결 확인', 'Check connection'), 'amber')
            : badge(t('연결됨', 'Connected'), 'emerald');
    return { missing: missing || (!stale && connectionError), label, reason };
  };
  const branches = members.map(member => {
    const volume = volumes.find(v => v.pool_membership?.pool_id === pool.pool_id && v.pool_membership.member_id === member.member_id);
    const display = memberDisplay(member.member_id, volume, faulted && !volume && member.total_bytes === 0);
    return `<li data-member-id="${member.member_id}"><div class="device ${display.missing ? 'is-missing' : ''}"><span class="device-icon" aria-hidden="true">▤</span>
      <div><strong>${html(volume ? volumeName(volume) + ' · ' : '')}${t(`멤버 ${member.member_id + 1}`, `Member ${member.member_id + 1}`)}</strong>
        <span class="path muted">${html(volume ? volumePaths(volume).join(' · ') || member.root : member.root)}</span>${display.reason ? `<span class="path muted member-reason">${html(display.reason)}</span>` : ''}</div>
      <div class="device-meter"><div class="track" aria-hidden="true"><span></span><span class="reserve"></span></div><span class="mono small muted" data-member-capacity></span></div>
      ${display.label}</div></li>`;
  }).join('');
  const detectedBranches = detectedVolumes.map(volume => `<li><div class="device">
    <span class="device-icon" aria-hidden="true">▤</span>
    <div><strong>${html(volumeName(volume))} · ${t('멤버', 'Member')} ${volume.pool_membership!.member_id + 1}</strong>
      <span class="path muted">${html(volumePaths(volume).join(' · ') || volume.volume_guid)}</span></div>
    ${badge(t('연결됨', 'Connected'), 'emerald')}
  </div></li>`).join('');
  const missingBranches = (detail?.missing_member_ids ?? []).filter(id => !members.some(member => member.member_id === id))
    .map(id => {
      const display = memberDisplay(id, undefined);
      return `<li><div class="device ${display.missing ? 'is-missing' : ''}"><span class="device-icon" aria-hidden="true">▤</span>
      <div><strong>${t(`USB 멤버 ${id + 1}`, `USB member ${id + 1}`)}</strong>${display.reason ? `<span class="path muted member-reason">${html(display.reason)}</span>` : ''}</div>
      ${display.label}</div></li>`;
    }).join('');
  const memberRows = (branches || detectedBranches) + missingBranches;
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
            <div class="pool-context-title-row"><h2 id="poolTitle">${html(pool.name)}</h2>${raidBadge(pool, detail)}${poolBadge(mounting ? 'mounting' : status)}${recoveryJobs.has(selected) && status !== 'recovering' ? poolBadge('recovering') : ''}${autoMount(pool)}
              ${pool.mount_mode === 'network' ? badge(t('네트워크 드라이브', 'Network drive')) : ''}</div>
            <span class="pool-context-sub mono path">${html(pool.mount_point)}\\ · ${html(detail?.active_cache_mode ?? pool.cache_mode)}</span>
          </div>
        </div>
        <div class="actions pool-context-actions">
          ${button(draining ? t('언마운트 중…', 'Unmounting…') : canUnmount ? unmountLabel(faulted) : mounting ? t('마운트 중…', 'Mounting…') : t('마운트', 'Mount'),
            canUnmount || draining ? 'unmount' : 'mount', selected, canUnmount && faulted ? 'danger' : canUnmount || canRebuildMetadata ? '' : 'primary',
            preview || draining || mounting || (!canUnmount && (!offline || !!winfspError || tainted)))}
          ${canRebuildMetadata ? button(t('메타데이터 재구성', 'Rebuild metadata'), 'rebuild-metadata', selected, 'primary', preview) : ''}
          <div class="pool-menu-wrap">
            <button type="button" class="button pool-menu-trigger" data-action="toggle-pool-menu"
              aria-haspopup="menu" aria-expanded="false" aria-controls="poolActionMenu"
              aria-label="${menuLabel}" title="${menuLabel}">⋯</button>
            <div class="pool-menu" id="poolActionMenu" role="menu" aria-label="${menuLabel}" hidden>
              ${poolMenuItem(t('풀 설정', 'Pool settings'), 'pool-settings', selected, !canEditSettings)}
              ${poolMenuItem(t('작업 기록', 'Activity'), 'activity', '')}
              ${poolMenuItem(t('무결성 검사', 'Verify integrity'), 'verify', selected, !canMaintain)}
              ${poolMenuItem(t('슬랩 공간 회수', 'Compact slabs'), 'compact', selected, !canMaintain)}
              ${poolMenuItem(t('멤버 재동기화', 'Resync members'), 'resync', selected, !canMaintain)}
              ${poolMenuItem(t('누락 멤버 교체', 'Replace missing member'), 'replace-member', selected,
                !canMaintain || detail?.raid_mode !== 'raid5' || !(detail?.offline_member_ids ?? detail?.missing_member_ids)?.length)}
              ${poolMenuItem(t('메타데이터 백업', 'Back up metadata'), 'backup-meta', selected, !canMaintain)}
              <hr class="pool-menu-sep" role="separator">
              ${poolMenuItem(t('풀 포맷', 'Format pool'), 'format-pool', selected, !canMaintain, true)}
              ${poolMenuItem(t('등록 해제', 'Unregister'), 'unregister', selected,
                preview || draining || detail?.status !== 'offline', true)}
            </div>
          </div>
        </div>
      </header>
      <div id="drainRegion"></div>
      <div id="resyncRegion"></div>
      ${tainted ? `<p class="pool-banner pool-error" role="alert">${t('이전 USB I/O 정리 대기 중 (USB 분리 또는 앱 재시작 필요)', 'Waiting for previous USB I/O to finish. Disconnect the USB device or restart the app.')}${(data.sample?.tainted_reason ?? detail?.tainted_reason) ? ` · ${html(data.sample?.tainted_reason ?? detail?.tainted_reason)}` : ''}</p>` : ''}
      ${recovering && !recoveryJobs.has(selected) ? `<div class="pool-banner notice warning" role="status"><div class="pool-banner-body"><strong>${t('풀을 자동 복구 중이에요.', 'Recovering the pool automatically.')}</strong><progress aria-label="${t('자동 복구', 'Automatic recovery')}"></progress></div></div>` : ''}
      ${degraded && !recovering && !recoveryJobs.has(selected) ? `<p class="pool-banner notice warning" role="status">${t('USB 멤버를 재동기화해야 해요.', 'USB members need to be resynchronized.')}</p>` : ''}
      ${blocked ? `<p class="pool-banner pool-error" role="alert">${html(blocked.message)}</p>` : ''}
      ${mounting ? `<p class="pool-banner notice" role="status">${t('USB 멤버를 확인하고 풀을 마운트하고 있어요.', 'Checking USB members and mounting the pool.')}</p>` : ''}
      ${winfspError ? `<p class="pool-banner notice warning" role="alert">${t('WinFsp를 초기화할 수 없어요.', 'WinFsp could not initialize.')} ${html(winfspError)}</p>` : ''}
      ${faulted ? `<p class="pool-banner pool-error" role="alert">${html(detail?.error || t('USB 연결 또는 I/O 오류를 확인해 주세요.', 'Check the USB connection and I/O status.'))}</p>` : ''}
      <dl class="summary kpi-6" id="capacitySummary"></dl>
      <div class="section-bar"><h3>${t('멤버 USB', 'Member USB devices')}</h3></div>
      <div class="panel-body">
        ${memberRows ? `<ul class="tree-branches">${memberRows}</ul>`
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
            ${throughputSeries.map(({ key, color, usb, label }) => `
              <span><i class="key${usb ? ' dashed' : ''}" style="color:var(--${color})"></i>${label()}
                <strong class="mono legend-value" data-rate="${key}">—</strong></span>`).join('')}
          </div>` : empty(faulted ? t('장치 연결 또는 풀 오류를 해결하면 처리량을 표시합니다.',
            'Throughput is unavailable while the pool has a device or I/O error.') :
            t('풀을 마운트하면 처리량을 표시합니다.', 'Mount the pool to see throughput.'))}</div>
        <dl class="summary throughput-summary" id="throughputSummary"></dl>
      </section>
    </div>`;
}

function drawScope(scope: Element, history: Throughput[]): void {
  const peak = Math.max(0.04, ...history.flatMap(entry => throughputSeries.map(({ key }) => entry[key])));
  const magnitude = 10 ** Math.floor(Math.log10(peak / 4));
  const step = Math.ceil(peak / (4 * magnitude)) * magnitude;
  const top = 4 * step;
  const ticks = Array.from({ length: 5 }, (_, i) => top - i * step);
  document.getElementById('chartY')!.innerHTML = ticks.map(value => `<span>${Number(value.toPrecision(6))}</span>`).join('');
  const gridY = ticks.map((_, i) => `<path d="M0 ${i * 40}H600"/>`).join('');
  const gridX = Array.from({ length: 7 }, (_, i) => `<path d="M${i * 100} 0V160"/>`).join('');
  const traces = throughputSeries.map(({ key, color, usb }) => {
    const points = history.map((sample, i) => {
      const x = 600 - (history.length - 1 - i) * 600 / 59;
      return `${x.toFixed(1)},${(160 - 160 * sample[key] / top).toFixed(1)}`;
    });
    if (points.length === 1) points.unshift(`599,${points[0].split(',')[1]}`);
    return `<polyline points="${points.join(' ')}" fill="none" stroke="var(--${color})"${usb ? ' stroke-dasharray="4 3"' : ''}
      stroke-width="1.7" vector-effect="non-scaling-stroke"/>`;
  }).join('');
  scope.innerHTML = `<g class="scope-gridlines">${gridY}${gridX}</g>${traces}`;
}

export function updateThroughput(data: Dashboard): void {
  const scope = document.getElementById('scope');
  if (!scope) return;
  const current = data.history.at(-1);
  for (const { key } of throughputSeries) {
    const value = document.querySelector(`.legend [data-rate="${key}"]`);
    if (value) value.textContent = speed(current?.[key]);
  }
  drawScope(scope, data.history);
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
    const estimatedFree = space ? (space.large_writable_bytes ?? space.free_bytes) : undefined;
    const estimatedTotal = space ? usedBytes(space) + (space.large_writable_bytes ?? space.free_bytes) : undefined;
    if (estimatedFree != null) free = (free ?? 0) + estimatedFree;
    if (changedPool && changedPool !== id) continue;
    const used = space ? usedBytes(space) : undefined;
    const usedPercent = percent(used ?? 0, estimatedTotal ?? 0);
    const reservePercent = space ? Math.min(100 - usedPercent,
      percent(space.reserved_bytes, space.physical_total_bytes + space.reserved_bytes)) : 0;
    card.querySelector('[data-capacity]')!.textContent = `${size(used)} / ${size(estimatedTotal)}`;
    card.querySelector('[data-free]')!.textContent = t(`여유 ${size(estimatedFree)}`, `Free ${size(estimatedFree)}`);
    card.querySelector('[data-members]')!.textContent = t(`멤버 ${space?.members.length ?? '—'}대`, `${space?.members.length ?? '—'} members`);
    card.querySelector<HTMLElement>('[data-used-bar]')!.style.width = usedPercent + '%';
    card.querySelector<HTMLElement>('.reserve')!.style.width = reservePercent + '%';
    const progress = card.querySelector('[data-drain-progress]');
    if (progress) progress.textContent = snapshot.drain?.total_bytes
      ? `${Math.floor(drainPercent(snapshot.drain))}%` : snapshot.drain?.phase ?? '—';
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
  const resync = document.getElementById('resyncRegion');
  const job = recoveryJobs.get(data.selected);
  if (job && resync) {
    resync.innerHTML = `<div class="pool-banner notice warning"><div class="pool-banner-body">
      <strong>${t('온라인 재동기화 중', 'Online resync in progress')}</strong>
      <span class="small" role="status">${html(job.phase)}${job.total ? ` · ${job.completed} / ${job.total}` : ''}</span>
      <progress max="100"${job.total ? ` value="${percent(job.completed, job.total)}"` : ''} aria-label="${t('재동기화 진행률', 'Resync progress')}"></progress>
    </div></div>`;
  } else resync?.replaceChildren();
  const { sample, detail, drain } = data;
  const pool = data.pools.find(entry => entry.pool_id === data.selected);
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
  const estimatedFree = space ? (space.large_writable_bytes ?? space.free_bytes) : undefined;
  const estimatedTotal = space ? usedBytes(space) + (space.large_writable_bytes ?? space.free_bytes) : undefined;
  const largeUsedBytes = sample?.large_used_bytes ?? detail?.large_used_bytes;
  const smallUsedBytes = sample?.small_used_bytes ?? detail?.small_used_bytes;
  const capacityRows: Array<[string, string, string?]> = [
    [t('사용 중', 'Used'), size(space ? usedBytes(space) : undefined)],
    [t('예상 여유', 'Estimated free'), size(estimatedFree)],
    [t('수명 보호 예약', 'Endurance reserve'), `${size(space?.reserved_bytes)}${reserved == null ? '' : ` <small>${reserved}%</small>`}`],
    [t('대형 파일 점유 공간', 'Large file space'), largeUsedBytes != null ? size(largeUsedBytes) : '—'],
    [t('소형 파일 점유 공간', 'Small file space'), smallUsedBytes != null ? size(smallUsedBytes) : '—'],
    [t('재동기화 대기 행', 'Rows pending resync'), String(sample?.dirty_write_intent_rows ?? detail?.dirty_write_intent_rows ?? '—')],
  ];
  if (space && (space.physical_total_bytes !== estimatedTotal || space.physical_free_bytes !== estimatedFree)) {
    capacityRows.push([t('물리 가용 용량', 'Usable physical capacity'),
      `${size(space.physical_total_bytes)} · ${t('여유', 'Free')} ${size(space.physical_free_bytes)}`, 'is-wide']);
  }
  const codecLabels = { none: t('끄기', 'Off'), lz4: 'LZ4', zstd_fast: 'Zstd Fast', zstd: 'Zstd' };
  const codec = detail?.compression ?? pool?.compression;
  const pending = detail ? detail.pending_compression : pool?.pending_compression;
  const logical = detail?.compressed_logical_bytes;
  const payload = detail?.compressed_payload_bytes;
  capacityRows.push(
    [t('현재 압축 설정', 'Current compression'), codec ? codecLabels[codec] : 'N/A'],
    [t('압축으로 줄어든 데이터 슬롯', 'Data slot savings'),
      detail?.data_slot_savings_bytes == null ? 'N/A' : size(detail.data_slot_savings_bytes)],
    [t('페이로드 압축률 (20 B 헤더 포함)', 'Payload compression ratio (20 B headers included)'),
      logical != null && payload ? (logical / payload).toFixed(2) + '×' : 'N/A'],
  );
  if (pending) capacityRows.push([t('다음 마운트 압축 설정', 'Compression on next mount'), codecLabels[pending]]);
  capacity.innerHTML = summary(capacityRows);
  throughput.innerHTML = summary([
    [t('로컬 디스크 캐시 한도', 'Local disk cache limit'), pool ? size(pool.cache_mb * 1024 * 1024) : '—'],
    [t('쓰기 예약', 'Write reservations'), size(space?.reserved_write_bytes)],
    [t('USB 쓰기 대기', 'Pending USB writes'), size(drain?.remaining_bytes ?? sample?.staged_bytes)],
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
    region.querySelector('[data-phase]')!.textContent = drain.total_bytes
      ? `${drain.phase} · ${size(drain.remaining_bytes)} / ${size(drain.total_bytes)}` : drain.phase;
    const progress = region.querySelector('progress')!;
    if (drain.total_bytes) progress.value = drainPercent(drain);
    else progress.removeAttribute('value');
  } else region.replaceChildren();
}
