import { badge, button, element, empty, html, panel, percent, size } from '../components';
import type { Drain, PoolDetail, Protection, RegisteredPool, Telemetry, Volume } from '../types';

export type Dashboard = {
  pools: RegisteredPool[];
  selected: string;
  detail?: PoolDetail;
  sample?: Telemetry;
  history: Telemetry[];
  paused: boolean;
  drain?: Drain;
  protection?: Protection;
  volumes: Volume[];
  preview: boolean;
};

function stateLabel(data: Dashboard): string {
  if (data.sample?.faulted) return '장치 연결 오류';
  if (data.drain || data.detail?.status === 'draining') return '드레인 중';
  return data.detail?.status === 'mounted' ? '마운트됨' : '오프라인';
}

export function renderDashboard(data: Dashboard): string {
  const mounted = data.detail?.status === 'mounted';
  const pool = data.pools.find(entry => entry.pool_id === data.selected);
  const letter = pool?.mount_point ?? '';
  const selected = data.pools.map(({ pool_id, name, mount_point }) => `<option value="${html(pool_id)}"
    ${pool_id === data.selected ? 'selected' : ''}>${html(name)} (${html(mount_point)})</option>`).join('');
  return `<div class="view-header">
    <div class="view-title-group"><h1 class="view-title">대시보드</h1>
      <select class="select-control" id="dashboardPoolSelect" aria-label="활성 풀 선택" ${pool ? '' : 'disabled'}>
        ${selected || '<option>등록된 풀 없음</option>'}
      </select><span id="dashState"></span>
    </div>
    <div class="action-row">
      ${button(mounted ? '안전 언마운트' : '마운트', mounted ? 'unmount' : 'mount', data.selected, mounted ? 'amber' : 'emerald',
        data.preview || !pool || data.detail?.status === 'draining')}
      ${button(`탐색기 열기 ${letter}`, 'explore', data.selected, 'primary', data.preview || !mounted)}
    </div>
  </div>
  <div id="drainRegion" role="status"></div>
  ${data.detail?.error ? `<p class="inline-error">${html(data.detail.error)}</p>` : ''}
  <div class="kpi-rail" id="telemetryRail"></div>
  <div class="dashboard-grid">
    ${panel('실시간 I/O 처리량 (최근 60초)',
      `<div class="scope-wrap"><svg class="scope-svg" id="scope" viewBox="0 0 640 215" preserveAspectRatio="none"
      role="img" aria-label="읽기, 쓰기 및 USB Destage 처리량"></svg></div>`,
      `<div class="action-row"><div class="scope-legend">
       <span class="legend-item"><i class="legend-swatch" style="background:var(--emerald)"></i> 읽기</span>
       <span class="legend-item"><i class="legend-swatch" style="background:var(--cyan)"></i> 쓰기</span>
       <span class="legend-item"><i class="legend-swatch legend-swatch--dashed"></i> Destage</span>
       </div>${button(data.paused ? '재개' : '일시정지', 'pause')}</div>`)}
    ${panel('멤버 USB 상태', '<div class="member-bay-list" id="memberBays"></div>',
      '<span id="memberCount" class="mono subtle"></span>')}
  </div>
  <div class="protection-strip" id="protectionSummary"></div>`;
}

function drawScope(history: Telemetry[]): void {
  const keys = ['read_mbps', 'write_mbps', 'destage_mbps'] as const;
  const palette = ['emerald', 'cyan', 'amber'];
  const peak = Math.max(20, ...history.flatMap(entry => keys.map(key => entry[key])));
  const step = Math.ceil(peak / 40) * 10;
  const top = 4 * step;
  const gridY = Array.from({ length: 5 }, (_, i) => {
    const y = 14 + i * 43;
    return `<path d="M50 ${y}H628"/><text x="44" y="${y + 4}" text-anchor="end">${top - i * step}</text>`;
  }).join('');
  const gridX = Array.from({ length: 7 }, (_, i) => {
    const x = 50 + (578 / 6) * i;
    return `<path d="M${x} 14V186"/><text x="${x}" y="205" text-anchor="middle">${60 - i * 10}s</text>`;
  }).join('');
  const traces = keys.map((key, lane) => {
    const points = history.map((sample, i) => {
      const x = 628 - (59 - i - (60 - history.length)) * 578 / 59;
      return `${x.toFixed(1)},${(186 - 172 * sample[key] / top).toFixed(1)}`;
    });
    if (points.length === 1) points.unshift(`627,${points[0].split(',')[1]}`);
    return `<polyline points="${points.join(' ')}" fill="none" stroke="var(--${palette[lane]})"
      stroke-width="1.7" vector-effect="non-scaling-stroke" ${lane === 2 ? 'stroke-dasharray="6 4"' : ''}/>`;
  }).join('');
  element('scope').innerHTML = `<g class="scope-gridlines">${gridY}${gridX}</g>${traces}`;
}

function meter(segments: string): string {
  return `<div class="kpi-meter">${segments}</div>`;
}

function segment(kind: string, width: number): string {
  return `<div class="kpi-meter-seg-${kind}" style="width:${width}%"></div>`;
}

function kpi(label: string, tag: string, value: string, meter: string, foot: string): string {
  return `<div class="kpi-cell"><div class="kpi-head"><span>${label}</span>${tag}</div>
    ${value}${meter}<div class="kpi-foot">${foot}</div></div>`;
}

export function updateDashboard(data: Dashboard): void {
  const { sample, detail } = data;
  const space = sample?.space ?? detail?.space;
  const used = space ? Math.max(0, space.total_bytes - space.free_bytes) : undefined;
  const raw = (space?.total_bytes ?? 0) + (space?.reserved_bytes ?? 0);
  const op = percent(space?.reserved_bytes ?? 0, raw);
  const status = stateLabel(data);
  element('dashState').innerHTML = detail ? badge(status, sample?.faulted ? 'coral' : detail.status === 'mounted' ? 'emerald' : '') : '';
  const read = sample?.read_mbps ?? 0;
  const write = sample?.write_mbps ?? 0;
  const cacheBudget = 4 * 1024 ** 3;
  element('telemetryRail').innerHTML = [
    kpi('풀 가용 용량', space ? badge(`OP ${op.toFixed(0)}%`) : '',
      `<div class="kpi-value">${size(used)} <span class="kpi-value-sub">/ ${size(space?.total_bytes)}</span></div>`,
      meter(segment('data', percent(used ?? 0, raw)) + '<div class="kpi-meter-seg-free" style="flex:1"></div>' + segment('op', op)),
      `<span>여유 ${size(space?.free_bytes)}</span><span class="mono">OP ${size(space?.reserved_bytes)}</span>`),
    kpi('실시간 처리량', badge(sample ? '실시간' : '대기', sample ? 'emerald' : ''),
      `<div class="kpi-dual-readout">
        <span class="kpi-metric-item"><span>읽기</span><strong class="kpi-metric-num" style="color:var(--emerald)">${sample ? read.toFixed(1) : '—'}</strong></span>
        <span class="kpi-metric-item"><span>쓰기</span><strong class="kpi-metric-num" style="color:var(--cyan)">${sample ? write.toFixed(1) : '—'}</strong></span>
      </div>`, meter(`<div style="background:var(--emerald);width:${percent(read, Math.max(100, read + write))}%"></div>
      <div style="background:var(--cyan);width:${percent(write, Math.max(100, read + write))}%"></div>`),
      `<span>USB Destage</span><span class="mono" style="color:var(--amber)">${sample?.destage_mbps.toFixed(1) ?? '—'} MB/s</span>`),
    kpi('SSD 캐시 · Hot 티어', badge(detail?.pool.auto_tier_enabled ? '티어링 활성' : '티어링 대기', 'amber'),
      `<div class="kpi-value">${size(sample?.pending_stage_bytes)} <span class="kpi-value-sub">스테이지</span></div>`,
      meter(segment('stage', percent(sample?.pending_stage_bytes ?? 0, cacheBudget)) + segment('hot', percent(sample?.hot_tier_bytes ?? 0, cacheBudget))),
      `<span>Hot ${sample?.hot_files_count ?? '—'}개 · ${size(sample?.hot_tier_bytes)}</span>
      <span class="mono">${sample?.pending_dirty_stripes ?? '—'} 스트라이프</span>`),
    kpi('USB 수명 보호 · 압축 절감', badge(detail?.pool.compression.toUpperCase() ?? '—', 'cyan'),
      `<div class="kpi-value">${size(sample?.compression_saved_bytes)} <span class="kpi-value-sub">절감</span></div>`,
      meter(segment('data', percent(sample?.compression_saved_bytes ?? 0, space?.total_bytes ?? 0))),
      '<span>논리 크기와 USB 저장 크기 차이</span>'),
  ].join('');

  const members = space?.members ?? [];
  element('memberCount').textContent = `${members.length}대 구성`;
  element('memberBays').innerHTML = members.map(m => {
    const v = data.volumes.find(v => v.pool_membership?.member_id === m.member_id && v.pool_membership.pool_name === detail?.pool.name);
    const memberUsed = Math.max(0, m.total_bytes - m.free_bytes);
    const tone = m.state === 'removing' ? 'coral' : sample?.faulted ? 'amber' : 'emerald';
    const label = m.state === 'removing' ? '대피 중' : sample?.faulted ? '연결 확인' : '연결됨';
    return `<div class="member-bay is-${m.state}"><div class="member-bay-top">
      <div class="member-name-wrap"><span class="member-index">${m.member_id}</span>
      <span class="member-name" title="${html(m.root)}">${html(v?.label || v?.product_name || `USB ${m.member_id}`)}</span>
      ${v && typeof v.bus_type === 'string' ? badge(v.bus_type, 'cyan') : ''}</div>${badge(label, tone)}</div>
      <div class="stack-bar" aria-label="멤버 사용량, 여유 용량, OP 예약">
        <div class="stack-used" style="width:${percent(memberUsed, m.total_bytes)}%"></div>
        <div class="stack-free"></div><div class="stack-op" style="width:${percent(m.reserved_bytes, m.total_bytes)}%"></div>
      </div><div class="member-bay-foot"><span class="mono">${size(memberUsed)} / ${size(m.total_bytes)} · 여유 ${size(m.usable_free_bytes)}</span>
      <span class="mono">OP ${size(m.reserved_bytes)}</span></div></div>`;
  }).join('') || empty('연결된 풀 멤버 정보가 없어요.');

  const drain = data.drain;
  const region = element('drainRegion');
  const active = document.activeElement;
  const retainFocus = active instanceof HTMLButtonElement && region.contains(active);
  if (drain && !drain.done) {
    const progress = percent(drain.total_bytes - drain.remaining_bytes, drain.total_bytes);
    region.innerHTML = `<div class="drain-banner is-visible"><div class="drain-info">
      <div class="drain-title"><span class="status-dot status-dot--amber"></span>${html(drain.phase)} · SSD 스테이지 ${size(drain.remaining_bytes)}</div>
      <div class="drain-progress-track"><div class="drain-progress-fill" style="width:${progress}%"></div></div>
      </div><span class="mono">${progress.toFixed(0)}%</span>
      ${drain.cancellable && drain.job_id ? button('빠른 종료', 'cancel-job', drain.job_id, 'amber') : ''}</div>`;
    if (retainFocus) region.querySelector('button')?.focus();
  } else region.replaceChildren();

  const paths = data.protection?.backend_paths ?? [];
  const exclusion = paths.length && paths.every(path => path.defender_excluded) ? '등록됨' : '상태 확인';
  const search = paths.length && paths.every(path => path.search_excluded) ? '차단됨' : '상태 확인';
  element('protectionSummary').innerHTML = `<div class="protection-strip-items">
    ${badge(`ChaCha8 · ${detail?.masking ? '활성' : '상태 확인'}`, 'cyan')}
    ${badge(`Defender · ${exclusion}`, 'emerald')}
    ${badge(`Windows Search · ${search}`, 'amber')}
    </div>${button('보호 및 진단', 'go', 'protection')}`;
  drawScope(data.history);
}
