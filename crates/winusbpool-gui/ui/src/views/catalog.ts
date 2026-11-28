import { badge, button, empty, header, html, panel, size } from '../components';
import type { PoolDetail, RegisteredPool, Volume } from '../types';

export function formattable(volume: Volume): boolean {
  return volume.has_media && !volume.is_system_protected && !volume.pool_membership
    && (volume.drive_type === 'Removable' || volume.bus_type === 'Usb');
}

function volumeRow(v: Volume, preview: boolean): string {
  const name = v.label || v.product_name || (v.has_media ? '이름 없는 볼륨' : '빈 카드리더기');
  const path = v.drive_letter ? `${v.drive_letter}:\\` : (v.mount_folders[0] ?? '—');
  const switchable = !preview && v.has_media && !v.is_system_protected;
  const status = v.pool_membership
    ? badge(`${v.pool_membership.pool_name} · 멤버 ${v.pool_membership.member_id}`, 'cyan')
    : v.is_system_protected ? badge('보호됨', 'amber') : v.has_media ? badge('연결됨', 'emerald') : badge('미디어 없음');
  return `<tr>
    <td><strong class="vol-label">${html(name)}</strong><div class="subtle">${html(v.product_name)}</div></td>
    <td class="mono path-cell" title="${html(path)}">${html(path)}</td>
    <td>${badge(v.filesystem || '—')} <span class="mono subtle">${html(typeof v.bus_type === 'string' ? v.bus_type : '—')}</span></td>
    <td class="mono">${size(v.total_bytes)}<div class="subtle">여유 ${size(v.free_bytes)}</div></td>
    <td title="${html(v.protection_reason)}">${status}</td>
    <td><div class="action-row table-actions">
      ${button(v.drive_letter ? '폴더 마운트' : '문자 복원', v.drive_letter ? 'folder' : 'restore', v.volume_guid, '', !switchable)}
      ${button('exFAT 포맷', 'format', v.volume_guid, '', preview || !formattable(v))}
      ${button('풀에 추가', 'add', v.volume_guid, 'primary', preview || !formattable(v))}
    </div></td>
  </tr>`;
}

export function volumesView(volumes: Volume[], showEmpty: boolean, preview: boolean): string {
  const connected = volumes.filter(v => v.has_media).length;
  return header('USB 볼륨 관리', '드라이브 문자, 폴더 마운트 및 데이터 준비', button('새로고침', 'refresh-volumes', '', 'primary', preview)) +
    `<div class="filter-bar"><strong>연결된 USB ${connected}개</strong>
      ${button(showEmpty ? '빈 카드리더기 숨기기' : '빈 카드리더기 표시', 'toggle-empty')}
    </div>
    <div class="panel table-wrap"><table class="volume-table">
      <thead><tr><th>볼륨</th><th>액세스 경로</th><th>파일시스템</th><th>용량</th><th>상태</th><th>작업</th></tr></thead>
      <tbody>${volumes.map(v => volumeRow(v, preview)).join('') ||
        `<tr><td colspan="6">${empty('표시할 USB 볼륨이 없어요.')}</td></tr>`}</tbody>
    </table></div>`;
}

function poolCard(pool: RegisteredPool, detail: PoolDetail | undefined, selected: boolean): string {
  const mounted = detail?.status === 'mounted';
  const status = mounted ? '마운트됨' : detail?.status === 'draining' ? '드레인 중' : '오프라인';
  return `<button class="pool-card ${selected ? 'is-selected' : ''}" type="button" data-action="select-pool"
      data-key="${html(pool.pool_id)}" aria-pressed="${selected}">
    <div class="pool-card-top"><span class="drive-letter-plate ${mounted ? '' : 'is-offline'}">${html(pool.mount_point)}</span>
    <strong>${html(pool.name)}</strong>${badge(status, mounted ? 'emerald' : '')}</div>
    <div class="pool-card-meta mono">${size(detail?.space?.total_bytes)} · ${detail?.space?.members.length ?? '—'}대
    · ${html(pool.compression.toUpperCase())}</div>
    <div class="subtle mono path-cell" title="${html(pool.meta_dir)}">${html(pool.meta_dir)}</div>
  </button>`;
}

export function poolsView(pools: RegisteredPool[], selected: string, details: Map<string, PoolDetail>, preview: boolean, verification?: string): string {
  const current = details.get(selected);
  const pool = pools.find(p => p.pool_id === selected);
  const offline = current?.status === 'offline';
  const ready = offline && !current.error && !preview;
  const members = current?.space?.members ?? [];
  const actions = pool ? `<div class="action-row">
      ${button('멤버 추가', 'add-to-pool', selected, '', !ready)}
      ${button('리밸런스', 'rebalance', selected, '', !ready)}
      ${button('무결성 검사', 'verify', selected, '', !ready)}
      ${button('등록 해제', 'unregister', selected, '', !offline || preview)}
    </div>` : '';
  return header('풀 관리', '풀 등록, 멤버 및 유지보수',
    button('기존 풀 스캔', 'scan', '', '', preview) + button('+ 새 풀 만들기', 'new-pool', '', 'primary', preview)) +
    `<div class="pool-cards-grid">${pools.map(p => poolCard(p, details.get(p.pool_id), p.pool_id === selected)).join('')}</div>` +
    (pool ? panel(`${html(pool.name)} 멤버 및 유지보수`, `
      <div class="detail-line"><span class="mono subtle">${html(pool.pool_id)}</span>
        ${pool.auto_mount ? badge('자동 마운트', 'cyan') : ''}${verification ? badge(verification, 'emerald') : ''}
      </div>
      ${current?.error ? `<p class="inline-error">${html(current.error)}</p>` : ''}
      ${current?.status === 'mounted' ? '<p class="subtle">멤버 변경과 검사는 안전 언마운트한 뒤 실행할 수 있어요.</p>' : ''}
      <div class="table-wrap"><table class="volume-table">
        <thead><tr><th>멤버</th><th>경로</th><th>용량</th><th>OP</th><th>상태</th><th>작업</th></tr></thead>
        <tbody>${members.map(m => `<tr><td class="mono">${m.member_id}</td><td class="mono path-cell" title="${html(m.root)}">
          ${html(m.root)}</td><td class="mono">${size(m.total_bytes)}</td><td class="mono">${size(m.reserved_bytes)}</td>
          <td>${m.state === 'removing' ? badge('대피 일시 중지', 'amber') : badge('연결됨', 'emerald')}</td>
          <td>${button(m.state === 'removing' ? '대피 계속' : '멤버 제거', 'remove', String(m.member_id), 'coral',
            !ready || members.length < 2)}</td></tr>`).join('') ||
            `<tr><td colspan="6">${empty('멤버 상세 정보가 없어요.')}</td></tr>`}</tbody>
      </table></div>`, actions) : panel('등록된 풀', empty('기존 풀을 스캔하거나 새 풀을 만들어 주세요.')));
}
