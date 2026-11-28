import { badge, button, empty, field, header, html, panel, toggle } from '../components';
import type { Config, PoolDetail, Protection } from '../types';

function mark(value: boolean | null | undefined): string {
  return value == null ? badge('확인 불가') : value ? badge('적용됨', 'emerald') : badge('미적용', 'amber');
}

function layer(number: number, title: string, body: string, status: string): string {
  return `<article class="layer-card"><div class="layer-head"><span class="layer-step">${number}</span>
    <strong>${title}</strong>${status}</div><div class="layer-desc">${body}</div></article>`;
}

export function protectionView(protection: Protection | undefined, detail: PoolDetail | undefined, preview: boolean, verification?: string): string {
  const paths = protection?.backend_paths ?? [];
  const products = protection?.antivirus_products.filter(p => !p.is_defender && p.active)
    .map(p => html(p.display_name)).join(', ');
  const defender = protection?.defender_exclusions_readable
    ? mark(paths.length > 0 && paths.every(p => p.defender_excluded === true))
    : badge('조회 제한');
  const indexed = paths.length ? paths.every(p => p.not_content_indexed === true) : null;
  const scope = paths.length ? paths.every(p => p.search_excluded === true) : null;
  const members = detail?.space?.members ?? [];
  const hidden = members.length ? members.every(m => m.hidden === true && m.not_content_indexed === true) : null;
  const diagnostics = [protection?.antivirus_error, protection?.defender_error, protection?.search_error].filter(Boolean);
  const avLayers = [
    layer(1, 'ChaCha8-CTR 페이로드 마스킹', '선택한 풀의 온디스크 페이로드 마스킹 상태예요.', mark(detail?.masking)),
    layer(2, 'Defender 제외 및 서드파티 AV',
      `<p>실시간 보호 ${mark(protection?.defender_realtime_enabled)}</p>
       <p>${products || (protection?.third_party_antivirus_active === false ? '활성 서드파티 AV 없음' : '서드파티 AV 상태 확인 필요')}</p>
       ${button('제외 경로 복사', 'copy-all', '', '', !paths.length)}`, defender),
    layer(3, '풀 무결성 검사', '풀 구조를 열어 파일과 메타데이터를 읽고 오류를 확인해요.',
      verification ? badge(verification, 'cyan') : badge('검사 결과 없음')),
  ].join('');
  const searchRows = [
    ['백엔드 파일 속성', 'NOT_CONTENT_INDEXED', mark(indexed)],
    ['Windows Search CSM', '크롤링 범위 제외', mark(scope)],
    ['멤버 저장소', '숨김 속성 및 콘텐츠 색인 금지', mark(hidden)],
  ].map(([stage, description, status]) => `<tr><td>${stage}</td><td>${description}</td><td>${status}</td></tr>`).join('');
  const pathRows = paths.map(p => `<tr>
    <td class="path-cell mono" title="${html(p.path)}">${html(p.path)}</td>
    <td>${mark(p.defender_excluded)}</td><td>${mark(p.search_excluded)}</td><td>${mark(p.not_content_indexed)}</td>
    <td>${button('복사', 'copy-path', p.path)}</td></tr>`).join('');
  return header('보호 및 진단', '안티바이러스 오탐 방어와 Windows Search',
    button('새로고침', 'refresh-protection', '', '', preview) +
    button('무결성 검사 실행', 'verify', detail?.pool.pool_id, '', preview || detail?.status !== 'offline' || !!detail?.error) +
    button('보호 규칙 일괄 적용 (UAC 1회)', 'apply-protection', '', 'primary', preview)) +
    panel('안티바이러스 오탐 3층 방어', `<div class="layer-stack">${avLayers}</div>`) +
    panel('Windows Search 색인 3중 차단', `<div class="table-wrap"><table class="volume-table">
      <thead><tr><th>대상</th><th>규칙</th><th>상태</th></tr></thead><tbody>${searchRows}</tbody></table></div>`) +
    panel('제외 경로 및 보호 정책 적용 현황', pathRows ? `<div class="table-wrap"><table class="volume-table">
      <thead><tr><th>대상 경로</th><th>Defender 제외</th><th>Search CSM</th><th>파일 속성</th><th>복사</th></tr></thead>
      <tbody>${pathRows}</tbody></table></div>` : empty('보호 상태를 조회하면 백엔드 제외 경로가 표시돼요.')) +
    (diagnostics.length ? `<p class="inline-error">${html(diagnostics.join(' / '))}</p>` : '');
}

export function settingsView(cfg: Config, details: Map<string, PoolDetail>, preview: boolean): string {
  const readonly = preview ? 'readonly' : '';
  const trayItems = cfg.pools.map(p => {
    const mounted = details.get(p.pool_id)?.status === 'mounted';
    return `<button class="tray-menu-item" type="button" data-action="${mounted ? 'unmount' : 'mount'}"
      data-key="${html(p.pool_id)}" ${preview ? 'disabled' : ''}>
      <span>${html(p.name)} (${html(p.mount_point)})</span>
      <span class="subtle">${mounted ? '안전 언마운트' : '마운트'}</span></button>
      ${mounted ? `<button class="tray-menu-item" type="button" data-action="explore"
        data-key="${html(p.pool_id)}" ${preview ? 'disabled' : ''}>${html(p.mount_point)} 탐색기 열기</button>` : ''}`;
  }).join('');
  return header('설정', '저장 경로 및 Windows 11 트레이 동작', `<button class="btn btn--primary" type="submit"
    form="settingsForm" ${preview ? 'disabled' : ''}>설정 저장</button>`) +
    `<form id="settingsForm" class="settings-grid"><div class="settings-column">
    ${panel('경로 및 저장소 위치', `<div class="settings-fields">
      ${field('중앙 폴더 마운트 루트', `<input required class="text-input mono" name="mount_root"
        value="${html(cfg.mount_root)}" ${readonly}>`)}
      <span id="ntfsBadge" class="subtle" role="status"></span>
      ${field('기존 데이터 백업 루트', `<input required class="text-input mono" name="backup_root"
        value="${html(cfg.backup_root)}" ${readonly}>`)}
    </div>`)}
    ${panel('시작 및 창 동작', `<fieldset class="bare" ${preview ? 'disabled' : ''}>
      <div class="setting-row">${toggle('Windows 시작 시 트레이에서 실행', 'launch_on_startup', cfg.launch_on_startup)}</div>
      <div class="setting-row">${toggle('창 닫기 시 트레이 최소화', 'minimize_to_tray', cfg.minimize_to_tray)}</div>
    </fieldset>`)}
    ${panel('워크벤치 테마', `<div class="action-row">${button('다크', 'theme', 'dark', cfg.theme === 'dark' ? 'primary' : '')}
      ${button('라이트', 'theme', 'light', cfg.theme === 'light' ? 'primary' : '')}</div>`)}
    </div>
    ${panel('시스템 트레이 메뉴', `<div class="tray-stage"><div class="tray-popup">
      <div class="tray-popup-header"><strong>WinUsbPool</strong>${badge('우클릭 메뉴', 'cyan')}</div>
      ${trayItems}<div class="tray-sep"></div>
      <button class="tray-menu-item" type="button" data-action="go" data-key="dashboard">WinUsbPool 열기</button>
      <button class="tray-menu-item" type="button" data-action="exit" ${preview ? 'disabled' : ''}>모두 안전 언마운트 후 종료</button>
      </div><div class="win11-taskbar-mock"><span class="tray-icon-active">⊞</span><span>WinUsbPool</span></div></div>`)}
    </form>`;
}
