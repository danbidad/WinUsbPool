import { badge, button, driveBadge, effectiveDefenderExcluded, empty, field, header, html, ntfsCompressionBadge, panel, protectionCoverage, toggle } from '../components';
import { languageOptions, t, themeOptions } from '../i18n';
import { isExfat } from './catalog';
import type { Config, PoolDetail, PoolStatus, Protection, RegisteredPool, Volume } from '../types';

function mark(value: boolean | null | undefined): string {
  return value == null ? badge(t('확인 불가', 'Unknown')) : value
    ? badge(t('적용됨', 'Applied'), 'emerald') : badge(t('미적용', 'Not applied'), 'amber');
}

function exclusionMark(value: boolean | null | undefined): string {
  return value == null ? badge(t('확인 불가', 'Unknown')) : value
    ? badge(t('예외 등록됨', 'Exclusion registered'), 'emerald') : badge(t('예외 미등록', 'Exclusion missing'), 'amber');
}

function check(label: string, status: string): string {
  return `<div class="check"><span>${label}</span>${status}</div>`;
}

export function protectionView(protection: Protection | undefined, detail: PoolDetail | undefined, preview: boolean,
  verification: string | undefined, pool: RegisteredPool | undefined, status: PoolStatus, volumes: Volume[] = []): string {
  const paths = protection?.backend_paths ?? [];
  const searchInactive = protection?.search_enabled === false;
  const defenderInactive = protection?.defender_realtime_enabled === false;
  const products = protection?.antivirus_products.filter(p => !p.is_defender);
  const members = detail?.space?.members ?? [];
  const poolVolumes = pool ? volumes.filter(v => v.pool_membership?.pool_id === pool.pool_id) : [];
  const checkableMembers = members.filter(m => {
    const volume = poolVolumes.find(v => v.pool_membership?.member_id === m.member_id);
    return !volume || !isExfat(volume);
  });
  const showMemberAttributes = members.length
    ? checkableMembers.length > 0
    : !(poolVolumes.length > 0 && poolVolumes.every(isExfat));
  const attributes = checkableMembers.length
    ? checkableMembers.every(m => m.hidden === true && m.not_content_indexed === true)
    : null;
  const diagnostics = [
    protection?.antivirus_error,
    defenderInactive ? undefined : protection?.defender_error,
    searchInactive ? undefined : protection?.search_error,
  ].filter(Boolean);
  const ready = status === 'offline';
  return `<div class="stack">
    ${pool ? `<div class="diagnostics-scope">
      <span class="small muted">${t('선택된 풀', 'Selected pool')} ·</span>${driveBadge(pool, status)}<strong>${html(pool.name)}</strong>
    </div>` : ''}
    <div class="actions">
      ${button(t('새로고침', 'Refresh'), 'refresh-protection', '', 'mini', preview)}
      ${button(t('무결성 검사', 'Verify integrity'), 'verify', detail?.pool.pool_id, 'mini', preview || !ready)}
      ${button(t('보호 규칙 일괄 적용', 'Apply protection rules'), 'apply-protection', '', 'primary', preview)}
    </div>
    ${!preview && !ready ? `<p class="small muted">${t('무결성 검사는 작업 가능한 오프라인 풀이 필요합니다.', 'Integrity checks require an available offline pool.')}</p>` : ''}
    <div class="split">
      ${panel(t('안티바이러스 및 무결성', 'Antivirus and integrity'), `
        ${check('ChaCha8', mark(detail?.masking))}
        ${check(t('Defender 경로 제외', 'Defender path exclusions'), defenderInactive
          ? badge(t('실시간 꺼짐', 'Off')) : exclusionMark(protectionCoverage(protection, 'defender_excluded')))}
        ${check(t('서드파티 AV', 'Third-party antivirus'), protection?.third_party_antivirus_active == null
          ? badge(t('확인 불가', 'Unknown')) : badge(protection.third_party_antivirus_active ? t('활성', 'Active') : t('활성 제품 없음', 'None active')))}
        ${products?.map(p => check(html(p.display_name), badge(p.active ? t('활성', 'Active') : t('비활성', 'Inactive')))).join('') ?? ''}
        ${check(t('무결성 검사 결과', 'Integrity check result'), verification ? `<span>${html(verification)}</span>` : badge(t('검사 기록 없음', 'No result')))}
      `)}
      ${panel(t('Windows Search 색인', 'Windows Search indexing'), `
        ${check(t('크롤링 범위 제외', 'Crawl scope exclusions'), searchInactive
          ? badge(t('서비스 꺼짐', 'Off')) : exclusionMark(protectionCoverage(protection, 'search_excluded')))}
        ${check(t('백엔드 파일 속성', 'Storage file attributes'), mark(protectionCoverage(protection, 'not_content_indexed')))}
        ${check(t('NTFS 압축 해제', 'NTFS compression disabled'), ntfsCompressionBadge(protectionCoverage(protection, 'ntfs_uncompressed')))}
        ${showMemberAttributes ? check(t('멤버 저장소 속성', 'Member storage attributes'), mark(attributes)) : ''}
      `)}
    </div>
    ${panel(t('제외 경로', 'Exclusion paths'), paths.length ? `<div class="stack">${paths.map(p => `<div class="exclusion">
      <div class="path">${html(p.path)}</div>
      <div class="actions">
        <span>Defender ${defenderInactive ? badge(t('실시간 꺼짐', 'Off')) : exclusionMark(effectiveDefenderExcluded(protection, p))}</span>
        <span>Search ${searchInactive ? badge(t('서비스 꺼짐', 'Off')) : exclusionMark(p.search_excluded)}</span>
        <span>${t('NTFS 압축', 'NTFS compression')} ${ntfsCompressionBadge(p.ntfs_compressed == null ? null : !p.ntfs_compressed)}</span>
        ${button(t('복사', 'Copy'), 'copy-path', p.path, 'mini')}</div>
    </div>`).join('')}</div>` : empty(t('표시할 제외 경로가 없어요.', 'No exclusion paths to display.')),
      button(t('전체 경로 복사', 'Copy all paths'), 'copy-all', '', 'mini', !paths.length))}
    ${diagnostics.map(message => `<p class="notice warning">${html(message)}</p>`).join('')}
  </div>`;
}

export function settingsView(cfg: Config, preview: boolean): string {
  const pathField = (label: string, key: 'pool_root' | 'mount_root' | 'backup_root') =>
    field(label, `<input required class="input mono" name="${key}" value="${html(cfg[key])}" ${preview ? 'readonly' : ''}>`);
  const closeOptions = [
    ['ask', t('매번 묻기', 'Ask every time')],
    ['tray', t('트레이로 최소화', 'Minimize to tray')],
    ['exit', t('안전 언마운트 후 종료', 'Safely unmount and exit')],
  ].map(([value, label]) => `<option value="${value}" ${value === cfg.close_action ? 'selected' : ''}>${label}</option>`).join('');
  return header(t('설정', 'Settings'), '',
    `<button class="button primary" type="submit" form="settingsForm" ${preview ? 'disabled' : ''}>${t('설정 저장', 'Save settings')}</button>`) +
    `<form id="settingsForm" class="split settings-grid">
      <div class="stack">
        ${panel(t('시작 및 창 동작', 'Startup and window behavior'), `
          ${toggle(t('Windows 시작 시 트레이에서 실행', 'Start in the tray with Windows'), 'launch_on_startup', cfg.launch_on_startup)}
          ${field(t('창 닫기 동작', 'When closing the window'), `<select name="close_action">${closeOptions}</select>`)}`)}
        ${panel(t('표시', 'Display'), `
          ${field(t('테마', 'Theme'), `<select name="theme" id="settingsTheme">${themeOptions(cfg.theme)}</select>`)}
          ${field(t('표시 언어', 'Display language'), `<select name="language" id="settingsLanguage">${languageOptions(cfg.language)}</select>`)}`)}
      </div>
      ${panel(t('저장 경로', 'Storage paths'), `
        ${pathField(t('풀 저장소 루트', 'Pool storage root'), 'pool_root')}
        <p class="small muted field-hint">${t(
          '새 풀의 메타데이터와 선택적 로컬 디스크 캐시를 저장합니다. 디스크 캐시를 0 MiB로 설정하면 RAM 전용으로 동작합니다.',
          'Stores metadata and the optional local disk cache for new pools. Set the disk cache to 0 MiB to use RAM only.')}</p>
        <p class="small muted field-hint" id="poolRootBadge" role="status"></p>
        ${pathField(t('USB 폴더 마운트 루트', 'USB folder mount root'), 'mount_root')}
        <p class="small muted field-hint" id="ntfsBadge" role="status"></p>
        ${pathField(t('기존 파일 백업 루트', 'Existing file backup root'), 'backup_root')}
      `)}
    </form>`;
}
