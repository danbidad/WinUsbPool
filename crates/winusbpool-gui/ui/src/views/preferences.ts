import { badge, button, effectiveDefenderExcluded, empty, field, header, html, ntfsCompressionBadge, panel, protectionCoverage, toggle } from '../components';
import { languageOptions, t, themeOptions } from '../i18n';
import type { Config, PoolDetail, Protection } from '../types';
import { state } from '../state';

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

export function protectionView(protection: Protection | undefined, detail: PoolDetail | undefined, preview: boolean): string {
  const paths = protection?.backend_paths ?? [];
  const searchInactive = protection?.search_enabled === false;
  const defenderInactive = protection?.defender_realtime_enabled === false;
  const products = protection?.antivirus_products.filter(p => !p.is_defender);
  const members = detail?.space?.members ?? [];
  const attributes = members.length
    ? members.every(m => m.hidden === true && m.not_content_indexed === true)
    : null;
  const diagnostics = [
    protection?.antivirus_error,
    defenderInactive ? undefined : protection?.defender_error,
    searchInactive ? undefined : protection?.search_error,
  ].filter(Boolean);
  return `<div class="stack">
    <div class="actions">
      ${button(t('새로고침', 'Refresh'), 'refresh-protection', '', 'mini', preview)}
      ${button(t('보호 규칙 일괄 적용', 'Apply protection rules'), 'apply-protection', '', 'primary', preview)}
    </div>
    <div class="split">
      ${panel(t('안티바이러스 및 보호', 'Antivirus and protection'), `
        ${check(t('Defender 경로 제외', 'Defender path exclusions'), defenderInactive
          ? badge(t('실시간 꺼짐', 'Off')) : exclusionMark(protectionCoverage(protection, 'defender_excluded')))}
        ${check(t('서드파티 AV', 'Third-party antivirus'), protection?.third_party_antivirus_active == null
          ? badge(t('확인 불가', 'Unknown')) : badge(protection.third_party_antivirus_active ? t('활성', 'Active') : t('활성 제품 없음', 'None active')))}
        ${products?.map(p => check(html(p.display_name), badge(p.active ? t('활성', 'Active') : t('비활성', 'Inactive')))).join('') ?? ''}
      `)}
      ${panel(t('Windows Search 색인', 'Windows Search indexing'), `
        ${check(t('크롤링 범위 제외', 'Crawl scope exclusions'), searchInactive
          ? badge(t('서비스 꺼짐', 'Off')) : exclusionMark(protectionCoverage(protection, 'search_excluded')))}
        ${check(t('백엔드 파일 속성', 'Storage file attributes'), mark(protectionCoverage(protection, 'not_content_indexed')))}
        ${check(t('NTFS 압축 해제', 'NTFS compression disabled'), ntfsCompressionBadge(protectionCoverage(protection, 'ntfs_uncompressed')))}
        ${members.length ? check(t('멤버 저장소 속성', 'Member storage attributes'), mark(attributes)) : ''}
      `)}
    </div>
    ${panel(t('제외 경로', 'Exclusion paths'), paths.length ? `<div class="stack">${paths.map(p => `<div class="exclusion">
      <div class="path">${html(p.path)}</div>
      <div class="actions">
        <span>Defender ${defenderInactive ? badge(t('실시간 꺼짐', 'Off')) : exclusionMark(effectiveDefenderExcluded(protection, p))}</span>
        <span>Search ${searchInactive ? badge(t('서비스 꺼짐', 'Off')) : exclusionMark(p.search_excluded)}</span>
        <span>${t('NTFS 압축', 'NTFS compression')} ${ntfsCompressionBadge(p.ntfs_compressed == null ? null : !p.ntfs_compressed)}</span>
      </div>
    </div>`).join('')}</div>` : empty(t('표시할 제외 경로가 없어요.', 'No exclusion paths to display.')))}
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
  const cooldowns = cfg.hub_switch_cooldown_ms ?? {};
  const hubs = new Map(Object.keys(cooldowns).map(id => [id, id]));
  for (const volume of state.volumes) {
    const id = volume.usb_hub_id?.trim().toUpperCase();
    if (id && volume.usb_hub_is_external) hubs.set(id, volume.usb_hub_name?.trim() || id);
  }
  const cooldownFields = [...hubs].sort(([a], [b]) => a.localeCompare(b)).map(([id, label]) =>
    field(`<span class="hub-setting-id" title="${html(id)}">${html(label === id ? id : `${label} · ${id}`)}</span>`,
      `<input class="input" type="number" min="0" max="500" step="1" name="hub-cooldown:${html(id)}"
        value="${html(cooldowns[id])}" ${preview ? 'readonly' : ''}>`)).join('');
  const saving = state.savingSettings;
  return header(t('설정', 'Settings'), '',
    `<button class="button primary" type="submit" form="settingsForm" ${preview || saving ? 'disabled' : ''}>
      ${saving ? t('저장 중…', 'Saving…') : t('설정 저장', 'Save settings')}</button>`) +
    `${saving ? `<progress aria-label="${t('설정 저장 중', 'Saving settings')}"></progress>` : ''}
    <form id="settingsForm" class="split settings-grid" aria-busy="${saving}" ${saving ? 'inert' : ''}>
      <div class="stack">
        ${panel(t('시작 및 창 동작', 'Startup and window behavior'), `
          ${toggle(t('Windows 시작 시 트레이에서 실행', 'Start in the tray with Windows'), 'launch_on_startup', cfg.launch_on_startup)}
          ${field(t('창 닫기 동작', 'When closing the window'), `<select name="close_action">${closeOptions}</select>`)}`)}
        ${panel(t('메타데이터 백업', 'Metadata backup'), `
          ${toggle(t('안전 언마운트 시 USB에 메타 DB 백업', 'Back up metadata DB to USB on safe unmount'), 'backup_metadata_on_unmount', cfg.backup_metadata_on_unmount)}
          ${toggle(t('마운트 중 유휴 시 USB에 메타 DB 자동 백업', 'Auto-back up metadata DB to USB while idle'), 'auto_backup_metadata_while_mounted', cfg.auto_backup_metadata_while_mounted)}
          <p class="small muted field-hint">${t('자동 백업은 변경 사항이 있고 마지막 백업 후 15분이 지났을 때 유휴 상태에서 실행됩니다.', 'Runs when idle if changes exist and 15 minutes have passed since the last backup.')}</p>`)}
        ${panel(t('I/O 진단', 'I/O diagnostics'), `
          ${toggle(t('파일 시스템 타이밍 수집', 'Collect file system timings'), 'trace_fs_timing', cfg.trace_fs_timing)}
          <p class="small muted field-hint">${t('설정을 저장하면 마운트된 풀에 즉시 적용돼요. 수집한 타이밍은 I/O 기록에 포함돼요.',
            'Saving settings applies this to mounted pools immediately. Collected timings are included in the I/O log.')}</p>
          ${button(state.dumpingIoFlight ? t('I/O 기록 저장 중…', 'Saving I/O logs…') : t('I/O 기록 덤프 저장', 'Save I/O log dump'),
            'dump-io-flight', '', 'mini', preview || state.dumpingIoFlight)}`)}
        ${panel(t('표시', 'Display'), `
          ${field(t('테마', 'Theme'), `<select name="theme" id="settingsTheme">${themeOptions(cfg.theme)}</select>`)}
          ${field(t('표시 언어', 'Display language'), `<select name="language" id="settingsLanguage">${languageOptions(cfg.language)}</select>`)}`)}
        ${panel(t('자동 복구 및 USB 허브', 'Automatic recovery and USB hubs'), `
          ${toggle(t('USB 재연결 시 자동 복구', 'Recover automatically when USB reconnects'), 'auto_recover_on_reconnect', cfg.auto_recover_on_reconnect ?? true)}
          ${toggle(t('USB 허브 전력 보호', 'USB hub power protection'), 'hub_power_protection_enabled', cfg.hub_power_protection_enabled ?? true)}
          ${toggle(t('멤버 전환 시 쓰기 플러시 (실험적 · 기본 꺼짐)', 'Flush writes when switching members (experimental, off by default)'), 'hub_flush_on_switch', cfg.hub_flush_on_switch ?? false)}
          ${cooldownFields ? `<p class="small muted">${t('허브별 전환 대기 시간 (0–500 ms). 비워 두면 기본값을 사용합니다.', 'Hub switch cooldown (0–500 ms). Leave blank to use the default.')}</p>${cooldownFields}`
            : empty(t('전환 대기 시간을 설정하려면 외장 USB 허브를 연결해 주세요.', 'Connect an external USB hub to configure its switch cooldown.'))}`)}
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
