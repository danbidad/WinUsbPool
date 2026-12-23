import { t } from './i18n';
import type { PoolSnapshot, PoolStatus, Protection, RegisteredPool } from './types';

export function element<T extends HTMLElement = HTMLElement>(id: string): T {
  const item = document.getElementById(id);
  if (!item) throw new Error(`Missing element ${id}`);
  return item as T;
}

export function html(value: unknown): string {
  return String(value ?? '').replace(/[&<>"']/g, char => ({
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
  })[char]!);
}

export function size(bytes: number | undefined | null): string {
  if (bytes == null) return '—';
  const scale = [[1e12, 'TB'], [1e9, 'GB'], [1e6, 'MB'], [1e3, 'KB']] as const;
  for (const [factor, label] of scale) {
    if (bytes >= factor) return `${(bytes / factor).toFixed(1)} ${label}`;
  }
  return `${bytes} B`;
}

export function percent(value: number, total: number): number {
  return total ? Math.min(100, Math.max(0, value / total * 100)) : 0;
}

export function badge(label: string, tone = ''): string {
  return `<span class="tag ${({ emerald: 'ok', amber: 'warn', coral: 'bad' } as Record<string, string>)[tone] ?? ''}">${html(label)}</span>`;
}

type ProtectionPath = Protection['backend_paths'][number];

export function normalizeProtectionKey(path: string): string {
  return path.replace(/^\\\\\?\\/, '').replace(/[\\/]+$/, '').toLowerCase();
}

export function effectiveDefenderExcluded(protection: Protection | undefined, entry: ProtectionPath): boolean | null {
  if (entry.defender_excluded != null) return entry.defender_excluded;
  if (protection && !protection.defender_exclusions_readable) {
    const key = normalizeProtectionKey(entry.path);
    if (protection.verified_defender_paths?.some(verified =>
      key === verified || key.startsWith(`${verified}\\`))) return true;
  }
  return null;
}

export function protectionCoverage(protection: Protection | undefined,
  key: 'defender_excluded' | 'search_excluded' | 'not_content_indexed' | 'ntfs_uncompressed'): boolean | null {
  const coverage = (protection?.backend_paths ?? []).map(path => {
    if (key === 'defender_excluded') return effectiveDefenderExcluded(protection, path);
    if (key === 'ntfs_uncompressed') return path.ntfs_compressed == null ? null : !path.ntfs_compressed;
    return path[key];
  });
  if (coverage.includes(false)) return false;
  return coverage.length > 0 && coverage.every(value => value === true) ? true : null;
}

export function ntfsCompressionBadge(uncompressed: boolean | null): string {
  if (uncompressed === true) return badge(t('해제됨', 'Disabled'), 'emerald');
  if (uncompressed === false) return badge(t('압축됨', 'Compressed'), 'amber');
  return badge(t('확인 불가', 'Unknown'));
}

export function protectionIssues(protection: Protection | undefined) {
  const paths = protection?.backend_paths ?? [];
  const checkDefender = protection?.defender_realtime_enabled !== false;
  const unregistered = paths.filter(path =>
    path.search_excluded === false || (checkDefender && effectiveDefenderExcluded(protection, path) === false)
    || path.ntfs_compressed === true);
  const defenderUnverifiedPaths = protection && !protection.defender_exclusions_readable && checkDefender
    ? paths.filter(path => effectiveDefenderExcluded(protection, path) == null) : [];
  return { unregistered, defenderUnverified: defenderUnverifiedPaths.length > 0, defenderUnverifiedPaths };
}

export function poolStatus({ detail, sample, drain }: PoolSnapshot): PoolStatus {
  if (drain || detail?.status === 'draining') return 'draining';
  if (detail?.status === 'mounting') return 'mounting';
  if (sample?.tainted ?? detail?.tainted) return 'tainted';
  if (sample?.host_lost ?? detail?.host_lost) return 'host_lost';
  if (detail?.error || (sample?.faulted ?? detail?.faulted)) return 'faulted';
  if (sample?.recovering ?? detail?.recovering) return 'recovering';
  if (sample?.degraded_resync_needed ?? detail?.degraded_resync_needed) return 'degraded_resync_needed';
  return detail?.status ?? 'checking';
}

export function poolBadge(status: PoolStatus): string {
  switch (status) {
    case 'mounted': return badge(t('마운트됨', 'Mounted'), 'emerald');
    case 'mounting': return badge(t('마운트 중', 'Mounting'), 'amber');
    case 'offline': return badge(t('오프라인', 'Offline'));
    case 'draining': return badge(t('안전 언마운트 중', 'Safely unmounting'), 'amber');
    case 'faulted': return badge(t('장치 누락 또는 오류', 'Missing device or error'), 'coral');
    case 'host_lost': return badge(t('마운트 연결 상실', 'Mount connection lost'), 'coral');
    case 'tainted': return badge(t('USB I/O 정리 대기', 'USB I/O cleanup pending'), 'coral');
    case 'recovering': return badge(t('자동 복구 중', 'Recovering'), 'amber');
    case 'degraded_resync_needed': return badge(t('재동기화 필요', 'Resync needed'), 'amber');
    case 'checking': return badge(t('확인 중', 'Checking'));
  }
}

export function driveBadge(pool: RegisteredPool, status: PoolStatus = 'offline'): string {
  return `<span class="drive-badge ${status}">${html(pool.mount_point)}</span>`;
}

export function button(label: string, action: string, key = '', tone = '', disabled = false, title = ''): string {
  return `<button type="button" class="button ${tone === 'coral' ? 'danger' : tone}" data-action="${action}"
    data-key="${html(key)}"${disabled ? ' disabled' : ''}${title ? ` title="${html(title)}"` : ''}>${html(label)}</button>`;
}

export function header(title: string, hint: string, actions: string): string {
  return `<header class="page-head"><div>
    <h1>${title}</h1>${hint ? `<p>${hint}</p>` : ''}
    </div><div class="actions">${actions}</div></header>`;
}

export function panel(title: string, body: string, actions = ''): string {
  return `<section class="panel"><header class="panel-head"><h2>${title}</h2>
    ${actions}</header><div class="panel-body">${body}</div></section>`;
}

export function empty(message: string): string {
  return `<p class="empty">${html(message)}</p>`;
}

export function options(values: string[]): string {
  return values.map(value => `<option value="${html(value)}">${html(value)}:</option>`).join('');
}

export function field(label: string, control: string): string {
  return `<label class="field"><span>${label}</span>${control}</label>`;
}

export function toggle(label: string, name: string, checked: boolean): string {
  return `<label class="control-row"><span>${label}</span>
    <input type="checkbox" name="${name}" ${checked ? 'checked' : ''}></label>`;
}

export function cacheSizeFields(ram: string | number, disk: string | number, minRam = 16, disabled = false): string {
  const attr = disabled ? ' disabled' : '';
  return field(t('RAM 캐시 (MiB)', 'RAM cache (MiB)'),
    `<input class="input" name="ram_cache_mb" value="${html(ram)}" type="number" required min="${minRam}" max="65536"${attr}>`) +
    field(t('로컬 디스크 캐시 한도 (MiB)', 'Disk cache limit (MiB)'),
      `<input class="input" name="cache_mb" value="${html(disk)}" type="number" required min="0" max="1048576"${attr}>`);
}

export function errorText(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

export function toast(message: string, tone = 'cyan', persistent = false): void {
  const note = document.createElement('div');
  note.className = `toast toast--${tone}`;
  const content = document.createElement('div');
  content.className = 'toast-message';
  content.textContent = message;
  note.append(content);
  if (persistent) {
    note.setAttribute('role', 'alert');
    const close = document.createElement('button');
    close.className = 'button mini';
    close.type = 'button';
    close.textContent = t('닫기', 'Close');
    close.addEventListener('click', () => note.remove());
    note.append(close);
  } else {
    window.setTimeout(() => note.remove(), tone === 'coral' ? 10000 : 4500);
  }
  element('toasts').append(note);
}
