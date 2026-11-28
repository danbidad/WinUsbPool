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
  return `<span class="pill ${tone ? 'pill--' + tone : ''}">${html(label)}</span>`;
}

export function button(label: string, action: string, key = '', tone = '', disabled = false): string {
  return `<button type="button" class="btn ${tone ? 'btn--' + tone : ''}" data-action="${action}"
    data-key="${html(key)}" ${disabled ? 'disabled' : ''}>${html(label)}</button>`;
}

export function header(title: string, hint: string, actions: string): string {
  return `<header class="view-header"><div class="view-title-group">
    <h1 class="view-title">${title}</h1>${hint ? `<span class="view-subtitle">${hint}</span>` : ''}
    </div><div class="action-row">${actions}</div></header>`;
}

export function panel(title: string, body: string, actions = ''): string {
  return `<section class="panel"><header class="panel-header"><h2 class="panel-title">${title}</h2>
    ${actions}</header><div class="panel-body">${body}</div></section>`;
}

export function empty(message: string): string {
  return `<p class="empty-state">${html(message)}</p>`;
}

export function options(values: string[]): string {
  return values.map(value => `<option value="${html(value)}">${html(value)}:</option>`).join('');
}

export function field(label: string, control: string): string {
  return `<label class="form-field"><span class="form-label">${label}</span>${control}</label>`;
}

export function toggle(label: string, name: string, checked: boolean): string {
  return `<label class="setting-toggle"><span>${label}</span><span class="switch">
    <input type="checkbox" name="${name}" ${checked ? 'checked' : ''}><span class="switch-slider"></span>
    </span></label>`;
}

export function errorText(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

export function toast(message: string, tone = 'cyan'): void {
  const note = document.createElement('div');
  note.className = `toast toast--${tone}`;
  note.textContent = message;
  element('toasts').append(note);
  window.setTimeout(() => note.remove(), tone === 'coral' ? 10000 : 4500);
}
