import { t, themeOptions, languageOptions } from './i18n';
import { state, forcedPreviewExpiry, localTodayYmd, stage, emptyPreview, histories, telemetry, media, drains, benchmarkResults, pathChecks, pathTimers } from './state';
import { updateDialogInfo, builder, updateBuilder } from './dialogs';
import { badge, element, errorText } from './components';
import { call, desktop } from './api';
import { previewDetails, previewHistory, previewTelemetry } from './preview';
import type { View, PoolSnapshot, RegisteredPool } from './types';
import { type Dashboard, renderDashboard, renderCreatePoolDashboard, updateDashboard, updateThroughput, renderProtectionBanner } from './views/dashboard';
import { volumesView } from './views/catalog';
import { settingsView, protectionView } from './views/preferences';

function expiryMessage(): string {
  return t(
    `사용 기한(${state.validUntil})이 종료되었습니다. 업데이트 버튼을 눌러 새 버전을 확인해 주세요.`,
    `The usage period (${state.validUntil}) has expired. Click Updates to check for a new version.`,
  );
}

export function refreshExpiry(): void {
  const next = forcedPreviewExpiry || state.reportedExpired || (state.validUntil !== '—' && localTodayYmd() > state.validUntil);
  if (next === state.expired) return;
  state.expired = next;
  const updatesOpen = updateDialogInfo({ currentVersion: state.currentVersion, validUntil: state.validUntil, expired: state.expired });
  if (state.expired) {
    const menu = document.getElementById('poolActionMenu');
    if (menu) setPoolMenuOpen(menu, false);
    for (const id of ['confirmDialog', 'dialog', 'diagnostics']) {
      if (id === 'dialog' && updatesOpen) continue;
      const dialog = element<HTMLDialogElement>(id);
      if (dialog.open) dialog.close();
    }
  }
  render(false, !state.expired);
  if (state.expired) {
    stage.scrollTo(0, 0);
    stage.closest('.frame')?.scrollTo(0, 0);
  }
}

export function disableControls(container: HTMLElement): void {
  for (const control of container.querySelectorAll<HTMLButtonElement | HTMLInputElement | HTMLSelectElement>('button, input, select')) {
    control.disabled = true;
  }
}

if (!desktop && !emptyPreview) {
  state.details = new Map(previewDetails.map(detail => [detail.pool.pool_id, detail]));
  histories.set(state.selected, previewHistory);
  telemetry.set(state.selected, previewTelemetry);
}

export function applyTheme(): void {
  document.documentElement.dataset.theme = state.config.theme === 'system' ? (media.matches ? 'dark' : 'light') : state.config.theme;
}

function draftForm(id: string): HTMLFormElement | null {
  return document.querySelector<HTMLFormElement>('#' + id);
}

const navigationIcons: Record<View, string> = {
  dashboard: '<path d="M3 15V9m5 6V4m5 11v-4m5 4V6"/>',
  volumes: '<rect x="5" y="6" width="10" height="12" rx="2"/><path d="M7 6V2h6v4m-4 5h2"/>',
  settings: '<circle cx="10" cy="10" r="3"/><path d="M10 2v2m0 12v2M2 10h2m12 0h2M4 4l2 2m8 8 2 2m0-12-2 2m-8 8-2 2"/>',
};

export function shell(): void {
  const names: Record<View, string> = {
    dashboard: t('대시보드', 'Dashboard'), volumes: t('USB 볼륨', 'USB volumes'), settings: t('설정', 'Settings'),
  };
  const navigation = element('navigation');
  if (navigation.dataset.locale !== document.documentElement.lang) {
    navigation.dataset.locale = document.documentElement.lang;
    navigation.innerHTML = (Object.keys(names) as View[]).map(key => `<button type="button" data-view="${key}" aria-label="${names[key]}" title="${names[key]}">
      <span class="icon" aria-hidden="true"><svg viewBox="0 0 20 20">${navigationIcons[key]}</svg></span>
      <span class="nav-caption">${names[key]}</span></button>`).join('');
    navigation.setAttribute('aria-label', t('주 탐색', 'Main navigation'));
  }
  for (const item of navigation.querySelectorAll<HTMLButtonElement>('button')) {
    if (item.dataset.view === state.view) item.setAttribute('aria-current', 'page');
    else item.removeAttribute('aria-current');
  }
  const theme = element<HTMLSelectElement>('theme');
  theme.innerHTML = themeOptions(state.config.theme);
  theme.setAttribute('aria-label', t('테마', 'Theme'));
  const language = element<HTMLSelectElement>('language');
  language.innerHTML = languageOptions(state.config.language);
  language.setAttribute('aria-label', t('언어', 'Language'));
  element('validityLabel').textContent = t('사용 기한', 'Valid until');
  const validity = element('validity');
  validity.textContent = state.validUntil;
  validity.classList.toggle('is-expired', state.expired);
  validity.closest('.release-info')?.classList.toggle('is-expired', state.expired);
  element('updateLabel').textContent = t('업데이트', 'Updates');
  const expiredBanner = element('expiredBanner');
  const message = state.expired ? expiryMessage() : '';
  expiredBanner.hidden = !state.expired;
  if (expiredBanner.textContent !== message) expiredBanner.textContent = message;
  if (state.expired) document.documentElement.dataset.expired = 'true';
  else delete document.documentElement.dataset.expired;
  navigation.inert = stage.inert = state.expired;
  theme.disabled = language.disabled = element<HTMLButtonElement>('quitApp').disabled = state.expired;
  if (state.expired) disableControls(navigation);
  else for (const control of navigation.querySelectorAll('button')) control.disabled = false;
  const preview = element('previewNote');
  preview.hidden = desktop;
  preview.textContent = t('브라우저 미리보기 · 장치 작업은 데스크톱 앱에서 실행', 'Browser preview · device operations run in the desktop app');
  element('diagnosticsTitle').textContent = t('보호 및 진단', 'Protection and diagnostics');
  element('diagnosticsClose').textContent = t('닫기', 'Close');
  element('quitApp').textContent = t('완전 종료', 'Quit app');
  element('quitApp').title = t('모든 풀을 안전하게 언마운트하고 앱을 종료합니다.', 'Safely unmount all pools and quit the app.');
  const labels = [t('최소화', 'Minimize'), t('최대화 또는 복원', 'Maximize or restore'), t('닫기', 'Close')];
  document.querySelectorAll<HTMLButtonElement>('[data-window]').forEach((control, i) => {
    control.title = labels[i];
    control.setAttribute('aria-label', labels[i]);
  });
}

export function snapshot(id: string): PoolSnapshot {
  return { detail: state.details.get(id), sample: telemetry.get(id), drain: drains.get(id) };
}

export function dashboard(): Dashboard {
  return {
    pools: state.config.pools, selected: state.selected, snapshot, ...snapshot(state.selected),
    history: (state.pausedHistories ?? histories).get(state.selected) ?? [], paused: !!state.pausedHistories, volumes: state.volumes, preview: !desktop, winfspError: state.winfspError,
    protection: state.protection, protectionApplying: state.protectionApplying, chkdskRunning: state.chkdskRunning,
  };
}

export function selectRegisteredPool(pool: RegisteredPool): void {
  state.selected = pool.pool_id;
  state.creatingPool = false;
}

export function positionPoolMenu(menu: HTMLElement): void {
  const anchor = menu.parentElement?.getBoundingClientRect();
  const frame = menu.closest('.frame')?.getBoundingClientRect();
  if (!anchor || !frame) return;
  const above = anchor.top - frame.top;
  const below = frame.bottom - anchor.bottom;
  const gap = 5;
  const opensUp = menu.scrollHeight + gap + 2 > below && above > below;
  menu.classList.toggle('opens-up', opensUp);
  menu.style.maxHeight = `${Math.max(0, (opensUp ? above : below) - gap)}px`;
}

export function setPoolMenuOpen(menu: HTMLElement, open: boolean, restoreFocus = false): void {
  menu.hidden = !open;
  if (open) positionPoolMenu(menu);
  const trigger = menu.parentElement?.querySelector<HTMLButtonElement>('.pool-menu-trigger');
  trigger?.setAttribute('aria-expanded', String(open));
  if (restoreFocus) trigger?.focus({ preventScroll: true });
}

export function render(focusHeading = false, preserveDraft = true): void {
  shell();
  const oldBuilder = draftForm('builderForm');
  const draft = preserveDraft && oldBuilder ? new FormData(oldBuilder) : undefined;
  if (draft && oldBuilder?.querySelector('details[open]')) draft.set('advanced-open', '');
  const focusedMenu = stage.querySelector<HTMLElement>('#poolActionMenu:focus-within');
  if (focusedMenu) setPoolMenuOpen(focusedMenu, false, !state.expired && !focusHeading);
  const current = document.activeElement;
  const focus = !focusHeading && current instanceof HTMLElement && stage.contains(current)
    ? { id: current.id, name: current.getAttribute('name'), value: current instanceof HTMLInputElement ? current.value : null,
      type: current.getAttribute('type'), action: current.dataset.action, key: current.dataset.key,
      guid: current.dataset.guid } : null;
  if (state.view === 'dashboard') {
    const data = dashboard();
    stage.innerHTML = !state.configReady ? `<p role="status">${t('풀 상태를 확인 중이에요…', 'Checking pool status…')}</p>`
      : state.config.pools.length && !state.creatingPool ? renderDashboard(data)
      : renderCreatePoolDashboard(builder(state.config, state.volumes, state.letters, !desktop, draft), state.config.pools.length > 0, data);
    updateDashboard(data);
    updateThroughput(data);
    const creation = draftForm('builderForm');
    if (creation) updateBuilder(creation, state.volumes);
  } else if (state.view === 'volumes') {
    const comparisonScroll = stage.querySelector('.benchmark-table-wrap')?.scrollLeft ?? 0;
    stage.innerHTML = volumesView(state.volumes, state.showEmpty, !desktop, state.config.pools, snapshot,
      state.config.hub_external_power ?? {}, state.config.hub_write_limits ?? {}, state.config.volume_hub_overrides ?? {},
      benchmarkResults, state.benchmarkRun);
    stage.querySelector('.benchmark-table-wrap')?.scrollTo(comparisonScroll, 0);
  } else {
    const old = draftForm('settingsForm');
    const values = preserveDraft && state.settingsDirty && old ? new FormData(old) : null;
    stage.innerHTML = settingsView(state.config, !desktop);
    const next = draftForm('settingsForm')!;
    if (values) {
      for (const item of next.elements) {
        if (item instanceof HTMLInputElement && item.type === 'checkbox') item.checked = values.has(item.name);
        else if ((item instanceof HTMLInputElement || item instanceof HTMLSelectElement) && !['theme', 'language'].includes(item.name)) {
          item.value = String(values.get(item.name) ?? '');
        }
      }
    }
    const data = new FormData(next);
    validatePath('poolRootBadge', String(data.get('pool_root') ?? ''));
    validatePath('ntfsBadge', String(data.get('mount_root') ?? ''));
  }
  if (state.expired) {
    disableControls(stage);
    return;
  }
  if (focusHeading) {
    const heading = stage.querySelector('h1') ?? stage;
    heading.tabIndex = -1;
    heading.focus();
    stage.closest('.frame')?.scrollTo(0, 0);
  } else if (focus) {
    const matchValue = focus.type === 'checkbox' || focus.type === 'radio';
    const next = [...stage.querySelectorAll<HTMLElement>('button, input, select, summary, [tabindex="0"]')].find(item =>
      (focus.id && item.id === focus.id) ||
      (focus.name && item.getAttribute('name') === focus.name &&
        (!matchValue || focus.value === (item as HTMLInputElement).value)) ||
      (focus.action && item.dataset.action === focus.action && item.dataset.key === focus.key && item.dataset.guid === focus.guid) ||
      (current?.tagName === 'SUMMARY' && item.tagName === 'SUMMARY'));
    next?.focus({ preventScroll: true });
  }
}

export function validatePath(badgeId: 'ntfsBadge' | 'poolRootBadge', path: string): void {
  if (!desktop || state.expired) return;
  const seq = (pathChecks.get(badgeId) ?? 0) + 1;
  pathChecks.set(badgeId, seq);
  window.clearTimeout(pathTimers.get(badgeId));
  const status = document.getElementById(badgeId);
  if (!status) return;
  status.textContent = t('NTFS 확인 중…', 'Checking for NTFS…');
  pathTimers.set(badgeId, window.setTimeout(async () => {
    if (state.expired) return;
    try {
      await call<void>('validate_mount_root', { path });
      if (seq === pathChecks.get(badgeId)) status.innerHTML = badge(t('NTFS 확인', 'NTFS confirmed'), 'emerald');
    } catch (error) {
      if (seq === pathChecks.get(badgeId)) status.textContent = errorText(error);
    }
  }, 200));
}

export function renderDiagnostics(): void {
  const current = state.details.get(state.selected);
  element('diagnosticsBody').innerHTML = protectionView(
    state.protection, current, !desktop,
  );
}

export function syncProtectionBanner(): void {
  const banner = state.view === 'dashboard' ? document.getElementById('protectionBanner') : null;
  if (!banner) return;
  const focused = document.activeElement;
  const focusedAction = focused instanceof HTMLButtonElement && banner.contains(focused) ? focused.dataset.action : undefined;
  banner.outerHTML = renderProtectionBanner(state.protection, !desktop, state.protectionApplying, state.chkdskRunning);
  if (state.expired) disableControls(element('protectionBanner'));
  if (focusedAction) {
    const buttons = [...element('protectionBanner').querySelectorAll<HTMLButtonElement>('button:enabled')];
    (buttons.find(button => button.dataset.action === focusedAction) ?? buttons[0])?.focus({ preventScroll: true });
  }
}
