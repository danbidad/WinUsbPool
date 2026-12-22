import { dialog, confirmDialog, show } from './core';
import { dialogState } from './core';
import { element, html, errorText, size } from '../components';
import { t } from '../i18n';
import { call } from '../api';
import type { UpdateCheckResult, UpdateProgressEvent } from '../types';

type UpdateDialogInfo = { currentVersion: string; validUntil: string; expired: boolean };

export function updateDialogInfo({ currentVersion, validUntil, expired }: UpdateDialogInfo): boolean {
  if (!dialog.open || dialogState.dialogKind !== 'updates') return false;
  element('updateCurrentVersion').textContent = currentVersion;
  element('updateValidUntil').textContent = validUntil;
  element('updateExpired').hidden = !expired;
  return true;
}

export function updatesDialog(options: UpdateDialogInfo & { desktop: boolean }): void {
  if (confirmDialog.open || (dialog.open && dialogState.dialogKind === 'updates') ||
    (!options.expired && (dialogState.busy || dialogState.submitting))) return;
  show(t('업데이트', 'Updates'), `
    <dl class="update-metadata">
      <div><dt>${t('현재 버전', 'Current version')}</dt><dd id="updateCurrentVersion"></dd></div>
      <div><dt>${t('사용 기한', 'Valid until')}</dt><dd id="updateValidUntil"></dd></div>
    </dl>
    <p id="updateExpired" class="notice warning" role="alert" hidden>${t(
      '사용 기한이 종료됐어요. 새 버전이 있으면 설치해 주세요.',
      'The usage period has expired. Install a newer version when available.',
    )}</p>
    <div id="updateStatus" class="update-status"></div>`, '', undefined, 'updates');
  updateDialogInfo(options);
  const status = element('updateStatus');
  const footer = element('dialogFooter');
  const close = footer.querySelector<HTMLButtonElement>('[data-dialog-close]')!;

  function renderStatus(markup: string, action?: { label: string; run: () => void; primary?: boolean }): void {
    status.innerHTML = markup;
    const previous = footer.querySelector('[data-update-action]');
    const restoreFocus = previous === document.activeElement;
    previous?.remove();
    if (action) {
      const button = document.createElement('button');
      button.type = 'button';
      button.className = action.primary ? 'button primary' : 'button';
      button.dataset.updateAction = '';
      button.textContent = action.label;
      button.addEventListener('click', action.run);
      footer.append(button);
      if (restoreFocus) button.focus();
    } else if (restoreFocus && !close.disabled) {
      close.focus();
    }
  }

  function showError(error: unknown): void {
    renderStatus(`<p class="notice warning" role="alert">${html(errorText(error))}</p>`, {
      label: t('다시 시도', 'Retry'), run: () => { void check(); },
    });
  }

  async function install(): Promise<void> {
    if (dialogState.updateInstalling) return;
    dialogState.updateInstalling = true;
    close.disabled = true;
    renderStatus(`<div class="job-progress">
      <div class="detail-line">
        <span id="updatePhase" role="status" tabindex="-1"></span>
        <span id="updateBytes" class="mono"></span>
      </div>
      <progress id="updateProgress" aria-labelledby="updatePhase"></progress>
    </div>`);
    showUpdateProgress({ phase: 'downloading', downloaded_bytes: 0, total_bytes: null });
    element('updatePhase').focus();
    try {
      await call('install_update');
    } catch (error) {
      dialogState.updateInstalling = false;
      close.disabled = false;
      showError(error);
      footer.querySelector<HTMLButtonElement>('[data-update-action]')?.focus();
    }
  }

  async function check(): Promise<void> {
    const request = ++dialogState.updateRequest;
    const current = () => dialog.open && dialogState.dialogKind === 'updates' && request === dialogState.updateRequest;
    renderStatus(`<p role="status">${t('업데이트를 확인하고 있어요…', 'Checking for updates…')}</p>`);
    try {
      const result = await call<UpdateCheckResult>('check_for_updates');
      if (!current()) return;
      element('updateCurrentVersion').textContent = result.current_version;
      if (!result.available) {
        renderStatus(`<p role="status">${t('최신 버전을 사용하고 있어요.', 'You’re using the latest version.')}</p>`, {
          label: t('다시 확인', 'Check again'), run: () => { void check(); },
        });
        return;
      }
      const date = result.date ? new Date(result.date).toLocaleDateString(document.documentElement.lang) : '';
      renderStatus(`
        <p role="status"><strong>${t('새 버전', 'New version')} ${html(result.version)}</strong>
          ${date ? `<time datetime="${html(result.date)}">${html(date)}</time>` : ''}</p>
        ${result.notes ? `<div class="update-notes">${html(result.notes)}</div>` : ''}
        ${result.mounted_pool_count > 0 ? `<p class="notice warning">${t(
          `설치 전에 마운트된 풀 ${result.mounted_pool_count}개를 안전하게 언마운트해요. 풀에서 사용 중인 파일을 닫아 주세요.`,
          `The installer will safely unmount ${result.mounted_pool_count} mounted pool(s). Close any files open on those pools.`,
        )}</p>` : ''}`, {
        label: t('업데이트 설치', 'Install update'), primary: true, run: () => { void install(); },
      });
    } catch (error) {
      if (current()) showError(error);
    }
  }

  if (options.desktop) void check();
  else renderStatus(`<p>${t('업데이트는 데스크톱 앱에서 확인하고 설치할 수 있어요.',
    'Open the desktop app to check for and install updates.')}</p>`);
}

export function showUpdateProgress(progress: UpdateProgressEvent): void {
  if (!dialog.open || dialogState.dialogKind !== 'updates' || !dialogState.updateInstalling) return;
  const phase = element('updatePhase');
  const labels = {
    downloading: t('업데이트 다운로드 중…', 'Downloading update…'),
    verifying: t('업데이트 서명 확인 중…', 'Verifying update signature…'),
    unmounting: t('풀을 안전하게 언마운트하는 중…', 'Safely unmounting pools…'),
    installing: t('설치 프로그램을 시작하는 중…', 'Launching installer…'),
  };
  if (phase.textContent !== labels[progress.phase]) phase.textContent = labels[progress.phase];
  const bytes = element('updateBytes');
  const bar = element<HTMLProgressElement>('updateProgress');
  const total = progress.total_bytes ?? 0;
  const downloading = progress.phase === 'downloading';
  bytes.textContent = downloading ? size(progress.downloaded_bytes) + (total > 0 ? ` / ${size(total)}` : '') : '';
  if (downloading && total > 0) {
    bar.max = total;
    bar.value = progress.downloaded_bytes;
  } else {
    bar.removeAttribute('value');
  }
}
