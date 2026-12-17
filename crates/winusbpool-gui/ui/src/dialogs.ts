import { call } from './api';
import { badge, button, cacheSizeFields, driveBadge, element, empty, errorText, field, html, options, panel, percent, size,
  syncCacheTiering, toast, toggle } from './components';
import { t } from './i18n';
import { formattable, isExfat, membershipBadge, volumeName, volumePaths } from './views/catalog';
import type { Config, DataReport, DiskDataReport, Job, LogEntry, MountMode, PoolDetail, PoolStatus, RaidMode, RegisteredPool, Scan,
  UpdateCheckResult, UpdateProgressEvent, Volume } from './types';

const dialog = element<HTMLDialogElement>('dialog');
const form = element<HTMLFormElement>('dialogForm');
const confirmDialog = element<HTMLDialogElement>('confirmDialog');
const confirmForm = element<HTMLFormElement>('confirmForm');
type DialogKind = 'none' | 'info' | 'updates' | 'close' | 'interactive';
type SubmitHandler = (values: FormData) => void | Promise<void>;
let dialogKind: DialogKind = 'none';
let submit: SubmitHandler;
let submitConfirmation: SubmitHandler;
let busy = false;
let updateInstalling = false;
let updateRequest = 0;
let formattingPool = false;
type JobStep = { key: string; label: string };
let activeJob: {
  id: string; target?: string; current?: () => boolean; steps?: JobStep[]; stepIndex: number;
} | undefined;
let lastPhase = '';
let submitting = false;
let returnFocus: HTMLElement | null = null;
const submitButton = (label: string, danger = false) =>
  `<button class="button ${danger ? 'danger' : 'primary'}" type="submit">${html(label)}</button>`;
const str = (values: FormData, name: string) => String(values.get(name) ?? '').trim();
const textInput = (name: string, value = '', extra = '') =>
  `<input class="input" name="${name}" value="${html(value)}" ${extra}>`;
const select = (name: string, choices: string) => `<select name="${name}" required>${choices}</select>`;
const choice = (value: string, label: string, selected: string) =>
  `<option value="${html(value)}" ${value === selected ? 'selected' : ''}>${html(label)}</option>`;
const backupLabel = () => t('기존 파일 백업', 'Back up existing files');

function show(title: string, body: string, footer = '', handler: SubmitHandler = () => {},
  kind: Exclude<DialogKind, 'none'> = 'interactive'): void {
  if (updateInstalling) return;
  if (document.documentElement.dataset.expired === 'true' && kind !== 'updates') return;
  if (!dialog.open) returnFocus = document.activeElement instanceof HTMLElement ? document.activeElement : null;
  dialogKind = kind;
  submit = handler;
  element('dialogTitle').textContent = title;
  element('dialogBody').innerHTML = body;
  element('dialogFooter').innerHTML =
    `<button class="button" type="button" data-dialog-close>${t('닫기', 'Close')}</button>${footer}`;
  element('dialogProgress').hidden = true;
  if (!dialog.open) dialog.showModal();
  const focus = dialog.querySelector<HTMLElement>('[data-dialog-close]');
  focus?.focus();
}

function showConfirm(title: string, body: string, footer: string, handler: SubmitHandler): void {
  if (document.documentElement.dataset.expired === 'true') return;
  submitConfirmation = handler;
  element('confirmTitle').textContent = title;
  element('confirmBody').innerHTML = body;
  element('confirmFooter').innerHTML =
    `<button class="button" type="button" data-confirm-close autofocus>${t('이전으로', 'Back')}</button>${footer}`;
  confirmDialog.showModal();
}

function showOperationProgress(title: string): void {
  confirmDialog.close();
  show(title, `<p>${t('작업을 진행하고 있어요. 마칠 때까지 창을 닫지 마세요.',
    'Operation in progress. Keep this window open until it finishes.')}</p>`);
}

function cancelled(error: unknown): boolean {
  return [
    'operation cancelled', 'uac elevation was cancelled', 'job canceled.', '작업을 취소했어요.',
    'background task canceled.', '백그라운드 작업이 취소됐어요.',
  ].includes(errorText(error).toLowerCase());
}

export function showJob(progress: Job): void {
  if (document.documentElement.dataset.expired === 'true' || progress.job_id !== activeJob?.id || activeJob.current?.() === false) return;
  lastPhase = progress.phase;
  const region = element('dialogProgress');
  region.hidden = false;
  const label = progress.total > 0 ? `${size(progress.completed)} / ${size(progress.total)}` :
    progress.completed > 0 ? size(progress.completed) : '';
  const bar = progress.total > 0 ? `<progress max="100" value="${percent(progress.completed, progress.total)}"></progress>` : '<progress></progress>';
  const focused = region.contains(document.activeElement);
  const phase = activeJob.target ? `${activeJob.target} · ${progress.phase}` : progress.phase;
  const index = activeJob.steps?.findIndex(step => step.key === progress.step) ?? -1;
  if (index >= 0) activeJob.stepIndex = index;
  const lastStep = activeJob.stepIndex;
  const steps = activeJob.steps?.map((step, i) => {
    const done = i < lastStep || (i === lastStep && index < 0);
    const current = i === index;
    const status = done ? t('완료', 'Done') : current ? t('진행 중', 'In progress') : t('대기', 'Pending');
    return `<li${current ? ' aria-current="step"' : ''}><span>${html(step.label)}</span>
      <span class="${done ? 'step-done' : ''}">${status}</span></li>`;
  }).join('');
  region.innerHTML = `<div class="detail-line"><span>${html(phase)} <span class="mono">${label}</span></span>
    ${progress.cancellable ? button(t('작업 취소', 'Cancel operation'), 'cancel-job', progress.job_id, 'mini') : ''}</div>${bar}
    ${steps ? `<ol class="job-steps">${steps}</ol>` : ''}`;
  if (focused) region.querySelector('button')?.focus();
}

async function handleSubmit(event: SubmitEvent, source: HTMLFormElement, handler: SubmitHandler): Promise<void> {
  event.preventDefault();
  if (busy || submitting || !(event.submitter instanceof HTMLButtonElement) || event.submitter.disabled) return;
  submitting = true;
  try {
    await handler(new FormData(source));
  } catch (error) {
    if (document.documentElement.dataset.expired === 'true' && dialogKind !== 'updates') return;
    const alert = document.createElement('p');
    alert.className = 'notice warning';
    alert.setAttribute('role', 'alert');
    alert.dataset.submitError = '';
    alert.textContent = errorText(error);
    const body = element(source === confirmForm && confirmDialog.open ? 'confirmBody' : 'dialogBody');
    body.querySelector('[data-submit-error]')?.remove();
    body.append(alert);
  } finally {
    submitting = false;
  }
}
form.addEventListener('submit', event => handleSubmit(event, form, submit));
confirmForm.addEventListener('submit', event => handleSubmit(event, confirmForm, submitConfirmation));

confirmDialog.addEventListener('cancel', event => {
  if (busy || submitting) event.preventDefault();
});
confirmDialog.addEventListener('click', event => {
  if (event.target instanceof Element && event.target.closest('[data-confirm-close]') && !busy && !submitting) {
    confirmDialog.close();
  }
});
confirmDialog.addEventListener('close', () => {
  if (!confirmDialog.open && dialog.open) dialog.querySelector<HTMLButtonElement>('button[type=submit]')?.focus();
});
dialog.addEventListener('cancel', event => {
  if (updateInstalling || (dialogKind !== 'updates' && (busy || submitting))) event.preventDefault();
});
dialog.addEventListener('click', event => {
  if (event.target instanceof Element && event.target.closest('[data-dialog-close]') &&
    !updateInstalling && (dialogKind === 'updates' || (!busy && !submitting))) dialog.close();
});
dialog.addEventListener('close', () => {
  // A queued close event may arrive after the dialog has already reopened.
  if (dialog.open) return;
  if (dialogKind === 'updates') updateRequest++;
  dialogKind = 'none';
  if (returnFocus?.isConnected && !returnFocus.matches(':disabled')) returnFocus.focus();
  else if (document.querySelector<HTMLDialogElement>('#diagnostics')?.open) element('diagnosticsClose').focus();
  else element('stage').focus({ preventScroll: true });
});

export function info(title: string, body: string): void {
  if (!busy && !submitting) {
    show(title, body, '', undefined, 'info');
  }
}

const legacyPoolMessage = () => `<p>${t(
    '이 앱에서는 v5 풀만 사용할 수 있어요. 기존 데이터를 사용하려면 별도의 v5 풀로 이관해 주세요.',
    'This app uses v5 pools. Migrate the existing data to a separate v5 pool to use it here.')}</p>`;

export function legacyPoolDialog(): void {
  info(t('기존 풀 사용 불가', 'Legacy pool unavailable'), legacyPoolMessage());
}

type UpdateDialogInfo = { currentVersion: string; validUntil: string; expired: boolean };

export function updateDialogInfo({ currentVersion, validUntil, expired }: UpdateDialogInfo): boolean {
  if (!dialog.open || dialogKind !== 'updates') return false;
  element('updateCurrentVersion').textContent = currentVersion;
  element('updateValidUntil').textContent = validUntil;
  element('updateExpired').hidden = !expired;
  return true;
}

export function updatesDialog(options: UpdateDialogInfo & { desktop: boolean }): void {
  if (confirmDialog.open || (dialog.open && dialogKind === 'updates') ||
    (!options.expired && (busy || submitting))) return;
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
    if (updateInstalling) return;
    updateInstalling = true;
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
      updateInstalling = false;
      close.disabled = false;
      showError(error);
      footer.querySelector<HTMLButtonElement>('[data-update-action]')?.focus();
    }
  }

  async function check(): Promise<void> {
    const request = ++updateRequest;
    const current = () => dialog.open && dialogKind === 'updates' && request === updateRequest;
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
  if (!dialog.open || dialogKind !== 'updates' || !updateInstalling) return;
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

export function confirm(title: string, description: string, action: string, execute: () => Promise<void>): void {
  show(title, `<p>${html(description)}</p>`, submitButton(action), async () => {
    busy = true;
    try {
      await execute();
      if (dialogKind !== 'updates') dialog.close();
    } finally {
      busy = false;
    }
  });
}

export function closeChoice(): void {
  if (busy || updateInstalling) {
    toast(t('진행 중인 작업이 끝난 뒤 닫을 수 있어요.', 'Wait for the active operation to finish before closing.'), 'amber');
    return;
  }
  if (confirmDialog.open || (dialog.open && dialogKind === 'interactive')) {
    toast(t('열려 있는 대화상자를 먼저 닫아 주세요.', 'Close the open dialog first.'), 'amber');
    return;
  }
  if (dialog.open) {
    if (dialogKind === 'close') return;
    if (dialogKind === 'info' || dialogKind === 'updates') dialog.close();
  }
  show(t('WinUsbPool 닫기', 'Close WinUsbPool'),
    field(t('창 닫기 동작', 'When closing the window'), select('choice',
      choice('tray', t('트레이로 최소화', 'Minimize to tray'), 'tray') +
      choice('exit', t('안전 언마운트 후 종료', 'Safely unmount and exit'), 'tray'))) +
    toggle(t('이 선택 기억하기', 'Remember this choice'), 'remember', false),
    submitButton(t('계속', 'Continue')), async values => {
      await call('close_choice', { choice: str(values, 'choice'), remember: values.has('remember') });
      if (dialogKind !== 'updates') dialog.close();
    }, 'close');
}

export function activityMarkup(logs: LogEntry[]): string {
  return logs.length ? `<ol class="activity">${logs.slice().reverse().map(log =>
    `<li><time class="small muted">${html(new Date(log.ts_ms).toLocaleTimeString(document.documentElement.lang))}</time>
      ${log.level === 'error' ? badge(t('실패', 'Error'), 'coral')
        : log.level === 'canceled' ? badge(t('취소', 'Canceled'), 'amber')
        : log.level === 'warn' ? badge(t('주의', 'Notice'), 'amber') : ''}
      ${html(log.message)}</li>`).join('')}</ol>` : empty(t('아직 작업 기록이 없어요.', 'No activity yet.'));
}

async function runJob<T>(command: string, args: (jobId: string) => Record<string, unknown>,
  done: (result: T) => void, refresh: () => Promise<void>,
  options: { failed?: (message: string) => void; steps?: JobStep[] } = {}): Promise<void> {
  busy = true;
  const jobId = crypto.randomUUID();
  const started = Date.now();
  activeJob = { id: jobId, steps: options.steps, stepIndex: -1 };
  const controls = dialog.querySelectorAll<HTMLInputElement | HTMLButtonElement | HTMLSelectElement>('input, button, select');
  for (const item of controls) item.disabled = true;
  showJob({ job_id: jobId, phase: t('작업 준비 중', 'Preparing operation'), completed: 0, total: 0, cancellable: false });
  try {
    done(await call<T>(command, args(jobId)));
    if (dialogKind !== 'updates') dialog.close();
  } catch (error) {
    const message = errorText(error);
    const title = cancelled(error) ? t('작업이 취소됐어요.', 'Operation canceled') : t('작업을 마치지 못했어요.', 'Operation did not finish');
    if (!cancelled(error)) options.failed?.(message);
    const logs = await call<LogEntry[]>('get_logs').catch(() => []);
    show(title, `<p class="notice warning">${html(message)}</p>
      <p class="muted small">${t('마지막 단계', 'Last phase')} · ${html(lastPhase)}</p>
      ${activityMarkup(logs.filter(log => log.ts_ms >= started))}`);
  } finally {
    busy = false;
    activeJob = undefined;
    void refresh().catch(error => toast(errorText(error), 'coral'));
  }
}

function reportCounts(report: DataReport): string {
  return report.has_user_data
    ? t(`파일 ${report.user_file_count}개 · 폴더 ${report.user_dir_count}개`,
      `${report.user_file_count} files · ${report.user_dir_count} folders`) + ` · ${size(report.user_total_bytes)}`
    : t('기존 사용자 데이터 없음', 'No existing user files');
}

function describeReport(report: DataReport): string {
  return `<div><strong>${reportCounts(report)}</strong>
    ${report.sample_entries.length ? `<div class="small muted path">${html(report.sample_entries.join(' · '))}</div>` : ''}</div>`;
}

function partitionDescription(v: Volume): string {
  return v.disk_number != null && v.partition_number != null && v.disk_partition_count >= 2
    ? t('디스크 {disk} · 파티션 {partition}', 'Disk {disk} · Partition {partition}')
      .replace('{disk}', String(v.disk_number))
      .replace('{partition}', String(v.partition_number))
    : '';
}

function targetDescription(v: Volume): string {
  const partition = partitionDescription(v);
  return `<strong>${html(volumeName(v))}</strong>
    <div class="small muted path">${html(volumePaths(v).join(' · ') || v.volume_guid)} · ${html(v.filesystem)} · ${size(v.total_bytes)}${partition ? ` · ${html(partition)}` : ''}</div>`;
}

async function inspectRaw(v: Volume, jobId?: string): Promise<DataReport> {
  const report = await call<DataReport>('inspect_volume_data', { volumeGuid: v.volume_guid, jobId });
  if (report.has_usbpool_dir && report.has_pool_manifest !== false) {
    throw new Error(t('이 볼륨에 풀 저장소가 있어요. 기존 풀을 스캔해 주세요.', 'This volume contains pool storage. Scan for an existing pool.'));
  }
  return report;
}

async function cleanupOrphanAndReinspect(v: Volume, jobId?: string): Promise<DataReport> {
  await call('cleanup_orphan_usbpool_dir', { volumeGuid: v.volume_guid });
  const refreshed = await call<DataReport>('inspect_volume_data', { volumeGuid: v.volume_guid, jobId });
  if (refreshed.has_usbpool_dir) {
    throw new Error(t('이 볼륨에 풀 저장소가 있어요. 기존 풀을 스캔해 주세요.', 'This volume contains pool storage. Scan for an existing pool.'));
  }
  return refreshed;
}

async function inspect(v: Volume, jobId?: string): Promise<DataReport> {
  const report = await inspectRaw(v, jobId);
  if (report.has_usbpool_dir) {
    const ok = window.confirm(t(
      `${volumeName(v)} 볼륨에 이전 풀 생성이 중단되어 남은 불완전한 .usbpool 폴더(pool.json 없음)가 있어요.\n\n이 폴더를 삭제하고 계속할까요?`,
      `Volume ${volumeName(v)} has an incomplete .usbpool folder (missing pool.json) left by an interrupted pool creation.\n\nDelete it and continue?`,
    ));
    if (!ok) {
      throw new Error(t(
        '이 볼륨에 불완전한 .usbpool 폴더가 남아 있어요. 정리한 뒤 다시 시도해 주세요.',
        'An incomplete .usbpool folder remains on this volume. Clean it up and try again.',
      ));
    }
    return cleanupOrphanAndReinspect(v, jobId);
  }
  return report;
}

function inspectionSummary(): string {
  return `<div id="inspectSummary" aria-live="polite">${t('파일 목록 확인 중...', 'Checking the file list...')}</div>`;
}

type InspectionStep = <T>(check: (jobId: string) => Promise<T>, target?: string) => Promise<T | undefined>;

function inspectInDialog<T>(scan: (step: InspectionStep) => Promise<T | undefined>,
  describe: (report: T) => string, steps?: JobStep[]): Promise<T | undefined> {
  const summary = element('inspectSummary');
  const reviewButton = form.querySelector<HTMLButtonElement>('[type=submit]')!;
  reviewButton.disabled = true;
  let jobId = '';
  let dismissed = false;
  const current = () => !dismissed && dialog.open && summary.isConnected;
  const cancel = () => {
    if (dismissed) return;
    dismissed = true;
    if (jobId) void call('cancel_job', { jobId }).catch(() => {});
  };
  const cancelOnClose = () => {
    if (!current()) cancel();
  };
  const cancelOnClick = (event: MouseEvent) => {
    const control = event.target instanceof Element
      ? event.target.closest<HTMLButtonElement>('button[data-action="cancel-job"]') : null;
    if (!current() || !jobId || control?.dataset.key !== jobId) return;
    event.stopPropagation();
    cancel();
    dialog.close();
  };
  const step: InspectionStep = async (check, target = '') => {
    if (!current()) return;
    jobId = crypto.randomUUID();
    activeJob = { id: jobId, target, current, steps, stepIndex: -1 };
    showJob({ job_id: jobId, phase: t('기존 데이터를 검사하고 있어요', 'Inspecting existing data'), completed: 0, total: 0, cancellable: true });
    const report = await check(jobId);
    return current() ? report : undefined;
  };
  dialog.addEventListener('close', cancelOnClose);
  dialog.addEventListener('click', cancelOnClick);
  return scan(step).then(report => {
    if (!current() || report === undefined) return;
    summary.innerHTML = describe(report);
    reviewButton.disabled = false;
    return report;
  }).catch((error): undefined => {
    if (!current()) return;
    if (cancelled(error)) {
      dialog.close();
    } else {
      summary.innerHTML = `<p class="notice warning" role="alert">${html(errorText(error))}</p>`;
    }
    return undefined;
  }).finally(() => {
    dialog.removeEventListener('close', cancelOnClose);
    dialog.removeEventListener('click', cancelOnClick);
    if (activeJob?.id === jobId) {
      activeJob = undefined;
      if (current()) element('dialogProgress').hidden = true;
    }
  });
}

function usedCapacity(bytes: number): string {
  return t(`사용 용량 ${size(bytes)}`, `Used space ${size(bytes)}`);
}

function backupControl(cfg: Config, backup: boolean): string {
  return `<div class="backup-path">${toggle(backupLabel(), 'backup', backup)}<div class="path muted">${html(cfg.backup_root)}</div></div>`;
}

function backupPlan(report: DataReport): string {
  return report.has_user_data
    ? `<div class="small muted"><span data-backup-plan="yes">${t('포맷 전에 백업', 'Back up before formatting')}</span>
      <span data-backup-plan="no">${t('백업 없이 진행', 'Continue without backup')}</span></div>`
    : `<div class="small muted">${t('백업할 기존 파일 없음', 'No existing files to back up')}</div>`;
}

export function switchDialog(v: Volume, toFolder: boolean, refresh: () => Promise<void>): void {
  const title = toFolder ? t('폴더 마운트로 전환', 'Mount in folder') : t('드라이브 문자 복원', 'Restore drive letter');
  const name = toFolder ? 'folder' : 'letter';
  show(title, `${targetDescription(v)}<p>${t('관리자 승인이 필요합니다.', 'Administrator approval is required.')}</p>
    ${field(toFolder ? t('폴더 이름 (선택)', 'Folder name (optional)') : t('선호 드라이브 문자 (선택)', 'Preferred drive letter (optional)'),
      textInput(name, '', toFolder ? 'maxlength="80"' : 'maxlength="1" pattern="[C-Zc-z]"'))}`, submitButton(title), async values => {
    busy = true;
    try {
      const result = toFolder
        ? await call<string>('switch_volume_to_folder', { volumeGuid: v.volume_guid, folderName: str(values, name) || null })
        : await call<string>('restore_volume_to_letter', { volumeGuid: v.volume_guid, preferredLetter: str(values, name) || null });
      if (dialogKind !== 'updates') dialog.close();
      toast(toFolder ? t(`폴더 마운트 완료 · ${result}`, `Mounted in folder · ${result}`) : t(`문자 복원 완료 · ${result}:`, `Letter restored · ${result}:`), 'emerald');
    } finally {
      busy = false;
      await refresh();
    }
  });
}

type Mutation = { warning?: string; pool?: RegisteredPool; letter?: string; moved_bytes?: number };

function memberInput(v: Volume, report: DataReport, backup: boolean) {
  return { volume_guid: v.volume_guid, fingerprint: report.fingerprint, backup, allow_data_loss: !backup };
}

function exfatFields(defaultLabel: string): string {
  const trimmed = defaultLabel.replace(/[\\/:*?"<>|]/g, '').slice(0, 11);
  const label = trimmed.replace(/[\uD800-\uDBFF]$/, '') || 'WinUsbPool';
  return `<div class="split">
    ${field(t('새 볼륨 레이블', 'New volume label'), textInput('label', label, 'maxlength="11" required'))}
    ${field(t('클러스터 크기', 'Allocation unit size'), select('cluster',
      '<option value="131072">128 KiB</option><option value="32768">32 KiB</option><option value="4096">4 KiB</option>'))}
  </div>`;
}

export async function formatDialog(v: Volume, cfg: Config, pools: RegisteredPool[], selected: string | undefined,
  refresh: () => Promise<void>, detail?: PoolDetail | null): Promise<void> {
  const adding = selected !== undefined;
  if (adding && detail?.format_version === 4) return legacyPoolDialog();
  const canClear = !adding && isExfat(v);
  const title = adding ? t('멤버 추가·교체', 'Add or replace member') : canClear ? t('데이터 지우기', 'Clear data') : t('exFAT 포맷', 'Format as exFAT');
  const volumeInfo = `${targetDescription(v)}<div class="small muted">${usedCapacity(Math.max(0, v.total_bytes - v.free_bytes))}</div>`;
  show(t(`${title} (1/2 · 데이터 확인)`, `${title} (1/2 · Check data)`),
    `<div class="notice">${volumeInfo}${inspectionSummary()}</div>
    <p>${t('작업 전에 기존 파일을 백업할까요?', 'Back up existing files before continuing?')}</p>
    ${backupControl(cfg, true)}`, submitButton(t('작업 내용 확인', 'Review operation')), async values => {
    const report = await inspection;
    if (!report) return;
    const name = volumeName(v);
    const formatFields = exfatFields(v.label);
    showConfirm(t(`최종 삭제 확인 · ${title}`, `Final deletion check · ${title}`),
      `<div class="notice danger-banner" role="alert">${html(t(
        `“${name}” 볼륨의 기존 데이터가 영구적으로 삭제됩니다.`,
        `All existing data on the “${name}” volume will be permanently deleted.`))}</div>
      <p class="small muted">${reportCounts(report)}</p>
      ${adding ? field(t('포맷 후 추가할 오프라인 풀', 'Offline pool to join after formatting'), select('pool',
        pools.map(p => choice(p.pool_id, p.name + ' (' + p.mount_point + ')', selected)).join(''))) : canClear
        ? `<p>${t('데이터를 지우면 파일시스템, 레이블 및 클러스터 크기가 유지됩니다.', 'Clearing data preserves the file system, volume label, and allocation unit size.')}</p>
        <details class="advanced"><summary>${t('고급 옵션', 'Advanced options')}</summary>
          ${toggle(t('exFAT으로 재포맷', 'Reformat as exFAT'), 'reformat', false)}
          <fieldset id="reformatFields" disabled>${formatFields}</fieldset></details>` : formatFields}
      ${adding ? field(t('멤버 구성 변경', 'Member operation'), select('replace_id',
        choice('add', t('새 멤버로 추가', 'Add a new member'), 'add') +
        (detail?.member_ids ?? []).map(id => choice(String(id),
          t(`멤버 ID ${id} 교체`, `Replace member ID ${id}`), 'add')).join(''))) +
        `<p class="notice warning">${t('모든 파일을 새 구성으로 다시 쓰므로 임시 여유 공간이 필요합니다. 교체한 기존 USB의 데이터는 남아 있습니다. 분리했던 기존 USB는 다시 연결하지 마세요.',
          'All files are rewritten and need temporary free space. The old device retains its data. Keep a disconnected former member offline.')}</p>` : ''}
      ${adding ? `<p>${t('선택한 USB를 exFAT으로 포맷합니다.', 'The selected USB will be formatted as exFAT.')}</p>${backupPlan(report)}` : ''}
      ${report.has_user_data ? backupControl(cfg, values.has('backup')) : ''}
      <label class="choice"><input required type="checkbox" name="confirm">
        ${t('위 USB에서 기존 데이터가 삭제되는 것을 확인했어요.', 'I confirm that existing data on the USB volume shown above will be deleted.')}</label>`,
      submitButton(canClear ? t('데이터 지우기', 'Clear data') : adding ?
        t('포맷 후 구성 변경', 'Format and update members') : t('exFAT 포맷', 'Format as exFAT'), true), async final => {
        const member = memberInput(v, report, report.has_user_data && final.has('backup'));
        const clear = canClear && !final.has('reformat');
        showOperationProgress(title);
        await runJob<Mutation | null>(adding ? 'add_pool_member' : clear ? 'clear_exfat_data' : 'format_volume_with_backup',
          job_id => adding ? { req: { job_id, member, pool_id: str(final, 'pool'),
            replace_id: final.has('replace_id') && str(final, 'replace_id') !== 'add' ? Number(str(final, 'replace_id')) : null } } : clear ? { jobId: job_id, req: member } :
            { req: { job_id, ...member, label: str(final, 'label'), cluster_bytes: Number(str(final, 'cluster')) } },
          result => toast(result?.warning ?? (adding ? t('멤버 구성을 변경했어요.', 'Pool members updated.') :
            clear ? t('데이터를 지웠어요.', 'Data cleared.') : t('exFAT 포맷을 완료했어요.', 'exFAT format completed.')),
          result?.warning ? 'amber' : 'emerald'), refresh, adding ? {} : { steps: [
            { key: 'inspect_volumes', label: t('기존 데이터 검사', 'Check existing data') },
            ...backupSteps(final.has('backup') && report.has_user_data),
            verifyTargetStep(),
            clear ? { key: 'clear_volume', label: t('볼륨 데이터 삭제', 'Clear volume data') } : formatStep(),
          ] });
      });
    if (canClear) {
      confirmForm.querySelector<HTMLInputElement>('[name=reformat]')!.addEventListener('change', event => {
        const enabled = (event.target as HTMLInputElement).checked;
        element<HTMLFieldSetElement>('reformatFields').disabled = !enabled;
        confirmForm.querySelector<HTMLButtonElement>('[type=submit]')!.textContent = enabled ?
          t('exFAT으로 재포맷', 'Reformat as exFAT') : t('데이터 지우기', 'Clear data');
      });
    }
  });
  const inspection = inspectInDialog(step => step(jobId => inspect(v, jobId)), describeReport);
}

function describeDiskReport(disk: DiskDataReport): string {
  return `<ol class="review-list">${disk.volumes.map(v => `<li>
      <strong>${html(v.label || t('이름 없는 볼륨', 'Unnamed volume'))}</strong>
      <div class="path small muted">${html(v.volume_guid)}</div>
      ${v.readable && v.report
        ? `<span class="small muted">${t('접근 가능', 'Accessible')}</span>${describeReport(v.report)}`
        : `<span>${t('접근할 수 없어 백업할 수 없으며, 포맷하면 이 볼륨의 데이터가 삭제됩니다.',
          'This volume is inaccessible and cannot be backed up. Formatting will delete its data.')}</span>`}
    </li>`).join('')}</ol>`;
}

const checkDiskStep = () => ({ key: 'check_target', label: t('대상 디스크 확인', 'Check target disk') });
const verifyTargetStep = () => ({ key: 'verify_target', label: t('관리자 권한으로 대상 확인', 'Verify target as administrator') });
const formatStep = () => ({ key: 'format_exfat', label: t('exFAT 포맷', 'Format as exFAT') });
const backupSteps = (enabled: boolean) => enabled ? [{ key: 'backup', label: t('기존 파일 백업', 'Back up existing files') }] : [];

export async function mergeDiskDialog(diskNumber: number, diskVolumes: Volume[], cfg: Config,
  refresh: () => Promise<void>): Promise<void> {
  const title = t('합쳐서 exFAT 포맷', 'Merge and format as exFAT');
  const product = diskVolumes.find(v => v.product_name)?.product_name;
  const diskName = t(`디스크 ${diskNumber}`, `Disk ${diskNumber}`);
  const total = diskVolumes.find(v => v.disk_total_bytes > 0)?.disk_total_bytes ?? 0;
  const isDiskOnly = diskVolumes.length > 0 && diskVolumes.every(v => v.disk_only);
  const used = diskVolumes.reduce((sum, v) => sum + Math.max(0, v.total_bytes - v.free_bytes), 0);
  const diskMeta = (name: string | undefined, bytes: number) =>
    `${name ? `${diskName} · ` : ''}${t('전체 용량', 'Total capacity')} ${size(bytes)}${isDiskOnly ? '' : ` · ${usedCapacity(used)}`}`;
  const diskInfo = (name: string | undefined, bytes: number) => `<div class="notice"><strong>${html(name || diskName)}</strong>
    <div class="small muted">${diskMeta(name, bytes)}</div></div>`;
  const step1Backup = isDiskOnly
    ? `<p class="small muted">${t('Windows에서 접근할 수 있는 볼륨이 없어 기존 파일 백업은 건너뛰며, 포맷하면 디스크의 모든 데이터가 삭제됩니다.',
      'No Windows-accessible volume is present, so existing files cannot be backed up. Formatting will delete all data on this disk.')}</p>`
    : `<p>${t('작업 전에 접근 가능한 볼륨의 기존 파일을 백업할까요?', 'Back up existing files on accessible volumes before continuing?')}</p>
    ${backupControl(cfg, true)}`;
  show(t(`${title} (1/2 · 데이터 확인)`, `${title} (1/2 · Check data)`),
    `${diskInfo(product, total)}${inspectionSummary()}
    ${step1Backup}`, submitButton(t('작업 내용 확인', 'Review operation')), async values => {
    const disk = await inspection;
    if (!disk) return;
    const name = disk.product_name || product;
    const firstDataVolume = disk.volumes.find(v => v.report?.has_user_data) ?? disk.volumes.find(v => v.readable);
    const canBackup = disk.volumes.some(v => v.readable && v.report?.has_user_data);
    const volumes = disk.volumes.map(v => ({
      volume_guid: v.volume_guid, readable: v.readable, fingerprint: v.report?.fingerprint ?? null,
    }));
    showConfirm(t(`최종 삭제 확인 · ${title}`, `Final deletion check · ${title}`),
      `<div class="notice danger-banner" role="alert">${t(
        `${diskName}의 모든 파티션이 삭제되며, 기존 데이터는 영구적으로 삭제됩니다.`,
        `All partitions on ${diskName} will be removed and existing data will be permanently deleted.`)}</div>
      <p class="small muted">${name ? `${html(name)} · ` : ''}${isDiskOnly ? `${t('전체 용량', 'Total capacity')} ${size(total)}` : usedCapacity(used)}</p>
      ${exfatFields(firstDataVolume?.label ?? '')}
      ${canBackup ? backupControl(cfg, values.has('backup')) : ''}
      <label class="choice"><input required type="checkbox" name="confirm">
        ${t('이 디스크의 모든 파티션을 삭제하고 하나의 exFAT 볼륨으로 합치는 것을 확인했어요.',
          'I confirm that all partitions on this disk will be deleted and replaced with one exFAT volume.')}</label>`,
    submitButton(title, true), async final => {
      const backup = canBackup && final.has('backup');
      showOperationProgress(title);
      await runJob('merge_disk_to_single_exfat', job_id => ({ req: {
        job_id, disk_number: diskNumber, label: str(final, 'label'), cluster_bytes: Number(str(final, 'cluster')),
        backup, allow_data_loss: !backup, volumes,
      } }), () => toast(t('디스크를 단일 exFAT 볼륨으로 포맷했어요.', 'Disk formatted as a single exFAT volume.'), 'emerald'), refresh, {
        steps: [
          checkDiskStep(),
          { key: 'reinspect', label: t('볼륨 재확인', 'Recheck volumes') },
          ...backupSteps(backup && disk.volumes.some(v => v.report?.has_user_data)),
          verifyTargetStep(),
          { key: 'verify_disk', label: t('디스크 및 파티션 확인', 'Verify disk and partitions') },
          { key: 'clear_disk', label: t('기존 파티션 삭제', 'Clear existing partitions') },
          { key: 'init_disk', label: t('디스크 초기화', 'Initialize disk') },
          { key: 'new_partition', label: t('새 파티션 생성', 'Create partition') },
          { key: 'wait_volume', label: t('새 볼륨 인식 대기', 'Wait for new volume') },
          formatStep(),
        ],
      });
    });
  });
  const inspection = inspectInDialog(step => step(async jobId => {
    const disk = await call<DiskDataReport>('inspect_disk_data', { diskNumber, jobId });
    if (disk.has_usbpool_dir) {
      if (disk.has_pool_manifest !== false || !disk.orphan_usbpool_volume_guids?.length) {
        throw new Error(t('이 디스크에 풀 저장소가 있어요. 기존 풀을 스캔해 주세요.',
          'This disk contains pool storage. Scan for an existing pool.'));
      }
      const ok = window.confirm(t(
        '이 디스크에 이전 풀 생성이 중단되어 남은 불완전한 .usbpool 폴더(pool.json 없음)가 있어요.\n\n이 폴더를 삭제하고 계속할까요?',
        'This disk has an incomplete .usbpool folder (missing pool.json) left by an interrupted pool creation.\n\nDelete it and continue?',
      ));
      if (!ok) {
        throw new Error(t(
          '이 디스크에 불완전한 .usbpool 폴더가 남아 있어요. 정리한 뒤 다시 시도해 주세요.',
          'An incomplete .usbpool folder remains on this disk. Clean it up and try again.',
        ));
      }
      for (const volumeGuid of disk.orphan_usbpool_volume_guids) {
        await call('cleanup_orphan_usbpool_dir', { volumeGuid });
      }
      const refreshed = await call<DiskDataReport>('inspect_disk_data', { diskNumber, jobId });
      if (refreshed.has_usbpool_dir) {
        throw new Error(t('이 디스크에 풀 저장소가 있어요. 기존 풀을 스캔해 주세요.',
          'This disk contains pool storage. Scan for an existing pool.'));
      }
      return refreshed;
    }
    return disk;
  }), describeDiskReport, [
    checkDiskStep(),
    { key: 'inspect_volumes', label: t('볼륨 데이터 검사', 'Inspect volume data') },
  ]);
}

function mergeDiskHint(volumes: Volume[]): string {
  return volumes.some(v => v.disk_partition_count >= 2 || v.can_merge_disk_format)
    ? `<p class="small muted">${t('파티션이 여러 개로 나뉜 USB에서도 각 데이터 파티션을 개별적으로 선택할 수 있어요. 전체를 하나로 합치려면 USB 볼륨 화면에서 병합 포맷을 사용하세요.',
      'On a USB device with multiple partitions, you can select individual data partitions directly. To combine the whole drive into one volume, use merge and format on the USB volumes screen.')}</p>`
    : '';
}

export function chooseVolume(volumes: Volume[], choose: (volume: Volume) => Promise<void>): void {
  const available = volumes.filter(formattable);
  const picker = available.length ? field(t('대상 USB', 'Target USB'), select('volume',
    available.map(v => {
      const partition = partitionDescription(v);
      const label = `${volumeName(v)} · ${size(v.total_bytes)}${partition ? ` · ${partition}` : ''}`;
      return choice(v.volume_guid, label, '');
    }).join('')))
    : empty(t('풀에 추가할 수 있는 USB가 없어요.', 'No USB volumes are available to add.'));
  show(t('추가할 USB 선택', 'Choose a USB volume'), picker + mergeDiskHint(volumes),
    available.length ? submitButton(t('데이터 검사', 'Inspect existing data')) : '', async values => {
      const v = available.find(v => v.volume_guid === str(values, 'volume'));
      if (v) await choose(v);
    });
}

export function chooseTargetPoolDialog(volume: Volume, pools: RegisteredPool[], statusFor: (id: string) => PoolStatus,
  preview: boolean, choose: (pool: RegisteredPool) => Promise<void>): void {
  const descriptions: Record<PoolStatus, string> = {
    offline: t('오프라인 · 추가 가능', 'Offline · Ready to add'),
    mounted: t('마운트됨 · 먼저 안전 언마운트 필요', 'Mounted · Safely unmount first'),
    mounting: t('마운트 중', 'Mounting'),
    draining: t('안전 언마운트 중', 'Safely unmounting'),
    faulted: t('장치 누락 또는 오류', 'Missing device or error'),
    checking: t('풀 상태 확인 중', 'Checking pool status'),
  };
  const available = pools.filter(pool => statusFor(pool.pool_id) === 'offline');
  show(t('대상 풀 선택', 'Choose a target pool'), `<p>${html(volumeName(volume))} · ${size(volume.total_bytes)}</p>
    <fieldset class="target-pools"><legend class="sr-only">${t('등록된 USB 풀', 'Registered USB pools')}</legend>
      ${pools.map(pool => {
        const status = statusFor(pool.pool_id);
        const enabled = status === 'offline';
        return `<label class="choice target-pool">
          <input type="radio" name="pool" value="${html(pool.pool_id)}" ${enabled ? 'required' : 'disabled'}>
          ${driveBadge(pool, status)}
          <span><strong>${html(pool.name)}</strong><small class="muted">${descriptions[status]}</small></span>
        </label>`;
      }).join('')}
    </fieldset>
    ${preview ? `<p class="small muted">${t('데이터 검사는 데스크톱 앱에서 실행하세요.', 'Inspect data in the desktop app.')}</p>` : ''}
    ${!available.length ? `<p class="small muted">${t('멤버를 추가하려면 대상 풀이 오프라인 상태여야 합니다.',
      'The target pool must be offline before adding a member.')}</p>` : ''}`,
    `<button type="submit" class="button primary" ${preview || !available.length ? 'disabled' : ''}>
      ${t('다음: 데이터 검사', 'Next: Inspect data')}</button>`, async values => {
      const pool = available.find(p => p.pool_id === str(values, 'pool'));
      if (!pool || preview) return;
      const status = statusFor(pool.pool_id);
      if (status !== 'offline') throw new Error(descriptions[status]);
      await choose(pool);
    });
}

const selectedMountMode = (values: FormData): MountMode =>
  str(values, 'mount_mode') === 'network' ? 'network' : 'disk';

function mountModeField(mode: MountMode): string {
  return field(t('마운트 모드', 'Mount mode'), select('mount_mode',
    choice('disk', t('로컬 디스크 (기본)', 'Local disk (default)'), mode) +
    choice('network', t('네트워크 드라이브 (고속 쓰기)', 'Network drive (fast writes)'), mode)));
}

const networkModeNote = () => t(
  '네트워크 드라이브 모드는 Defender로 인한 쓰기 지연을 줄여요. 탐색기의 ‘네트워크 위치’에 표시되며 삭제한 파일은 휴지통에 들어가지 않아요.',
  'Network drive mode reduces Defender write delays. The drive appears under Network locations in File Explorer, and deleted files bypass the Recycle Bin.');

export function poolSettingsDialog(pool: RegisteredPool, letters: string[], preview: boolean, mounted: boolean,
  refresh: () => Promise<void>): void {
  if (preview) return;
  const currentLetter = pool.mount_point.replace(/:$/, '').toUpperCase();
  const driveOptions = [...new Set([currentLetter, ...letters].filter(Boolean))];
  const body = `<p><strong>${html(pool.name)}</strong><br>
    <span class="mono small muted path">${html(pool.meta_dir)}</span></p>
    <div class="split pool-settings-fields">
      ${field(t('드라이브 문자', 'Drive letter'), `<select name="letter" ${mounted ? 'disabled' : ''}>
        ${currentLetter ? '' : choice('', t('드라이브 문자 선택', 'Choose a drive letter'), currentLetter)}
        ${driveOptions.map(letter => choice(letter, letter + ':', currentLetter)).join('')}</select>`)}
      ${mountModeField(pool.mount_mode ?? 'disk')}
      ${field(t('압축', 'Compression'), select('compression', ['zstd', 'lz4', 'none'].map(codec => choice(codec, codec, pool.compression)).join('')))}
      ${field(t('쓰기 캐시 모드', 'Write cache mode'), select('cache_mode', ['write-back', 'write-through'].map(mode => choice(mode, mode, pool.cache_mode)).join('')))}
      <div id="batchFileDeletesControl"${pool.cache_mode === 'write-back' ? '' : ' hidden'}>
        ${toggle(t('빠른 일괄 삭제', 'Fast batch deletes'), 'batch_file_deletes', pool.batch_file_deletes ?? false)}
        <div id="groupDeleteSyncControl" hidden>
          ${toggle(t('로컬 동기화도 묶기 (가장 빠름)', 'Group local syncs (fastest)'), 'group_delete_sync', pool.group_delete_sync ?? false)}
          <p class="notice warning">${t(
            '여러 파일의 삭제 기록을 한 번에 디스크에 저장합니다. 저장 전에 전원이 끊기면 최근 삭제한 파일이 다시 나타날 수 있습니다.',
            'Sync several deletions to disk at once. A power loss before the sync can undo recent deletions.')}</p>
        </div>
        <p id="batchFileDeletesWarning" class="notice warning" role="status"${pool.batch_file_deletes ? '' : ' hidden'}>${t(
          '삭제 기록은 먼저 로컬 DB에 저장됩니다. USB에 복제되기 전에 로컬 DB까지 손실되면 삭제한 파일이 다시 복구될 수 있습니다.',
          'Deletion records are saved to the local database first. If the local database is also lost before the records are copied to USB, deleted files may reappear.')}</p>
      </div>
      ${field(t('USB 속도 제한 (%)', 'USB speed limit (%)'),
        textInput('usb_speed_limit_percent', String(pool.usb_speed_limit_percent ?? 100), 'type="number" required min="1" max="100" step="1"'))}
      ${cacheSizeFields(pool.ram_cache_mb, pool.cache_mb)}
    </div>
    ${toggle(t('Hot/Cold 자동 티어링', 'Automatic hot/cold tiering'), 'tier', pool.auto_tier_enabled)}
    ${toggle(t('Windows 시작 시 자동 마운트', 'Auto-mount at Windows startup'), 'auto_mount', pool.auto_mount)}
    <p class="small muted">${t('USB 속도 제한 100%는 무제한이고 로컬 디스크 캐시 한도 0 MiB는 RAM 전용이에요. 마운트 모드, 압축, 캐시, USB 속도 제한 변경은 다음 마운트부터 적용돼요.', 'A 100% USB speed limit means unlimited. A 0 MiB disk cache limit means RAM-only. Changes to mount mode, compression, cache, and the USB speed limit take effect on the next mount.')}</p>
    <p class="small muted">${networkModeNote()}</p>`;
  show(t('풀 설정', 'Pool settings'), body, submitButton(t('저장', 'Save')), async values => {
    const ramCacheMb = Number(values.get('ram_cache_mb'));
    const cacheMb = Number(values.get('cache_mb'));
    const autoTierEnabled = cacheMb > 0 && values.has('tier');
    const autoMount = values.has('auto_mount');
    const compression = str(values, 'compression');
    const cacheMode = str(values, 'cache_mode');
    const batchFileDeletes = cacheMode === 'write-back' && values.has('batch_file_deletes');
    const groupDeleteSync = batchFileDeletes && values.has('group_delete_sync');
    const usbSpeedLimitPercent = Number(values.get('usb_speed_limit_percent'));
    const driveLetter = str(values, 'letter').toUpperCase() || undefined;
    const mountMode = selectedMountMode(values);
    await call<boolean>('update_pool_cache', {
      poolId: pool.pool_id, ramCacheMb, cacheMb, autoTierEnabled, autoMount, compression, cacheMode, batchFileDeletes, groupDeleteSync,
      usbSpeedLimitPercent, driveLetter, mountMode,
    });
    if (dialogKind !== 'updates') dialog.close();
    await refresh();
    toast(t('풀 설정을 저장했어요.', 'Pool settings saved.'), 'emerald');
  });
  (form.elements.namedItem('cache_mb') as HTMLInputElement | null)?.addEventListener('input', () => syncCacheTiering(form));
  syncCacheTiering(form);
  const batchDeletes = form.querySelector<HTMLInputElement>('input[name="batch_file_deletes"]')!;
  const batchDeleteMode = form.elements.namedItem('cache_mode') as HTMLSelectElement;
  const batchDeleteControl = element('batchFileDeletesControl');
  const batchDeleteWarning = element('batchFileDeletesWarning');
  const syncBatchDeletes = () => {
    const enabled = batchDeleteMode.value === 'write-back';
    batchDeleteControl.hidden = !enabled;
    batchDeleteWarning.hidden = !enabled || !batchDeletes.checked;
    element('groupDeleteSyncControl').hidden = batchDeleteWarning.hidden;
  };
  batchDeleteMode.addEventListener('change', syncBatchDeletes);
  batchDeletes.addEventListener('change', syncBatchDeletes);
  syncBatchDeletes();
}

export function formatPoolDialog(pool: RegisteredPool, refresh: () => Promise<void>): void {
  if (formattingPool) return;
  const title = t('풀 포맷', 'Format pool');
  const warning = t(
    `“${pool.name}” 풀의 파일과 폴더 전체를 삭제합니다. 풀 설정과 USB에 있는 다른 파일은 유지됩니다. 이 작업은 되돌릴 수 없습니다.`,
    `All files and folders in the “${pool.name}” pool will be deleted. Pool settings and other files on the USB drives will remain. This cannot be undone.`);
  showConfirm(title, `<p><strong>${html(pool.name)}</strong></p>
    <p class="notice danger-banner" role="alert">${html(warning)}</p>
    <p class="notice warning" role="status">${t(
      '작업이 중단되면 일부 파일과 폴더만 삭제될 수 있습니다. v5는 삭제한 파일 데이터와 사용하지 않는 패리티 끝부분을 회수하며 완료 기록은 유지합니다.',
      'An interruption may leave some files and folders undeleted. v5 reclaims deleted file data and unused parity tails while keeping the commit logs.')}</p>
    ${field(t('계속하려면 풀 이름을 정확히 입력하세요.', 'Type the exact pool name to continue.'),
      '<input class="input" name="confirmation" type="text" autocomplete="off" autocapitalize="off" spellcheck="false" required>')}`,
    submitButton(title, true), async values => {
      const confirmation = String(values.get('confirmation') ?? '');
      if (confirmation !== pool.name) {
        throw new Error(t(`풀 이름이 일치하지 않습니다. “${pool.name}”을(를) 그대로 입력해 주세요.`,
          `The pool name does not match. Type “${pool.name}” exactly.`));
      }
      if (formattingPool) return;
      formattingPool = true;
      const confirmBody = element('confirmBody');
      const submitControl = confirmForm.querySelector<HTMLButtonElement>('button[type="submit"]');
      const progress = document.createElement('p');
      progress.className = 'muted small';
      progress.setAttribute('role', 'status');
      progress.textContent = t('풀을 포맷하고 있어요. 작업이 끝날 때까지 기다려 주세요.',
        'Formatting the pool. Please wait until it finishes.');
      confirmBody.append(progress);
      if (submitControl) submitControl.disabled = true;
      try {
        await call<void>('format_pool', { poolId: pool.pool_id, confirmation });
        confirmDialog.close();
        toast(t('풀을 포맷했어요.', 'Pool formatted.'), 'emerald');
      } catch (error) {
        progress.remove();
        if (confirmDialog.open && submitControl) submitControl.disabled = false;
        throw error;
      } finally {
        formattingPool = false;
        await refresh();
      }
    });
}

export function unregisterDialog(pool: PoolDetail, refresh: () => Promise<void>): void {
  const title = t('풀 등록 해제', 'Unregister pool');
  show(title, `<p><strong>${html(pool.pool.name)}</strong><br>
    <span class="mono path">${html(pool.pool.meta_dir)}</span></p>
    <p>${t('USB 드라이브의 데이터는 유지돼요.', 'Data on the USB drives stays in place.')}</p>
    ${toggle(t('로컬 풀 저장소(메타데이터·캐시)도 함께 삭제', 'Also delete local pool storage (metadata & cache)'), 'deleteStorage', false)}
    <p id="unregister-storage-warning" class="notice warning" role="status" hidden>
      ${t('로컬 메타데이터와 캐시가 삭제돼요. 이후에는 풀 스캔으로 이 풀을 재연결할 수 없어요.',
        'Deleting local metadata and cache prevents reconnecting this pool through a later scan.')}</p>`,
    submitButton(t('등록 해제', 'Unregister'), true), async values => {
      await call('unregister_pool', {
        poolId: pool.pool.pool_id, deleteLocalStorage: values.has('deleteStorage'),
      });
      if (dialogKind !== 'updates') dialog.close();
      await refresh();
    });
  const checkbox = form.querySelector<HTMLInputElement>('input[name="deleteStorage"]');
  const warning = element('unregister-storage-warning');
  checkbox?.setAttribute('aria-describedby', warning.id);
  checkbox?.addEventListener('change', () => { warning.hidden = !checkbox.checked; });
}

function scanStatus(pool: Scan): string {
  const registered = pool.registered ? badge(t('등록됨', 'Registered')) : '';
  if (pool.found_count === 0) {
    return registered + (pool.metadata_available
      ? badge(t('로컬 저장소만 남음', 'Local storage only'), 'amber')
      : badge(t('손상된 로컬 저장소', 'Damaged local storage'), 'coral'));
  }
  if (!pool.metadata_available) {
    return registered + badge(t('로컬 메타데이터 복구 필요', 'Local metadata recovery required'), 'coral');
  }
  if (pool.missing_ids.length > 0) {
    return registered + badge(t('멤버 누락', 'Members missing'), 'amber');
  }
  return registered || badge(t('등록 가능', 'Ready to register'), 'emerald');
}

export async function scanDialog(refresh: () => Promise<void>, onRegistered?: (pool: RegisteredPool) => void): Promise<void> {
  const title = t('기존 풀 스캔', 'Scan for existing pools');
  show(title, `<div id="scanLoading" aria-live="polite">${t('기존 풀을 찾고 있어요…', 'Scanning for existing pools…')}</div>`);
  const loading = element('scanLoading');
  const found = await call<Scan[]>('scan_pools').catch(error => {
    if (dialog.open && loading.isConnected) {
      loading.innerHTML = `<p class="notice warning" role="alert">${html(errorText(error))}</p>`;
    }
  });
  if (!found || !dialog.open || !loading.isConnected) return;
  const selectable = (p: Scan) => !p.registered && p.found_count > 0;
  let letters: string[] = [];
  let letterError = '';
  if (found.some(selectable)) {
    try {
      letters = await call<string[]>('get_available_drive_letters');
    } catch (error) {
      letterError = `<p class="notice warning" role="alert">${html(errorText(error))}</p>`;
    }
  }
  if (!dialog.open || !loading.isConnected) return;
  const deleteLabel = t('로컬 저장소 삭제', 'Delete local storage');
  const cards = found.map((p, index) => {
    const missing = p.expected_count === null ? '' : t(
      ` · ${p.missing_ids.length}대 누락`, ` · ${p.missing_ids.length} missing`);
    return `<div class="scan-card"><label class="choice">
      <input type="radio" name="pool" value="${html(p.pool_id)}" ${selectable(p) ? 'required' : 'disabled'}>
      <span><strong>${html(p.name)}</strong> ${scanStatus(p)}
      <small class="mono path">${html(p.meta_dir)}</small>
      <small>${t(`USB 멤버 ${p.found_count}대 발견`, `${p.found_count} USB members found`)}${missing}</small>
      ${p.meta_dir_exists ? `<small>${t('로컬 저장소', 'Local storage')} · ${size(p.storage_bytes)}</small>` : ''}
      </span></label>
      ${p.deletable ? `<button type="button" class="button mini danger" data-scan-delete="${index}"
        aria-label="${html(`${deleteLabel} · ${p.name}`)}">${deleteLabel}</button>` : ''}
      </div>`;
  }).join('');
  show(title, cards ? `<div class="choices">${cards}</div>${letterError}${letters.length ? `<div class="split">
    ${field(t('가상 드라이브 문자', 'Virtual drive letter'), select('letter', options([...letters].reverse())))}
    ${toggle(t('Windows 시작 시 자동 마운트', 'Auto-mount at Windows startup'), 'auto', false)}</div>` : ''}` :
    empty(t('발견된 풀이 없어요.', 'No existing pools found.')),
    letters.length ? submitButton(t('선택한 풀 등록', 'Register selected pool')) : '', async values => {
      if (found.some(p => p.pool_id === str(values, 'pool') && p.format_version === 4)) {
        show(t('기존 풀 사용 불가', 'Legacy pool unavailable'), legacyPoolMessage(), '', undefined, 'info');
        return;
      }
      const p = await call<RegisteredPool>('register_scanned_pool', {
        poolId: str(values, 'pool'), driveLetter: str(values, 'letter'), autoMount: values.has('auto'),
      });
      if (dialogKind !== 'updates') dialog.close();
      onRegistered?.(p);
      toast(t(`${p.name} 풀을 등록했어요.`, `Registered ${p.name}.`), 'emerald');
      await refresh();
    });
  form.querySelectorAll<HTMLButtonElement>('[data-scan-delete]').forEach(control => {
    const pool = found[Number(control.dataset.scanDelete)];
    control.addEventListener('click', () => {
      if (busy || submitting || confirmDialog.open) return;
      showConfirm(deleteLabel, `<p><strong>${html(pool.name)}</strong><br>
        <span class="mono path">${html(pool.meta_dir)}</span></p>
        <p class="notice warning">${t('로컬 메타데이터와 캐시를 영구 삭제해요. USB 드라이브의 데이터는 유지돼요.',
          'This permanently deletes local metadata and cache. Data on the USB drives stays in place.')}</p>`,
        submitButton(deleteLabel, true), async () => {
          await call('delete_unregistered_pool_storage', { metaDir: pool.meta_dir });
          confirmDialog.close();
          toast(t('로컬 저장소를 삭제했어요.', 'Local storage deleted.'), 'emerald');
          await scanDialog(refresh, onRegistered);
          await refresh();
        });
    });
  });
}

export function rebuildMetadataDialog(pool: PoolDetail, refresh: () => Promise<void>): void {
  const title = t('메타데이터 재구성', 'Rebuild metadata');
  show(title, `<p><strong>${html(pool.pool.name)}</strong></p>
    <p>${t('연결된 USB의 완료 기록과 데이터로 로컬 메타데이터를 재구성합니다. 시작하기 전에 풀의 USB를 모두 연결하세요.',
      'Rebuild local metadata from the commit logs and data on connected USB devices. Connect all pool members before starting.')}</p>
`,
    submitButton(title), async () => {
      const progress = element('dialogProgress');
      progress.textContent = t('메타데이터를 재구성하고 있어요…', 'Rebuilding metadata…');
      progress.hidden = false;
      const report = await call<{
        used_backup_gen: number | null;
        recovered_files: number;
        partial_files: number;
        unrecoverable_files: number;
        lost_bytes: number;
        missing_members: number[];
        skipped_corrupt: number;
        unprotected_stripes: number;
      }>('rebuild_pool_metadata', { poolId: pool.pool.pool_id }).finally(() => { progress.hidden = true; });
      await refresh();
      const issues = [
        report.partial_files > 0 ? t(`일부만 복구된 파일 ${report.partial_files}개`, `Partially recovered files: ${report.partial_files}`) : '',
        report.unrecoverable_files > 0 ? t(`복구 불가 파일 ${report.unrecoverable_files}개`, `Unrecoverable files: ${report.unrecoverable_files}`) : '',
        report.lost_bytes > 0 ? t(`손실된 데이터 ${size(report.lost_bytes)}`, `Lost data: ${size(report.lost_bytes)}`) : '',
        report.missing_members.length ? t(`누락된 USB 멤버 ${report.missing_members.map(id => id + 1).join(', ')}`,
          `Missing USB members: ${report.missing_members.map(id => id + 1).join(', ')}`) : '',
        report.skipped_corrupt > 0 ? t(`건너뛴 손상 항목 ${report.skipped_corrupt}개`, `Corrupt items skipped: ${report.skipped_corrupt}`) : '',
        report.unprotected_stripes > 0 ? t(`패리티 보호가 없는 스트라이프 ${report.unprotected_stripes}개`,
          `Stripes without parity protection: ${report.unprotected_stripes}`) : '',
      ].filter(Boolean);
      show(t('메타데이터 재구성 결과', 'Metadata rebuild results'),
        `<p>${t(`복구된 파일 ${report.recovered_files}개`, `Recovered files: ${report.recovered_files}`)}</p>
        ${report.used_backup_gen === null ? '' : `<p>${t(`사용한 백업 세대 ${report.used_backup_gen}`,
          `Backup generation used: ${report.used_backup_gen}`)}</p>`}
        ${issues.length ? `<ul class="notice warning">${issues.map(issue => `<li>${html(issue)}</li>`).join('')}</ul>` : ''}`,
        '', undefined, 'info');
    });
}

export async function resumeMaintenanceDialog(pool: PoolDetail, refresh: () => Promise<void>): Promise<void> {
  const poolId = pool.pool.pool_id;
  const roots = await call<string[]>('v5_maintenance_participants', { poolId });
  const title = t('유지보수 재개', 'Resume maintenance');
  show(title, `<p>${t('아래 멤버를 원래 경로에 모두 연결한 뒤 중단된 작업을 재개하세요.',
    'Reconnect all listed members at their original paths, then resume the interrupted operation.')}</p>
    <ul>${roots.map(root => `<li class="mono path">${html(root)}</li>`).join('')}</ul>`,
    submitButton(title), async () => {
      await call('resume_pool_maintenance', { poolId, roots });
      dialog.close();
      await refresh();
      toast(t('유지보수를 완료했어요.', 'Maintenance completed.'), 'emerald');
    });
}

export function verifiedImportDialog(pool: PoolDetail, refresh: () => Promise<void>): void {
  const title = t('검증 가져오기', 'Verified import');
  show(title, `<p>${t('USB에 기록한 파일을 다시 읽어 원본과 일치하는지 확인한 뒤 풀에 표시해요.',
    'The file appears in the pool after its USB copy has been read back and checked against the source.')}</p>
    ${field(t('원본 파일의 전체 경로', 'Full source file path'), textInput('source', '', 'required'))}
    ${field(t('풀 안의 대상 경로', 'Destination path in the pool'), textInput('target', '', 'required'))}
    ${toggle(t('같은 이름의 파일 교체', 'Replace an existing file'), 'replace', false)}`,
    submitButton(title), async values => runJob<{ bytes: number }>('import_verified_file', jobId => ({
      poolId: pool.pool.pool_id, jobId, source: str(values, 'source'), target: str(values, 'target'),
      replace: values.has('replace'),
    }), result => {
      toast(t(`가져오기 완료 · ${size(result.bytes)}`, `Import complete · ${size(result.bytes)}`), 'emerald');
    }, refresh));
}

export function removeDialog(pool: PoolDetail, memberId: number, refresh: () => Promise<void>,
  expectedVolumeGuid?: string): void {
  const title = pool.space?.members.find(m => m.member_id === memberId)?.state === 'removing'
    ? t('멤버 대피 계속', 'Resume member evacuation') : t('멤버 제거 및 대피', 'Remove and evacuate member');
  show(title, `<p><strong>${html(pool.pool.name)}</strong> · ${t('멤버', 'Member')} ${memberId}</p>
    <p class="notice warning">${t(
      '남은 멤버로 모든 데이터를 다시 기록하므로 남은 USB에 충분한 여유 공간이 필요합니다. 제거된 USB의 기존 데이터는 보관되며 풀 멤버십만 해제됩니다.',
      'All live data is rewritten onto the remaining members, so enough free space is required. Existing data on the removed USB stays as a backup while its pool membership is released.')}</p>
    ${toggle(t('완료 후 드라이브 문자 복원', 'Restore drive letter afterward'), 'restore', true)}`, submitButton(title, true),
    async values => runJob<Mutation>('remove_pool_member', job_id => ({ req: {
      job_id, pool_id: pool.pool.pool_id, member_id: memberId, restore_letter: values.has('restore'),
      expected_volume_guid: expectedVolumeGuid,
    } }), result => {
      const restored = result.letter ? ` · ${result.letter}:` : '';
      const moved = size(result.moved_bytes);
      toast(result.warning ?? t(`멤버 제거 완료 · ${moved}${restored}`, `Member removed · ${moved}${restored}`),
        result.warning ? 'amber' : 'emerald');
    }, refresh));
}

export function maintenanceDialog(pool: PoolDetail, verify: boolean, refresh: () => Promise<void>, verified: (message: string) => void): void {
  const title = verify ? t('풀 무결성 검사', 'Verify pool integrity') : t('풀 리밸런스', 'Rebalance pool');
  const repairToggle = verify ? toggle(
    t('복구 가능한 손상 자동 수리', 'Automatically repair recoverable damage'),
    'repair', false) : '';
  show(title, `<p><strong>${html(pool.pool.name)}</strong> · ${verify ?
    t('파일을 읽을 수 있는지 확인하고 프레임·패리티 체크섬을 검사합니다.',
      'Checks file readability and verifies frame and parity checksums.') :
    t('사용 중인 데이터와 패리티를 새로 작성하고 삭제·덮어쓰기로 생긴 빈 공간을 회수합니다. 새 사본을 위한 임시 공간이 필요합니다.',
      'Rewrites live data and parity to reclaim space from deletions and overwrites. Temporary space for a new copy is required.')}</p>${repairToggle}`,
    submitButton(t('시작', 'Start')), async values => {
      if (verify) {
        await runJob<{
          files: number;
          bytes: number;
          stripes_repaired: number;
          parity_repaired: number;
          packs_repaired: number;
          repair_requested: boolean;
        }>('verify_pool',
          jobId => ({ poolId: pool.pool.pool_id, jobId, repair: values.has('repair') }), result => {
            const readability = t(`읽기 정상 · ${result.files}개 · ${size(result.bytes)}`,
              `Read OK · ${result.files} files · ${size(result.bytes)}`);
            const repaired = result.stripes_repaired + result.parity_repaired + result.packs_repaired;
            const checksum = repaired > 0
              ? t(`체크섬 손상 ${repaired}건 수리 완료`, `Checksum damage repaired · ${repaired}`)
              : result.repair_requested ? t('체크섬 정상', 'Checksums OK')
                : t('체크섬 정상 (검사 전용)', 'Checksums OK (check only)');
            const message = `${readability} · ${checksum}`;
            verified(message);
            toast(message, 'emerald');
          }, refresh, { failed: message => verified(t('검사 실패', 'Verification failed') + ' · ' + message) });
        return;
      }
      await runJob<{ moved_bytes: number }>('rebalance_pool',
        jobId => ({ poolId: pool.pool.pool_id, jobId }), result => {
          toast(t(`리밸런스 완료 · ${size(result.moved_bytes)} 이동`, `Rebalanced · ${size(result.moved_bytes)} moved`), 'emerald');
        }, refresh);
    });
}

const unusedDraft = new FormData();
const selectedRaidMode = (values: FormData): RaidMode => str(values, 'raid_mode') === 'raid0' ? 'raid0' : 'raid5';

export function builder(cfg: Config, volumes: Volume[], letters: string[], preview: boolean, draft = unusedDraft): string {
  const candidates = volumes.filter(formattable);
  const initial = draft === unusedDraft;
  const checked = (key: string, fallback: boolean) => initial ? fallback : draft.has(key);
  const selected = draft.getAll('member');
  const raidMode: RaidMode = initial ? 'raid5' : selectedRaidMode(draft);
  const previousLetter = str(draft, 'letter');
  const letter = letters.includes(previousLetter) ? previousLetter : letters[0] ?? '';
  const picker = candidates.length ? `<div class="choices">${candidates.map(v =>
      `<label class="choice"><input type="checkbox" name="member" value="${html(v.volume_guid)}" ${selected.includes(v.volume_guid) ? 'checked' : ''}>
        <span>${targetDescription(v)}</span></label>`).join('')}</div>`
    : empty(t('사용할 수 있는 USB를 연결해 주세요.', 'Connect a USB volume to get started.'));
  const assigned = volumes.filter(v => v.pool_membership);
  const assignedSection = assigned.length ? `<section class="assigned-volumes">
    <h3>${t('다른 풀에 소속된 USB', 'USB volumes assigned to other pools')} (${assigned.length})</h3>
    <div class="choices">${assigned.map(v => `<div class="choice assigned-volume">
      <input type="checkbox" disabled aria-label="${html(volumeName(v))}">
      <div>${targetDescription(v)}${membershipBadge(v.pool_membership!, cfg.pools)}</div>
      </div>`).join('')}</div>
  </section>` : '';
  return `<form class="builder" id="builderForm">
    ${panel(t('대상 USB 선택', 'Select USB volumes'), picker + mergeDiskHint(volumes) + assignedSection)}
    ${panel(t('풀 구성', 'Pool configuration'), `
      <div class="split">
        ${field(t('풀 이름', 'Pool name'), textInput('name', str(draft, 'name'), 'required maxlength="70" placeholder="WorkPool"'))}
        ${field(t('드라이브 문자', 'Drive letter'), select('letter', letters.map(l => choice(l, l + ':', letter)).join('')))}
      </div>
      <fieldset class="raid-fieldset">
        <legend>${t('RAID 모드', 'RAID mode')}</legend>
        <div class="choices">
          <label class="choice">
            <input type="radio" name="raid_mode" value="raid5" ${raidMode === 'raid5' ? 'checked' : ''}>
            <span><strong>RAID 5 · v5</strong> · ${t('패리티 보호 · 단일 장애 복구', 'Parity · Single-drive fault tolerance')}
              <small class="muted">${t('USB 2대 이상(권장 3대+) · 멤버 1대 손상 시 복구 가능', '2+ USBs (3+ recommended) · Recovers from 1 failed member')}</small></span>
          </label>
          <label class="choice">
            <input type="radio" name="raid_mode" value="raid0" ${raidMode === 'raid0' ? 'checked' : ''}>
            <span><strong>RAID 0 · v5</strong> · ${t('스트라이핑 · 최대 용량·속도', 'Striping · Max capacity & speed')}
              <small class="muted">${t('USB 1대 이상 · 패리티 없음 (멤버 손실 시 복구 불가)', '1+ USBs · No parity (no redundancy if a member fails)')}</small></span>
          </label>
        </div>
      </fieldset>
      <div class="builder-total">
        <span>${t('예상 가용 용량', 'Estimated usable capacity')}</span>
        <output id="builderCapacity">—</output>
        <p class="small muted" id="builderCapacityHint"></p>
      </div>
      ${backupControl(cfg, checked('backup', true))}
      ${toggle(t('생성 후 즉시 마운트', 'Mount after creation'), 'mount', checked('mount', true))}
      <details class="advanced" ${draft.has('advanced-open') ? 'open' : ''}><summary>${t('고급 옵션', 'Advanced options')}</summary>
        <div class="split">
          ${mountModeField(selectedMountMode(draft))}
          ${field(t('수명 보호 예약 (%)', 'Endurance reserve (%)'), textInput('reserve', str(draft, 'reserve') || '0', 'type="number" required min="0" max="50"'))}
          ${field(t('압축', 'Compression'), select('compression', ['zstd', 'lz4', 'none'].map(c => choice(c, c, str(draft, 'compression') || 'zstd')).join('')))}
          ${field(t('쓰기 캐시 모드', 'Write cache mode'), select('cache', ['write-back', 'write-through'].map(c => choice(c, c, str(draft, 'cache') || 'write-back')).join('')))}
          ${field(t('USB 속도 제한 (%)', 'USB speed limit (%)'),
            textInput('limit', str(draft, 'limit') || '100', 'type="number" required min="1" max="100" step="1"'))}
          ${cacheSizeFields(initial ? 512 : str(draft, 'ram_cache_mb'), initial ? 4096 : str(draft, 'cache_mb'))}
        </div>
        ${toggle(t('Hot/Cold 자동 티어링', 'Automatic hot/cold tiering'), 'tier', checked('tier', false))}
        ${toggle(t('Windows 시작 시 자동 마운트', 'Auto-mount at Windows startup'), 'auto', checked('auto', false))}
        <p class="small muted">${t('USB 속도 제한 100%는 무제한, 로컬 디스크 캐시 한도 0 MiB는 RAM 전용입니다.', 'A 100% USB speed limit means unlimited; a 0 MiB disk cache limit means RAM-only.')}</p>
      </details>
      <p class="inline-feedback" id="builderError" role="alert"></p>
      <button type="submit" class="button primary" ${preview || !candidates.length || !letters.length ? 'disabled' : ''}>${t('생성 내용 확인', 'Review pool setup')}</button>
      ${!letters.length ? `<p class="muted small">${t('사용 가능한 드라이브 문자가 없어요.', 'No drive letters are available.')}</p>` : ''}
    `)}
  </form>`;
}

function chosenVolumes(values: FormData, volumes: Volume[]): Volume[] {
  return volumes.filter(v => values.getAll('member').includes(v.volume_guid) && formattable(v));
}

function capacity(values: FormData, chosen: Volume[]): { logicalTotal: number | null; physicalTotal: number; raidMode: RaidMode } {
  const raidMode = selectedRaidMode(values);
  const usableFraction = Math.max(0, 1 - Number(str(values, 'reserve')) / 100);
  const physicalTotal = chosen.reduce((sum, v) => sum + v.total_bytes, 0) * usableFraction;
  if (raidMode === 'raid0') {
    return { logicalTotal: chosen.length >= 1 ? physicalTotal : null, physicalTotal, raidMode };
  }
  if (chosen.length < 2) return { logicalTotal: null, physicalTotal, raidMode };

  let remaining = chosen.map(v => v.total_bytes * usableFraction).sort((a, b) => b - a);
  let logicalTotal = 0;
  while (remaining.length >= 2) {
    const smallest = remaining[remaining.length - 1];
    logicalTotal += smallest * (remaining.length - 1);
    remaining = remaining.map(bytes => bytes - smallest).filter(bytes => bytes > 0);
  }
  return { logicalTotal, physicalTotal, raidMode };
}

export function updateBuilder(form: HTMLFormElement, volumes: Volume[]): void {
  syncCacheTiering(form);
  const values = new FormData(form);
  const { logicalTotal, physicalTotal, raidMode } = capacity(values, chosenVolumes(values, volumes));
  element('builderCapacity').textContent = size(logicalTotal);
  const hint = element('builderCapacityHint');
  if (raidMode === 'raid0') {
    hint.textContent = logicalTotal === null
      ? t('RAID 0은 USB를 1대 이상 선택해야 해요.', 'RAID 0 requires at least 1 USB volume.')
      : t(`패리티 없음 · 전체 물리 용량 사용 (${size(physicalTotal)})`, `No parity overhead · Full physical capacity (${size(physicalTotal)})`);
  } else {
    hint.textContent = logicalTotal === null
      ? t('RAID 5는 서로 다른 디스크의 USB를 2대 이상 선택해야 해요.', 'RAID 5 requires at least 2 USBs on different disks.')
      : t(`패리티 보호 적용 · 물리 가용 ${size(physicalTotal)}`, `After parity overhead · ${size(physicalTotal)} physical`);
  }
}

export function reviewPool(values: FormData, cfg: Config, volumes: Volume[], refresh: () => Promise<void>,
  created: (pool: RegisteredPool) => void): void {
  const chosen = chosenVolumes(values, volumes);
  const raidMode = selectedRaidMode(values);
  if (raidMode === 'raid0') {
    if (chosen.length < 1) {
      throw new Error(t('RAID 0 풀은 USB를 1대 이상 선택해야 만들 수 있어요.',
        'Select at least 1 USB volume for RAID 0.'));
    }
  } else {
    if (chosen.length < 2) {
      throw new Error(t('RAID 5 풀은 물리 디스크가 서로 다른 USB를 2대 이상 선택해야 만들 수 있어요.',
        'Select at least 2 USB volumes on different disks for RAID 5.'));
    }
    const disks = new Set<number>();
    for (const { disk_number } of chosen) {
      if (disk_number == null) continue;
      if (disks.has(disk_number)) {
        throw new Error(t(`디스크 ${disk_number}의 볼륨을 두 개 이상 선택했어요. 물리 디스크마다 볼륨을 하나만 선택해 주세요.`,
          `You selected multiple volumes on disk ${disk_number}. Select one volume per physical disk.`));
      }
      disks.add(disk_number);
    }
  }
  const name = str(values, 'name');
  const drive_letter = str(values, 'letter');
  const ram_cache_mb = Number(str(values, 'ram_cache_mb'));
  const cache_mb = Number(str(values, 'cache_mb'));
  if (!name || /[\\/:"*?<>|%]|[. ]$/.test(name)) throw new Error(t('사용할 수 있는 풀 이름을 입력해 주세요.', 'Enter a valid pool name.'));
  if (cfg.pools.some(p => p.name.toLowerCase() === name.toLowerCase())) {
    throw new Error(t('이미 등록된 풀 이름이에요. 다른 이름을 입력해 주세요.', 'This pool name is already registered. Enter a different name.'));
  }
  const { logicalTotal } = capacity(values, chosen);
  const raidLabel = raidMode === 'raid5' ? 'RAID 5' : 'RAID 0';
  show(t('생성 내용 확인', 'Review pool setup'), `<p><strong>${html(name)} (${html(drive_letter)}:)</strong> · ${raidLabel} · v5 · ${size(logicalTotal)}</p>
    ${mountModeField(selectedMountMode(values))}
    <p class="small muted">${networkModeNote()}</p>
    ${inspectionSummary()}
    ${backupControl(cfg, values.has('backup'))}
    <label class="choice"><input required type="checkbox" name="confirm">
      ${t('위 USB가 포맷되며 기존 데이터가 삭제되는 것을 확인했어요.', 'I confirm that formatting will delete existing data on the USB volumes shown above.')}</label>`,
    submitButton(t('풀 만들기', 'Create pool'), true), async final => {
      const reports = await inspection;
      if (!reports) return;
      await runJob<Mutation>('create_pool_wizard', job_id => ({ req: {
        job_id, name, drive_letter, compression: str(values, 'compression'), cache_mode: str(values, 'cache'),
        raid_mode: raidMode, format_version: 5,
        mount_mode: selectedMountMode(final),
        reserve_percent: Number(str(values, 'reserve')), usb_speed_limit_percent: Number(str(values, 'limit')),
        ram_cache_mb, cache_mb, auto_tier_enabled: cache_mb > 0 && values.has('tier'),
        auto_mount: values.has('auto'), mount_now: values.has('mount'),
        members: chosen.map((v, i) => memberInput(v, reports[i], final.has('backup'))),
      } }), result => {
        if (result.pool) created(result.pool);
        toast(result.warning ?? t('풀을 만들었어요.', 'Pool created.'), result.warning ? 'amber' : 'emerald', !!result.warning);
      }, refresh);
    });
  const inspection = inspectInDialog(async step => {
    const reports: DataReport[] = [];
    for (const [index, v] of chosen.entries()) {
      const report = await step(jobId => inspectRaw(v, jobId), `${index + 1}/${chosen.length} · ${volumeName(v)}`);
      if (!report) return;
      reports.push(report);
    }
    const orphans = chosen
      .map((v, index) => ({ v, index }))
      .filter(({ index }) => reports[index].has_usbpool_dir && reports[index].has_pool_manifest === false);
    if (orphans.length) {
      const names = orphans.map(({ v }) => `- ${volumeName(v)}`).join('\n');
      const ok = window.confirm(t(
        `다음 ${orphans.length}개 볼륨에 이전 풀 생성이 중단되어 남은 불완전한 .usbpool 폴더(pool.json 없음)가 있어요.\n\n${names}\n\n모두 삭제하고 계속할까요?`,
        `The following ${orphans.length} volume(s) have an incomplete .usbpool folder (missing pool.json) left by an interrupted pool creation.\n\n${names}\n\nDelete all of them and continue?`,
      ));
      if (!ok) {
        throw new Error(t(
          '불완전한 .usbpool 폴더가 남아 있는 볼륨이 있어요. 정리한 뒤 다시 시도해 주세요.',
          'Some volumes still have an incomplete .usbpool folder. Clean them up and try again.',
        ));
      }
      for (const [pos, { v, index }] of orphans.entries()) {
        const refreshed = await step(
          jobId => cleanupOrphanAndReinspect(v, jobId),
          `${pos + 1}/${orphans.length} · ${volumeName(v)}`,
        );
        if (!refreshed) return;
        reports[index] = refreshed;
      }
    }
    return reports;
  }, reports => `<ol class="review-list">${chosen.map((v, index) => `<li>${targetDescription(v)}
    <span>${t('exFAT으로 포맷', 'Format as exFAT')}</span>${describeReport(reports[index])}${backupPlan(reports[index])}</li>`).join('')}</ol>`);
}
