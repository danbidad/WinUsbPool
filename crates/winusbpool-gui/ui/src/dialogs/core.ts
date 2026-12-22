import { element, html, errorText, size, percent, button, toast, field, toggle, badge, empty } from '../components';
import { t } from '../i18n';
import type { Job, LogEntry } from '../types';
import { call } from '../api';

export const dialog = element<HTMLDialogElement>('dialog');

export const form = element<HTMLFormElement>('dialogForm');

export const confirmDialog = element<HTMLDialogElement>('confirmDialog');

export const confirmForm = element<HTMLFormElement>('confirmForm');

type DialogKind = 'none' | 'info' | 'updates' | 'close' | 'interactive';

type SubmitHandler = (values: FormData) => void | Promise<void>;

let submit: SubmitHandler;

let submitConfirmation: SubmitHandler;

export type JobStep = { key: string; label: string };

let lastPhase = '';

export const dialogState = {
  dialogKind: 'none' as DialogKind,
  busy: false,
  updateInstalling: false,
  updateRequest: 0,
  activeJob: undefined as {
    id: string; target?: string; current?: () => boolean; steps?: JobStep[]; stepIndex: number;
  } | undefined,
  submitting: false,
};

let returnFocus: HTMLElement | null = null;

export const submitButton = (label: string, danger = false) =>
  `<button class="button ${danger ? 'danger' : 'primary'}" type="submit">${html(label)}</button>`;

export const str = (values: FormData, name: string) => String(values.get(name) ?? '').trim();

export const textInput = (name: string, value = '', extra = '') =>
  `<input class="input" name="${name}" value="${html(value)}" ${extra}>`;

export const select = (name: string, choices: string, disabled = false) =>
  `<select name="${name}" required${disabled ? ' disabled' : ''}>${choices}</select>`;

export const choice = (value: string, label: string, selected: string) =>
  `<option value="${html(value)}" ${value === selected ? 'selected' : ''}>${html(label)}</option>`;

export const backupLabel = () => t('기존 파일 백업', 'Back up existing files');

export function show(title: string, body: string, footer = '', handler: SubmitHandler = () => {},
  kind: Exclude<DialogKind, 'none'> = 'interactive'): void {
  if (dialogState.updateInstalling) return;
  if (document.documentElement.dataset.expired === 'true' && kind !== 'updates') return;
  if (!dialog.open) returnFocus = document.activeElement instanceof HTMLElement ? document.activeElement : null;
  dialogState.dialogKind = kind;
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

export function showConfirm(title: string, body: string, footer: string, handler: SubmitHandler): void {
  if (document.documentElement.dataset.expired === 'true') return;
  submitConfirmation = handler;
  element('confirmTitle').textContent = title;
  element('confirmBody').innerHTML = body;
  element('confirmFooter').innerHTML =
    `<button class="button" type="button" data-confirm-close autofocus>${t('이전으로', 'Back')}</button>${footer}`;
  confirmDialog.showModal();
}

export function showOperationProgress(title: string): void {
  confirmDialog.close();
  show(title, `<p>${t('작업을 진행하고 있어요. 마칠 때까지 창을 닫지 마세요.',
    'Operation in progress. Keep this window open until it finishes.')}</p>`);
}

export function cancelled(error: unknown): boolean {
  return [
    'operation cancelled', 'uac elevation was cancelled', 'job canceled.', '작업을 취소했어요.',
    'background task canceled.', '백그라운드 작업이 취소됐어요.',
  ].includes(errorText(error).toLowerCase());
}

export function showJob(progress: Job): void {
  if (document.documentElement.dataset.expired === 'true' || progress.job_id !== dialogState.activeJob?.id || dialogState.activeJob.current?.() === false) return;
  lastPhase = progress.phase;
  const region = element('dialogProgress');
  region.hidden = false;
  const label = progress.step === 'format_members' ? '' :
    progress.total > 0 ? `${size(progress.completed)} / ${size(progress.total)}` :
    progress.completed > 0 ? size(progress.completed) : '';
  const bar = progress.total > 0 ? `<progress max="100" value="${percent(progress.completed, progress.total)}"></progress>` : '<progress></progress>';
  const focused = region.contains(document.activeElement);
  const phase = dialogState.activeJob.target ? `${dialogState.activeJob.target} · ${progress.phase}` : progress.phase;
  const index = dialogState.activeJob.steps?.findIndex(step => step.key === progress.step) ?? -1;
  if (index >= 0) dialogState.activeJob.stepIndex = index;
  const lastStep = dialogState.activeJob.stepIndex;
  const steps = dialogState.activeJob.steps?.map((step, i) => {
    const done = i < lastStep || (i === lastStep && index < 0);
    const current = i === index;
    const status = done ? t('완료', 'Done') : current ? t('진행 중', 'In progress') : t('대기', 'Pending');
    return `<li${current ? ' aria-current="step"' : ''}><span>${html(step.label)}</span>
      <span class="${done ? 'step-done' : ''}">${status}</span></li>`;
  }).join('');
  region.innerHTML = `<div class="detail-line"><span class="job-phase"><span class="spinner" aria-hidden="true"></span>
    <span>${html(phase)} <span class="mono">${label}</span></span></span>
    ${progress.cancellable ? button(t('작업 취소', 'Cancel operation'), 'cancel-job', progress.job_id, 'mini') : ''}</div>${bar}
    ${steps ? `<ol class="job-steps">${steps}</ol>` : ''}`;
  if (focused) region.querySelector('button')?.focus();
}

async function handleSubmit(event: SubmitEvent, source: HTMLFormElement, handler: SubmitHandler): Promise<void> {
  event.preventDefault();
  if (dialogState.busy || dialogState.submitting || !(event.submitter instanceof HTMLButtonElement) || event.submitter.disabled) return;
  dialogState.submitting = true;
  try {
    await handler(new FormData(source));
  } catch (error) {
    if (document.documentElement.dataset.expired === 'true' && dialogState.dialogKind !== 'updates') return;
    const alert = document.createElement('p');
    alert.className = 'notice warning';
    alert.setAttribute('role', 'alert');
    alert.dataset.submitError = '';
    alert.textContent = errorText(error);
    const body = element(source === confirmForm && confirmDialog.open ? 'confirmBody' : 'dialogBody');
    body.querySelector('[data-submit-error]')?.remove();
    body.append(alert);
  } finally {
    dialogState.submitting = false;
  }
}

form.addEventListener('submit', event => handleSubmit(event, form, submit));

confirmForm.addEventListener('submit', event => handleSubmit(event, confirmForm, submitConfirmation));

confirmDialog.addEventListener('cancel', event => {
  if (dialogState.busy || dialogState.submitting) event.preventDefault();
});

confirmDialog.addEventListener('click', event => {
  if (event.target instanceof Element && event.target.closest('[data-confirm-close]') && !dialogState.busy && !dialogState.submitting) {
    confirmDialog.close();
  }
});

confirmDialog.addEventListener('close', () => {
  if (!confirmDialog.open && dialog.open) dialog.querySelector<HTMLButtonElement>('button[type=submit]')?.focus();
});

dialog.addEventListener('cancel', event => {
  if (dialogState.updateInstalling || (dialogState.dialogKind !== 'updates' && (dialogState.busy || dialogState.submitting))) event.preventDefault();
});

dialog.addEventListener('click', event => {
  if (event.target instanceof Element && event.target.closest('[data-dialog-close]') &&
    !dialogState.updateInstalling && (dialogState.dialogKind === 'updates' || (!dialogState.busy && !dialogState.submitting))) dialog.close();
});

dialog.addEventListener('close', () => {
  // A queued close event may arrive after the dialog has already reopened.
  if (dialog.open) return;
  if (dialogState.dialogKind === 'updates') dialogState.updateRequest++;
  dialogState.dialogKind = 'none';
  if (returnFocus?.isConnected && !returnFocus.matches(':disabled')) returnFocus.focus();
  else if (document.querySelector<HTMLDialogElement>('#diagnostics')?.open) element('diagnosticsClose').focus();
  else element('stage').focus({ preventScroll: true });
});

export function info(title: string, body: string): void {
  if (!dialogState.busy && !dialogState.submitting) {
    show(title, body, '', undefined, 'info');
  }
}

export type ResultTone = 'ok' | 'warning' | 'error';

export function showResultDialog(
  title: string,
  message: string,
  { detail, tone = 'ok' }: { detail?: string; tone?: ResultTone } = {},
): void {
  const noticeClass = tone === 'error' ? 'notice danger-banner' : tone === 'warning' ? 'notice warning' : 'notice';
  const role = tone === 'error' ? 'alert' : 'status';
  show(title, `<p class="${noticeClass}" role="${role}">${html(message)}</p>
    ${detail ? `<p class="small muted">${html(detail)}</p>` : ''}`, '', undefined, 'info');
}

export function confirm(title: string, description: string, action: string, execute: () => Promise<void>,
  options: { keepOpen?: boolean } = {}): void {
  show(title, `<p>${html(description)}</p>`, submitButton(action), async () => {
    dialogState.busy = true;
    try {
      await execute();
      if (dialogState.dialogKind !== 'updates' && !options.keepOpen) dialog.close();
    } finally {
      dialogState.busy = false;
    }
  });
}

export function closeChoice(): void {
  if (dialogState.busy || dialogState.updateInstalling) {
    toast(t('진행 중인 작업이 끝난 뒤 닫을 수 있어요.', 'Wait for the active operation to finish before closing.'), 'amber');
    return;
  }
  if (confirmDialog.open || (dialog.open && dialogState.dialogKind === 'interactive')) {
    toast(t('열려 있는 대화상자를 먼저 닫아 주세요.', 'Close the open dialog first.'), 'amber');
    return;
  }
  if (dialog.open) {
    if (dialogState.dialogKind === 'close') return;
    if (dialogState.dialogKind === 'info' || dialogState.dialogKind === 'updates') dialog.close();
  }
  show(t('WinUsbPool 닫기', 'Close WinUsbPool'),
    field(t('창 닫기 동작', 'When closing the window'), select('choice',
      choice('tray', t('트레이로 최소화', 'Minimize to tray'), 'tray') +
      choice('exit', t('안전 언마운트 후 종료', 'Safely unmount and exit'), 'tray'))) +
    toggle(t('이 선택 기억하기', 'Remember this choice'), 'remember', false),
    submitButton(t('계속', 'Continue')), async values => {
      await call('close_choice', { choice: str(values, 'choice'), remember: values.has('remember') });
      if (dialogState.dialogKind !== 'updates') dialog.close();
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

export async function runJob<T>(command: string, args: (jobId: string) => Record<string, unknown>,
  done: (result: T) => void, refresh: () => Promise<void>,
  options: { failed?: (message: string) => void; steps?: JobStep[]; keepOpen?: boolean } = {}): Promise<void> {
  dialogState.busy = true;
  const jobId = crypto.randomUUID();
  const started = Date.now();
  dialogState.activeJob = { id: jobId, steps: options.steps, stepIndex: -1 };
  const controls = dialog.querySelectorAll<HTMLInputElement | HTMLButtonElement | HTMLSelectElement>('input, button, select');
  for (const item of controls) item.disabled = true;
  showJob({ job_id: jobId, phase: t('작업 준비 중', 'Preparing operation'), completed: 0, total: 0, cancellable: false });
  try {
    done(await call<T>(command, args(jobId)));
    if (dialogState.dialogKind !== 'updates' && !options.keepOpen) dialog.close();
  } catch (error) {
    const message = errorText(error);
    const title = cancelled(error) ? t('작업이 취소됐어요.', 'Operation canceled') : t('작업을 마치지 못했어요.', 'Operation did not finish');
    if (!cancelled(error)) options.failed?.(message);
    const logs = await call<LogEntry[]>('get_logs').catch(() => []);
    show(title, `<p class="notice warning">${html(message)}</p>
      <p class="muted small">${t('마지막 단계', 'Last phase')} · ${html(lastPhase)}</p>
      ${activityMarkup(logs.filter(log => log.ts_ms >= started))}`);
  } finally {
    dialogState.busy = false;
    dialogState.activeJob = undefined;
    void refresh().catch(error => toast(errorText(error), 'coral'));
  }
}
