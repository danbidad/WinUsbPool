import type { DataReport, Volume, Config, RegisteredPool, DiskDataReport } from '../types';
import { t } from '../i18n';
import { size, html, element, errorText, toggle, field } from '../components';
import { volumeName, volumePaths, isNtfs } from '../views/catalog';
import { call } from '../api';
import { type JobStep, form, dialog, showJob, cancelled, backupLabel, show, textInput, submitButton, str, showResultDialog, select, choice, showConfirm, showOperationProgress, runJob, confirmForm } from './core';
import { dialogState } from './core';

function reportCounts(report: DataReport): string {
  return report.has_user_data
    ? t(`파일 ${report.user_file_count}개 · 폴더 ${report.user_dir_count}개`,
      `${report.user_file_count} files · ${report.user_dir_count} folders`) + ` · ${size(report.user_total_bytes)}`
    : t('기존 사용자 데이터 없음', 'No existing user files');
}

export function describeReport(report: DataReport): string {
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

export function targetDescription(v: Volume): string {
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
      `${volumeName(v)} 볼륨에 이전 풀 생성이 중단되어 남은 불완전한 .usbpool 폴더(superblock.bin 없음)가 있어요.\n\n이 폴더를 삭제하고 계속할까요?`,
      `Volume ${volumeName(v)} has an incomplete .usbpool folder (missing superblock.bin) left by an interrupted pool creation.\n\nDelete it and continue?`,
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

export function inspectionSummary(): string {
  return `<div id="inspectSummary" aria-live="polite">${t('파일 목록 확인 중...', 'Checking the file list...')}</div>`;
}

type InspectionStep = <T>(check: (jobId: string) => Promise<T>, target?: string) => Promise<T | undefined>;

export function inspectInDialog<T>(scan: (step: InspectionStep) => Promise<T | undefined>,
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
    dialogState.activeJob = { id: jobId, target, current, steps, stepIndex: -1 };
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
    if (dialogState.activeJob?.id === jobId) {
      dialogState.activeJob = undefined;
      if (current()) element('dialogProgress').hidden = true;
    }
  });
}

function usedCapacity(bytes: number): string {
  return t(`사용 용량 ${size(bytes)}`, `Used space ${size(bytes)}`);
}

export function backupControl(cfg: Config, backup: boolean): string {
  return `<div class="backup-path">${toggle(backupLabel(), 'backup', backup)}<div class="path muted">${html(cfg.backup_root)}</div></div>`;
}

export function backupPlan(report: DataReport): string {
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
    dialogState.busy = true;
    try {
      const result = toFolder
        ? await call<string>('switch_volume_to_folder', { volumeGuid: v.volume_guid, folderName: str(values, name) || null })
        : await call<string>('restore_volume_to_letter', { volumeGuid: v.volume_guid, preferredLetter: str(values, name) || null });
      showResultDialog(title, toFolder
        ? t(`폴더 마운트 완료 · ${result}`, `Mounted in folder · ${result}`)
        : t(`문자 복원 완료 · ${result}:`, `Letter restored · ${result}:`));
    } finally {
      dialogState.busy = false;
      await refresh();
    }
  });
}

export type Mutation = { warning?: string; pool?: RegisteredPool };

export function memberInput(v: Volume, report: DataReport, backup: boolean) {
  return { volume_guid: v.volume_guid, fingerprint: report.fingerprint, backup, allow_data_loss: !backup };
}

export function ntfsAllocationUnit(): string {
  return field(t('클러스터 크기', 'Allocation unit size'), select('cluster',
    choice('4096', '4 KiB', '16384') + choice('16384', '16 KiB', '16384') + choice('65536', '64 KiB', '16384')));
}

function ntfsFields(defaultLabel: string): string {
  const trimmed = defaultLabel.replace(/[\\/:*?"<>|]/g, '').slice(0, 32);
  const label = trimmed.replace(/[\uD800-\uDBFF]$/, '') || 'WinUsbPool';
  return `<div class="split">
    ${field(t('새 볼륨 레이블', 'New volume label'), textInput('label', label, 'maxlength="32" required'))}
    ${ntfsAllocationUnit()}
  </div>`;
}

export function formatDialog(v: Volume, cfg: Config, refresh: () => Promise<void>): void {
  const canClear = isNtfs(v);
  const title = canClear ? t('데이터 지우기', 'Clear data') : t('NTFS 포맷', 'Format as NTFS');
  const volumeInfo = `${targetDescription(v)}<div class="small muted">${usedCapacity(Math.max(0, v.total_bytes - v.free_bytes))}</div>`;
  show(t(`${title} (1/2 · 데이터 확인)`, `${title} (1/2 · Check data)`),
    `<div class="notice">${volumeInfo}${inspectionSummary()}</div>
    <p>${t('작업 전에 기존 파일을 백업할까요?', 'Back up existing files before continuing?')}</p>
    ${backupControl(cfg, true)}`, submitButton(t('작업 내용 확인', 'Review operation')), async values => {
    const report = await inspection;
    if (!report) return;
    const name = volumeName(v);
    const formatFields = ntfsFields(v.label);
    showConfirm(t(`최종 삭제 확인 · ${title}`, `Final deletion check · ${title}`),
      `<div class="notice danger-banner" role="alert">${html(t(
        `“${name}” 볼륨의 기존 데이터가 영구적으로 삭제됩니다.`,
        `All existing data on the “${name}” volume will be permanently deleted.`))}</div>
      <p class="small muted">${reportCounts(report)}</p>
      ${canClear
        ? `<p>${t('데이터를 지우면 파일시스템, 레이블 및 클러스터 크기가 유지됩니다.', 'Clearing data preserves the file system, volume label, and allocation unit size.')}</p>
        <details class="advanced"><summary>${t('고급 옵션', 'Advanced options')}</summary>
          ${toggle(t('NTFS로 재포맷', 'Reformat as NTFS'), 'reformat', false)}
          <fieldset id="reformatFields" disabled>${formatFields}</fieldset></details>` : formatFields}
      ${report.has_user_data ? backupControl(cfg, values.has('backup')) : ''}
      <label class="choice"><input required type="checkbox" name="confirm">
        ${t('위 USB에서 기존 데이터가 삭제되는 것을 확인했어요.', 'I confirm that existing data on the USB volume shown above will be deleted.')}</label>`,
      submitButton(title, true), async final => {
        const member = memberInput(v, report, report.has_user_data && final.has('backup'));
        const clear = canClear && !final.has('reformat');
        showOperationProgress(title);
        await runJob(clear ? 'clear_volume_data' : 'format_volume_with_backup',
          job_id => clear ? { jobId: job_id, req: member } :
            { req: { job_id, ...member, label: str(final, 'label'), cluster_bytes: Number(str(final, 'cluster')) } },
          () => showResultDialog(title, clear ? t('데이터를 지웠어요.', 'Data cleared.') : t('NTFS 포맷을 완료했어요.', 'NTFS format completed.')),
          refresh, { keepOpen: true, steps: [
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
          t('NTFS로 재포맷', 'Reformat as NTFS') : t('데이터 지우기', 'Clear data');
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

const formatStep = () => ({ key: 'format_ntfs', label: t('NTFS 포맷', 'Format as NTFS') });

const backupSteps = (enabled: boolean) => enabled ? [{ key: 'backup', label: t('기존 파일 백업', 'Back up existing files') }] : [];

export async function mergeDiskDialog(diskNumber: number, diskVolumes: Volume[], cfg: Config,
  refresh: () => Promise<void>): Promise<void> {
  const title = t('합쳐서 NTFS 포맷', 'Merge and format as NTFS');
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
      ${ntfsFields(firstDataVolume?.label ?? '')}
      ${canBackup ? backupControl(cfg, values.has('backup')) : ''}
      <label class="choice"><input required type="checkbox" name="confirm">
        ${t('이 디스크의 모든 파티션을 삭제하고 하나의 NTFS 볼륨으로 합치는 것을 확인했어요.',
          'I confirm that all partitions on this disk will be deleted and replaced with one NTFS volume.')}</label>`,
    submitButton(title, true), async final => {
      const backup = canBackup && final.has('backup');
      showOperationProgress(title);
      await runJob('merge_disk_to_single_ntfs', job_id => ({ req: {
        job_id, disk_number: diskNumber, label: str(final, 'label'), cluster_bytes: Number(str(final, 'cluster')),
        backup, allow_data_loss: !backup, volumes,
      } }), () => showResultDialog(title, t('디스크를 단일 NTFS 볼륨으로 포맷했어요.', 'Disk formatted as a single NTFS volume.')), refresh, {
        keepOpen: true,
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
        '이 디스크에 이전 풀 생성이 중단되어 남은 불완전한 .usbpool 폴더(superblock.bin 없음)가 있어요.\n\n이 폴더를 삭제하고 계속할까요?',
        'This disk has an incomplete .usbpool folder (missing superblock.bin) left by an interrupted pool creation.\n\nDelete it and continue?',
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

export function mergeDiskHint(volumes: Volume[]): string {
  return volumes.some(v => v.disk_partition_count >= 2 || v.can_merge_disk_format)
    ? `<p class="small muted">${t('파티션이 여러 개로 나뉜 USB에서도 각 데이터 파티션을 개별적으로 선택할 수 있어요. 전체를 하나로 합치려면 USB 볼륨 화면에서 병합 포맷을 사용하세요.',
      'On a USB device with multiple partitions, you can select individual data partitions directly. To combine the whole drive into one volume, use merge and format on the USB volumes screen.')}</p>`
    : '';
}
