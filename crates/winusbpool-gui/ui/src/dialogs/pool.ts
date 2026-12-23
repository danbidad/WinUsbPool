import type { CompressionCodec, MountMode, RegisteredPool, PoolDetail, Scan, RaidMode, Config, Volume, DataReport } from '../types';
import { str, select, choice, textInput, show, submitButton, form, showResultDialog, showConfirm, showOperationProgress, runJob, dialog, confirmDialog } from './core';
import { field, html, cacheSizeFields, toggle, element, errorText, badge, size, options, empty, panel } from '../components';
import { t } from '../i18n';
import { call } from '../api';
import { dialogState } from './core';
import { formattable, volumeName, membershipBadge } from '../views/catalog';
import { targetDescription, mergeDiskHint, backupControl, ntfsAllocationUnit, inspectionSummary, type Mutation, memberInput, inspectInDialog, describeReport, backupPlan } from './volume';

const selectedMountMode = (values: FormData): MountMode =>
  str(values, 'mount_mode') === 'network' ? 'network' : 'disk';

function mountModeField(mode: MountMode, disabled = false): string {
  return field(t('마운트 모드', 'Mount mode'), select('mount_mode',
    choice('disk', t('로컬 디스크 (기본)', 'Local disk (default)'), mode) +
    choice('network', t('네트워크 드라이브 (고속 쓰기)', 'Network drive (fast writes)'), mode), disabled));
}

function compressionField(codec: CompressionCodec, disabled = false): string {
  const labels = { none: t('끄기', 'Off'), lz4: 'LZ4', zstd_fast: 'Zstd Fast', zstd: 'Zstd' };
  return field(t('압축', 'Compression'), select('compression',
    Object.entries(labels).map(([value, label]) => choice(value, label, codec)).join(''), disabled));
}

const networkModeNote = () => t(
  '네트워크 드라이브 모드는 Defender로 인한 쓰기 지연을 줄여요. 탐색기의 ‘네트워크 위치’에 표시되며 삭제한 파일은 휴지통에 들어가지 않아요.',
  'Network drive mode reduces Defender write delays. The drive appears under Network locations in File Explorer, and deleted files bypass the Recycle Bin.');

export function poolSettingsDialog(pool: RegisteredPool, letters: string[], preview: boolean, mounted: boolean,
  currentReservePercent: number | undefined): void {
  if (preview) return;
  const reserveValue = pool.reserve_percent ?? currentReservePercent ?? 0;
  const currentLetter = pool.mount_point.replace(/:$/, '').toUpperCase();
  const driveOptions = [...new Set([currentLetter, ...letters].filter(Boolean))];
  const body = `<p><strong>${html(pool.name)}</strong><br>
    <span class="mono small muted path">${html(pool.meta_dir)}</span></p>
    <div class="split pool-settings-fields">
      ${field(t('드라이브 문자', 'Drive letter'), `<select name="letter" ${mounted ? 'disabled' : ''}>
        ${currentLetter ? '' : choice('', t('드라이브 문자 선택', 'Choose a drive letter'), currentLetter)}
        ${driveOptions.map(letter => choice(letter, letter + ':', currentLetter)).join('')}</select>`)}
      ${mountModeField(pool.mount_mode ?? 'disk', mounted)}
      ${field(t('쓰기 캐시 모드', 'Write cache mode'), select('cache_mode', ['write-back', 'write-through'].map(mode => choice(mode, mode, pool.cache_mode)).join(''), mounted))}
      ${compressionField(pool.pending_compression ?? pool.compression, mounted)}
      ${cacheSizeFields(pool.ram_cache_mb, pool.cache_mb, 16, mounted)}
      ${field(t('수명 보호 예약 (%)', 'Endurance reserve (%)'), textInput('reserve_percent', String(reserveValue), 'type="number" required min="0" max="50" step="1"'))}
    </div>
    ${toggle(t('Windows 시작 시 자동 마운트', 'Auto-mount at Windows startup'), 'auto_mount', pool.auto_mount)}
    <p class="small muted">${t('로컬 디스크 캐시 한도 0 MiB는 RAM 전용이에요.', 'A 0 MiB disk cache limit means RAM-only.')}</p>
    <p class="small muted">${mounted
      ? t('드라이브 문자·마운트 모드·캐시 설정은 안전 언마운트 후 바꿀 수 있어요. 수명 보호 예약과 자동 마운트는 바로 저장돼요.',
        'Safely unmount the pool to change the drive letter, mount mode, or cache settings. Endurance reserve and auto-mount save immediately.')
      : t('수명 보호 예약은 마운트 중에도 즉시 적용돼요.', 'Endurance reserve changes take effect immediately while mounted.')}</p>
    <p class="small muted">${mounted
      ? t('압축을 변경하려면 풀을 안전 언마운트해 주세요.', 'Safely unmount the pool to change compression.')
      : t('압축 변경은 다음 마운트에 적용돼요.', 'Compression changes take effect on the next mount.')}</p>
    <p class="small muted">${networkModeNote()}</p>`;
  show(t('풀 설정', 'Pool settings'), body, submitButton(t('저장', 'Save')), async values => {
    const ramCacheMb = mounted ? pool.ram_cache_mb : Number(values.get('ram_cache_mb'));
    const cacheMb = mounted ? pool.cache_mb : Number(values.get('cache_mb'));
    const autoMount = values.has('auto_mount');
    const cacheMode = mounted ? pool.cache_mode : str(values, 'cache_mode');
    const driveLetter = mounted ? undefined : (str(values, 'letter').toUpperCase() || undefined);
    const mountMode = mounted ? (pool.mount_mode ?? 'disk') : selectedMountMode(values);
    const selectedCompression = str(values, 'compression');
    const compression = !mounted && selectedCompression !== (pool.pending_compression ?? pool.compression)
      ? selectedCompression : undefined;
    const selectedReserve = Number(values.get('reserve_percent'));
    const reservePercent = selectedReserve !== reserveValue ||
      (mounted && currentReservePercent != null && selectedReserve !== currentReservePercent)
      ? selectedReserve : undefined;
    for (const control of [...form.elements]) {
      if (control instanceof HTMLButtonElement || control instanceof HTMLInputElement ||
        control instanceof HTMLSelectElement) control.disabled = true;
    }
    const progress = element('dialogProgress');
    const phase = t('풀 설정을 저장하고 있어요…', 'Saving pool settings…');
    progress.innerHTML = `<div class="job-phase"><span class="spinner" aria-hidden="true"></span>
      <span>${phase}</span></div><progress aria-label="${phase}"></progress>`;
    progress.hidden = false;
    try {
      await call<boolean>('update_pool_cache', {
        poolId: pool.pool_id, ramCacheMb, cacheMb, autoMount, cacheMode, driveLetter, mountMode, reservePercent, compression,
      });
      showResultDialog(t('풀 설정 저장 완료', 'Pool settings saved'), t('풀 설정을 저장했어요.', 'Pool settings saved.'));
    } catch (error) {
      showResultDialog(t('풀 설정 적용 오류', 'Pool settings error'), errorText(error), { tone: 'error' });
    }
  });
}

export function formatPoolDialog(pool: RegisteredPool, refresh: () => Promise<void>): void {
  const title = t('풀 포맷', 'Format pool');
  const warning = t(
    `“${pool.name}” 풀의 모든 USB 멤버 디스크를 빠른 NTFS 포맷하여 디스크 안의 모든 파일(풀 바깥 파일 포함)을 삭제하고 빈 풀로 다시 초기화합니다. 풀 설정은 유지되며, 관리자 권한 승인(UAC)이 필요합니다. 이 작업은 되돌릴 수 없습니다.`,
    `All member USB drives in the “${pool.name}” pool will be quick-formatted as NTFS, erasing every file on those drives (including files outside the pool), and reinitialized as an empty pool. Pool settings will remain. Administrator approval (UAC) is required. This cannot be undone.`);
  showConfirm(title, `<p><strong>${html(pool.name)}</strong></p>
    <p class="notice danger-banner" role="alert">${html(warning)}</p>
    <p class="notice warning" role="status">${t(
      '작업이 중단되면 일부 USB만 포맷되어 풀이 손상될 수 있습니다.',
      'An interruption may leave only some USB drives formatted and break the pool.')}</p>
    ${field(t('계속하려면 풀 이름을 정확히 입력하세요.', 'Type the exact pool name to continue.'),
      '<input class="input" name="confirmation" type="text" autocomplete="off" autocapitalize="off" spellcheck="false" required>')}`,
    submitButton(title, true), async values => {
      const confirmation = String(values.get('confirmation') ?? '');
      if (confirmation !== pool.name) {
        throw new Error(t(`풀 이름이 일치하지 않습니다. “${pool.name}”을(를) 그대로 입력해 주세요.`,
          `The pool name does not match. Type “${pool.name}” exactly.`));
      }
      showOperationProgress(title);
      await runJob<{ warning?: string | null }>('format_pool',
        jobId => ({ poolId: pool.pool_id, confirmation, jobId }),
        ({ warning }) => showResultDialog(
          t('풀 포맷 완료', 'Pool formatted'),
          t(
            '모든 멤버 USB를 빠른 NTFS 포맷하고 빈 풀로 다시 초기화했어요. 풀 설정은 유지돼요.',
            'All member USB drives were quick-formatted as NTFS and reinitialized as an empty pool. Pool settings remain.'),
          { detail: warning ? `${pool.name} · ${warning}` : pool.name, tone: warning ? 'warning' : 'ok' },
        ), refresh, {
          keepOpen: true,
          steps: [
            { key: 'prepare', label: t('멤버 USB 확인', 'Verify member USB drives') },
            { key: 'uac_wait', label: t('관리자 권한 승인(UAC)', 'Administrator approval (UAC)') },
            { key: 'format_members', label: t('멤버 USB 빠른 NTFS 포맷 · 재마운트', 'Quick-format and remount members') },
            { key: 'protect', label: t('보호 규칙 적용', 'Apply protection rules') },
            { key: 'init_pool', label: t('빈 풀 재초기화', 'Reinitialize empty pool') },
          ],
        });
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
      if (dialogState.dialogKind !== 'updates') dialog.close();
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

export async function scanDialog(refresh: () => Promise<void>, onRegistered?: (pool: RegisteredPool) => void,
  notice?: string): Promise<void> {
  const title = t('기존 풀 스캔', 'Scan for existing pools');
  const noticeMarkup = notice ? `<p class="notice" role="status">${html(notice)}</p>` : '';
  show(title, `${noticeMarkup}<div id="scanLoading" aria-live="polite">${t('기존 풀을 찾고 있어요…', 'Scanning for existing pools…')}</div>`);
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
  const results = cards ? `<div class="choices">${cards}</div>${letterError}${letters.length ? `<div class="split">
    ${field(t('가상 드라이브 문자', 'Virtual drive letter'), select('letter', options([...letters].reverse())))}
    ${toggle(t('Windows 시작 시 자동 마운트', 'Auto-mount at Windows startup'), 'auto', false)}</div>` : ''}` :
    empty(t('발견된 풀이 없어요.', 'No existing pools found.'));
  show(title, noticeMarkup + results,
    letters.length ? submitButton(t('선택한 풀 등록', 'Register selected pool')) : '', async values => {
      const p = await call<RegisteredPool>('register_scanned_pool', {
        poolId: str(values, 'pool'), driveLetter: str(values, 'letter'), autoMount: values.has('auto'),
      });
      onRegistered?.(p);
      showResultDialog(t('기존 풀 등록 완료', 'Pool registered'), t(`${p.name} 풀을 등록했어요.`, `Registered ${p.name}.`));
      await refresh();
    });
  form.querySelectorAll<HTMLButtonElement>('[data-scan-delete]').forEach(control => {
    const pool = found[Number(control.dataset.scanDelete)];
    control.addEventListener('click', () => {
      if (dialogState.busy || dialogState.submitting || confirmDialog.open) return;
      showConfirm(deleteLabel, `<p><strong>${html(pool.name)}</strong><br>
        <span class="mono path">${html(pool.meta_dir)}</span></p>
        <p class="notice warning">${t('로컬 메타데이터와 캐시를 영구 삭제해요. USB 드라이브의 데이터는 유지돼요.',
          'This permanently deletes local metadata and cache. Data on the USB drives stays in place.')}</p>`,
        submitButton(deleteLabel, true), async () => {
          await call('delete_unregistered_pool_storage', { metaDir: pool.meta_dir });
          confirmDialog.close();
          await scanDialog(refresh, onRegistered, t('로컬 저장소를 삭제했어요.', 'Local storage deleted.'));
          await refresh();
        });
    });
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
  const storageWarning = (v: Volume): string => {
    if (!v.has_usbpool_dir) return '';
    const incomplete = v.has_pool_manifest === false;
    const label = incomplete ? t('불완전한 .usbpool', 'Incomplete .usbpool') : t('기존 .usbpool 있음', 'Existing .usbpool');
    const detail = incomplete
      ? t('선택해 생성하면 확인 후 .usbpool 폴더가 정리돼요.', 'If selected, .usbpool will be cleaned up after confirmation.')
      : t('선택해 생성하면 확인 후 .usbpool 폴더가 삭제돼요.', 'If selected, .usbpool will be deleted after confirmation.');
    return `${badge(label, 'amber')}<div class="small muted">${html(detail)}</div>`;
  };
  const picker = candidates.length ? `<div class="choices">${candidates.map(v =>
      `<label class="choice"><input type="checkbox" name="member" value="${html(v.volume_guid)}" ${selected.includes(v.volume_guid) ? 'checked' : ''}>
        <span>${targetDescription(v)}${storageWarning(v)}</span></label>`).join('')}</div>`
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
            <span><strong>RAID5</strong>
              <small class="muted">${t('USB 2대 이상(권장 3대+) · 멤버 1대 손상 시 복구 가능', '2+ USBs (3+ recommended) · Recovers from 1 failed member')}</small></span>
          </label>
          <label class="choice">
            <input type="radio" name="raid_mode" value="raid0" ${raidMode === 'raid0' ? 'checked' : ''}>
            <span><strong>RAID 0 · v6</strong> · ${t('스트라이핑 · 최대 용량·속도', 'Striping · Max capacity & speed')}
              <small class="muted">${t('USB 1대 이상 · 패리티 없음 (멤버 손실 시 복구 불가)', '1+ USBs · No parity (no redundancy if a member fails)')}</small></span>
          </label>
        </div>
      </fieldset>
      <div class="builder-total">
        <span>${t('예상 총용량', 'Estimated total capacity')}</span>
        <output id="builderCapacity">—</output>
        <p class="small muted" id="builderCapacityHint"></p>
      </div>
      ${backupControl(cfg, checked('backup', true))}
      ${toggle(t('생성 후 즉시 마운트', 'Mount after creation'), 'mount', checked('mount', true))}
      <details class="advanced" ${draft.has('advanced-open') ? 'open' : ''}><summary>${t('고급 옵션', 'Advanced options')}</summary>
        <div class="split">
          ${mountModeField(selectedMountMode(draft))}
          ${field(t('수명 보호 예약 (%)', 'Endurance reserve (%)'), textInput('reserve', str(draft, 'reserve') || '0', 'type="number" required min="0" max="50"'))}
          ${field(t('쓰기 캐시 모드', 'Write cache mode'), select('cache', ['write-back', 'write-through'].map(c => choice(c, c, str(draft, 'cache') || 'write-back')).join('')))}
          ${compressionField((str(draft, "compression") || "none") as CompressionCodec)}
          ${cacheSizeFields(initial ? 512 : str(draft, 'ram_cache_mb'), initial ? 4096 : str(draft, 'cache_mb'))}
        </div>
        ${toggle(t('Windows 시작 시 자동 마운트', 'Auto-mount at Windows startup'), 'auto', checked('auto', false))}
        <p class="small muted">${t('로컬 디스크 캐시 한도 0 MiB는 RAM 전용입니다.', 'A 0 MiB disk cache limit means RAM-only.')}</p>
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

function capacity(values: FormData, chosen: Volume[]): { small: number | null; large: number | null } {
  const raidMode = selectedRaidMode(values);
  if (chosen.length < (raidMode === 'raid5' ? 2 : 1)) return { small: null, large: null };
  const reserve = Math.min(50, Math.max(0, Math.trunc(Number(str(values, 'reserve')) || 0)));
  // V6 stores 128 rows of 16 clusters (16 KiB each), with a CRC per cluster.
  const slabBytes = 128 * 16 * 16 * 1024;
  const slabDiskBytes = slabBytes + 128 * 16 * 4;
  let free = chosen.map(v => Math.floor((v.total_bytes - Math.floor(v.total_bytes * reserve / 100)) / slabDiskBytes))
    .filter(slabs => slabs > 0).sort((a, b) => b - a);
  let total = free.reduce((sum, slabs) => sum + slabs, 0);
  if (raidMode === 'raid0') {
    return { small: total * slabBytes, large: total * slabBytes };
  }
  const small = Math.min(Math.floor(total / 2), total - (free[0] ?? 0)) * slabBytes;
  let largeSlabs = 0;
  // Fresh members have no measured write speeds. The allocator breaks capacity
  // ties by topology and member ID, which does not change the remaining counts.
  while (free.length > 2) {
    const effective = free.map(slabs => Math.min(slabs, total - slabs));
    const effectiveTotal = effective.reduce((sum, slabs) => sum + slabs, 0);
    const width = Math.min(Math.max(2, Math.floor(effectiveTotal / effective[0])), 8,
      free.length <= 3 ? free.length : free.length - 1);
    largeSlabs += width - 1;
    total -= width;
    free = free.map((slabs, i) => i < width ? slabs - 1 : slabs)
      .filter(slabs => slabs > 0).sort((a, b) => b - a);
  }
  // The last two members allocate one data slab per pair until either fills.
  largeSlabs += free[1] ?? 0;
  return { small, large: largeSlabs * slabBytes };
}

function capacityEstimates(_small: number | null, large: number | null): string {
  return size(large);
}

export function updateBuilder(form: HTMLFormElement, volumes: Volume[]): void {
  const values = new FormData(form);
  const { small, large } = capacity(values, chosenVolumes(values, volumes));
  element('builderCapacity').textContent = capacityEstimates(small, large);
  const hint = element('builderCapacityHint');
  hint.textContent = large !== null
    ? ''
    : selectedRaidMode(values) === 'raid0'
      ? t('RAID 0은 USB를 1대 이상 선택해야 해요.', 'RAID 0 requires at least 1 USB volume.')
      : t('RAID 5는 서로 다른 디스크의 USB를 2대 이상 선택해야 해요.', 'RAID 5 requires at least 2 USBs on different disks.');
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
  const { small, large } = capacity(values, chosen);
  const raidLabel = raidMode === 'raid5' ? 'RAID 5' : 'RAID 0';
  const hasPoolStorage = chosen.some(v => v.has_usbpool_dir);
  const confirmText = hasPoolStorage
    ? t(
        '위 USB가 포맷되며 기존 데이터와 .usbpool 폴더(기존 풀 저장소)가 영구 삭제되는 것을 확인했어요.',
        'I confirm that formatting will permanently delete existing data and .usbpool pool storage on the USB volumes shown above.',
      )
    : t(
        '위 USB가 포맷되며 기존 데이터가 삭제되는 것을 확인했어요.',
        'I confirm that formatting will delete existing data on the USB volumes shown above.',
      );
  show(t('생성 내용 확인', 'Review pool setup'), `<p><strong>${html(name)} (${html(drive_letter)}:)</strong> · ${raidLabel} · v6</p>
    <p>${html(t('예상 총용량', 'Estimated total capacity'))} · ${html(capacityEstimates(small, large))}</p>
    ${mountModeField(selectedMountMode(values))}
    ${ntfsAllocationUnit()}
    <p class="small muted">${networkModeNote()}</p>
    ${inspectionSummary()}
    ${backupControl(cfg, values.has('backup'))}
    <label class="choice"><input required type="checkbox" name="confirm">
      ${confirmText}</label>`,
    submitButton(t('풀 만들기', 'Create pool'), true), async final => {
      const reports = await inspection;
      if (!reports) return;
      const title = t('풀 만들기', 'Create pool');
      const affected = chosen
        .map((v, index) => ({ v, index }))
        .filter(({ index }) => reports[index].has_usbpool_dir);
      if (affected.length) {
        showOperationProgress(title);
        const region = element('dialogProgress');
        region.hidden = false;
        const setStepProgress = (phase: string, current: number, total: number) => {
          const bar = `<progress max="${total}" value="${current}"></progress>`;
          region.innerHTML = `<div class="detail-line"><span class="job-phase"><span class="spinner" aria-hidden="true"></span>
            <span>${html(phase)}</span></span></div>${bar}`;
        };
        try {
          for (const [pos, { v, index }] of affected.entries()) {
            const label = `${pos + 1}/${affected.length} · ${volumeName(v)}`;
            setStepProgress(
              t(`.usbpool 삭제 중 · ${label}`, `Deleting .usbpool · ${label}`),
              pos,
              affected.length,
            );
            if (reports[index].has_pool_manifest === false) {
              await call('cleanup_orphan_usbpool_dir', { volumeGuid: v.volume_guid });
            } else {
              await call('delete_volume_usbpool_dir', { volumeGuid: v.volume_guid });
            }
            setStepProgress(
              t(`볼륨 재검사 중 · ${label}`, `Rechecking volume · ${label}`),
              pos + 0.5,
              affected.length,
            );
            const refreshed = await call<DataReport>('inspect_volume_data', { volumeGuid: v.volume_guid });
            if (refreshed.has_usbpool_dir) {
              throw new Error(t(
                `${volumeName(v)} 볼륨에 .usbpool이 남아 있어 풀 생성을 중단했어요.`,
                `Pool creation stopped because .usbpool is still present on ${volumeName(v)}.`,
              ));
            }
            reports[index] = refreshed;
          }
          setStepProgress(
            t('풀 생성을 준비하고 있어요…', 'Preparing pool creation…'),
            affected.length,
            affected.length,
          );
        } catch (error) {
          region.hidden = true;
          throw error;
        }
      } else {
        showOperationProgress(title);
      }
      await runJob<Mutation>('create_pool_wizard', job_id => ({ req: {
        job_id, name, drive_letter, format_version: 6, compression: str(values, 'compression') || 'none', cache_mode: str(values, 'cache'),
        raid_mode: raidMode,
        mount_mode: selectedMountMode(final),
        reserve_percent: Number(str(values, 'reserve')), cluster_bytes: Number(str(final, 'cluster')),
        ram_cache_mb, cache_mb,
        auto_mount: values.has('auto'), mount_now: values.has('mount'),
        members: chosen.map((v, i) => memberInput(v, reports[i], final.has('backup'))),
      } }), result => {
        if (result.pool) created(result.pool);
        showResultDialog(t('풀 만들기 완료', 'Pool created'), result.warning ?? t('풀을 만들었어요.', 'Pool created.'), {
          tone: result.warning ? 'warning' : 'ok',
        });
      }, refresh, { keepOpen: true });
    });
  const storagePlan = (report: DataReport): string => {
    if (!report.has_usbpool_dir) return '';
    return report.has_pool_manifest === false
      ? `<div>${badge(t('불완전한 .usbpool 삭제 예정', 'Incomplete .usbpool will be deleted'), 'amber')}</div>`
      : `<div>${badge(t('기존 .usbpool 삭제 예정', 'Existing .usbpool will be deleted'), 'amber')}</div>`;
  };
  const inspection = inspectInDialog(async step => {
    const reports: DataReport[] = [];
    for (const [index, v] of chosen.entries()) {
      const report = await step(
        jobId => call<DataReport>('inspect_volume_data', { volumeGuid: v.volume_guid, jobId }),
        `${index + 1}/${chosen.length} · ${volumeName(v)}`,
      );
      if (!report) return;
      reports.push(report);
    }
    return reports;
  }, reports => `<ol class="review-list">${chosen.map((v, index) => `<li>${targetDescription(v)}
    <span>${t('NTFS로 포맷', 'Format as NTFS')}</span>${storagePlan(reports[index])}${describeReport(reports[index])}${backupPlan(reports[index])}</li>`).join('')}</ol>`);
}
