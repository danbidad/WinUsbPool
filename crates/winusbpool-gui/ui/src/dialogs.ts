import { call } from './api';
import { badge, button, element, empty, errorText, field, html, options, percent, size, toast, toggle } from './components';
import { formattable } from './views/catalog';
import type { Config, DataReport, Job, PoolDetail, RegisteredPool, Scan, Volume } from './types';

const dialog = element<HTMLDialogElement>('dialog');
const form = element<HTMLFormElement>('dialogForm');
let submit: (values: FormData, intent: string) => void | Promise<void>;
let busy = false;
let activeJob = '';
let submitting = false;
const submitButton = (label: string, intent = 'next', tone = 'primary') =>
  `<button class="btn btn--${tone}" type="submit" value="${intent}">${label}</button>`;
const closeButton = '<button class="btn" type="button" data-dialog-close>닫기</button>';

function show(title: string, body: string, footer: string, handler: typeof submit = () => {}): void {
  submit = handler;
  element('dialogTitle').textContent = title;
  element('dialogBody').innerHTML = body;
  element('dialogFooter').innerHTML = closeButton + `<div class="action-row">${footer}</div>`;
  element('dialogProgress').hidden = true;
  if (!dialog.open) dialog.showModal();
  dialog.querySelector<HTMLElement>('input:not([type="hidden"]), select, button[data-dialog-close]')?.focus();
}

export function showJob(progress: Job): void {
  if (progress.job_id !== activeJob) return;
  const region = element('dialogProgress');
  region.hidden = false;
  const label = progress.total > 0 ? `${size(progress.completed)} / ${size(progress.total)}` :
    progress.completed ? size(progress.completed) : '';
  const bar = progress.total > 0 ? `<progress max="100" value="${percent(progress.completed, progress.total)}"></progress>` : '<progress></progress>';
  const focused = region.contains(document.activeElement);
  region.innerHTML = `<div class="detail-line"><span>${html(progress.phase)} <span class="mono">${label}</span></span>
    ${progress.cancellable ? button('작업 취소', 'cancel-job', progress.job_id, 'amber') : ''}</div>${bar}`;
  if (focused) region.querySelector('button')?.focus();
}

form.addEventListener('submit', async event => {
  event.preventDefault();
  if (busy || submitting) return;
  submitting = true;
  const intent = (event.submitter as HTMLButtonElement | null)?.value ?? 'next';
  try {
    await submit(new FormData(form), intent);
  } catch (error) {
    toast(errorText(error), 'coral');
  } finally {
    submitting = false;
  }
});
dialog.addEventListener('cancel', event => {
  if (busy) event.preventDefault();
});
dialog.addEventListener('click', event => {
  if (event.target instanceof Element && event.target.closest('[data-dialog-close]') && !busy) dialog.close();
});

export function confirm(title: string, description: string, action: string, execute: () => Promise<void>): void {
  show(title, `<p>${html(description)}</p>`, submitButton(action), async () => {
    busy = true;
    try {
      await execute();
      dialog.close();
    } finally {
      busy = false;
    }
  });
}

async function runJob<T>(command: string, args: (jobId: string) => Record<string, unknown>, done: (result: T) => void, refresh: () => Promise<void>): Promise<void> {
  busy = true;
  const jobId = crypto.randomUUID();
  activeJob = jobId;
  const controls = Array.from(dialog.querySelectorAll<HTMLInputElement | HTMLButtonElement | HTMLSelectElement>('input, button, select'));
  const enabled = controls.filter(item => !item.disabled);
  for (const item of enabled) item.disabled = true;
  showJob({ job_id: jobId, phase: '작업 준비 중', completed: 0, total: 0, cancellable: false });
  try {
    const result = await call<T>(command, args(jobId));
    done(result);
  } finally {
    busy = false;
    activeJob = '';
    for (const item of enabled) item.disabled = false;
    dialog.close();
    await refresh();
  }
}

const str = (values: FormData, name: string) => String(values.get(name) ?? '').trim();
const checked = (values: FormData, name: string) => values.has(name);
const textInput = (name: string, value = '', extra = '') =>
  `<input class="text-input" name="${name}" value="${html(value)}" ${extra}>`;
const select = (name: string, choices: string) => `<select class="select-control" name="${name}" required>${choices}</select>`;
const volumeName = (v: Volume) => v.label || v.product_name || v.volume_guid;

function describeReport(report: DataReport): string {
  const count = report.has_user_data
    ? `파일 ${report.user_file_count}개 · 폴더 ${report.user_dir_count}개 · ${size(report.user_total_bytes)}`
    : '기존 사용자 데이터가 없어요.';
  return `<div class="option-card"><strong>기존 데이터</strong><span class="mono">${count}</span>
    ${report.sample_entries.length ? `<small class="subtle">${html(report.sample_entries.join(' · '))}</small>` : ''}</div>`;
}

export function switchDialog(v: Volume, toFolder: boolean, refresh: () => Promise<void>): void {
  const title = toFolder ? '폴더 마운트로 전환' : '드라이브 문자 복원';
  show(title, `<p>${html(volumeName(v))} · 관리자 승인이 필요해요.</p>
    ${field(toFolder ? '폴더 이름 (선택)' : '선호 드라이브 문자 (선택)',
      textInput(toFolder ? 'folder' : 'letter', '', toFolder ? 'maxlength="80" placeholder="자동 생성"' : 'maxlength="1" pattern="[A-Za-z]" placeholder="원래 문자 또는 빈 문자"'))}`,
    submitButton(title), async values => {
      busy = true;
      try {
        const result = toFolder
          ? await call<string>('switch_volume_to_folder', { volumeGuid: v.volume_guid, folderName: str(values, 'folder') || null })
          : await call<string>('restore_volume_to_letter', { volumeGuid: v.volume_guid, preferredLetter: str(values, 'letter') || null });
        dialog.close();
        toast(toFolder ? `폴더 마운트 완료 · ${result}` : `드라이브 문자 복원 완료 · ${result}:`, 'emerald');
      } finally {
        busy = false;
        await refresh();
      }
    });
}

type Mutation = { warning?: string; pool?: RegisteredPool; letter?: string; moved_bytes?: number };

export async function formatDialog(v: Volume, cfg: Config, pools: RegisteredPool[], selected: string | undefined,
  refresh: () => Promise<void>): Promise<void> {
  const adding = selected !== undefined;
  const report = await call<DataReport>('inspect_volume_data', { volumeGuid: v.volume_guid });
  const title = adding ? '풀에 멤버 추가' : '백업 후 exFAT 포맷';
  const poolOptions = pools.map(p => `<option value="${html(p.pool_id)}" ${selected === p.pool_id ? 'selected' : ''}>
    ${html(p.name)} (${html(p.mount_point)})</option>`).join('');
  const label = v.label.replace(/[\\/:*?"<>|]/g, '').slice(0, 11) || 'WinUsbPool';
  show(title, `<p><strong>${html(volumeName(v))}</strong> · ${html(v.filesystem)} · ${size(v.total_bytes)}</p>
    ${describeReport(report)}
    ${adding ? field('오프라인 풀', select('pool', poolOptions)) : `<div class="form-grid-2">
      ${field('새 볼륨 레이블', textInput('label', label, 'maxlength="11"'))}
      ${field('클러스터 크기', select('cluster', '<option value="131072">128 KiB</option><option value="32768">32 KiB</option><option value="4096">4 KiB</option>'))}</div>`}
    ${toggle('기존 데이터 자동 백업', 'backup', true)}
    <div class="mono path-cell" title="${html(cfg.backup_root)}">${html(cfg.backup_root)}</div>
    <label class="confirm-loss"><input required type="checkbox" name="confirm">선택한 USB가 exFAT으로 포맷되며 기존 데이터가 삭제되는 것을 확인했어요.</label>`,
    submitButton(adding ? '백업 · 포맷 · 멤버 추가' : '포맷 실행', 'next', 'coral'), async values => {
      const member = { volume_guid: v.volume_guid, backup: checked(values, 'backup'),
        allow_data_loss: checked(values, 'confirm') && !checked(values, 'backup') };
      await runJob<Mutation | null>(adding ? 'add_pool_member' : 'format_volume_with_backup',
        job_id => ({ req: adding ? { job_id, member, pool_id: str(values, 'pool') } :
          { job_id, ...member, label: str(values, 'label'), cluster_bytes: Number(str(values, 'cluster')) } }),
        result => toast(result?.warning ?? (adding ? '멤버를 추가했어요.' : 'exFAT 포맷을 완료했어요.'), result?.warning ? 'amber' : 'emerald'), refresh);
    });
}

export function chooseVolume(volumes: Volume[], choose: (volume: Volume) => Promise<void>): void {
  const available = volumes.filter(formattable);
  show('추가할 USB 선택', available.length ? field('대상 USB', select('volume',
    available.map(v => `<option value="${html(v.volume_guid)}">${html(volumeName(v))} · ${size(v.total_bytes)}</option>`).join('')))
    : empty('풀에 추가할 수 있는 USB가 없어요.'), available.length ? submitButton('데이터 검사') : '', async values => {
    const v = available.find(v => v.volume_guid === str(values, 'volume'));
    if (v) await choose(v);
  });
}

export async function scanDialog(refresh: () => Promise<void>): Promise<void> {
  const [found, letters] = await Promise.all([call<Scan[]>('scan_pools'), call<string[]>('get_available_drive_letters')]);
  const available = found.filter(p => !p.registered);
  const cards = found.map(p => `<label class="option-card wizard-option">
    <input type="radio" name="pool" value="${html(p.pool_id)}" required ${p.registered ? 'disabled' : ''}>
    <span><strong>${html(p.name)}</strong><small class="mono path-cell">${html(p.meta_dir)}</small>
    <small>${p.found_count}대 발견${p.missing_ids.length ? ` · 누락 ${p.missing_ids.length}대` : ''}</small></span>
    ${p.registered ? badge('등록됨', 'cyan') : !p.metadata_available ? badge('메타데이터 미확인', 'amber') : ''}</label>`).join('');
  show('기존 풀 스캔', cards ? `${cards}${available.length && letters.length ? `<div class="form-grid-2">
    ${field('가상 드라이브 문자', select('letter', options([...letters].reverse())))}
    ${toggle('Windows 시작 시 자동 마운트', 'auto', false)}</div>` : ''}` : empty('발견된 풀 매니페스트가 없어요.'),
    available.length && letters.length ? submitButton('선택한 풀 등록') : '', async values => {
    busy = true;
    try {
      const p = await call<RegisteredPool>('register_scanned_pool', {
        poolId: str(values, 'pool'), driveLetter: str(values, 'letter'), autoMount: checked(values, 'auto'),
      });
      dialog.close();
      toast(`${p.name} 풀을 등록했어요.`, 'emerald');
      await refresh();
    } finally {
      busy = false;
    }
  });
}

export function removeDialog(pool: PoolDetail, memberId: number, refresh: () => Promise<void>): void {
  show('멤버 제거 및 데이터 대피', `<p><strong>${html(pool.pool.name)} · 멤버 ${memberId}</strong>
    에 저장된 데이터를 다른 멤버로 옮긴 뒤 풀에서 분리해요.</p>
    ${toggle('완료 후 원래 문자 또는 가용 드라이브 문자 자동 복원', 'restore', true)}`,
    submitButton('대피 시작', 'next', 'coral'), async values => {
    await runJob<Mutation>('remove_pool_member', job_id => ({ req: {
      job_id, pool_id: pool.pool.pool_id, member_id: memberId, restore_letter: checked(values, 'restore'),
    } }), result => toast(result.warning ?? `대피 완료 · ${size(result.moved_bytes)}${result.letter ? ` · ${result.letter}: 복원` : ''}`,
      result.warning ? 'amber' : 'emerald'), refresh);
  });
}

export function maintenanceDialog(pool: PoolDetail, verify: boolean, refresh: () => Promise<void>, verified: (message: string) => void): void {
  const title = verify ? '풀 무결성 검사' : '풀 리밸런스';
  show(title, `<p><strong>${html(pool.pool.name)}</strong> · ${verify ? '풀 구조와 모든 파일을 읽어 검사해요.' :
    '여유 용량을 기준으로 스트라이프를 재배치해요.'}</p>`, submitButton('시작'), async () => {
    await runJob<{ files: number; bytes: number; moved_bytes: number }>(verify ? 'verify_pool' : 'rebalance_pool',
      jobId => ({ poolId: pool.pool.pool_id, jobId }), result => {
        const message = verify ? `읽기 검사 완료 · ${result.files}개 · ${size(result.bytes)}` : `리밸런스 완료 · ${size(result.moved_bytes)} 이동`;
        if (verify) verified(message);
        toast(message, 'emerald');
      }, refresh);
  });
}

export async function wizard(cfg: Config, volumes: Volume[], refresh: () => Promise<void>, created: (p: RegisteredPool) => void): Promise<void> {
  const letters = (await call<string[]>('get_available_drive_letters')).reverse();
  const candidates = volumes.filter(formattable);
  let step = 1;
  let memberGuids: string[] = [];
  let backup = true;
  let name = '';
  let driveLetter = letters[0];
  let compression = 'zstd';
  let cacheMode = 'write-back';
  let reserve = 15;
  let limit = 0;
  let tier = true;
  let auto = false;
  let mount = true;
  const reports = new Map<string, DataReport>();

  const steps = () => `<div class="wizard-steps">${['USB 선택', '풀 구성', '실행 확인'].map((title, i) =>
    `<span class="wizard-step ${step === i + 1 ? 'is-active' : step > i + 1 ? 'is-done' : ''}">
      <span class="step-num">${i + 1}</span>${title}</span>`).join('')}</div>`;
  const chosen = () => candidates.filter(v => memberGuids.includes(v.volume_guid));
  const render = () => {
    let body: string;
    if (step === 1) {
      body = candidates.map(v => `<label class="option-card wizard-option">
        <input type="checkbox" name="member" value="${html(v.volume_guid)}" ${memberGuids.includes(v.volume_guid) ? 'checked' : ''}>
        <span><strong>${html(volumeName(v))}</strong><small class="mono">${html(v.drive_letter ? `${v.drive_letter}:` : v.mount_folders[0])}
        · ${html(v.filesystem)} · ${size(v.total_bytes)}</small></span></label>`).join('') || empty('포맷 가능한 USB를 연결한 후 다시 열어 주세요.');
      body += toggle('기존 데이터 자동 백업', 'backup', backup) + `<div class="mono path-cell">${html(cfg.backup_root)}</div>`;
    } else if (step === 2) {
      body = `<div class="form-grid-2">
        ${field('풀 이름', textInput('name', name, 'required maxlength="70" placeholder="WorkPool"'))}
        ${field('가상 드라이브 문자', select('letter', letters.map(l => `<option value="${l}" ${l === driveLetter ? 'selected' : ''}>${l}:</option>`).join('')))}
        ${field('스트라이프 압축', select('compression', ['zstd', 'lz4', 'none'].map(c => `<option ${c === compression ? 'selected' : ''}>${c}</option>`).join('')))}
        ${field('OP 예약 (%)', textInput('reserve', String(reserve), 'type="number" required min="0" max="50"'))}
        ${field('SSD 캐시 모드', select('cache', ['write-back', 'write-through'].map(c => `<option ${c === cacheMode ? 'selected' : ''}>${c}</option>`).join('')))}
        ${field('Destage 제한 (MiB/s, 0은 무제한)', textInput('limit', String(limit), 'type="number" required min="0" max="4294967295"'))}
      </div>
      ${toggle('Hot/Cold 자동 티어링', 'tier', tier)}
      ${toggle('Windows 시작 시 자동 마운트', 'auto', auto)}
      ${toggle('풀 생성 후 즉시 마운트', 'mount', mount)}`;
    } else {
      const capacity = chosen().reduce((n, v) => n + v.total_bytes, 0) * (1 - reserve / 100);
      body = `<div class="option-card">
        <strong>${html(name)} (${driveLetter}:)</strong>
        <span>예상 가용 ${size(capacity)} · ${chosen().length}대 · ${html(compression)} · OP ${reserve}%</span>
        <span>${backup ? '자동 백업' : '백업 없이 포맷'} · ${tier ? '자동 티어링' : '티어링 꺼짐'}
          · ${auto ? '시작 시 자동 마운트' : '수동 시작'} · ${mount ? '즉시 마운트' : '생성 후 대기'}</span>
      </div>
      <div class="wizard-targets">${chosen().map((v, i) => {
        const report = reports.get(v.volume_guid);
        return `<div><strong>${html(volumeName(v))}</strong> · ${report ? size(report.user_total_bytes) : '—'} 기존 데이터
          <div class="mono path-cell">${html(cfg.mount_root)}\\${html(name)}_m${i + 1}</div></div>`;
      }).join('')}</div>
      <p>관리자 승인 한 번으로 exFAT 포맷, 폴더 마운트 및 보호 규칙을 적용해요.</p>
      <label class="confirm-loss"><input required type="checkbox" name="confirm">
        위 USB의 기존 데이터가 포맷으로 삭제되는 것을 확인했어요.</label>`;
    }
    const back = step > 1 ? '<button class="btn" type="submit" value="back" formnovalidate>이전</button>' : '';
    const next = (!letters.length || !candidates.length) ? '' : submitButton(step === 3 ? 'UAC 승인 및 풀 생성' : '다음 단계');
    show('새 풀 만들기', steps() + body + (!letters.length ? empty('사용 가능한 드라이브 문자가 없어요.') : ''), back + next, async (values, intent) => {
      if (intent === 'back') {
        step--;
        render();
        return;
      }
      if (step === 1) {
        memberGuids = values.getAll('member').map(String);
        backup = checked(values, 'backup');
        if (!memberGuids.length) {
          toast('USB를 한 대 이상 선택해 주세요.', 'amber');
          return;
        }
      } else if (step === 2) {
        name = str(values, 'name');
        driveLetter = str(values, 'letter');
        compression = str(values, 'compression');
        cacheMode = str(values, 'cache');
        reserve = Number(str(values, 'reserve'));
        limit = Number(str(values, 'limit'));
        tier = checked(values, 'tier');
        auto = checked(values, 'auto');
        mount = checked(values, 'mount');
        if (!name || /[\\/:"*?<>|%.]$|[\\/:"*?<>|%]/.test(name) || cfg.pools.some(p => p.name.toLowerCase() === name.toLowerCase())) {
          toast('사용할 수 있는 새 풀 이름을 입력해 주세요.', 'amber');
          return;
        }
        const nextButton = element('dialogFooter').querySelector<HTMLButtonElement>('[value=next]');
        if (nextButton) {
          nextButton.disabled = true;
          nextButton.textContent = '기존 데이터 검사 중…';
        }
        try {
          for (const v of chosen()) reports.set(v.volume_guid, await call<DataReport>('inspect_volume_data', { volumeGuid: v.volume_guid }));
        } finally {
          if (nextButton) {
            nextButton.disabled = false;
            nextButton.textContent = '다음 단계';
          }
        }
        if (!dialog.open) return;
      } else {
        await runJob<Mutation>('create_pool_wizard', job_id => ({ req: {
          job_id, name, drive_letter: driveLetter, compression, cache_mode: cacheMode, reserve_percent: reserve,
          destage_limit_mbps: limit, auto_tier_enabled: tier, auto_mount: auto, mount_now: mount,
          members: chosen().map(v => ({ volume_guid: v.volume_guid, backup, allow_data_loss: !backup && checked(values, 'confirm') })),
        } }), result => {
          if (result.pool) created(result.pool);
          toast(result.warning ?? '풀을 생성했어요.', result.warning ? 'amber' : 'emerald');
        }, refresh);
        return;
      }
      step++;
      render();
    });
  };
  render();
}
