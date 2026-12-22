import type { PoolDetail, ResyncReport, Volume, PoolVerificationReport } from '../types';
import { t } from '../i18n';
import { show, submitButton, info, select, choice, runJob, str, textInput, showResultDialog } from './core';
import { html, element, size, field, toggle } from '../components';
import { call } from '../api';
import { formattable, isNtfs, volumeName, volumePaths } from '../views/catalog';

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
        recovered_files: number;
        partial_files: number;
        unrecoverable_files: number;
        lost_bytes: number;
        missing_members: number[];
        unprotected_stripes: number;
        warnings: string[];
      }>('rebuild_pool_metadata', { poolId: pool.pool.pool_id }).finally(() => { progress.hidden = true; });
      await refresh();
      const issues = [
        report.partial_files > 0 ? t(`일부만 복구된 파일 ${report.partial_files}개`, `Partially recovered files: ${report.partial_files}`) : '',
        report.unrecoverable_files > 0 ? t(`복구 불가 파일 ${report.unrecoverable_files}개`, `Unrecoverable files: ${report.unrecoverable_files}`) : '',
        report.lost_bytes > 0 ? t(`손실된 데이터 ${size(report.lost_bytes)}`, `Lost data: ${size(report.lost_bytes)}`) : '',
        report.missing_members.length ? t(`누락된 USB 멤버 ${report.missing_members.map(id => id + 1).join(', ')}`,
          `Missing USB members: ${report.missing_members.map(id => id + 1).join(', ')}`) : '',
        report.unprotected_stripes > 0 ? t(`패리티 보호가 없는 스트라이프 ${report.unprotected_stripes}개`,
          `Stripes without parity protection: ${report.unprotected_stripes}`) : '',
        ...report.warnings,
      ].filter(Boolean);
      show(t('메타데이터 재구성 결과', 'Metadata rebuild results'),
        `<p>${t(`복구된 파일 ${report.recovered_files}개`, `Recovered files: ${report.recovered_files}`)}</p>
        ${issues.length ? `<ul class="notice warning">${issues.map(issue => `<li>${html(issue)}</li>`).join('')}</ul>` : ''}`,
        '', undefined, 'info');
    });
}

function showRecoveryResult(title: string, report: ResyncReport): void {
  const status = report.complete ? t('복구 완료', 'Recovery complete')
    : report.completed_rows > 0 ? t('부분 완료 · 복구 미완료', 'Partially completed · Recovery incomplete')
      : t('복구 미완료', 'Recovery incomplete');
  const rows = [
    `${t('완료 행', 'Completed rows')} ${report.completed_rows}`,
    `${t('재동기화 대기 행', 'Rows pending resync')} ${report.remaining_dirty_rows}`,
    `${t('실패 행', 'Failed rows')} ${report.failed_rows}`,
  ].join(' · ');
  const issues = report.lost_ranges.map(range => {
    const path = range.path || t('경로 식별 불가', 'Unidentified path');
    return `${t('손실 범위', 'Lost range')} · ${path} · ${t('파일 ID', 'File ID')} ${range.file_id} · ${t('오프셋', 'Offset')} ${range.offset} · ${range.len} B`;
  });
  if (!report.complete && report.failed_rows > 0 && !issues.length) {
    issues.push(t('파일 손실 범위를 식별할 수 없어요.', 'No file loss ranges could be identified.'));
  }
  issues.push(...report.faults);
  show(title, `<p class="notice${report.complete ? '' : ' warning'}" role="status">${html(status)}</p>
    <p>${html(rows)}</p>${issues.length ? `<ul>${issues.map(issue => `<li>${html(issue)}</li>`).join('')}</ul>` : ''}`,
    '', undefined, 'info');
}

export function replaceMemberDialog(pool: PoolDetail, volumes: Volume[], refresh: () => Promise<void>): void {
  const candidates = volumes.filter(v => formattable(v) && isNtfs(v));
  const members = pool.offline_member_ids ?? pool.missing_member_ids ?? [];
  const title = t('누락 멤버 교체', 'Replace missing member');
  if (!members.length) return;
  if (!candidates.length) {
    info(title, `<p>${t('미할당 NTFS USB 볼륨을 연결해 주세요.', 'Connect an unassigned NTFS USB volume.')}</p>`);
    return;
  }
  show(title, `<p><strong>${html(pool.pool.name)}</strong></p>
    ${field(t('누락 멤버', 'Missing member'), select('member',
      members.map(id => choice(String(id), t(`멤버 ${id + 1}`, `Member ${id + 1}`), '')).join('')))}
    ${field(t('교체 USB', 'Replacement USB'), select('volume', choice('', t('볼륨 선택', 'Choose a volume'), '') +
      candidates.map(v => choice(v.volume_guid, `${volumeName(v)} · ${volumePaths(v).join(' · ')} · ${size(v.free_bytes)}`, '')).join('')))}
    <p>${t('선택한 USB에 풀 데이터를 복구해요. 교체한 기존 USB는 분리 상태로 유지해 주세요.',
      'Pool data will be rebuilt on the selected USB. Keep the former member disconnected.')}</p>`,
    submitButton(title), async values => runJob<ResyncReport>('replace_pool_member', jobId => ({
      poolId: pool.pool.pool_id, jobId, memberId: Number(str(values, 'member')), volumeGuid: str(values, 'volume'),
    }), report => showRecoveryResult(title, report), refresh, { keepOpen: true }));
}

export type MaintenanceAction = 'compact' | 'resync' | 'backup-meta' | 'verify';

export function maintenanceDialog(pool: PoolDetail, action: MaintenanceAction, refresh: () => Promise<void>): void {
  const operations = {
    compact: {
      title: t('슬랩 공간 회수', 'Compact slabs'), command: 'compact_pool_slabs',
      fields: field(t('최대 점유율 (%)', 'Maximum occupancy (%)'), textInput('threshold', '30', 'type="number" required min="0" max="100"')),
    },
    resync: {
      title: t('멤버 재동기화', 'Resync members'), command: 'resync_pool_members',
      fields: `<p>${t('원래 USB 멤버를 다시 연결한 뒤 시작해 주세요.', 'Reconnect the original USB members before starting.')}</p>`,
    },
    'backup-meta': {
      title: t('메타데이터 백업', 'Back up metadata'), command: 'backup_pool_metadata',
      fields: `<p>${t('USB 멤버에 메타데이터 스냅샷을 저장해요.', 'Save a metadata snapshot to the USB members.')}</p>`,
    },
    verify: {
      title: t('풀 무결성 검사', 'Verify pool integrity'), command: 'verify_pool',
      fields: toggle(t('복구 가능한 손상 자동 수리', 'Automatically repair recoverable damage'), 'repair', false),
    },
  };
  const { title, fields, command } = operations[action];
  show(title, `<p><strong>${html(pool.pool.name)}</strong></p>${fields}`,
    submitButton(t('시작', 'Start')), async values => {
      if (action === 'verify') {
        await runJob<PoolVerificationReport>(command, jobId => ({ poolId: pool.pool.pool_id, jobId, repair: values.has('repair') }), result => {
          const readability = t(`읽기 정상 · ${result.files}개 · ${size(result.bytes)}`,
            `Read OK · ${result.files} files · ${size(result.bytes)}`);
          const stats = (label: string, checked: number, corrupt: number, repaired: number) =>
            `${label} · ${t('검사', 'Checked')} ${checked} · ${t('손상', 'Corrupt')} ${corrupt} · ${t('수리', 'Repaired')} ${repaired}`;
          const total = stats(t('전체 행', 'All rows'), result.stripes_checked, result.stripes_corrupt, result.stripes_repaired);
          const parity = stats(t('패리티', 'Parity'), result.parity_checked, result.parity_corrupt, result.parity_repaired)
            + ` · ${t('보호 저하', 'Degraded')} ${result.parity_degraded}`;
          const mirror = result.mirror_checked === undefined ? '' :
            stats(t('미러', 'Mirror'), result.mirror_checked, result.mirror_corrupt ?? 0, result.mirror_repaired ?? 0)
            + ` · ${t('보호 저하', 'Degraded')} ${result.mirror_degraded}`
            + ` · ${t('복구 불가', 'Unrecoverable')} ${result.mirror_unrecoverable}`;
          show(t('무결성 검사 결과', 'Integrity verification results'),
            `<p><strong>${html(pool.pool.name)}</strong></p><p>${html(readability)}</p>
            ${[total, parity, mirror].filter(Boolean).map(line => `<p>${html(line)}</p>`).join('')}`, '', undefined, 'info');
        }, refresh, { keepOpen: true });
        return;
      }
      if (action === 'resync') {
        await runJob<ResyncReport>(command, jobId => ({ poolId: pool.pool.pool_id, jobId }),
          report => showRecoveryResult(title, report), refresh, { keepOpen: true });
        return;
      }
      await runJob<number | null>(command, jobId => ({
        poolId: pool.pool.pool_id, jobId,
        ...(action === 'compact' ? { thresholdPct: Number(str(values, 'threshold')) } : {}),
      }), count => {
        const message = action === 'compact' ? t(`슬랩 회수 완료 · ${count}개`, `Slabs reclaimed · ${count}`)
          : t('메타데이터를 백업했어요.', 'Metadata backup saved.');
        showResultDialog(title, message);
      }, refresh, { keepOpen: true });
    });
}
