import { badge, button, empty, header, html, panel, size } from '../components';
import { t } from '../i18n';
import type { BenchmarkStage, CompanionHubs, PoolSnapshot, RegisteredPool, Volume, VolumeBenchmarkResult, VolumeBenchmarkRun } from '../types';

let companionHubs: CompanionHubs | undefined;
let companionHubsError: string | undefined;

export function setCompanionHubInspection(result?: CompanionHubs, error?: string): void {
  companionHubs = result;
  companionHubsError = error;
}

function companionHubPanel(): string {
  const evidence = companionHubs?.evidence ?? [];
  const suggestions = companionHubs?.suggestions ?? [];
  if (!evidence.length && !suggestions.length && !companionHubsError) return '';
  return panel(t('Companion Hub 연결', 'Companion hub connections'), `
    ${companionHubsError ? `<p class="notice warning" role="status">${html(companionHubsError)}</p>` : ''}
    ${evidence.length ? `<h3>${t('포트 정보로 확인된 병합 근거', 'Merges confirmed by port information')}</h3>
      <ul class="hub-inspection-list">${evidence.map(row => `<li>
        <span class="mono">${html(row.hub_id)} [${row.port}] ↔ ${html(row.companion_hub_id)} [${row.companion_port}]</span>
        <div class="small muted">IOCTL_USB_GET_PORT_CONNECTOR_PROPERTIES · ${html(row.companion_symlink)}</div>
      </li>`).join('')}</ul>` : ''}
    ${suggestions.length ? `<h3>${t('같은 컨테이너 ID를 공유하는 후보', 'Candidates sharing a container ID')}</h3>
      <p class="small muted">${t('아래 후보는 실제 연결을 확인할 때 참고하세요.', 'Use these suggestions to check the physical connections.')}</p>
      <ul class="hub-inspection-list">${suggestions.map(row => `<li>
        <span class="mono">${html(row.hub_id)} ↔ ${html(row.candidate_hub_id)}</span>
        <div class="small muted">Container ID · ${html(row.container_id)}</div>
      </li>`).join('')}</ul>` : ''}`);
}

export function isEmptyReader(volume: Volume): boolean {
  return !volume.has_media && volume.disk_total_bytes === 0;
}

export function isUnknownPartition(volume: Volume): boolean {
  return volume.has_media && !volume.disk_only && volume.total_bytes === 0 && !volume.filesystem;
}

export function benchmarkable(volume: Volume): boolean {
  return volume.has_media && !volume.disk_only && volume.total_bytes > 0
    && !volume.is_system_protected && Boolean(volume.volume_guid.trim());
}

function benchmarkNumber(value: number): string {
  return value.toLocaleString(t('ko-KR', 'en-US'), { maximumFractionDigits: 2 });
}

function benchmarkName(result: VolumeBenchmarkResult): string {
  return result.label || result.product_name || result.volume_guid;
}

function benchmarkGrade(result: VolumeBenchmarkResult): string {
  const grades = {
    excellent: [t('최적', 'Excellent'), 'emerald'],
    good: [t('양호', 'Good'), ''],
    caution: [t('주의', 'Caution'), 'amber'],
    poor: [t('부적합', 'Poor'), 'coral'],
  };
  const [label, tone] = grades[result.grade];
  return badge(`${label} ${benchmarkNumber(result.score)}`, tone);
}

function benchmarkStage(stage: BenchmarkStage): string {
  switch (stage) {
    case 'prep': return t('테스트 준비 중…', 'Preparing test…');
    case 'seq_write': return t('순차 쓰기 측정 중…', 'Measuring sequential writes…');
    case 'stripe_sync': return t('스트라이프 sync 측정 중…', 'Measuring stripe sync…');
    case 'seq_read': return t('순차 읽기 측정 중…', 'Measuring sequential reads…');
    case 'rand_read': return t('랜덤 읽기 측정 중…', 'Measuring random reads…');
    case 'done': return t('측정 완료', 'Measurement complete');
    case 'error': return t('측정 실패', 'Measurement failed');
    case 'cancelled': return t('측정 중지', 'Measurement stopped');
  }
}

function benchmarkRow(v: Volume, result?: VolumeBenchmarkResult, run?: VolumeBenchmarkRun): string {
  const progress = run?.progress;
  const active = progress && progress.volume_guid.trim().toLowerCase() === v.volume_guid.trim().toLowerCase();
  const controls = benchmarkable(v)
    ? button(active ? benchmarkStage(progress.stage) : t('벤치마크', 'Benchmark'),
      'benchmark-volume', v.volume_guid, active ? 'mini benchmark-current' : 'mini', Boolean(run))
    : '';
  if (!result && !controls) return '';
  const number = benchmarkNumber;
  return `<div class="benchmark-row">${controls}
    ${result ? `<div class="benchmark-row-result">
      ${benchmarkGrade(result)}
      <div class="benchmark-row-metrics small muted">
        <span>${t('쓰기', 'Write')} ${number(result.seq_write_mbps)} MB/s</span>
        <span>${t('읽기', 'Read')} ${number(result.seq_read_mbps)} MB/s</span>
        <span class="${result.sync_max_ms >= 1000 ? 'benchmark-latency-warning' : ''}">
          sync ${number(result.sync_avg_ms)} ms (${t('최대', 'max')} ${number(result.sync_max_ms)} ms)</span>
        <span>${t('준비', 'Prep')} ${number(result.prep_ms)} ms</span>
      </div>
    </div>` : ''}
  </div>`;
}

function benchmarkProgress(run: VolumeBenchmarkRun, position: number, total: number): string {
  const event = run.progress;
  const stepsPerVolume = 5;
  const completedSteps = { prep: 0, seq_write: 1, stripe_sync: 2, seq_read: 3, rand_read: 4,
    done: stepsPerVolume, error: stepsPerVolume, cancelled: 0 };
  const value = event && event.stage !== 'cancelled'
    ? ` value="${Math.max(0, position - 1) * stepsPerVolume + completedSteps[event.stage]}"`
    : '';
  const stage = run.stopping && event?.stage !== 'cancelled'
    ? t('중지 요청 중…', 'Stopping…')
    : event ? benchmarkStage(event.stage) : t('벤치마크 시작 중…', 'Starting benchmark…');
  return `<div class="notice benchmark-progress">
    <div id="benchmarkProgressText" class="benchmark-progress-text">
      ${event?.label ? `<strong>${html(event.label)}</strong>` : ''}
      ${position ? `<span class="mono">(${position}/${total})</span>` : ''}
      <span>${html(stage)}</span>
    </div>
    <progress aria-labelledby="benchmarkProgressText" max="${total * stepsPerVolume}"${value}></progress>
  </div>`;
}

function benchmarkBottleneck(results: VolumeBenchmarkResult[]): string {
  if (results.length < 2) return '';
  const lowest = results[results.length - 1];
  const slowest = results.reduce((worst, result) => result.sync_max_ms > worst.sync_max_ms ? result : worst, lowest);
  const sync = benchmarkNumber(slowest.sync_max_ms);
  const slowestName = benchmarkName(slowest);
  const lowestName = benchmarkName(lowest);
  const score = benchmarkNumber(lowest.score);
  const caption = t('RAID 5 쓰기 병목', 'RAID 5 write bottleneck');
  const diagnosis = t(
    `이 장치들을 RAID 5로 묶으면 ${slowestName}의 sync 지연(최대 ${sync} ms) 때문에 전체 쓰기가 느려질 수 있어요. 최저 적합성 점수는 ${lowestName}(${score}점)입니다.`,
    `In a RAID 5 pool, ${slowestName} can slow writes across the pool during sync (up to ${sync} ms). Lowest suitability score: ${lowestName} (${score}).`,
  );
  return `<div class="notice warning benchmark-bottleneck"><strong>${html(caption)}</strong>
    <p>${html(diagnosis)}</p></div>`;
}

function benchmarkComparison(results: ReadonlyMap<string, VolumeBenchmarkResult>, volumes: Volume[]): string {
  if (!results.size) return '';
  const sorted = [...results.values()].sort((a, b) => b.score - a.score || benchmarkName(a).localeCompare(benchmarkName(b)));
  const connected = new Set(volumes.filter(v => v.has_media).map(v => v.volume_guid.trim().toLowerCase()));
  const labels = [t('장치', 'Device'), t('적합성', 'Suitability'), t('준비', 'Prep'), t('순차 쓰기', 'Seq. write'),
    t('순차 읽기', 'Seq. read'), t('sync 평균', 'Avg. sync'), t('sync p95 / 최대', 'Sync p95 / max'),
    t('랜덤 읽기', 'Random read'), t('진단', 'Diagnosis')];
  const units = ['', '', 'ms', 'MB/s', 'MB/s', 'ms', 'ms', 'MB/s · ms', ''];
  const rows = sorted.map(result => {
    const disconnected = !connected.has(result.volume_guid.trim().toLowerCase());
    const name = benchmarkName(result);
    const deviceInfo = [
      result.product_name !== name ? result.product_name : '',
      result.disk_number === null ? '' : t(`디스크 ${result.disk_number}`, `Disk ${result.disk_number}`),
      result.usb_speed,
    ].filter(Boolean).join(' · ');
    const warnings = t('ko', 'en') === 'ko' ? result.warnings_ko : result.warnings_en;
    const number = benchmarkNumber;
    return `<tr>
      <th scope="row"><strong>${html(name)}</strong>
        ${deviceInfo ? `<div class="small muted">${html(deviceInfo)}</div>` : ''}
        ${disconnected ? `<div class="small muted">${t('연결 끊김', 'Disconnected')}</div>` : ''}
      </th>
      <td>${benchmarkGrade(result)}</td>
      <td class="benchmark-value">${number(result.prep_ms)}</td>
      <td class="benchmark-value">${number(result.seq_write_mbps)}</td>
      <td class="benchmark-value">${number(result.seq_read_mbps)}</td>
      <td class="benchmark-value">${number(result.sync_avg_ms)}</td>
      <td class="benchmark-value${result.sync_max_ms >= 1000 ? ' benchmark-latency-warning' : ''}">
        ${number(result.sync_p95_ms)} / ${number(result.sync_max_ms)}</td>
      <td class="benchmark-value">${number(result.rand_read_mbps)}
        <div class="small muted">${number(result.rand_read_avg_ms)} ms ${t('평균', 'avg.')}</div></td>
      <td class="benchmark-diagnosis">
        ${html(t(result.summary_ko, result.summary_en))}
        ${result.active_pool_warning ? `<div>${badge(t('측정 당시 풀 사용 중', 'Pool active during test'), 'amber')}</div>` : ''}
        ${warnings.length ? `<ul>${warnings.map(message => `<li>${html(message)}</li>`).join('')}</ul>` : ''}
      </td>
    </tr>`;
  }).join('');

  return `<section class="panel benchmark-comparison" aria-labelledby="benchmarkComparisonTitle">
    <header class="panel-head"><h2 id="benchmarkComparisonTitle">${t('USB 벤치마크 비교', 'USB benchmark comparison')}</h2></header>
    ${benchmarkBottleneck(sorted)}
    <div class="table-wrap benchmark-table-wrap" id="benchmarkComparisonTable" tabindex="0" role="region"
      aria-labelledby="benchmarkComparisonTitle">
      <table class="benchmark-table"><thead><tr>
        ${labels.map((label, i) => `<th scope="col"${i === 1 ? ' aria-sort="descending"' : ''}>${html(label)}
          ${units[i] ? `<span class="benchmark-unit">${units[i]}</span>` : ''}</th>`).join('')}
      </tr></thead><tbody>${rows}</tbody></table>
    </div>
  </section>`;
}

export function formattable(volume: Volume): boolean {
  return volume.has_media && !volume.is_system_protected && !volume.pool_membership && !volume.disk_only
    && !isUnknownPartition(volume)
    && (volume.drive_type === 'Removable' || volume.bus_type === 'Usb');
}

export function isNtfs(volume: Volume): boolean {
  return volume.filesystem.toLowerCase() === 'ntfs';
}

export function volumeName(volume: Volume): string {
  if (volume.label) return volume.label;
  if (volume.product_name) return volume.product_name;
  if (isEmptyReader(volume)) return t('빈 카드리더기', 'Empty card reader');
  if (isUnknownPartition(volume)) {
    return volume.drive_type === 'Removable'
      ? t('이동식 디스크', 'Removable disk')
      : t('이름 없는 볼륨', 'Unnamed volume');
  }
  return t('이름 없는 볼륨', 'Unnamed volume');
}

export function volumePaths(volume: Volume): string[] {
  return [...(volume.drive_letter ? [volume.drive_letter + ':\\'] : []), ...volume.mount_folders];
}

export function membershipBadge(membership: NonNullable<Volume['pool_membership']>, pools: RegisteredPool[]): string {
  const owner = pools.find(pool => pool.pool_id === membership.pool_id);
  const identity = owner ? `${owner.mount_point} ${owner.name}` : membership.pool_name;
  const member = membership.member_id + 1;
  return badge(t(`${identity} · 멤버 ${member}`, `${identity} · member ${member}`));
}

const assignedDiskFormatReason = 'remove all volumes on the disk from their pools before formatting';

function mergeBlockText(reason: string): string {
  switch (reason) {
    case 'Windows could not verify boot, system and pagefile safety':
      return t('Windows가 부팅, 시스템 및 페이지 파일의 안전을 확인하지 못했어요.', 'Windows could not verify boot, system and pagefile safety.');
    case 'the disk contains a Windows system, boot or pagefile volume':
      return t('디스크에 Windows 시스템, 부팅 또는 페이지 파일 볼륨이 있어요.', 'The disk contains a Windows system, boot or pagefile volume.');
    case 'media is unavailable':
      return t('미디어를 사용할 수 없어요.', 'Media is unavailable.');
    case 'the disk contains a volume that is neither USB nor removable':
      return t('디스크에 USB나 이동식 장치로 인식되지 않는 볼륨이 있어요.', 'The disk contains a volume that is neither USB nor removable.');
    case 'the disk is read-only or offline':
      return t('디스크가 읽기 전용이거나 오프라인 상태예요.', 'The disk is read-only or offline.');
    default:
      return reason;
  }
}

function isPoolUnmounted(snap: PoolSnapshot): boolean {
  return !snap.drain && snap.detail?.status === 'offline';
}

function sortPartitions(items: Volume[]): Volume[] {
  return [...items].sort((a, b) => {
    const partA = a.partition_number ?? Number.MAX_SAFE_INTEGER;
    const partB = b.partition_number ?? Number.MAX_SAFE_INTEGER;
    if (partA !== partB) return partA - partB;
    const letterA = a.drive_letter ?? '\uffff';
    const letterB = b.drive_letter ?? '\uffff';
    if (letterA !== letterB) return letterA.localeCompare(letterB);
    return a.volume_guid.localeCompare(b.volume_guid);
  });
}

type VolumeGroup =
  | { kind: 'single'; volume: Volume; partitionCount: number }
  | { kind: 'disk'; diskNumber: number; volumes: Volume[]; partitionCount: number };

function groupVolumes(volumes: Volume[]): VolumeGroup[] {
  const byDisk = new Map<number, Volume[]>();
  for (const v of volumes) {
    if (v.disk_number == null) continue;
    const list = byDisk.get(v.disk_number);
    if (list) list.push(v);
    else byDisk.set(v.disk_number, [v]);
  }
  const seenDisks = new Set<number>();
  const groups: VolumeGroup[] = [];
  for (const v of volumes) {
    if (v.disk_number == null) {
      groups.push({ kind: 'single', volume: v, partitionCount: 0 });
      continue;
    }
    if (seenDisks.has(v.disk_number)) continue;
    seenDisks.add(v.disk_number);
    const items = sortPartitions(byDisk.get(v.disk_number)!);
    const partitionCount = Math.max(items.length, ...items.map(item => item.disk_partition_count));
    if (items.length >= 2 || partitionCount >= 2 || items.some(item => item.disk_only)) {
      groups.push({ kind: 'disk', diskNumber: v.disk_number, volumes: items, partitionCount });
    } else {
      groups.push({ kind: 'single', volume: items[0], partitionCount });
    }
  }
  return groups;
}

function diskGroupHeaderRow(group: Extract<VolumeGroup, { kind: 'disk' }>, preview: boolean, colCount: number,
  inHub: boolean, diskTitle: string, hubSelect: string): string {
  const totalBytes = Math.max(...group.volumes.map(v => v.disk_total_bytes));
  const summary = t(`디스크 ${group.diskNumber} · 파티션 ${group.partitionCount}개 · 전체 ${size(totalBytes)}`,
    `Disk ${group.diskNumber} · ${group.partitionCount} partitions · ${size(totalBytes)} total`);
  const canMerge = group.volumes.some(v => v.can_merge_disk_format);
  const blockReason = group.volumes.find(v => v.merge_block_reason &&
    v.merge_block_reason !== assignedDiskFormatReason)?.merge_block_reason ?? null;
  return `<tr class="volume-group-row${inHub ? ' in-hub' : ''}" role="row">
    <td role="cell" colspan="${colCount}">
      <div class="volume-group-head">
        <div class="volume-group-title">
          <strong>${html(diskTitle)}</strong>
          <span class="small muted">${html(summary)}</span>
        </div>
        ${hubSelect || canMerge || blockReason ? `<div class="volume-group-actions">
          ${hubSelect}
          ${canMerge ? button(t('합쳐서 NTFS 포맷', 'Merge and format as NTFS'),
            'merge-disk', String(group.diskNumber), 'mini danger', preview) : ''}
          ${blockReason ? `<span class="small muted">${html(mergeBlockText(blockReason))}</span>` : ''}
        </div>` : ''}
      </div>
    </td>
  </tr>`;
}

function volumeRow(v: Volume, partitionCount: number, preview: boolean, pools: RegisteredPool[],
  snapshot: (poolId: string) => PoolSnapshot, columns: string[],
  inHub: boolean, hubSelect: string, benchmark: string, groupPos?: { isLast: boolean }): string {
  const grouped = groupPos !== undefined;
  const blockReason = v.merge_block_reason === assignedDiskFormatReason ? null : v.merge_block_reason;
  const editable = formattable(v);
  const switchable = v.has_media && !v.is_system_protected && !v.disk_only;
  const membership = v.pool_membership;
  const owner = membership && pools.some(p => p.pool_id === membership.pool_id) ? snapshot(membership.pool_id) : undefined;
  const ownerLocked = owner !== undefined && !isPoolUnmounted(owner);
  const ownerHint = ownerLocked
    ? owner.detail
      ? t('소속 풀을 먼저 안전 언마운트해 주세요.', 'Safely unmount the owning pool first.')
      : t('소속 풀 상태를 확인하고 있어요.', 'Checking the owning pool status.')
    : '';
  const diskInfo = grouped
    ? (v.partition_number != null && !v.disk_only ? t(`파티션 ${v.partition_number}`, `Partition ${v.partition_number}`) : '')
    : v.disk_number != null && (partitionCount >= 2 || v.disk_only)
      ? v.partition_number != null && !v.disk_only
        ? t('디스크 {disk} · 파티션 {partition}/{count} · 전체 {size}',
            'Disk {disk} · Partition {partition}/{count} · {size} total')
            .replace('{disk}', String(v.disk_number))
            .replace('{partition}', String(v.partition_number))
            .replace('{count}', String(partitionCount))
            .replace('{size}', size(v.disk_total_bytes))
        : t(`디스크 ${v.disk_number} · 파티션 ${partitionCount}개 · 전체 ${size(v.disk_total_bytes)}`,
            `Disk ${v.disk_number} · ${partitionCount} partitions · ${size(v.disk_total_bytes)} total`)
      : '';
  const unknown = isUnknownPartition(v);
  const status = membership
    ? membershipBadge(membership, pools)
    : v.has_usbpool_dir
      ? v.has_pool_manifest !== false
        ? badge(t('기존 풀 저장소', 'Existing pool storage'), 'amber') +
          `<div class="small muted">${t('등록되지 않았거나 열 수 없는 .usbpool 폴더가 있어요.', 'Contains an unregistered or unreadable .usbpool folder.')}</div>`
        : badge(t('불완전한 .usbpool', 'Incomplete .usbpool'), 'amber') +
          `<div class="small muted">${t('이전 풀 생성에서 남은 .usbpool 폴더예요.', 'Leftover .usbpool folder from an interrupted creation.')}</div>`
    : v.is_system_protected ? badge(t('보호됨', 'Protected'), 'amber')
      : v.disk_only ? badge(t('Windows 볼륨 없음', 'No Windows volume'), 'amber')
      : unknown ? badge(t('알 수 없는 파티션', 'Unknown partition'), 'amber')
      : v.has_media ? badge(t('미할당', 'Unassigned'), 'emerald') : badge(t('미디어 없음', 'No media'));
  const diskFormatLabel = partitionCount >= 2
    ? t('합쳐서 NTFS 포맷', 'Merge and format as NTFS')
    : t('NTFS 포맷', 'Format as NTFS');
  const rowClass = grouped ? `volume-row is-grouped${groupPos.isLast ? ' is-group-end' : ''}` : 'volume-row';
  return `<tr class="${rowClass}${inHub ? ' in-hub' : ''}" role="row">
    <td role="cell"><strong>${html(volumeName(v))}</strong>${!grouped ? `<div class="small muted">${html(v.product_name)}</div>` : ''}
      ${diskInfo ? `<div class="small muted">${html(diskInfo)}</div>` : ''}${hubSelect}${benchmark}</td>
    <td role="cell" data-label="${columns[1]}"><div class="path">${volumePaths(v).map(path => `<div>${html(path)}</div>`).join('') || '—'}</div>
      ${switchable ? button(v.drive_letter ? t('폴더 마운트', 'Mount in folder') : t('문자 복원', 'Restore letter'),
        v.drive_letter ? 'folder' : 'restore', v.volume_guid, 'mini', preview || ownerLocked, ownerHint) : ''}</td>
    <td role="cell" data-label="${columns[2]}"><div>${html(v.filesystem || (unknown ? t('알 수 없음', 'Unknown') : '—'))}</div>
      ${v.disk_only ? `<div class="small muted">${t('Linux 등 Windows 미인식 포맷', 'Unrecognized by Windows (e.g. Linux)')}</div>` : ''}
      ${unknown ? `<div class="small muted">${t('파티션/파일 시스템을 읽을 수 없어요.', 'Unable to read partition/filesystem.')}</div>` : ''}
      ${editable ? button(isNtfs(v) ? t('데이터 지우기', 'Clear data') : t('NTFS 포맷', 'Format as NTFS'),
        'format', v.volume_guid, 'mini danger', preview) : ''}
      ${!grouped && v.can_merge_disk_format && v.disk_number != null ? `<div>${button(diskFormatLabel,
        'merge-disk', String(v.disk_number), 'mini danger', preview)}</div>` : ''}
      ${!grouped && blockReason ? `<div class="small muted">${html(mergeBlockText(blockReason))}</div>` : ''}</td>
    <td role="cell" data-label="${columns[3]}"><span class="mono">${v.has_media ? size(v.total_bytes || v.disk_total_bytes) : '—'}</span>${v.has_media && !v.disk_only && v.total_bytes > 0
      ? `<div class="small muted">${t('여유', 'Free')} ${size(v.free_bytes)}</div>` : ''}</td>
    <td role="cell" data-label="${columns[4]}">${status}
      ${v.protection_reason ? `<div class="small muted">${html(v.protection_reason)}</div>` : ''}
      ${ownerHint ? `<div class="small muted">${html(ownerHint)}</div>` : ''}
      ${switchable && membership ? `<div>${button(t('할당 해제', 'Release assignment'),
        'reset-assignment', v.volume_guid, 'mini', preview || ownerLocked, ownerHint)}</div>` : ''}
      ${switchable && v.has_usbpool_dir && !ownerLocked && (!membership || !pools.some(p => p.pool_id === membership.pool_id))
        ? `<div>${button(t('.usbpool 삭제', 'Delete .usbpool'), 'delete-usbpool', v.volume_guid, 'mini danger', preview)}</div>` : ''}
    </td>
  </tr>`;
}

export function hubWriteLimit(value?: number): number {
  return Math.min(16, Math.max(1, value ?? 1));
}

type HubControls = { key: string; powered: boolean; maxConcurrentWrites: number };

function hubHeaderRow(name: string, deviceCount: number, colCount: number,
  hub?: HubControls, hasDisconnectedHub = false): string {
  const maxConcurrentWrites = hub?.maxConcurrentWrites ?? 1;
  const limit = hub && !hub.powered
    ? badge(t(`동시 쓰기 최대 ${maxConcurrentWrites}개`,
      maxConcurrentWrites === 1 ? 'Max 1 concurrent write' : `Max ${maxConcurrentWrites} concurrent writes`), 'amber')
    : badge(t('동시 쓰기 제한 없음', 'No write limit'), hub ? 'emerald' : '');
  const powerLabel = t('별도 전원 공급', 'External power');
  const writeLabel = t('동시 쓰기', 'Concurrent writes');
  const choices = hub ? Array.from({ length: Math.min(16, Math.max(8, deviceCount, maxConcurrentWrites)) }, (_, i) => {
    const value = i + 1;
    return `<option value="${value}"${value === maxConcurrentWrites ? ' selected' : ''}>${value}</option>`;
  }).join('') : '';
  return `<tr class="volume-hub-row${hub ? '' : ' is-direct'}" role="row">
    <td role="cell" colspan="${colCount}">
      <div class="volume-hub-head">
        <div class="volume-hub-title">
          <strong>${html(name)}</strong>
          <span class="small muted">${html(t(`USB ${deviceCount}대`, `${deviceCount} USB devices`))}</span>
          ${hasDisconnectedHub ? '' : limit}
        </div>
        ${hub ? `<div class="volume-hub-controls">
          <span class="small">${html(powerLabel)}</span>
          <button type="button" class="button mini hub-power-toggle" data-action="toggle-hub-power"
            data-key="${html(hub.key)}" aria-label="${html(`${name} · ${powerLabel}`)}"
            aria-pressed="${hub.powered}">${hub.powered ? 'ON' : 'OFF'}</button>
          <label class="small hub-write-limit">
            ${html(writeLabel)}
            <select data-action="set-hub-write-limit" data-key="${html(hub.key)}"
              aria-label="${html(`${name} · ${writeLabel}`)}"${hub.powered ? ' disabled' : ''}>${choices}</select>
          </label>
        </div>` : ''}
      </div>
    </td>
  </tr>`;
}

type DetectedHub = { key: string; title: string };
type HubVolumeGroup = { group: VolumeGroup; selectedHub: string; targetGuids: string[] };

function detectedHubKey(volume: Volume): string {
  return volume.usb_hub_is_external ? volume.usb_hub_id?.trim().toUpperCase() ?? '' : '';
}

function hubTargetGuids(volumes: Volume[]): string[] {
  const withGuids = volumes.filter(v => v.volume_guid.trim());
  const partitions = withGuids.filter(v => !v.disk_only);
  return (partitions.length ? partitions : withGuids).map(v => v.volume_guid);
}

function volumeHubSelect(deviceName: string, deviceKey: string, guids: string[], hubs: DetectedHub[],
  selectedHub: string, directTitle: string): string {
  if (!guids.length || (!hubs.length && !selectedHub)) return '';
  const options = hubs.map(({ key, title }) =>
    `<option value="${html(key)}"${key === selectedHub ? ' selected' : ''}>${html(title)}</option>`);
  if (selectedHub && !hubs.some(hub => hub.key === selectedHub)) {
    const title = t('연결되지 않은 허브', 'Disconnected hub');
    options.push(`<option value="${html(selectedHub)}" selected>${html(`${title} (${selectedHub})`)}</option>`);
  }
  const label = t('연결된 USB 허브', 'Connected USB hub');
  return `<select class="volume-hub-select" data-action="set-volume-hub" data-key="${html(deviceKey)}"
    data-guids="${html(JSON.stringify(guids))}" aria-label="${html(`${deviceName} · ${label}`)}">
    <option value="">${html(directTitle)}</option>${options.join('')}
  </select>`;
}

export function volumesView(volumes: Volume[], showEmpty: boolean, preview: boolean, pools: RegisteredPool[],
  snapshot: (poolId: string) => PoolSnapshot, hubExternalPower: Record<string, boolean>,
  hubWriteLimits: Record<string, number>, volumeHubOverrides: Record<string, string>,
  benchmarks: ReadonlyMap<string, VolumeBenchmarkResult> = new Map(),
  run?: VolumeBenchmarkRun): string {
  const connected = volumes.filter(v => v.has_media).length;
  const columns = [t('장치', 'Device'), t('액세스 경로', 'Access paths'), t('파일시스템', 'File system'),
    t('용량', 'Capacity'), t('상태', 'Status')];
  const directTitle = t('직접 연결 (PC 본체)', 'Direct connection (PC)');
  const hubVolumes = new Map<string, Volume[]>();
  for (const volume of volumes) {
    const key = detectedHubKey(volume);
    if (!key) continue;
    const items = hubVolumes.get(key);
    if (items) items.push(volume);
    else hubVolumes.set(key, [volume]);
  }

  const hubs = [...hubVolumes].map(([key, items]) => ({
    key, items,
    name: items.find(v => v.usb_hub_name?.trim())?.usb_hub_name?.trim() || t('USB 허브', 'USB Hub'),
  }));
  const nameCounts = new Map<string, number>();
  for (const { name } of hubs) nameCounts.set(name, (nameCounts.get(name) ?? 0) + 1);
  const nameIndexes = new Map<string, number>();
  const detectedHubs: DetectedHub[] = hubs.map(({ key, name }) => {
    const index = (nameIndexes.get(name) ?? 0) + 1;
    nameIndexes.set(name, index);
    const title = nameCounts.get(name)! > 1 ? `${name} #${index}` : name;
    return { key, title };
  });
  const groupsByHub = new Map(detectedHubs.map(({ key }) => [key, [] as HubVolumeGroup[]]));
  const directGroups: HubVolumeGroup[] = [];
  for (const group of groupVolumes(volumes)) {
    const items = group.kind === 'disk' ? group.volumes : [group.volume];
    const detectedHub = items.map(detectedHubKey).find(Boolean) ?? '';
    const targetGuids = detectedHub ? [] : hubTargetGuids(items);
    const selectedHub = targetGuids
      .map(guid => volumeHubOverrides[guid.trim().toLowerCase()]?.trim().toUpperCase())
      .find(Boolean) ?? '';
    (groupsByHub.get(detectedHub || selectedHub) ?? directGroups).push({ group, selectedHub, targetGuids });
  }
  const renderGroups = (groups: HubVolumeGroup[], inHub: boolean): string => groups.map(({ group, selectedHub, targetGuids }) => {
    const row = (v: Volume, hubSelect: string, groupPos?: { isLast: boolean }): string =>
      volumeRow(v, group.partitionCount, preview, pools, snapshot, columns, inHub,
        hubSelect, benchmarkRow(v, benchmarks.get(v.volume_guid.trim().toLowerCase()), run), groupPos);
    if (group.kind === 'single') {
      const { volume } = group;
      const hubSelect = volumeHubSelect(volumeName(volume), volume.volume_guid,
        targetGuids, detectedHubs, selectedHub, directTitle);
      return row(volume, hubSelect);
    }
    const diskTitle = group.volumes.find(v => v.product_name)?.product_name || t(`디스크 ${group.diskNumber}`, `Disk ${group.diskNumber}`);
    const hubSelect = volumeHubSelect(diskTitle, `disk:${group.diskNumber}`,
      targetGuids, detectedHubs, selectedHub, directTitle);
    return diskGroupHeaderRow(group, preview, columns.length, inHub, diskTitle, hubSelect) + group.volumes.map((v, i) =>
      row(v, '', { isLast: i === group.volumes.length - 1 })).join('');
  }).join('');
  const renderSection = (name: string, groups: HubVolumeGroup[], hub?: HubControls,
    hasDisconnectedHub = false): string => {
    const deviceCount = groups.filter(({ group }) => group.kind === 'single'
      ? group.volume.has_media : group.volumes.some(v => v.has_media)).length;
    return hubHeaderRow(name, deviceCount, columns.length, hub, hasDisconnectedHub) + renderGroups(groups, Boolean(hub));
  };
  const hubRows = detectedHubs.map(({ key, title }) =>
    renderSection(title, groupsByHub.get(key)!, {
      key,
      powered: Boolean(hubExternalPower[key]),
      maxConcurrentWrites: hubWriteLimit(hubWriteLimits[key]),
    })).join('');
  const hasDisconnectedHub = directGroups.some(({ selectedHub }) => Boolean(selectedHub));
  const directRows = directGroups.length && (detectedHubs.length || hasDisconnectedHub)
    ? renderSection(directTitle, directGroups, undefined, hasDisconnectedHub)
    : renderGroups(directGroups, false);
  const total = run?.progress?.total || run?.volumeGuids.length || 0;
  const position = run?.progress
    ? run.volumeGuids.findIndex(guid => guid.trim().toLowerCase() === run.progress?.volume_guid.trim().toLowerCase()) + 1
    : 0;
  const benchmarkAction = run
    ? button(t(`벤치마크 중지 (${position}/${total})`, `Stop benchmark (${position}/${total})`),
      'benchmark-all', '', 'danger', run.stopping)
    : button(t('전체 벤치마크', 'Benchmark all'), 'benchmark-all', '', 'primary', !volumes.some(benchmarkable));
  return header(t('USB 볼륨', 'USB volumes'), t('연결된 볼륨의 용량, 액세스 경로 및 풀 소속을 확인하세요.', 'Check capacity, access paths, and pool membership.'),
    button(t('새로고침', 'Refresh'), 'refresh-volumes', '', '', preview) + benchmarkAction) +
    (run ? benchmarkProgress(run, position, total) : '') +
    `<section class="panel"><header class="panel-head">
      <h2>${t(`연결된 USB ${connected}대`, `${connected} connected USB devices`)}</h2>
      ${button(showEmpty ? t('빈 카드리더기 숨기기', 'Hide empty readers') : t('빈 카드리더기 표시', 'Show empty readers'), 'toggle-empty', '', 'mini')}
    </header>
    ${volumes.length ? `<div class="table-wrap"><table class="volume-table" role="table"><thead role="rowgroup"><tr role="row">${columns.map(c => `<th scope="col" role="columnheader">${c}</th>`).join('')}</tr></thead>
      <tbody role="rowgroup">${hubRows}${directRows}</tbody></table></div>`
      : `<div class="panel-body">${empty(t('표시할 USB 볼륨이 없어요.', 'No USB volumes to display.'))}</div>`}
    </section>` + (preview ? '' : companionHubPanel()) + benchmarkComparison(benchmarks, volumes);
}
