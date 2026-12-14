import { badge, button, empty, header, html, poolStatus, size } from '../components';
import { t } from '../i18n';
import type { PoolSnapshot, RegisteredPool, Volume } from '../types';

export function formattable(volume: Volume): boolean {
  return volume.has_media && !volume.is_system_protected && !volume.pool_membership && !volume.disk_only
    && (volume.drive_type === 'Removable' || volume.bus_type === 'Usb');
}

export function isExfat(volume: Volume): boolean {
  return volume.filesystem.toLowerCase() === 'exfat';
}

export function volumeName(volume: Volume): string {
  return volume.label || volume.product_name || (volume.has_media
    ? t('이름 없는 볼륨', 'Unnamed volume') : t('빈 카드리더기', 'Empty card reader'));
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
    case 'remove all volumes on the disk from their pools before formatting':
      return t('포맷하기 전에 이 디스크의 모든 볼륨을 소속 풀에서 제거해 주세요.', 'Remove all volumes on the disk from their pools before formatting.');
    default:
      return reason;
  }
}

function isPoolUnmounted(snap: PoolSnapshot): boolean {
  return !snap.drain && snap.detail?.status === 'offline';
}

function volumeRow(v: Volume, partitionCount: number, preview: boolean, pools: RegisteredPool[],
  snapshot: (poolId: string) => PoolSnapshot, hasOfflinePool: boolean, columns: string[]): string {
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
  const addHint = hasOfflinePool ? '' : t('멤버를 추가하려면 오프라인 상태인 풀이 있어야 해요.',
    'At least one pool must be offline to add a member.');
  const diskInfo = v.disk_number != null && (partitionCount >= 2 || v.disk_only)
    ? t(`디스크 ${v.disk_number} · 파티션 ${partitionCount}개 · 전체 ${size(v.disk_total_bytes)}`,
        `Disk ${v.disk_number} · ${partitionCount} partitions · ${size(v.disk_total_bytes)} total`)
    : '';
  const status = membership
    ? membershipBadge(membership, pools)
    : v.is_system_protected ? badge(t('보호됨', 'Protected'), 'amber')
      : v.disk_only ? badge(t('Windows 볼륨 없음', 'No Windows volume'), 'amber')
      : v.has_media ? badge(t('미할당', 'Unassigned'), 'emerald') : badge(t('미디어 없음', 'No media'));
  return `<tr class="volume-row" role="row">
    <td role="cell"><strong>${html(volumeName(v))}</strong><div class="small muted">${html(v.product_name)}</div>
      ${diskInfo ? `<div class="small muted">${html(diskInfo)}</div>` : ''}</td>
    <td role="cell" data-label="${columns[1]}"><div class="path">${volumePaths(v).map(path => `<div>${html(path)}</div>`).join('') || '—'}</div>
      ${switchable ? button(v.drive_letter ? t('폴더 마운트', 'Mount in folder') : t('문자 복원', 'Restore letter'),
        v.drive_letter ? 'folder' : 'restore', v.volume_guid, 'mini', preview || ownerLocked, ownerHint) : ''}</td>
    <td role="cell" data-label="${columns[2]}"><div>${html(v.filesystem || '—')}</div>
      ${v.disk_only ? `<div class="small muted">${t('Linux 등 Windows 미인식 포맷', 'Unrecognized by Windows (e.g. Linux)')}</div>` : ''}
      ${editable ? button(isExfat(v) ? t('데이터 지우기', 'Clear data') : t('exFAT 포맷', 'Format as exFAT'),
        'format', v.volume_guid, 'mini danger', preview) : ''}
      ${v.can_merge_disk_format && v.disk_number != null ? `<div>${button(t('합쳐서 exFAT 포맷', 'Merge and format as exFAT'),
        'merge-disk', String(v.disk_number), 'mini danger', preview)}</div>` : ''}
      ${v.merge_block_reason ? `<div class="small muted">${html(mergeBlockText(v.merge_block_reason))}</div>` : ''}</td>
    <td role="cell" data-label="${columns[3]}"><span class="mono">${v.has_media ? size(v.total_bytes) : '—'}</span>${v.has_media && !v.disk_only
      ? `<div class="small muted">${t('여유', 'Free')} ${size(v.free_bytes)}</div>` : ''}</td>
    <td role="cell" data-label="${columns[4]}">${status}
      ${v.protection_reason ? `<div class="small muted">${html(v.protection_reason)}</div>` : ''}
      ${ownerHint ? `<div class="small muted">${html(ownerHint)}</div>` : ''}
      ${switchable && membership ? `<div>${button(t('할당 해제', 'Release assignment'),
        'reset-assignment', v.volume_guid, 'mini', preview || ownerLocked, ownerHint)}</div>` : ''}
      ${editable && pools.length ? `<div>${button(t('풀에 추가', 'Add to pool'),
        'add', v.volume_guid, 'mini', !hasOfflinePool, addHint)}</div>` : ''}</td>
  </tr>`;
}

export function volumesView(volumes: Volume[], showEmpty: boolean, preview: boolean, pools: RegisteredPool[],
  snapshot: (poolId: string) => PoolSnapshot): string {
  const hasOfflinePool = pools.some(p => poolStatus(snapshot(p.pool_id)) === 'offline');
  const connected = volumes.filter(v => v.has_media).length;
  const connectedByDisk = new Map<number, number>();
  for (const v of volumes) {
    if (v.has_media && v.disk_number != null) {
      connectedByDisk.set(v.disk_number, (connectedByDisk.get(v.disk_number) ?? 0) + 1);
    }
  }
  const columns = [t('장치', 'Device'), t('액세스 경로', 'Access paths'), t('파일시스템', 'File system'),
    t('용량', 'Capacity'), t('상태', 'Status')];
  return header(t('USB 볼륨', 'USB volumes'), t('연결된 볼륨의 용량, 액세스 경로 및 풀 소속을 확인하세요.', 'Check capacity, access paths, and pool membership.'),
    button(t('새로고침', 'Refresh'), 'refresh-volumes', '', '', preview)) +
    `<section class="panel"><header class="panel-head">
      <h2>${t(`연결된 USB ${connected}대`, `${connected} connected USB devices`)}</h2>
      ${button(showEmpty ? t('빈 카드리더기 숨기기', 'Hide empty readers') : t('빈 카드리더기 표시', 'Show empty readers'), 'toggle-empty', '', 'mini')}
    </header>
    ${volumes.length ? `<div class="table-wrap"><table class="volume-table" role="table"><thead role="rowgroup"><tr role="row">${columns.map(c => `<th scope="col" role="columnheader">${c}</th>`).join('')}</tr></thead>
      <tbody role="rowgroup">${volumes.map(v => {
        const count = v.disk_number == null ? 0 : Math.max(v.disk_partition_count, connectedByDisk.get(v.disk_number) ?? 0);
        return volumeRow(v, count, preview, pools, snapshot, hasOfflinePool, columns);
      }).join('')}</tbody></table></div>`
      : `<div class="panel-body">${empty(t('표시할 USB 볼륨이 없어요.', 'No USB volumes to display.'))}</div>`}
    </section>`;
}
