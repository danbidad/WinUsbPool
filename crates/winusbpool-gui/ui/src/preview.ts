import { normalizeProtectionKey } from './components';
import type { BenchmarkStage, Config, Member, PoolDetail, Protection, Telemetry, Throughput, Volume,
  VolumeBenchmarkProgress, VolumeBenchmarkResult } from './types';

const GB = 1e9;
const MB = 1e6;
const pool = {
  pool_id: 'preview-pool',
  name: 'MainPool',
  meta_dir: '%LOCALAPPDATA%\\winusbpool\\pools\\preview',
  mount_point: 'Z:',
  auto_mount: true,
  raid_mode: 'raid5',
  cache_mode: 'write-back',
  ram_cache_mb: 512,
  cache_mb: 4096,
  compression: 'none',
} as const;

function makeMembers(name: string, capacities: number[]): Member[] {
  return capacities.map((capacity, index) => ({
    member_id: index,
    state: 'active',
    root: `%LOCALAPPDATA%\\winusbpool\\mounts\\${name}_m${index + 1}`,
    total_bytes: capacity * GB,
    free_bytes: capacity * GB * 0.32,
    reserved_bytes: capacity * GB * 0.15,
    usable_free_bytes: capacity * GB * 0.17,
    hidden: true,
    not_content_indexed: true,
  }));
}
const members = makeMembers(pool.name, [96, 64, 48]);
const space = {
  total_bytes: 104 * GB * 0.85,
  free_bytes: 104 * GB * 0.17,
  theoretical_free_bytes: 104 * GB * 0.17,
  conservative_writable_bytes: 104 * GB * 0.17,
  small_writable_bytes: 104 * GB * 0.17,
  large_writable_bytes: 112 * GB * 0.17,
  reserved_write_bytes: 0,
  physical_total_bytes: 208 * GB * 0.85,
  physical_free_bytes: 208 * GB * 0.17,
  reserved_bytes: 208 * GB * 0.15,
  members,
};

const archive = {
  ...pool, pool_id: 'preview-archive', name: 'ArchivePool', mount_point: 'Y:',
  meta_dir: '%LOCALAPPDATA%\\winusbpool\\pools\\ArchivePool', auto_mount: false,
  raid_mode: 'raid0', ram_cache_mb: 256, cache_mb: 1024, compression: 'none',
} as const;
const media = {
  ...pool, pool_id: 'preview-media', name: 'MediaScratch', mount_point: 'X:',
  meta_dir: '%LOCALAPPDATA%\\winusbpool\\pools\\MediaScratch', auto_mount: false,
  raid_mode: 'raid0', ram_cache_mb: 256, cache_mb: 0, compression: 'none',
} as const;
const archiveMembers = makeMembers(archive.name, [128, 64]);
const mediaMembers = makeMembers(media.name, [64, 0]);
const archiveSpace = {
  total_bytes: 192 * GB * 0.85,
  free_bytes: 192 * GB * 0.17,
  theoretical_free_bytes: 192 * GB * 0.17,
  conservative_writable_bytes: 192 * GB * 0.17,
  small_writable_bytes: 192 * GB * 0.17,
  large_writable_bytes: 192 * GB * 0.17,
  reserved_write_bytes: 0,
  physical_total_bytes: 192 * GB * 0.85,
  physical_free_bytes: 192 * GB * 0.17,
  reserved_bytes: 192 * GB * 0.15,
  members: archiveMembers,
};
const mediaSpace = {
  total_bytes: 64 * GB * 0.85,
  free_bytes: 64 * GB * 0.17,
  theoretical_free_bytes: 64 * GB * 0.17,
  conservative_writable_bytes: 64 * GB * 0.17,
  small_writable_bytes: 64 * GB * 0.17,
  large_writable_bytes: 64 * GB * 0.17,
  reserved_write_bytes: 0,
  physical_total_bytes: 64 * GB * 0.85,
  physical_free_bytes: 64 * GB * 0.17,
  reserved_bytes: 64 * GB * 0.15,
  members: mediaMembers,
};

export const previewConfig: Config = {
  pool_root: '%LOCALAPPDATA%\\winusbpool\\pools',
  mount_root: '%LOCALAPPDATA%\\winusbpool\\mounts',
  backup_root: '%LOCALAPPDATA%\\winusbpool\\backups',
  theme: 'dark',
  language: 'auto',
  close_action: 'ask',
  launch_on_startup: false,
  trace_fs_timing: false,
  backup_metadata_on_unmount: false,
  auto_backup_metadata_while_mounted: false,
  pools: [pool, archive, media],
  volume_registry: {},
  hub_external_power: {},
  hub_write_limits: {},
  volume_hub_overrides: {},
};

const previewProtectionPaths = [previewConfig.mount_root, previewConfig.pool_root, previewConfig.pools[0].meta_dir];

export const previewProtection: Protection = {
  antivirus_products: [{ display_name: 'Microsoft Defender Antivirus', active: true, is_defender: true }],
  third_party_antivirus_active: false,
  antivirus_error: null,
  defender_enabled: true,
  defender_mode: 'Normal',
  defender_realtime_enabled: true,
  defender_exclusions_readable: true,
  verified_defender_paths: previewProtectionPaths.map(normalizeProtectionKey),
  defender_error: null,
  search_enabled: true,
  search_error: null,
  backend_paths: previewProtectionPaths.map(path => ({
    path, not_content_indexed: true, search_excluded: true, defender_excluded: true, ntfs_compressed: false,
  })),
};

export const previewDetails: PoolDetail[] = [
  { pool, raid_mode: pool.raid_mode, space, status: 'mounted', format_version: 6, reserve_percent: 15 },
  { pool: archive, raid_mode: archive.raid_mode, space: archiveSpace, status: 'offline', format_version: 6, reserve_percent: 15 },
  { pool: media, raid_mode: media.raid_mode, space: mediaSpace, status: 'offline', faulted: true, format_version: 6, missing_member_ids: [1], reserve_percent: 15 },
];
export const previewHistory: Throughput[] = Array.from({ length: 60 }, (_, i) => ({
  pool_id: pool.pool_id,
  file_read_mbps: 72 + 28 * Math.sin(i / 5) + (i * 47 % 23),
  file_write_mbps: 120 + 27 * Math.cos(i / 4) + (i * 39 % 19),
  usb_read_mbps: 58 + 22 * Math.sin(i / 5) + (i * 47 % 23),
  usb_write_mbps: 108 + 22 * Math.cos((i - 2) / 4) + (i * 39 % 19),
}));
export const previewTelemetry: Telemetry = {
  pool_id: pool.pool_id,
  staged_bytes: 128 * MB,
  slabs_large: 1200,
  slabs_small: 84,
  large_used_bytes: 45.6 * GB,
  small_used_bytes: 2.6 * GB,
  dirty_write_intent_rows: 0,
  compacted_slabs: 12,
  logical_usb_bytes: 48.2 * GB,
  physical_usb_bytes: 68.5 * GB,
  disks: [],
  stats_incomplete: false,
  last_stats_error: null,
  faulted: false,
  space,
};

export const previewVolumes: Volume[] = [
  ...previewDetails.flatMap(({ pool: owner, space }) => (space?.members ?? []).filter(m => m.total_bytes > 0).map(m => ({
    volume_guid: `${owner.pool_id}-${m.member_id}`,
    drive_letter: null,
    mount_folders: [m.root],
    label: `${owner.name} USB ${m.member_id + 1}`,
    filesystem: 'NTFS',
    drive_type: 'Removable',
    bus_type: 'Usb',
    product_name: 'USB Flash Storage',
    ...(owner.pool_id === pool.pool_id ? {
      usb_hub_id: 'PREVIEW-USB-HUB', usb_hub_name: 'USB 3.0 Hub', usb_hub_is_external: true,
    } : {}),
    disk_number: null,
    partition_number: null,
    disk_partition_count: 0,
    disk_total_bytes: 0,
    can_merge_disk_format: false,
    merge_block_reason: null,
    total_bytes: m.total_bytes,
    free_bytes: m.free_bytes,
    has_media: true,
    is_system_protected: false,
    protection_reason: null,
    pool_membership: { pool_id: owner.pool_id, pool_name: owner.name, member_id: m.member_id },
  }))),
  ...[
    { letter: 'E', name: 'SanDisk Ultra Fit', capacity: 128, free: 101, filesystem: 'NTFS' },
    { letter: 'F', name: 'Kingston DataTraveler', capacity: 64, free: 48, filesystem: 'NTFS' },
  ].map((usb, i) => ({
    volume_guid: `preview-free-${usb.letter}`, drive_letter: usb.letter, mount_folders: [], label: usb.name,
    filesystem: usb.filesystem, drive_type: 'Removable', bus_type: 'Usb', product_name: usb.name,
    usb_hub_id: null, usb_hub_name: null, usb_hub_is_external: false,
    total_bytes: usb.capacity * GB, free_bytes: usb.free * GB, disk_number: i + 5, partition_number: 1,
    disk_partition_count: 1, disk_total_bytes: usb.capacity * GB, can_merge_disk_format: false, merge_block_reason: null,
    has_media: true, is_system_protected: false, protection_reason: null, pool_membership: null,
  })),
  {
    volume_guid: 'preview-reader', drive_letter: 'M', mount_folders: [], label: '', filesystem: '',
    drive_type: 'Removable', bus_type: 'Usb', product_name: 'USB Card Reader', total_bytes: 0, free_bytes: 0,
    disk_number: null, partition_number: null, disk_partition_count: 0, disk_total_bytes: 0,
    can_merge_disk_format: false, merge_block_reason: null,
    has_media: false, is_system_protected: false, protection_reason: null, pool_membership: null,
  },
];

function previewBenchmarkResult(volume: Volume): VolumeBenchmarkResult {
  const slow = volume.volume_guid === 'preview-free-F';
  const active = volume.pool_membership !== null;
  return {
    volume_guid: volume.volume_guid,
    label: volume.label,
    product_name: volume.product_name,
    disk_number: volume.disk_number,
    usb_speed: 'USB 3.0',
    tested_at_unix_ms: Date.now(),
    prep_ms: slow ? 8.6 : 3.2,
    seq_write_mbps: slow ? 12.1 : 42.4,
    seq_read_mbps: slow ? 56.8 : 112,
    sync_avg_ms: slow ? 530.5 : 24,
    sync_p95_ms: slow ? 1670 : 37,
    sync_max_ms: slow ? 9287 : 68,
    rand_read_avg_ms: slow ? 1.9 : 0.6,
    rand_read_mbps: slow ? 2.1 : 6.8,
    score: slow ? 28 : 92,
    grade: slow ? 'poor' : 'excellent',
    summary_ko: slow ? '동기화가 길어져 풀 쓰기가 순간적으로 멈출 수 있어요.' : '순차 쓰기와 동기화가 안정적이에요.',
    summary_en: slow ? 'Long sync times may stall pool writes.' : 'Consistent sequential writes and sync times.',
    warnings_ko: slow ? ['동기화 지연이 1초를 초과했어요.'] : [],
    warnings_en: slow ? ['Sync latency exceeded one second.'] : [],
    active_pool_warning: active,
  };
}

export const previewBenchmarks = previewVolumes.filter(volume => volume.drive_letter === 'E' || volume.drive_letter === 'F')
  .map(previewBenchmarkResult);

export async function runPreviewBenchmark(targets: Volume[], signal: AbortSignal,
  onProgress: (progress: VolumeBenchmarkProgress) => void): Promise<VolumeBenchmarkResult[]> {
  const stages: BenchmarkStage[] = ['prep', 'seq_write', 'stripe_sync', 'seq_read', 'rand_read'];
  const results: VolumeBenchmarkResult[] = [];
  const runId = crypto.randomUUID();
  for (const [index, volume] of targets.entries()) {
    const update = (stage: BenchmarkStage, result: VolumeBenchmarkResult | null = null) => onProgress({
      run_id: runId, volume_guid: volume.volume_guid, label: volume.label,
      index: index + 1, total: targets.length, stage, result, error: null,
    });
    for (const stage of stages) {
      if (signal.aborted) break;
      update(stage);
      await new Promise<void>(resolve => window.setTimeout(resolve, 240));
    }
    if (signal.aborted) {
      update('cancelled');
      break;
    }
    const result = previewBenchmarkResult(volume);
    results.push(result);
    update('done', result);
  }
  return results;
}
