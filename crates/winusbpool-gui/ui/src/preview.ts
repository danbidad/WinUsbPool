import type { Config, Member, PoolDetail, Telemetry, Volume } from './types';

const GB = 1e9;
const MB = 1e6;
const pool = {
  pool_id: 'preview-pool',
  name: 'MainPool',
  meta_dir: '%LOCALAPPDATA%\\usbpool\\pools\\preview',
  mount_point: 'Z:',
  auto_mount: true,
  cache_mode: 'write-back',
  compression: 'zstd',
  destage_limit_mbps: 0,
  auto_tier_enabled: true,
} as const;

const members: Member[] = [96, 64, 48].map((capacity, index) => ({
  member_id: index,
  state: 'active',
  root: `%LOCALAPPDATA%\\usbpool\\mounts\\MainPool_m${index + 1}`,
  total_bytes: capacity * GB,
  free_bytes: capacity * GB * 0.32,
  reserved_bytes: capacity * GB * 0.15,
  usable_free_bytes: capacity * GB * 0.17,
  hidden: true,
  not_content_indexed: true,
}));
const space = {
  total_bytes: 208 * GB * 0.85,
  free_bytes: 208 * GB * 0.17,
  reserved_bytes: 208 * GB * 0.15,
  members,
};

export const previewConfig: Config = {
  mount_root: '%LOCALAPPDATA%\\usbpool\\mounts',
  backup_root: '%LOCALAPPDATA%\\usbpool\\backups',
  theme: 'dark',
  minimize_to_tray: true,
  launch_on_startup: false,
  pools: [pool, { ...pool, pool_id: 'preview-archive', name: 'ArchivePool', mount_point: 'Y:', auto_mount: false }],
  volume_registry: {},
};

export const previewDetail: PoolDetail = { pool, space, status: 'mounted', masking: true };
export const previewHistory: Telemetry[] = Array.from({ length: 60 }, (_, i) => ({
  pool_id: pool.pool_id,
  read_mbps: 72 + 28 * Math.sin(i / 5) + (i * 47 % 23),
  write_mbps: 120 + 27 * Math.cos(i / 4) + (i * 39 % 19),
  destage_mbps: 24 + (i % 17 < 8 ? 34 : 0),
  pending_stage_bytes: 128 * MB,
  pending_dirty_stripes: 128,
  hot_tier_bytes: 410 * MB,
  hot_files_count: 12,
  compression_saved_bytes: 48.2 * GB,
  faulted: false,
  space,
}));

export const previewVolumes: Volume[] = [
  ...members.map(m => ({
    volume_guid: `preview-${m.member_id}`,
    drive_letter: null,
    mount_folders: [m.root],
    label: `USB Cartridge ${m.member_id + 1}`,
    filesystem: 'exFAT',
    drive_type: 'Removable',
    bus_type: 'Usb',
    product_name: 'USB Flash Storage',
    total_bytes: m.total_bytes,
    free_bytes: m.free_bytes,
    has_media: true,
    is_system_protected: false,
    protection_reason: null,
    pool_membership: { pool_name: pool.name, member_id: m.member_id },
  })),
  {
    volume_guid: 'preview-reader', drive_letter: 'M', mount_folders: [], label: '', filesystem: '',
    drive_type: 'Removable', bus_type: 'Usb', product_name: 'USB Card Reader', total_bytes: 0, free_bytes: 0,
    has_media: false, is_system_protected: false, protection_reason: null, pool_membership: null,
  },
];
