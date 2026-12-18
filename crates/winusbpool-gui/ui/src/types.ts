export type Theme = 'system' | 'dark' | 'light';
export type Language = 'auto' | 'en' | 'ko' | 'ja' | 'zh-CN' | 'es' | 'de' | 'fr';
export type RaidMode = 'raid0' | 'raid5';
export type MountMode = 'disk' | 'network';
export type View = 'dashboard' | 'volumes' | 'settings';
export type Settings = {
  pool_root: string;
  mount_root: string;
  backup_root: string;
  theme: Theme;
  language: Language;
  close_action: 'ask' | 'tray' | 'exit';
  launch_on_startup: boolean;
};
export type RegisteredPool = {
  pool_id: string;
  name: string;
  meta_dir: string;
  mount_point: string;
  mount_mode?: MountMode;
  auto_mount: boolean;
  raid_mode?: RaidMode | null;
  cache_mode: 'write-back' | 'write-through';
  batch_file_deletes?: boolean;
  group_delete_sync?: boolean;
  ram_cache_mb: number;
  cache_mb: number;
  compression: 'none' | 'lz4' | 'zstd';
  usb_speed_limit_percent: number;
  auto_tier_enabled: boolean;
};
export type Config = Settings & {
  pools: RegisteredPool[];
  hub_external_power?: Record<string, boolean>;
  volume_hub_overrides?: Record<string, string>;
  volume_registry: Record<string, {
    original_drive_letter: string | null;
    managed_mount_path: string | null;
    last_label: string;
    last_pool_id: string | null;
    last_member_id: number | null;
  }>;
};
export type Volume = {
  volume_guid: string;
  drive_letter: string | null;
  mount_folders: string[];
  label: string;
  filesystem: string;
  drive_type: string;
  bus_type: string | { Other: number };
  product_name: string;
  usb_hub_id?: string | null;
  usb_hub_name?: string | null;
  usb_hub_is_external?: boolean;
  usb_speed?: string;
  usb_speed_warning?: string | null;
  disk_number: number | null;
  partition_number: number | null;
  disk_partition_count: number;
  disk_total_bytes: number;
  can_merge_disk_format: boolean;
  merge_block_reason: string | null;
  total_bytes: number;
  free_bytes: number;
  has_media: boolean;
  is_system_protected: boolean;
  protection_reason: string | null;
  disk_only?: boolean;
  disk_path?: string | null;
  pool_membership: { pool_id: string; pool_name: string; member_id: number } | null;
};
export type BenchmarkGrade = 'excellent' | 'good' | 'caution' | 'poor';
export type BenchmarkStage = 'prep' | 'seq_write' | 'stripe_sync' | 'seq_read' | 'rand_read' | 'done' | 'error' | 'cancelled';

export type VolumeBenchmarkResult = {
  volume_guid: string;
  label: string;
  product_name: string;
  disk_number: number | null;
  usb_speed: string;
  tested_at_unix_ms: number;
  prep_ms: number;
  seq_write_mbps: number;
  seq_read_mbps: number;
  sync_avg_ms: number;
  sync_p95_ms: number;
  sync_max_ms: number;
  rand_read_avg_ms: number;
  rand_read_mbps: number;
  score: number;
  grade: BenchmarkGrade;
  summary_ko: string;
  summary_en: string;
  warnings_ko: string[];
  warnings_en: string[];
  active_pool_warning: boolean;
};

export type VolumeBenchmarkProgress = {
  run_id: string;
  volume_guid: string;
  label: string;
  index: number;
  total: number;
  stage: BenchmarkStage;
  result: VolumeBenchmarkResult | null;
  error: string | null;
};

export type VolumeBenchmarkRun = {
  volumeGuids: string[];
  progress?: VolumeBenchmarkProgress;
  stopping: boolean;
};

export type DataReport = {
  root: string;
  fingerprint: string;
  has_usbpool_dir: boolean;
  has_pool_manifest?: boolean;
  user_file_count: number;
  user_dir_count: number;
  user_total_bytes: number;
  has_user_data: boolean;
  sample_entries: string[];
};
export interface DiskVolumeDataReport {
  volume_guid: string;
  label: string;
  readable: boolean;
  report: DataReport | null;
}
export interface DiskDataReport {
  disk_number: number;
  disk_total_bytes: number;
  disk_partition_count: number;
  product_name: string;
  volumes: DiskVolumeDataReport[];
  has_usbpool_dir: boolean;
  has_pool_manifest?: boolean;
  orphan_usbpool_volume_guids?: string[];
  total_user_file_count: number;
  total_user_dir_count: number;
  total_user_bytes: number;
}
export type Member = {
  member_id: number;
  state: 'active' | 'removing';
  root: string;
  total_bytes: number;
  free_bytes: number;
  reserved_bytes: number;
  usable_free_bytes: number;
  not_content_indexed: boolean | null;
  hidden: boolean | null;
};
export type Space = {
  total_bytes: number;
  free_bytes: number;
  physical_total_bytes: number;
  physical_free_bytes: number;
  reserved_bytes: number;
  members: Member[];
};
export type PoolDetail = {
  maintenance_pending?: boolean;
  format_version?: number;
  member_ids?: number[] | null;
  pool: RegisteredPool;
  raid_mode?: RaidMode | null;
  status?: 'mounted' | 'mounting' | 'offline' | 'draining';
  masking: boolean | null;
  space: Space | null;
  error?: string;
  metadata_missing?: boolean;
  faulted?: boolean;
  reserve_percent?: number;
};
export type PoolStatus = 'mounted' | 'mounting' | 'offline' | 'draining' | 'faulted' | 'checking';
export type PoolSnapshot = { detail?: PoolDetail; sample?: Telemetry; drain?: Drain };
export type LogEntry = { ts_ms: number; level: 'info' | 'warn' | 'error' | 'canceled'; message: string };
export type Telemetry = {
  pool_id: string;
  read_mbps: number;
  write_mbps: number;
  destage_mbps: number;
  ram_cache_cap_bytes: number;
  ram_dirty_bytes: number;
  ram_clean_bytes: number;
  ram_tail_bytes: number;
  ram_clean_hits: number;
  stage_cache_cap_bytes: number;
  pending_stage_bytes: number;
  pending_tail_bytes: number;
  pending_drain_bytes: number;
  clean_cache_hits: number;
  pending_dirty_stripes: number;
  hot_tier_bytes: number;
  hot_files_count: number;
  compression_saved_bytes: number;
  compressed_original_bytes: number;
  faulted: boolean;
  space: Space | null;
};
export type Drain = {
  pool_id: string;
  remaining_bytes: number;
  total_bytes: number;
  phase: string;
  done: boolean;
  job_id: string | null;
  cancellable: boolean;
};
export type Job = {
  job_id: string; phase: string; completed: number; total: number; cancellable: boolean; step?: string | null;
};
export type UpdateCheckResult = {
  available: boolean;
  current_version: string;
  version: string | null;
  date: string | null;
  notes: string | null;
  mounted_pool_count: number;
};
export type UpdateProgressEvent = {
  phase: 'downloading' | 'verifying' | 'unmounting' | 'installing';
  downloaded_bytes: number;
  total_bytes: number | null;
};
export type Scan = {
  format_version?: number | null;
  pool_id: string;
  name: string;
  meta_dir: string;
  found_count: number;
  expected_count: number | null;
  missing_ids: number[];
  metadata_available: boolean;
  meta_dir_exists: boolean;
  storage_bytes: number;
  registered: boolean;
  deletable: boolean;
};
export type DirtyMemberVolume = { volume_guid: string; label: string; pool_id: string; pool_name: string; member_id: number; drive_letter?: string | null; filesystem: string; is_pool_mounted: boolean; is_pool_faulted: boolean; reason_code: string };
export type ChkdskVolumeOutcome = { volume_guid: string; label: string; pool_name: string; member_id: number; succeeded: boolean; repaired: boolean; exit_code?: number | null; error?: string | null; output_summary?: string | null };
export type ChkdskBatchSummary = { outcomes: ChkdskVolumeOutcome[]; remounted_pools: string[]; remount_errors: string[]; left_unmounted_pools: string[]; protection: Protection };
export type Protection = {
  volume_health_checked?: boolean;
  volume_health_error?: string | null;
  dirty_volumes?: DirtyMemberVolume[];
  antivirus_products: { display_name: string; active: boolean; is_defender: boolean }[];
  third_party_antivirus_active: boolean | null;
  antivirus_error: string | null;
  defender_enabled?: boolean | null;
  defender_mode?: string | null;
  defender_realtime_enabled: boolean | null;
  defender_exclusions_readable: boolean;
  verified_defender_paths?: string[];
  defender_error: string | null;
  search_enabled?: boolean | null;
  search_error: string | null;
  backend_paths: {
    path: string;
    not_content_indexed: boolean | null;
    defender_excluded: boolean | null;
    search_excluded: boolean | null;
    ntfs_compressed?: boolean | null;
  }[];
};
