export type Theme = 'dark' | 'light';
export type View = 'dashboard' | 'volumes' | 'pools' | 'protection' | 'settings';
export type Settings = {
  mount_root: string;
  backup_root: string;
  theme: Theme;
  minimize_to_tray: boolean;
  launch_on_startup: boolean;
};
export type RegisteredPool = {
  pool_id: string;
  name: string;
  meta_dir: string;
  mount_point: string;
  auto_mount: boolean;
  cache_mode: 'write-back' | 'write-through';
  compression: 'none' | 'lz4' | 'zstd';
  destage_limit_mbps: number;
  auto_tier_enabled: boolean;
};
export type Config = Settings & {
  pools: RegisteredPool[];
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
  total_bytes: number;
  free_bytes: number;
  has_media: boolean;
  is_system_protected: boolean;
  protection_reason: string | null;
  pool_membership: { pool_name: string; member_id: number } | null;
};
export type DataReport = {
  user_file_count: number;
  user_dir_count: number;
  user_total_bytes: number;
  has_user_data: boolean;
  sample_entries: string[];
};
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
  reserved_bytes: number;
  members: Member[];
};
export type PoolDetail = {
  pool: RegisteredPool;
  status: 'mounted' | 'offline' | 'draining';
  masking: boolean | null;
  space: Space | null;
  error?: string;
};
export type Telemetry = {
  pool_id: string;
  read_mbps: number;
  write_mbps: number;
  destage_mbps: number;
  pending_stage_bytes: number;
  pending_dirty_stripes: number;
  hot_tier_bytes: number;
  hot_files_count: number;
  compression_saved_bytes: number;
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
export type Job = { job_id: string; phase: string; completed: number; total: number; cancellable: boolean };
export type Scan = {
  pool_id: string;
  name: string;
  meta_dir: string;
  found_count: number;
  missing_ids: number[];
  metadata_available: boolean;
  registered: boolean;
};
export type Protection = {
  antivirus_products: { display_name: string; active: boolean; is_defender: boolean }[];
  third_party_antivirus_active: boolean | null;
  antivirus_error: string | null;
  defender_realtime_enabled: boolean | null;
  defender_exclusions_readable: boolean;
  defender_error: string | null;
  search_error: string | null;
  backend_paths: {
    path: string;
    not_content_indexed: boolean | null;
    defender_excluded: boolean | null;
    search_excluded: boolean | null;
  }[];
};
