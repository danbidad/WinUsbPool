import { desktop } from './api';
import { previewConfig, previewProtection, previewVolumes } from './preview';
import type { Volume, VolumeBenchmarkRun, PoolDetail, LogEntry, Protection, View, Throughput, Config, VolumeBenchmarkResult, Telemetry, Drain } from './types';
import { element } from './components';

const previewParams = new URLSearchParams(location.search);

export const emptyPreview = !desktop && previewParams.has('empty');

export const forcedPreviewExpiry = !desktop && previewParams.has('expired');

const validUntil = desktop ? '—' : __VALID_UNTIL__;

const removeMembership = (volume: Volume) => ({ ...volume, pool_membership: null });

export const browserVolumes = emptyPreview ? previewVolumes.map(removeMembership) : previewVolumes;

const initial: Config = {
  pool_root: '', mount_root: '', backup_root: '', theme: 'system', language: 'auto', close_action: 'ask',
  launch_on_startup: false, trace_fs_timing: false, backup_metadata_on_unmount: false, auto_backup_metadata_while_mounted: false,
  pools: [], volume_registry: {},
};

const config = desktop ? initial : { ...previewConfig, pools: emptyPreview ? [] : previewConfig.pools };

export const benchmarkResults = new Map<string, VolumeBenchmarkResult>();

export const telemetry = new Map<string, Telemetry>();

export const histories = new Map<string, Throughput[]>();

export const drains = new Map<string, Drain>();
export const storageActionsInFlight = new Set<string>();

const poolActions = new Set([
  'mount', 'unmount', 'replace-member', 'compact', 'resync', 'backup-meta', 'verify',
  'rebuild-metadata', 'format-pool', 'unregister',
]);

export function storageActionKey(action: string, key: string): string {
  return poolActions.has(action) ? `pool:${key}` : JSON.stringify([action, key]);
}

export const pathTimers = new Map<string, number>();

export const pathChecks = new Map<string, number>();

export const storageActions = new Set([
  'mount', 'unmount', 'unmount-all', 'scan', 'folder', 'restore', 'format', 'merge-disk',
  'replace-member', 'reset-assignment', 'delete-usbpool', 'compact', 'resync', 'backup-meta', 'verify', 'rebuild-metadata', 'format-pool', 'unregister', 'apply-protection',
  'register-protection', 'repair-dirty-volumes', 'toggle-hub-power',
]);

export const state = {
  currentVersion: '—',
  validUntil,
  reportedExpired: false,
  expired: forcedPreviewExpiry || (!desktop && localTodayYmd() > validUntil),
  config,
  volumes: desktop ? [] : browserVolumes.filter(v => v.has_media) as Volume[],
  benchmarkRun: undefined as VolumeBenchmarkRun | undefined,
  previewBenchmarkAbort: undefined as AbortController | undefined,
  letters: desktop ? [] : ['Z', 'Y', 'X', 'W'].filter(letter => !config.pools.some(p => p.mount_point === letter + ':')),
  details: new Map<string, PoolDetail>(),
  logs: [] as LogEntry[],
  protection: desktop ? undefined : previewProtection as Protection | undefined,
  protectionRequest: 0,
  protectionApplying: false,
  chkdskRunning: false,
  winfspError: null as string | null,
  systemLanguage: navigator.language,
  view: 'dashboard' as View,
  selected: config.pools[0]?.pool_id ?? '',
  creatingPool: false,
  showEmpty: false,
  pausedHistories: undefined as Map<string, Throughput[]> | undefined,
  settingsDirty: false,
  configReady: !desktop,
  detailRequest: 0,
  volumeRequest: 0,
  refreshTimer: undefined as number | undefined,
  savingSettings: false,
  dumpingIoFlight: false,
};

export const media = matchMedia('(prefers-color-scheme: dark)');

export const diagnosticsDialog = element<HTMLDialogElement>('diagnostics');

export const stage = element('stage');

export function localTodayYmd(): string {
  const now = new Date();
  return [String(now.getFullYear()).padStart(4, '0'), now.getMonth() + 1, now.getDate()]
    .map(value => String(value).padStart(2, '0')).join('-');
}
