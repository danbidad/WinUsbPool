import { invoke, isTauri } from '@tauri-apps/api/core';
import { listen } from '@tauri-apps/api/event';
import { getCurrentWindow } from '@tauri-apps/api/window';
import { t } from './i18n';

export const desktop = isTauri();

const queries = new Set([
  'get_config', 'get_app_info', 'get_logs', 'get_pool_detail', 'list_volumes',
  'get_available_drive_letters', 'list_volume_benchmarks', 'inspect_protection',
  'inspect_companion_hubs', 'validate_mount_root',
]);

export async function call<T>(command: string, args?: Record<string, unknown>, timeoutMs = queries.has(command) ? 12_000 : 0): Promise<T> {
  if (!desktop) return Promise.reject(new Error(t('이 작업은 데스크톱 앱에서 실행할 수 있어요.', 'This operation requires the desktop app.')));
  if (!timeoutMs) return invoke<T>(command, args);
  let timer: number | undefined;
  try {
    return await Promise.race([
      invoke<T>(command, args),
      new Promise<never>((_, reject) => {
        timer = window.setTimeout(() => reject(new Error(
          t(`조회 응답 시간이 초과됐어요 (${command}).`, `The request timed out (${command}).`))), timeoutMs);
      }),
    ]);
  } finally {
    window.clearTimeout(timer);
  }
}

export async function on<T>(event: string, callback: (payload: T) => void): Promise<void> {
  if (desktop) await listen<T>(event, ({ payload }) => callback(payload));
}

export async function windowAction(action: string): Promise<void> {
  if (!desktop) return;
  const window = getCurrentWindow();
  if (action === 'minimize') await window.minimize();
  if (action === 'maximize') await window.toggleMaximize();
  if (action === 'close') await window.close();
}
