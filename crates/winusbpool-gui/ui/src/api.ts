import { invoke, isTauri } from '@tauri-apps/api/core';
import { listen } from '@tauri-apps/api/event';
import { getCurrentWindow } from '@tauri-apps/api/window';

export const desktop = isTauri();

export function call<T>(command: string, args?: Record<string, unknown>): Promise<T> {
  if (!desktop) return Promise.reject(new Error('이 작업은 WinUsbPool 데스크톱 앱에서 실행할 수 있어요.'));
  return invoke<T>(command, args);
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
