import { refreshExpiry, setPoolMenuOpen, render, positionPoolMenu, shell, selectRegisteredPool, snapshot, dashboard, disableControls, renderDiagnostics, validatePath } from './render';
import { state, storageActions, storageActionsInFlight, storageActionKey, diagnosticsDialog, drains, telemetry, histories, stage } from './state';
import type { View, Theme, Language, Settings, Telemetry, Throughput, Drain, Job, VolumeBenchmarkProgress, UpdateProgressEvent, LogEntry, PoolHostLostEvent, PoolRecoveryEvent } from './types';
import { windowAction, call, desktop, on } from './api';
import { report, action, setHubWriteLimit, setVolumeHub, save, refresh, refreshDetails, updateBenchmark } from './actions';
import { element, toast, errorText, poolStatus, size } from './components';
import { t } from './i18n';
import { updateBuilder, reviewPool, showJob, showUpdateProgress, closeChoice, activityMarkup, updateDialogInfo } from './dialogs';
import { mountRequests, recoveryJobs, recoveryBlocked, updateDashboard, updateThroughput } from './views/dashboard';

export function bindEvents(): void {
  // Capture before dialog handlers and native link or form actions.
  for (const type of ['click', 'change', 'input', 'submit']) {
    document.addEventListener(type, event => {
      refreshExpiry();
      if (!state.expired) return;
      if (type === 'click' && event.target instanceof Element &&
        event.target.closest('#updateLabel, .win-controls button[data-window], #dialog [data-dialog-close]')) return;
      event.preventDefault();
      event.stopImmediatePropagation();
    }, { capture: true });
  }

  document.addEventListener('click', event => {
    if (!(event.target instanceof Element)) return;
    const control = event.target.closest<HTMLButtonElement>('button');
    const menu = document.getElementById('poolActionMenu');
    if (menu && control?.dataset.action === 'toggle-pool-menu' && !control.disabled) {
      setPoolMenuOpen(menu, menu.hidden);
      if (!menu.hidden) menu.querySelector<HTMLButtonElement>('.pool-menu-item:enabled')?.focus();
      return;
    }
    if (menu && !menu.hidden) {
      const menuItem = !!control && !control.disabled && menu.contains(control);
      if (menuItem || !event.target.closest('.pool-menu-wrap')) setPoolMenuOpen(menu, false, menuItem);
    }
    if (!control || control.disabled) return;
    const { view: nav, action: name, key = '', window: command } = control.dataset;
    if (nav) {
      if (state.view !== nav || state.creatingPool) {
        state.view = nav as View;
        state.creatingPool = false;
        state.settingsDirty = false;
        render(true, false);
      }
      return;
    }
    if (command) {
      void windowAction(command).catch(report);
      return;
    }
    if (name === 'cancel-job') {
      control.disabled = true;
      void call('cancel_job', { jobId: key }).then(() => {
        element('jobStatus').textContent = t('취소를 요청했어요.', 'Cancellation requested.');
      }).catch(error => {
        control.disabled = false;
        report(error);
      });
      return;
    }
    if (!name) return;
    const lock = storageActions.has(name) ? storageActionKey(name, key) : undefined;
    if (lock && (storageActionsInFlight.has(lock) || (lock.startsWith('pool:') && drains.has(key)))) {
      toast(t('진행 중인 저장소 작업이 끝난 뒤 다시 시도해 주세요.', 'Wait for the active storage operation to finish.'), 'amber');
      return;
    }
    if (lock) storageActionsInFlight.add(lock);
    void action(name, key).catch(error => report(error, name === 'mount')).finally(() => {
      if (lock) storageActionsInFlight.delete(lock);
      if (name === 'mount') mountRequests.delete(key);
      if (name === 'mount' || name === 'unmount' || name === 'unmount-all') {
        render();
        void refreshDetails(8_000).catch(report);
      }
    });
  });

  document.addEventListener('keydown', event => {
    const { key, target } = event;
    if (key !== 'Escape' && key !== 'ArrowDown' && key !== 'ArrowUp') return;
    refreshExpiry();
    const menu = document.getElementById('poolActionMenu');
    if (state.expired || !menu) return;
    if (key === 'Escape') {
      if (menu.hidden) return;
      event.preventDefault();
      setPoolMenuOpen(menu, false, true);
      return;
    }
    if (!(target instanceof Element) || !target.closest('.pool-menu-wrap')) return;
    const items = [...menu.querySelectorAll<HTMLButtonElement>('.pool-menu-item:enabled')];
    if (!items.length) return;
    event.preventDefault();
    if (menu.hidden) setPoolMenuOpen(menu, true);
    const current = items.findIndex(item => item === target);
    const next = key === 'ArrowDown' ? (current + 1) % items.length : (current <= 0 ? items.length - 1 : current - 1);
    items[next].focus();
  });

  document.addEventListener('focusout', event => {
    if (!(event.target instanceof Element)) return;
    const wrap = event.target.closest('.pool-menu-wrap');
    if (!wrap || (event.relatedTarget instanceof Node && wrap.contains(event.relatedTarget))) return;
    const menu = wrap.querySelector<HTMLElement>('#poolActionMenu:not([hidden])');
    if (menu) setPoolMenuOpen(menu, false);
  });

  window.addEventListener('resize', () => {
    const menu = document.querySelector<HTMLElement>('#poolActionMenu:not([hidden])');
    if (menu) positionPoolMenu(menu);
  });

  element('diagnosticsClose').addEventListener('click', () => diagnosticsDialog.close());

  document.addEventListener('change', event => {
    const control = event.target;
    if ((control instanceof HTMLInputElement || control instanceof HTMLSelectElement) && control.form?.id === 'builderForm') {
      updateBuilder(control.form, state.volumes);
      element('builderError').textContent = '';
    }
    if (!(control instanceof HTMLSelectElement)) return;
    if (control.dataset.action === 'set-hub-write-limit') {
      void setHubWriteLimit(control).catch(report);
      return;
    }
    if (control.dataset.action === 'set-volume-hub') {
      void setVolumeHub(control).catch(error => report(error));
      return;
    }
    const theme = control.id === 'theme' || control.id === 'settingsTheme';
    if (theme || control.id === 'language' || control.id === 'settingsLanguage') {
      const next = theme ? { ...state.config, theme: control.value as Theme } : { ...state.config, language: control.value as Language };
      void save(next, true).catch(error => {
        shell();
        const settingsTheme = document.querySelector<HTMLSelectElement>('#settingsTheme');
        const settingsLanguage = document.querySelector<HTMLSelectElement>('#settingsLanguage');
        if (settingsTheme) settingsTheme.value = state.config.theme;
        if (settingsLanguage) settingsLanguage.value = state.config.language;
        report(error);
      });
    }
  });

  document.addEventListener('input', event => {
    const control = event.target;
    if (!(control instanceof HTMLInputElement || control instanceof HTMLSelectElement)) return;
    if (control.form?.id === 'settingsForm' && !['theme', 'language'].includes(control.name)) {
      state.settingsDirty = true;
      if (control.name === 'mount_root') validatePath('ntfsBadge', control.value);
      else if (control.name === 'pool_root') validatePath('poolRootBadge', control.value);
    }
    if (control.form?.id === 'builderForm') {
      updateBuilder(control.form, state.volumes);
      element('builderError').textContent = '';
    }
  });

  document.addEventListener('submit', event => {
    const form = event.target;
    if (!(form instanceof HTMLFormElement)) return;
    const data = new FormData(form);
    if (form.id === 'builderForm') {
      event.preventDefault();
      if (!desktop) return;
      const errorRegion = form.querySelector<HTMLElement>('#builderError')!;
      errorRegion.textContent = '';
      try {
        reviewPool(data, state.config, state.volumes, refresh, selectRegisteredPool);
      } catch (error) {
        errorRegion.textContent = errorText(error);
      }
    } else if (form.id === 'settingsForm') {
      event.preventDefault();
      if (!desktop || state.savingSettings) return;
      const hubSwitchCooldownMs = Object.fromEntries([...data].flatMap(([name, value]) =>
        name.startsWith('hub-cooldown:') && value !== '' ? [[name.slice('hub-cooldown:'.length), Number(value)]] : []));
      void save({
        pool_root: String(data.get('pool_root') ?? '').trim(),
        mount_root: String(data.get('mount_root') ?? '').trim(),
        backup_root: String(data.get('backup_root') ?? '').trim(),
        theme: state.config.theme, language: state.config.language, close_action: data.get('close_action') as Settings['close_action'],
        launch_on_startup: data.has('launch_on_startup'),
        trace_fs_timing: data.has('trace_fs_timing'),
        backup_metadata_on_unmount: data.has('backup_metadata_on_unmount'),
        auto_backup_metadata_while_mounted: data.has('auto_backup_metadata_while_mounted'),
      }, false, {
        hubPowerProtectionEnabled: data.has('hub_power_protection_enabled'),
        hubSwitchCooldownMs,
        hubFlushOnSwitch: data.has('hub_flush_on_switch'),
        autoRecoverOnReconnect: data.has('auto_recover_on_reconnect'),
      }).then(() => toast(t('설정을 저장했어요.', 'Settings saved.'), 'emerald')).catch(report);
    }
  });
}

function queueRefresh(): void {
  window.clearTimeout(state.refreshTimer);
  state.refreshTimer = window.setTimeout(() => { void refresh(); }, 120);
}

export async function connect(): Promise<void> {
  await Promise.all([
    on<Telemetry>('pool://telemetry', sample => {
      if (drains.has(sample.pool_id) || state.details.get(sample.pool_id)?.status === 'draining') return;
      const previous = snapshot(sample.pool_id);
      telemetry.set(sample.pool_id, sample);
      const showPoolDashboard = state.view === 'dashboard' && !state.creatingPool;
      if ((showPoolDashboard || state.view === 'volumes') && state.config.pools.some(p => p.pool_id === sample.pool_id) &&
        (poolStatus(previous) !== poolStatus(snapshot(sample.pool_id)) ||
          (previous.sample?.tainted_reason ?? previous.detail?.tainted_reason ?? null) !== (sample.tainted_reason ?? null) ||
          Boolean(previous.sample?.recovering ?? previous.detail?.recovering) !== Boolean(sample.recovering) ||
          Boolean(previous.sample?.degraded_resync_needed ?? previous.detail?.degraded_resync_needed) !== Boolean(sample.degraded_resync_needed))) {
        render();
      } else if (showPoolDashboard) {
        updateDashboard(dashboard(), sample.pool_id);
      }
    }),
    on<Throughput>('pool://throughput', sample => {
      if (drains.has(sample.pool_id) || state.details.get(sample.pool_id)?.status === 'draining') return;
      const points = histories.get(sample.pool_id) ?? [];
      points.push(sample);
      if (points.length > 60) points.shift();
      histories.set(sample.pool_id, points);
      if (state.view === 'dashboard' && !state.creatingPool && !state.pausedHistories && sample.pool_id === state.selected) {
        updateThroughput(dashboard());
      }
    }),
    on<Drain>('pool://drain-progress', drain => {
      const id = drain.pool_id;
      const first = !drains.has(id);
      if (first || drain.done) state.detailRequest++;
      if (drain.done) {
        drains.delete(id);
        telemetry.delete(id);
        histories.delete(id);
        state.pausedHistories?.delete(id);
        const detail = state.details.get(id);
        if (detail) state.details.set(id, {
          ...detail, status: 'offline', faulted: false, error: undefined, host_lost: false,
          degraded_resync_needed: false,
        });
        element('jobStatus').textContent = drain.phase;
        queueRefresh();
      } else {
        drains.set(id, drain);
        element('jobStatus').textContent = `${drain.phase} · ${size(drain.remaining_bytes)}`;
      }
      const showPoolDashboard = state.view === 'dashboard' && !state.creatingPool;
      if ((showPoolDashboard || state.view === 'volumes') && (first || drain.done)) {
        render();
      } else if (showPoolDashboard) {
        updateDashboard(dashboard(), id);
        if (state.expired) disableControls(stage);
      }
      if ((first || drain.done) && diagnosticsDialog.open) renderDiagnostics();
    }),
    on<Job>('job://progress', job => {
      element('jobStatus').textContent = job.phase;
      if (job.job_id.startsWith('online-resync:')) {
        const id = job.job_id.slice('online-resync:'.length);
        const first = !recoveryJobs.has(id);
        if (job.cancellable) {
          recoveryJobs.set(id, job);
          recoveryBlocked.delete(id);
        } else {
          recoveryJobs.delete(id);
          queueRefresh();
        }
        if (state.view === 'dashboard' && !state.creatingPool) {
          if (first || !job.cancellable) render();
          else updateDashboard(dashboard(), id);
        }
        return;
      }
      showJob(job);
    }),
    on<PoolHostLostEvent>('pool://host-lost', payload => {
      const pool = state.config.pools.find(p => p.pool_id === payload.pool_id);
      telemetry.delete(payload.pool_id);
      state.detailRequest++;
      if (pool) state.details.set(payload.pool_id, {
        space: null, ...state.details.get(payload.pool_id), pool, status: 'mounted',
        host_lost: true, error: payload.message,
      });
      report(payload.message, true);
      if (state.view === 'dashboard' || state.view === 'volumes') render();
      queueRefresh();
    }),
    on<PoolRecoveryEvent>('pool://auto-recovered', payload => {
      recoveryBlocked.delete(payload.pool_id);
      recoveryJobs.delete(payload.pool_id);
      telemetry.delete(payload.pool_id);
      const detail = state.details.get(payload.pool_id);
      state.detailRequest++;
      if (detail) state.details.set(payload.pool_id, {
        ...detail, status: 'mounted', error: undefined, faulted: false, host_lost: false, recovering: false,
      });
      element('jobStatus').textContent = payload.message;
      toast(payload.message, 'emerald');
      if (state.view === 'dashboard' || state.view === 'volumes') render();
      queueRefresh();
    }),
    on<PoolRecoveryEvent>('pool://auto-recovery-blocked', payload => {
      recoveryJobs.delete(payload.pool_id);
      recoveryBlocked.set(payload.pool_id, payload);
      report(payload.message, true);
      if (state.view === 'dashboard' && !state.creatingPool) render();
      queueRefresh();
    }),
    on('pool://changed', queueRefresh),
    on('usb://devices-changed', queueRefresh),
    on<VolumeBenchmarkProgress>('volume://benchmark-progress', updateBenchmark),
    on<{ pool_id: string; message: string }>('pool://fault', payload => {
      const detail = state.details.get(payload.pool_id);
      if (detail?.status === 'mounted') {
        state.detailRequest++;
        telemetry.delete(payload.pool_id);
        state.details.set(payload.pool_id, { ...detail, faulted: true, error: payload.message });
      }
      report(payload.message);
      if (state.view === 'dashboard' && !state.creatingPool) render();
      queueRefresh();
    }),
    on<string>('app://error', report),
    on<UpdateProgressEvent>('app://update-progress', showUpdateProgress),
    on('app://close-requested', closeChoice),
    on<LogEntry>('app://log', log => {
      state.logs.push(log);
      if (state.logs.length > 500) state.logs.shift();
      const list = document.getElementById('activityEntries');
      if (list) list.innerHTML = activityMarkup(state.logs);
    }),
  ]);
  const startup = await Promise.allSettled([
    call<{ version: string; build_time: string; valid_until: string; expired: boolean; system_language: string; winfsp_error: string | null }>('get_app_info').then(app => {
      setBrandMeta(app.version, app.build_time);
      state.systemLanguage = app.system_language;
      state.winfspError = app.winfsp_error;
      state.validUntil = app.valid_until;
      state.reportedExpired = app.expired;
      refreshExpiry();
      updateDialogInfo({ currentVersion: state.currentVersion, validUntil: state.validUntil, expired: state.expired });
      shell();
    }),
    call<LogEntry[]>('get_logs').then(current => { state.logs = current; }),
  ]);
  for (const result of startup) if (result.status === 'rejected') report(result.reason);
  await refresh();
}

export function setBrandMeta(version: string, buildTime: string) {
  state.currentVersion = version;
  const versionText = 'v' + version;
  element('version').textContent = versionText;
  element('buildTime').textContent = buildTime;
}
