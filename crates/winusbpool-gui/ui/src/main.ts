import './styles.css';
import { desktop } from './api';
import { storeBenchmarks, report } from './actions';
import { previewBenchmarks } from './preview';
import { media, state } from './state';
import { applyTheme, render, refreshExpiry } from './render';
import { element } from './components';
import { setLocale } from './i18n';
import { bindEvents, connect, setBrandMeta } from './events';
import { updateDialogInfo } from './dialogs';

if (!desktop) storeBenchmarks(previewBenchmarks);

media.addEventListener('change', applyTheme);

bindEvents();

document.querySelector<HTMLElement>('.win-controls')!.hidden = !desktop;

element('quitApp').hidden = !desktop;

setLocale(state.config.language, state.systemLanguage);

applyTheme();
render();

window.setInterval(refreshExpiry, 1000);

if (desktop) void connect().catch(report);
else void import('../../src-tauri/tauri.conf.json').then(({ default: metadata }) => {
  setBrandMeta(metadata.version, __BUILD_TIME__);
  updateDialogInfo({ currentVersion: state.currentVersion, validUntil: state.validUntil, expired: state.expired });
});
