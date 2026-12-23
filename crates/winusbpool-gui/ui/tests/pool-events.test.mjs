import assert from 'node:assert/strict';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { build } from 'vite';

// 크로스-크레이트 회귀 계약 (plan-02 §2.3 C.3 / §4 T7): GUI 프론트엔드의
// 풀별 스토리지 작업 잠금(`storageActionKey`), `poolStatus`의 우선순위
// (tainted > host_lost > faulted > recovering > degraded_resync_needed),
// 비상 언마운트 라벨(`unmountLabel`) 분기, tainted 마운트 차단 마크업,
// 그리고 `pool://host-lost`/`pool://auto-recovered` 이벤트 핸들러의 상태 갱신이
// 고정되어야 한다. 기존 테스트(`mirror.test.mjs`, `catalog.test.mjs`)는 이 영역을
// 다루지 않는다. Tauri API는 vite alias 스텁으로 교체해 `listen` 등록을 가로챈다.

class Button {}

function element(id) {
  const el = {
    textContent: '',
    innerHTML: '',
    open: false,
    hidden: true,
    addEventListener() {},
    querySelector: () => null,
    querySelectorAll: () => [],
    contains: () => false,
    replaceChildren() {},
    append() {},
    appendChild() {},
    insertBefore() {},
    remove() {},
    setAttribute() {},
    getAttribute: () => null,
    removeAttribute() {},
    classList: { add() {}, remove() {}, toggle() {}, contains: () => false },
    style: {},
    dataset: {},
    showModal() { this.open = true; },
    close() { this.open = false; },
    focus() {},
    scrollTo() {},
    closest: () => null,
  };
  if (!element.cache.has(id)) element.cache.set(id, el);
  return element.cache.get(id);
}
element.cache = new Map();

const documentListeners = new Map();
globalThis.document = {
  documentElement: { dataset: {} },
  getElementById: element,
  querySelector: () => null,
  querySelectorAll: () => [],
  addEventListener: (type, handler) => documentListeners.set(type, handler),
  createElement: () => ({
    textContent: '', innerHTML: '', dataset: {}, style: {},
    addEventListener() {}, querySelector: () => null, querySelectorAll: () => [],
    contains: () => false, replaceChildren() {}, closest: () => null,
    append() {}, appendChild() {}, insertBefore() {}, remove() {},
    setAttribute() {}, getAttribute: () => null, removeAttribute() {},
    classList: { add() {}, remove() {}, toggle() {}, contains: () => false },
  }),
};
globalThis.HTMLElement = class {};
globalThis.HTMLButtonElement = Button;
globalThis.HTMLInputElement = class {};
globalThis.HTMLSelectElement = class {};
globalThis.HTMLFormElement = class {};
globalThis.Element = class { closest() { return null; } };
globalThis.Node = class {};
Object.defineProperty(globalThis, 'navigator', { value: { language: 'en' }, configurable: true });
globalThis.matchMedia = () => ({ matches: false, addEventListener() {}, addListener() {} });
globalThis.location = { search: '' };
globalThis.window = globalThis;

const tauriStubs = {
  '@tauri-apps/api/core': `
    globalThis.__stubCoreLoaded = true;
    export const isTauri = () => true;
    export async function invoke(command, args) {
      globalThis.__invoked.push({ command, args });
      const handler = globalThis.__invokeHandler;
      if (handler) return handler(command, args);
      return undefined;
    }
  `,
  '@tauri-apps/api/event': `
    export async function listen(event, cb) {
      globalThis.__isStubEvent = true;
      globalThis.__handlers.set(event, cb);
      return () => globalThis.__handlers.delete(event);
    }
    export async function emit() {}
  `,
  '@tauri-apps/api/window': `
    export function getCurrentWindow() {
      return { minimize: async () => {}, maximize: async () => {}, close: async () => {}, unminimize: async () => {}, setSize: async () => {} };
    }
  `,
};

globalThis.__invoked = [];
globalThis.__handlers = new Map();
let invokeHandler = null;
globalThis.__invokeHandler = (command, args) => invokeHandler?.(command, args);

function aliasPlugin() {
  return {
    name: 'tauri-stubs',
    enforce: 'pre',
    resolveId(id) {
      globalThis.__resolveLog = globalThis.__resolveLog || [];
      globalThis.__resolveLog.push(id);
      if (Object.prototype.hasOwnProperty.call(tauriStubs, id)) return { id: '\0stub:' + id };
    },
    load(id) {
      if (id && id.startsWith('\0stub:')) return tauriStubs[id.slice(6)];
    },
    transform(code, id) {
      // events.ts 번들이 내부에서 쓰는 state/telemetry를 같은 번들에서 재노출해
      // 테스트가 핸들러와 정확히 같은 상태 객체를 관찰하게 한다.
      if (id.replace(/\\/g, '/').endsWith('/src/events.ts')) {
        return code + "\nexport { state, telemetry } from './state';\n";
      }
    },
  };
}

const loadCache = new Map();
async function loadSource(path, usePlugin = true) {
  const key = path + ':' + usePlugin;
  if (loadCache.has(key)) return loadCache.get(key);
  const [bundle] = await build({
    configFile: false,
    root: fileURLToPath(new URL('..', import.meta.url)),
    logLevel: 'error',
    define: { __VALID_UNTIL__: JSON.stringify('2999-12-31') },
    plugins: usePlugin ? [aliasPlugin()] : [],
    build: {
      lib: { entry: fileURLToPath(new URL(path, import.meta.url)), formats: ['es'] },
      write: false,
    },
  });
  const code = Buffer.from(bundle.output[0].code).toString('base64');
  const mod = await import(`data:text/javascript;base64,${code}`);
  loadCache.set(key, mod);
  return mod;
}

const { button, poolStatus } = await loadSource('../src/components.ts', false);
const { unmountLabel } = await loadSource('../src/i18n.ts', false);
const { renderDashboard } = await loadSource('../src/views/dashboard.ts', false);
const { storageActionKey, state, telemetry } = await loadSource('../src/state.ts', true);
const { previewDetails } = await loadSource('../src/preview.ts', false);

test('storage action keys are scoped per pool for pool-scoped actions', () => {
  assert.equal(storageActionKey('mount', 'pool-a'), 'pool:pool-a');
  assert.equal(storageActionKey('mount', 'pool-b'), 'pool:pool-b');
  assert.equal(storageActionKey('unmount', 'pool-a'), 'pool:pool-a');
  assert.notEqual(storageActionKey('mount', 'pool-a'), storageActionKey('mount', 'pool-b'));
  assert.equal(storageActionKey('scan', 'pool-a'), JSON.stringify(['scan', 'pool-a']));
});

test('poolStatus prioritizes tainted over host_lost over faulted', () => {
  const base = { status: 'mounted' };
  assert.equal(poolStatus({ detail: { ...base, tainted: true, host_lost: true, faulted: true } }), 'tainted');
  assert.equal(poolStatus({ detail: { ...base, host_lost: true, faulted: true } }), 'host_lost');
  assert.equal(poolStatus({ detail: { ...base, faulted: true } }), 'faulted');
  assert.equal(poolStatus({ detail: { ...base, recovering: true } }), 'recovering');
  assert.equal(poolStatus({ detail: { ...base, degraded_resync_needed: true } }), 'degraded_resync_needed');
  assert.equal(poolStatus({ detail: { ...base, error: 'boom' } }), 'faulted');
});

test('emergency pools use the emergency unmount label', () => {
  assert.match(unmountLabel(true), /Emergency unmount \(save locally\)/);
  assert.match(unmountLabel(false), /Safely unmount/);
});

test('tainted pool blocks the mount button and shows the cleanup banner', () => {
  const detail = {
    ...previewDetails[0],
    pool: { ...previewDetails[0].pool },
    status: 'offline',
    tainted: true,
    tainted_reason: 'zombie worker still running',
  };
  const snapshot = { detail, sample: undefined, drain: undefined };
  const data = {
    detail,
    selected: detail.pool.pool_id,
    pools: [detail.pool],
    snapshot: () => snapshot,
    history: [], volumes: [], preview: false, winfspError: null,
    protection: undefined, protectionApplying: false, chkdskRunning: false,
    paused: false,
  };
  const markup = renderDashboard(data);
  assert.match(markup, /USB I\/O 정리 대기 중|Waiting for previous USB I\/O/);
  const mountButtons = [...markup.matchAll(/<button[^>]*data-action="mount"[^>]*>/g)].map(m => m[0]);
  assert.ok(mountButtons.length > 0, 'mount button should be rendered');
  assert.ok(mountButtons.some(tag => /\bdisabled\b/.test(tag)), 'tainted mount button must be disabled: ' + mountButtons.join(' '));
});

test('faulted pool renders the emergency unmount button', () => {
  const detail = {
    ...previewDetails[0],
    pool: { ...previewDetails[0].pool },
    status: 'mounted',
    faulted: true,
    error: 'USB disconnected',
  };
  const snapshot = { detail, sample: undefined, drain: undefined };
  const data = {
    detail,
    selected: detail.pool.pool_id,
    pools: [detail.pool],
    snapshot: () => snapshot,
    history: [], volumes: [], preview: false, winfspError: null,
    protection: undefined, protectionApplying: false, chkdskRunning: false,
    paused: false,
  };
  const markup = renderDashboard(data);
  assert.match(markup, /비상 언마운트|Emergency unmount/);
  assert.match(markup, /USB disconnected/);
});

test('degraded resync needed shows the resync banner without fault status', () => {
  const detail = {
    ...previewDetails[0],
    pool: { ...previewDetails[0].pool },
    status: 'mounted',
    degraded_resync_needed: true,
  };
  const snapshot = { detail, sample: undefined, drain: undefined };
  const data = {
    detail,
    selected: detail.pool.pool_id,
    pools: [detail.pool],
    snapshot: () => snapshot,
    history: [], volumes: [], preview: false, winfspError: null,
    protection: undefined, protectionApplying: false, chkdskRunning: false,
    paused: false,
  };
  const markup = renderDashboard(data);
  assert.match(markup, /재동기화해야|need to be resynchronized/);
  assert.equal(poolStatus(snapshot), 'degraded_resync_needed');
});

test('button helper renders the disabled attribute only when disabled', () => {
  const enabled = button('Mount', 'mount', 'p1', 'primary', false);
  const disabled = button('Mount', 'mount', 'p1', 'primary', true);
  assert.doesNotMatch(enabled, /\bdisabled\b/);
  assert.match(disabled, /\bdisabled\b/);
  assert.match(disabled, /data-action="mount"/);
});

test('pool://host-lost and pool://auto-recovered handlers update pool state', async () => {
  // 계약: events.ts:277-302 — host-lost는 detail을 host_lost=true/error=message로,
  // auto-recovered는 faulted/host_lost/recovering=false로 갱신하고 telemetry를 지운다.
  const poolId = 't7-pool';
  const fakePool = { pool_id: poolId, name: 'T7 Pool', mount_point: 'Z:' };
  const fakeDetail = { pool: fakePool, status: 'mounted', faulted: false, error: undefined };
  invokeHandler = (command) => {
    if (command === 'get_app_info') return { version: '0.0.0', build_time: '', valid_until: '2999-01-01', expired: false, system_language: 'en', winfsp_error: null };
    if (command === 'get_logs') return [];
    if (command === 'get_config') return {
      pools: [fakePool],
      hub_external_power: {}, hub_write_limits: {}, volume_hub_overrides: {},
      theme: 'system', language: 'en',
    };
    if (command === 'get_pool_detail') return { ...fakeDetail, faulted: true, error: 'old' };
    if (command === 'list_volumes') return [];
    if (command === 'get_available_drive_letters') return [];
    if (command === 'list_volume_benchmarks') return [];
    return undefined;
  };

  const eventsMod = await loadSource('../src/events.ts');
  const { connect, state: evState, telemetry: evTelemetry } = eventsMod;
  evState.details.set(poolId, { ...fakeDetail });
  evState.config.pools = [fakePool];

  const connecting = connect();
  // 핸들러 등록은 connect() 내부 Promise.all의 listen await 이후에 끝나므로
  // 잠시 양보한 뒤 등록 여부를 본다 (refresh() 완료를 기다리지 않는다).
  await new Promise(resolve => setTimeout(resolve, 50));
  const hostLost = globalThis.__handlers.get('pool://host-lost');
  const autoRecovered = globalThis.__handlers.get('pool://auto-recovered');
  assert.equal(typeof hostLost, 'function', 'pool://host-lost handler must be registered');
  assert.equal(typeof autoRecovered, 'function', 'pool://auto-recovered handler must be registered');

  hostLost({ payload: { pool_id: poolId, mount_point: 'Z:', message: 'host gone' } });
  const lost = evState.details.get(poolId);
  assert.equal(lost.host_lost, true);
  assert.equal(lost.error, 'host gone');
  assert.equal(lost.status, 'mounted');

  evTelemetry.set(poolId, { pool_id: poolId });
  autoRecovered({ payload: { pool_id: poolId, message: 'recovered' } });
  const recovered = evState.details.get(poolId);
  assert.equal(recovered.faulted, false);
  assert.equal(recovered.host_lost, false);
  assert.equal(recovered.recovering, false);
  assert.equal(evTelemetry.has(poolId), false);
  await connecting.catch(() => {});
});
