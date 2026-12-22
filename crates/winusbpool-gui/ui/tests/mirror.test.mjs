import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { build } from 'vite';

const elements = new Map();
class Button {}

function element(id) {
  if (!elements.has(id)) {
    const listeners = new Map();
    elements.set(id, {
      open: false,
      addEventListener: (event, handler) => listeners.set(event, handler),
      submit: () => listeners.get('submit')({ preventDefault() {}, submitter: new Button() }),
      showModal() { this.open = true; },
      querySelector: () => null,
      querySelectorAll: () => [],
      contains: () => false,
      replaceChildren() {},
    });
  }
  return elements.get(id);
}

const NativeFormData = globalThis.FormData;
globalThis.FormData = class extends NativeFormData {
  constructor(form) {
    super();
    for (const [key, value] of Object.entries(form?.values ?? {})) this.set(key, value);
  }
};
globalThis.HTMLElement = class {};
globalThis.HTMLButtonElement = Button;
globalThis.document = {
  documentElement: { dataset: {} },
  getElementById: element,
  querySelector: () => null,
  querySelectorAll: () => [],
};

const invoked = [];
let response;
globalThis.isTauri = true;
globalThis.window = {
  __TAURI_INTERNALS__: {
    async invoke(command, args) {
      invoked.push({ command, args });
      return response;
    },
  },
};

async function loadSource(path) {
  const [bundle] = await build({
    configFile: false,
    logLevel: 'error',
    build: {
      lib: { entry: fileURLToPath(new URL(path, import.meta.url)), formats: ['es'] },
      write: false,
    },
  });
  const code = Buffer.from(bundle.output[0].code).toString('base64');
  return import(`data:text/javascript;base64,${code}`);
}

const { maintenanceDialog, replaceMemberDialog } = await loadSource('../src/dialogs.ts');
const { renderDashboard, updateDashboard } = await loadSource('../src/views/dashboard.ts');
const { previewDetails } = await loadSource('../src/preview.ts');
const { setLocale, t } = await loadSource('../src/i18n.ts');
const { size } = await loadSource('../src/components.ts');

const mirrorKeys = [
  'Large files RAID5 · Small files two-copy RAID1 mirror',
  'Estimated writable space for small files', 'Estimated writable space for large sequential files',
  'Small files', 'Large sequential files', 'Both estimates use the same free space.',
  'Recovery result received.', 'Recovery complete', 'Recovery incomplete',
  'Partially completed · Recovery incomplete', 'Completed rows', 'Failed rows',
  'Unidentified path', 'Lost range', 'File ID', 'Offset',
  'No file loss ranges could be identified.', 'All rows', 'Checked', 'Corrupt',
  'Repaired', 'Parity', 'Mirror', 'Degraded', 'Unrecoverable',
];

for (const locale of ['de', 'es', 'fr', 'ja', 'zh-CN']) {
  test('new protection and recovery translations resolve in ' + locale, async () => {
    const dictionary = JSON.parse(await readFile(new URL('../../locales/' + locale + '.json', import.meta.url), 'utf8'));
    setLocale(locale, 'en');
    for (const key of mirrorKeys) {
      assert.ok(Object.hasOwn(dictionary, key) && dictionary[key].trim(), key);
      assert.equal(t('', key), dictionary[key]);
    }
  });
}

test('new protection and recovery labels resolve in English', () => {
  setLocale('en', 'en');
  for (const key of mirrorKeys) assert.equal(t('', key), key);
});

const refresh = async () => {};
const detail = { ...previewDetails[0], status: 'offline', missing_member_ids: [1] };

test('resync and replacement render warnings for partial reports and success only after completion', async () => {
  const replacement = {
    volume_guid: 'test-usb', label: 'Test USB', has_media: true,
    filesystem: 'NTFS', bus_type: 'Usb', mount_folders: [], free_bytes: 1024,
  };
  for (const [command, open] of [
    ['resync_pool_members', () => maintenanceDialog(detail, 'resync', refresh)],
    ['replace_pool_member', () => replaceMemberDialog(detail, [replacement], refresh)],
  ]) {
    for (const complete of [false, true]) {
      response = {
        complete, completed_rows: 1, remaining_dirty_rows: complete ? 0 : 1, failed_rows: complete ? 0 : 1,
        lost_ranges: complete ? [] : [{ path: '<lost>', file_id: 4, offset: 16, len: 8192 }],
        faults: [],
      };
      open();
      element('dialogForm').values = { member: '1', volume: replacement.volume_guid };
      await element('dialogForm').submit();
      assert.equal(invoked.at(-1).command, command);
      if (command === 'replace_pool_member') assert.equal(invoked.at(-1).args.memberId, 1);
      const body = element('dialogBody').innerHTML;
      if (complete) {
        assert.match(body, /class="notice" role="status"/);
        assert.match(body, /Recovery complete/);
        assert.doesNotMatch(body, /&lt;lost&gt;/);
      } else {
        assert.match(body, /class="notice warning" role="status"/);
        assert.match(body, /Partially completed · Recovery incomplete/);
        assert.match(body, /&lt;lost&gt;.*8192 B/);
        assert.doesNotMatch(body, /Recovery complete/);
      }
    }
  }
});

test('integrity results display mirror metrics only for RAID5', async () => {
  const totals = {
    files: 1, bytes: 16384, stripes_checked: 1, stripes_corrupt: 1, stripes_repaired: 1,
    parity_checked: 0, parity_corrupt: 0, parity_repaired: 0, parity_degraded: 0,
  };
  for (const raid5 of [false, true]) {
    response = raid5 ? {
      ...totals, mirror_checked: 1, mirror_corrupt: 1, mirror_repaired: 1,
      mirror_degraded: 0, mirror_unrecoverable: 0,
    } : totals;
    maintenanceDialog(detail, 'verify', refresh);
    element('dialogForm').values = { repair: 'on' };
    await element('dialogForm').submit();
    assert.equal(invoked.at(-1).command, 'verify_pool');
    assert.equal(invoked.at(-1).args.repair, true);
    const body = element('dialogBody').innerHTML;
    assert.match(body, /All rows · Checked 1 · Corrupt 1 · Repaired 1/);
    assert.match(body, /Parity · Checked 0 · Corrupt 0 · Repaired 0/);
    if (raid5) {
      assert.match(body, /Mirror · Checked 1 · Corrupt 1 · Repaired 1 · Degraded 0 · Unrecoverable 0/);
    } else {
      assert.doesNotMatch(body, /Mirror · Checked/);
    }
  }
});

test('dashboard displays estimated free without estimated total or small/large breakdown', () => {
  const space = {
    ...detail.space, total_bytes: 1024 ** 3, free_bytes: 128 * 1024 ** 2,
    physical_total_bytes: 2 * 1024 ** 3, physical_free_bytes: 256 * 1024 ** 2,
    small_writable_bytes: 64 * 1024 ** 2, large_writable_bytes: 96 * 1024 ** 2, members: [],
  };
  const snapshot = { detail: { ...detail, space } };
  const dashboard = {
    ...snapshot, selected: detail.pool.pool_id, pools: [detail.pool], snapshot: () => snapshot,
    history: [], volumes: [], preview: false,
  };
  assert.match(renderDashboard(dashboard), /<\/h2><span class="tag ">RAID 5<\/span>/);
  const raid0Snapshot = { detail: { ...snapshot.detail, raid_mode: 'raid0' } };
  assert.match(renderDashboard({
    ...dashboard, ...raid0Snapshot, snapshot: () => raid0Snapshot,
  }), /<\/h2><span class="tag ">RAID 0<\/span>/);
  updateDashboard(dashboard);
  const capacity = element('capacitySummary').innerHTML;
  assert.ok(capacity.includes('<dt>Estimated free</dt><dd>' + size(space.large_writable_bytes) + '</dd>'), capacity);
  assert.doesNotMatch(capacity, /Estimated total capacity/);
  assert.doesNotMatch(capacity, /Estimated writable space for small files/);
  assert.doesNotMatch(capacity, /Estimated writable space for large sequential files/);
  assert.ok(capacity.includes('<dt>Usable physical capacity</dt><dd>' +
    size(space.physical_total_bytes) + ' · Free ' + size(space.physical_free_bytes) + '</dd>'), capacity);
});
