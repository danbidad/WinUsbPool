import assert from 'node:assert/strict';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { build } from 'vite';

const [bundle] = await build({
  configFile: false,
  logLevel: 'error',
  build: {
    lib: { entry: fileURLToPath(new URL('../src/views/catalog.ts', import.meta.url)), formats: ['es'] },
    write: false,
  },
});
const { membershipBadge, volumesView } = await import(`data:text/javascript;base64,${Buffer.from(bundle.output[0].code).toString('base64')}`);

function volume(guid, disk, partition, fields = {}) {
  return {
    volume_guid: guid, label: guid, product_name: '', filesystem: 'NTFS', mount_folders: [],
    has_media: true, bus_type: 'Usb', disk_number: disk, partition_number: partition,
    disk_partition_count: 1, disk_total_bytes: 1000, total_bytes: 500, free_bytes: 250,
    ...fields,
  };
}

const first = volume('Partition-A', 1, 1);
const second = volume('Partition-B', 1, 2);
const hub = volume('Hub volume', 2, 1, {
  usb_hub_is_external: true, usb_hub_id: 'HUB-A', usb_hub_name: 'Detected hub',
});

function sections(volumes, overrides = {}, power = {}, limits = {}) {
  const markup = volumesView(volumes, false, true, [], () => ({}), power, limits, overrides);
  return markup.split(/(?=<tr class="volume-hub-row)/).slice(1);
}

function hubGuids(markup) {
  return [...markup.matchAll(/data-guids="([^"]+)"/g)]
    .map(([, attr]) => JSON.parse(attr.replaceAll('&quot;', '"')));
}

test('one disk selector moves the header and both partitions into the chosen hub', () => {
  const [unassignedHub, direct] = sections([hub, second, first]);
  assert.doesNotMatch(unassignedHub, /Partition-[AB]/);
  assert.deepEqual(hubGuids(direct), [['Partition-A', 'Partition-B']]);
  assert.match(direct, /class="volume-group-actions">\s*<select/);

  const assigned = sections([hub, second, first], { 'partition-b': 'HUB-A' });
  assert.equal(assigned.length, 1);
  assert.match(assigned[0], /2 USB devices/);
  assert.match(assigned[0], /volume-group-row in-hub.*Partition-A.*Partition-B/s);
  assert.deepEqual(hubGuids(assigned[0]), [['Partition-A', 'Partition-B']]);
  assert.match(assigned[0], /<option value="HUB-A" selected>/);
});

test('a detected hub on one partition puts both partitions under that hub', () => {
  const detected = { ...second, usb_hub_is_external: true, usb_hub_id: 'HUB-B' };
  const [otherHub, detectedHub] = sections([hub, first, detected], { 'partition-a': 'HUB-A' });
  assert.doesNotMatch(otherHub, /Partition-[AB]/);
  assert.match(detectedHub, /volume-group-row in-hub.*Partition-A.*Partition-B/s);
  assert.deepEqual(hubGuids(detectedHub), []);
});

test('a disconnected saved hub keeps both partitions in the direct section', () => {
  const [detectedHub, direct] = sections([hub, first, second], { 'partition-b': 'DISCONNECTED' });
  assert.doesNotMatch(detectedHub, /Partition-[AB]/);
  assert.match(direct, /volume-group-row".*Partition-A.*Partition-B/s);
  assert.match(direct, /<option value="DISCONNECTED" selected>/);
  assert.deepEqual(hubGuids(direct), [['Partition-A', 'Partition-B']]);
});

test('a single volume keeps its row selector and a disk-only group keeps its disk target', () => {
  const diskOnly = volume('disk:3', 3, null, { disk_only: true });
  const mixedDiskRow = volume('disk:1', 1, null, { disk_only: true });
  const single = volume('Single', 4, 1);
  const [, direct] = sections([hub, first, mixedDiskRow, diskOnly, single]);
  assert.deepEqual(hubGuids(direct), [['Partition-A'], ['disk:3'], ['Single']]);
  assert.match(direct, /<strong>Single<\/strong>[^]*?<select[^>]+data-key="Single"/);
});

test('hub write limits default to one and keep powered hubs unlimited', () => {
  const other = { ...hub, disk_number: 3, usb_hub_id: 'HUB-B' };
  const [defaultHub, poweredHub] = sections([hub, other], {}, { 'HUB-B': true }, { 'HUB-B': 3 });
  assert.match(defaultHub, /Max 1 concurrent write/);
  assert.match(defaultHub, /data-action="set-hub-write-limit" data-key="HUB-A"[^>]+>\s*<option value="1" selected>/);
  assert.match(poweredHub, /No write limit/);
  assert.match(poweredHub, /data-action="set-hub-write-limit" data-key="HUB-B"[^>]+ disabled>/);
  assert.match(poweredHub, /<option value="3" selected>/);
});

test('hub write limit and options are capped at sixteen', () => {
  const devices = Array.from({ length: 17 }, (_, i) => ({ ...hub, volume_guid: `hub-${i}`, disk_number: i }));
  const [section] = sections(devices, {}, {}, { 'HUB-A': 25 });
  assert.match(section, /Max 16 concurrent writes/);
  assert.match(section, /<option value="16" selected>/);
  assert.doesNotMatch(section, /<option value="17">/);
});

test('membership badges display one-based member numbers', () => {
  const firstMember = membershipBadge({ pool_id: 'p', pool_name: 'Test pool', member_id: 0 }, []);
  assert.match(firstMember, /Test pool · member 1/);
});
