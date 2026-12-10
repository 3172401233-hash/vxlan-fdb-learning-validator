import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Fabric } from '../src/fabric.js';
import { Vtep } from '../src/vtep.js';
import { mulberry32 } from '../src/rng.js';

const CAPS = { fdbMax: 64, tunnelMax: 8, cleanupMax: 16, queueMax: 16 };

function smallFabric(caps = CAPS, opts = {}) {
  const fabric = new Fabric({
    rng: mulberry32(7),
    caps,
    fdbAgingMs: opts.fdbAgingMs ?? 300,
    cleanupMs: opts.cleanupMs ?? 200,
  });
  for (const id of ['A', 'B', 'C']) fabric.addVtep(id);
  for (const id of ['A', 'B', 'C']) fabric.joinVni(id, 10);
  return fabric;
}

const entryFor = (fabric, vtepId, vni, mac) =>
  fabric.vteps.get(vtepId).fdb.get(Vtep.key(vni, mac));

test('stale announcement from old VTEP cannot override migrated location', () => {
  const fabric = smallFabric();
  fabric.addVm('vm1', 10, 'm1', 'A');
  fabric.scheduler.run(50);
  assert.equal(entryFor(fabric, 'C', 10, 'm1').vtepId, 'A');

  fabric.migrateVm('vm1', 'B');
  fabric.scheduler.run(150);
  assert.equal(entryFor(fabric, 'C', 10, 'm1').vtepId, 'B');

  // Old VTEP re-advertises the same MAC with its stale generation.
  fabric.broadcastRoute(fabric.vteps.get('A'), {
    kind: 'adv',
    vni: 10,
    mac: 'm1',
    vtepId: 'A',
    epoch: 1,
    mobilitySeq: 1,
  });
  fabric.scheduler.run(250);
  const e = entryFor(fabric, 'C', 10, 'm1');
  assert.equal(e.vtepId, 'B');
  assert.equal(fabric.vteps.get('C').stats.rejectedStale, 1);
});

test('a MAC maps to exactly one VTEP per generation after migration', () => {
  const fabric = smallFabric();
  fabric.addVm('vm1', 10, 'm1', 'A');
  fabric.addVm('vm2', 10, 'm2', 'B');
  fabric.scheduler.run(50);
  fabric.migrateVm('vm1', 'C');
  fabric.scheduler.run(100);
  for (const id of ['A', 'B', 'C']) {
    const e = entryFor(fabric, id, 10, 'm1');
    const loc = e.location === 'local' ? id : e.vtepId;
    assert.equal(loc, 'C', `${id} disagrees on m1 location`);
  }
});

test('BUM replication delivers at most once per VM and never loops', () => {
  const fabric = smallFabric();
  fabric.addVm('vm1', 10, 'm1', 'A');
  fabric.addVm('vm2', 10, 'm2', 'B');
  fabric.addVm('vm3', 10, 'm3', 'C');
  fabric.scheduler.run(50);
  fabric.sendFrame(fabric.vms.get('vm1'), 'ff:ff:ff:ff:ff:ff', true);
  fabric.scheduler.run(100);
  const m = fabric.metrics;
  assert.equal(m.bumDelivered, 2); // vm2 and vm3, exactly once each
  assert.equal(m.dupDeliveries, 0);
  assert.equal(m.loops, 0);
});

test('same MAC in different VNIs keeps independent tunnel state', () => {
  const fabric = smallFabric();
  fabric.joinVni('A', 11);
  fabric.joinVni('B', 11);
  fabric.joinVni('C', 11);
  fabric.addVm('vx', 10, 'shared-mac', 'A');
  fabric.addVm('vy', 11, 'shared-mac', 'B');
  fabric.scheduler.run(50);

  const e10 = entryFor(fabric, 'C', 10, 'shared-mac');
  const e11 = entryFor(fabric, 'C', 11, 'shared-mac');
  assert.equal(e10.vtepId, 'A');
  assert.equal(e11.vtepId, 'B');

  // Sender on C in vni 10 reaches only the vni-10 owner of the MAC.
  fabric.addVm('sender', 10, 's1', 'C');
  fabric.scheduler.run(50);
  fabric.sendFrame(fabric.vms.get('sender'), 'shared-mac', false);
  fabric.scheduler.run(100);
  const m = fabric.metrics;
  assert.equal(m.crossVniDeliveries, 0);
  assert.ok(m.deliveredOnce.has(`0:vx`));
  assert.ok(![...m.deliveredOnce].some((w) => w.endsWith(':vy')));
});

test('FDB capacity is a hard bound with LRU eviction', () => {
  const fabric = smallFabric({ ...CAPS, fdbMax: 3 });
  fabric.addVm('local', 10, 'm0', 'A');
  for (let i = 1; i <= 5; i++) fabric.addVm(`r${i}`, 10, `m${i}`, 'B');
  fabric.scheduler.run(100);
  const a = fabric.vteps.get('A');
  assert.ok(a.fdb.size <= 3, `fdb size ${a.fdb.size} exceeds cap`);
  assert.ok(a.stats.fdbEvictions > 0);
  assert.ok(a.memHigh.fdb <= 3);
});

test('pending-cleanup set is bounded', () => {
  const fabric = smallFabric({ ...CAPS, cleanupMax: 1 });
  const a = fabric.vteps.get('A');
  a.addCleanup('k1');
  a.addCleanup('k2');
  a.addCleanup('k3');
  assert.ok(a.pendingCleanup.size <= 1);
  assert.ok(a.stats.cleanupForced >= 2);
});

test('replication queue is bounded and overflow is counted', () => {
  const fabric = smallFabric({ ...CAPS, queueMax: 1 });
  fabric.addVm('vm1', 10, 'm1', 'A');
  fabric.addVm('vm2', 10, 'm2', 'B');
  fabric.addVm('vm3', 10, 'm3', 'C');
  fabric.scheduler.run(50);
  fabric.sendFrame(fabric.vms.get('vm1'), 'ff:ff:ff:ff:ff:ff', true);
  fabric.scheduler.run(100);
  const a = fabric.vteps.get('A');
  assert.ok(a.memHigh.queue <= 1);
  assert.ok(a.stats.queueDrops > 0);
});

test('FDB aging expires data-plane-learned entries', () => {
  const fabric = smallFabric(CAPS, { fdbAgingMs: 100 });
  fabric.addVm('vm1', 10, 'm1', 'A');
  fabric.addVm('vm2', 10, 'm2', 'B');
  fabric.scheduler.run(50);
  // Force a data-plane-only entry on C by tunneling a frame manually.
  const c = fabric.vteps.get('C');
  c.learnRemote(10, 'ghost-mac', 'B');
  assert.ok(c.fdb.has(Vtep.key(10, 'ghost-mac')));
  fabric.scheduler.schedule(150, () => c.sweep());
  fabric.scheduler.run(200);
  assert.ok(!c.fdb.has(Vtep.key(10, 'ghost-mac')));
});

test('VTEP restart bumps epoch and purges stale mappings on peers', () => {
  const fabric = smallFabric();
  fabric.addVm('vm1', 10, 'm1', 'B');
  fabric.scheduler.run(50);
  assert.equal(entryFor(fabric, 'A', 10, 'm1').epoch, 1);

  fabric.restartVtep('B', 100);
  fabric.scheduler.run(120); // mid-downtime
  assert.equal(fabric.vteps.get('B').alive, false);

  fabric.scheduler.run(300); // restart complete, routes re-originated
  const b = fabric.vteps.get('B');
  assert.equal(b.alive, true);
  assert.equal(b.epoch, 2);
  const e = entryFor(fabric, 'A', 10, 'm1');
  assert.equal(e.vtepId, 'B');
  assert.equal(e.epoch, 2);
});

test('frames to a restarting VTEP are lost, not delivered twice', () => {
  const fabric = smallFabric();
  fabric.addVm('vm1', 10, 'm1', 'A');
  fabric.addVm('vm2', 10, 'm2', 'B');
  fabric.scheduler.run(50);
  fabric.restartVtep('B', 200);
  fabric.scheduler.run(50);
  fabric.sendFrame(fabric.vms.get('vm1'), 'm2', false);
  fabric.scheduler.run(100);
  const m = fabric.metrics;
  assert.equal(m.delivered, 0);
  assert.equal(m.lost, 1);
  assert.equal(m.dupDeliveries, 0);
});
