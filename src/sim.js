import { Fabric, BROADCAST_MAC } from './fabric.js';
import { mulberry32 } from './rng.js';

export const DEFAULT_CAPS = {
  fdbMax: 2048,
  tunnelMax: 32,
  cleanupMax: 256,
  queueMax: 512,
};

// Topology: 8 VTEPs, 4 VNIs. VNIs 10/11 live on vtep 0-3, VNIs 12/13 on
// vtep 4-7, so events on one side must never disturb the other.
// Two VMs in different VNIs deliberately share a MAC (fast MAC reuse).
export function buildFabric(seed, opts = {}) {
  const rng = mulberry32(seed);
  const fabric = new Fabric({
    rng,
    caps: opts.caps ?? DEFAULT_CAPS,
    fdbAgingMs: opts.fdbAgingMs ?? 400,
    cleanupMs: opts.cleanupMs ?? 300,
  });
  for (let i = 0; i < 8; i++) fabric.addVtep(`vtep${i}`);
  const vniVteps = {
    10: ['vtep0', 'vtep1', 'vtep2', 'vtep3'],
    11: ['vtep0', 'vtep1', 'vtep2', 'vtep3'],
    12: ['vtep4', 'vtep5', 'vtep6', 'vtep7'],
    13: ['vtep4', 'vtep5', 'vtep6', 'vtep7'],
  };
  for (const [vni, ids] of Object.entries(vniVteps)) {
    for (const id of ids) fabric.joinVni(id, Number(vni));
  }
  let vmSeq = 0;
  const macFor = (n) => `02:00:00:00:${String((n >> 8) & 0xff).padStart(2, '0')}:${String(n & 0xff).padStart(2, '0')}`;
  for (const [vni, ids] of Object.entries(vniVteps)) {
    for (let i = 0; i < 8; i++) {
      const vtepId = ids[i % ids.length];
      fabric.addVm(`vm${vmSeq}`, Number(vni), macFor(vmSeq + 1), vtepId);
      vmSeq++;
    }
  }
  // MAC reuse across tenants: same MAC, different VNI, different VTEP.
  fabric.addVm('vm-reuse-a', 12, '02:de:ad:00:00:01', 'vtep4');
  fabric.addVm('vm-reuse-b', 13, '02:de:ad:00:00:01', 'vtep7');
  return fabric;
}

export function runTraffic(fabric, durationMs, opts = {}) {
  const rng = fabric.rng;
  const vms = [...fabric.vms.values()];
  const byVni = new Map();
  for (const vm of vms) {
    if (!byVni.has(vm.vni)) byVni.set(vm.vni, []);
    byVni.get(vm.vni).push(vm);
  }
  const intervalMs = opts.intervalMs ?? 2;
  const bumFraction = opts.bumFraction ?? 0.03;
  const start = fabric.now;
  const until = start + durationMs;

  const scheduleSend = (vm) => {
    if (fabric.now >= until) return;
    const next = intervalMs * (0.5 + rng());
    fabric.scheduler.schedule(next, () => {
      if (vm.vtep.alive) {
        if (rng() < bumFraction) {
          fabric.sendFrame(vm, BROADCAST_MAC, true);
        } else {
          const peers = byVni.get(vm.vni).filter((p) => p.id !== vm.id);
          const dst = peers[Math.floor(rng() * peers.length)];
          fabric.sendFrame(vm, dst.mac, false);
        }
      }
      scheduleSend(vm);
    });
  };
  for (const vm of vms) scheduleSend(vm);
}

// The stress scenario: VM migrations, a remote VTEP restart and aggressive
// FDB aging all interleave, plus cross-tenant MAC reuse.
export function scheduleEvents(fabric) {
  const at = (t, fn) => fabric.scheduler.schedule(t - fabric.now, fn);
  at(1000, () => fabric.migrateVm('vm0', 'vtep3')); // vni 10
  at(1500, () => fabric.migrateVm('vm9', 'vtep2')); // vni 11
  at(2000, () => fabric.restartVtep('vtep1', 150)); // remote VTEP restart
  at(2500, () => fabric.migrateVm('vm2', 'vtep1')); // vni 10, onto restarted vtep
  at(3000, () => fabric.migrateVm('vm0', 'vtep0')); // rapid re-migration back
  at(3200, () => fabric.migrateVm('vm10', 'vtep3')); // vni 11
}

export function runScenario(seed, { events = true, durationMs = 4500 } = {}) {
  const fabric = buildFabric(seed);
  const poll = () => {
    fabric.pollTrackers();
    if (fabric.now < durationMs + 600) fabric.scheduler.schedule(2, poll);
  };
  fabric.scheduler.schedule(2, poll);
  const sweep = () => {
    for (const v of fabric.vteps.values()) v.sweep();
    if (fabric.now < durationMs + 600) {
      fabric.scheduler.schedule(fabric.fdbAgingMs / 2, sweep);
    }
  };
  fabric.scheduler.schedule(fabric.fdbAgingMs / 2, sweep);
  if (events) scheduleEvents(fabric);
  runTraffic(fabric, durationMs);
  fabric.scheduler.run(durationMs + 600); // drain in-flight frames
  return fabric;
}
