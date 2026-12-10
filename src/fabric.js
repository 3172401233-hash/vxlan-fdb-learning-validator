import { Scheduler } from './scheduler.js';
import { Metrics } from './metrics.js';
import { Vtep } from './vtep.js';

export const BROADCAST_MAC = 'ff:ff:ff:ff:ff:ff';

export class Fabric {
  constructor(opts) {
    this.scheduler = new Scheduler();
    this.rng = opts.rng;
    this.linkDelayMs = opts.linkDelayMs ?? 1;
    this.jitterMs = opts.jitterMs ?? 0.5;
    this.serializationMs = opts.serializationMs ?? 0.01;
    this.fdbAgingMs = opts.fdbAgingMs ?? 300;
    this.cleanupMs = opts.cleanupMs ?? 300;
    this.caps = opts.caps;
    this.metrics = new Metrics();
    this.vteps = new Map();
    this.vms = new Map();
    this.vniVteps = new Map(); // vni -> Set(vtepId)
    this.trackers = [];
    this.frameSeq = 0;
  }

  get now() {
    return this.scheduler.now;
  }

  linkDelay() {
    return this.linkDelayMs + this.rng() * this.jitterMs;
  }

  addVtep(id) {
    const v = new Vtep(id, this, this.caps);
    this.vteps.set(id, v);
    return v;
  }

  joinVni(vtepId, vni) {
    const v = this.vteps.get(vtepId);
    v.joinVni(vni);
    if (!this.vniVteps.has(vni)) this.vniVteps.set(vni, new Set());
    for (const peerId of this.vniVteps.get(vni)) {
      v.addPeer(vni, peerId);
      this.vteps.get(peerId).addPeer(vni, vtepId);
    }
    this.vniVteps.get(vni).add(vtepId);
  }

  addVm(id, vni, mac, vtepId) {
    const vm = { id, vni, mac, vtep: null };
    this.vms.set(id, vm);
    const v = this.vteps.get(vtepId);
    v.attachVm(vm);
    v.learnLocal(vm);
    return vm;
  }

  broadcastRoute(fromVtep, route) {
    const rec = fromVtep.vnis.get(route.vni);
    if (!rec) return;
    for (const peerId of rec.peers) {
      const peer = this.vteps.get(peerId);
      const delay = this.linkDelay();
      this.scheduler.schedule(delay, () => peer.receiveRoute(route));
    }
  }

  sendFrame(vm, dstMac, bum) {
    const frame = {
      id: this.frameSeq++,
      vni: vm.vni,
      srcMac: vm.mac,
      dstMac,
      bum,
      birth: this.now,
      path: [],
      flooded: false,
      switchTracked: false,
    };
    const m = this.metrics;
    if (!bum) {
      for (const t of this.trackers) {
        if (this.now < t.watchUntil && t.vni === vm.vni && t.mac === dstMac) {
          frame.switchTracked = true;
          break;
        }
      }
    }
    vm.vtep.ingressFromVm(vm, frame);
  }

  deliverToVm(vm, frame) {
    const m = this.metrics;
    if (vm.vni !== frame.vni) {
      m.crossVniDeliveries++;
      m.violations.push(
        `cross-vni: frame ${frame.id} vni ${frame.vni} delivered to vm ${vm.id} vni ${vm.vni}`
      );
      return;
    }
    const witness = `${frame.id}:${vm.id}`;
    if (m.deliveredOnce.has(witness)) {
      m.dupDeliveries++;
      m.violations.push(`duplicate delivery of frame ${frame.id} to vm ${vm.id}`);
      return;
    }
    m.deliveredOnce.add(witness);
    if (frame.bum) {
      m.bumDelivered++;
    } else if (frame.flooded) {
      m.floodDelivered++;
    } else {
      m.delivered++;
      m.latencies.push(this.now - frame.birth);
    }
  }

  migrateVm(vmId, toVtepId) {
    const vm = this.vms.get(vmId);
    const from = vm.vtep;
    const to = this.vteps.get(toVtepId);
    from.detachVm(vm);
    to.attachVm(vm);
    to.learnLocal(vm); // gratuitous announcement with bumped mobilitySeq
    this.trackers.push({
      vni: vm.vni,
      mac: vm.mac,
      toVtepId,
      epoch: to.epoch,
      mobilitySeq: to.mobility.get(Vtep.key(vm.vni, vm.mac)),
      start: this.now,
      watchUntil: this.now + 50, // switchover observation window
      done: false,
    });
  }

  restartVtep(vtepId, downtimeMs) {
    const v = this.vteps.get(vtepId);
    v.alive = false;
    this.scheduler.schedule(downtimeMs, () => {
      v.epoch += 1;
      v.alive = true;
      v.resetState();
      for (const [vni, rec] of v.vnis) {
        for (const peerId of rec.peers) {
          this.vteps.get(peerId).purgeVtep(vtepId);
        }
      }
      for (const vm of v.localVms.values()) {
        v.learnLocal(vm); // re-originate with the new epoch
      }
    });
  }

  // Convergence: every VTEP serving the VNI agrees on the new location.
  pollTrackers() {
    for (const t of this.trackers) {
      if (t.done) continue;
      const k = Vtep.key(t.vni, t.mac);
      let ok = true;
      for (const vtepId of this.vniVteps.get(t.vni)) {
        const v = this.vteps.get(vtepId);
        const e = v.fdb.get(k);
        if (vtepId === t.toVtepId) {
          if (!e || e.location !== 'local' || !e.attached) {
            ok = false;
            break;
          }
        } else if (
          e &&
          !(
            e.location === 'remote' &&
            e.vtepId === t.toVtepId &&
            e.epoch === t.epoch &&
            e.mobilitySeq === t.mobilitySeq
          )
        ) {
          ok = false;
          break;
        }
      }
      if (ok) {
        t.done = true;
        this.metrics.convergences.push(this.now - t.start);
      }
    }
  }
}
