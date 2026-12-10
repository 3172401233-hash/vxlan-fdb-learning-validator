// A VTEP owns: a bounded FDB keyed by (vni, mac), per-VNI tunnel peer sets,
// bounded BUM replication queues, a bounded pending-cleanup set for stale
// mappings, and a bounded redirect buffer used during migration switchover.
//
// Anti-stale rule: a route is a tuple {epoch, mobilitySeq}. A VTEP installs a
// control-plane mapping only if it strictly dominates every mapping it has
// ever seen for that (vni, mac). Data-plane learning may fill gaps but never
// overrides a control-plane mapping.

export const STALE_BUFFER_MS = 100;

export function dominates(route, gen) {
  return (
    route.epoch > gen.epoch ||
    (route.epoch === gen.epoch && route.mobilitySeq > gen.mobilitySeq)
  );
}

export class Vtep {
  constructor(id, fabric, caps) {
    this.id = id;
    this.fabric = fabric;
    this.caps = caps; // {fdbMax, tunnelMax, cleanupMax, queueMax}
    this.epoch = 1;
    this.alive = true;

    this.fdb = new Map(); // key -> entry
    this.routeGen = new Map(); // key -> highest {epoch, mobilitySeq} ever seen
    this.mobility = new Map(); // key -> mobilitySeq we last originated
    this.vnis = new Map(); // vni -> {peers:Set, queue:[], processing:bool}
    this.localVms = new Map(); // vmId -> vm
    this.localMacs = new Map(); // key -> vmId
    this.pendingCleanup = new Map(); // key -> expireAt
    this.redirectBuffer = new Map(); // key -> [frame]
    this.buffered = 0;

    this.memHigh = { fdb: 0, tunnels: 0, cleanup: 0, queue: 0 };
    this.stats = {
      rejectedStale: 0,
      queueDrops: 0,
      cleanupForced: 0,
      fdbEvictions: 0,
    };
  }

  get now() {
    return this.fabric.now;
  }

  static key(vni, mac) {
    return `${vni}|${mac}`;
  }

  key(vni, mac) {
    return Vtep.key(vni, mac);
  }

  trackMem() {
    let tunnels = 0;
    let queued = this.buffered;
    for (const v of this.vnis.values()) {
      tunnels += v.peers.size;
      queued += v.queue.length;
    }
    this.memHigh.fdb = Math.max(this.memHigh.fdb, this.fdb.size);
    this.memHigh.tunnels = Math.max(this.memHigh.tunnels, tunnels);
    this.memHigh.cleanup = Math.max(this.memHigh.cleanup, this.pendingCleanup.size);
    this.memHigh.queue = Math.max(this.memHigh.queue, queued);
  }

  // --- VNI / tunnel membership (per-VNI, never shared across VNIs) ---

  joinVni(vni) {
    if (!this.vnis.has(vni)) {
      this.vnis.set(vni, { peers: new Set(), queue: [], processing: false });
    }
  }

  addPeer(vni, vtepId) {
    this.joinVni(vni);
    const rec = this.vnis.get(vni);
    if (!rec.peers.has(vtepId) && rec.peers.size >= this.caps.tunnelMax) {
      this.fabric.metrics.violations.push(
        `tunnel cap exceeded on vtep ${this.id} vni ${vni}`
      );
      return;
    }
    rec.peers.add(vtepId);
    this.trackMem();
  }

  // --- VM attach / detach ---

  attachVm(vm) {
    this.localVms.set(vm.id, vm);
    this.localMacs.set(this.key(vm.vni, vm.mac), vm.id);
    vm.vtep = this;
  }

  detachVm(vm) {
    this.localVms.delete(vm.id);
    this.localMacs.delete(this.key(vm.vni, vm.mac));
    const e = this.fdb.get(this.key(vm.vni, vm.mac));
    if (e && e.location === 'local') e.attached = false; // stale local: buffer, don't drop
  }

  // --- Control plane ---

  learnLocal(vm) {
    const k = this.key(vm.vni, vm.mac);
    const e = this.fdb.get(k);
    if (e && e.location === 'local' && e.attached) {
      e.lastHit = this.now;
      return;
    }
    // Mobility sequence continues from the highest generation ever seen for
    // this (vni, mac); otherwise a migrated-back MAC could never dominate
    // the stale mapping still cached elsewhere.
    const seen = this.routeGen.get(k);
    const mobilitySeq = !seen || seen.epoch < this.epoch ? 1 : seen.mobilitySeq + 1;
    this.mobility.set(k, mobilitySeq);
    this.fdb.set(k, {
      vni: vm.vni,
      mac: vm.mac,
      location: 'local',
      attached: true,
      vmId: vm.id,
      epoch: this.epoch,
      mobilitySeq,
      source: 'control',
      lastHit: this.now,
      expiresAt: Infinity,
    });
    this.noteGen(k, { epoch: this.epoch, mobilitySeq });
    this.boundFdb();
    this.fabric.broadcastRoute(this, {
      kind: 'adv',
      vni: vm.vni,
      mac: vm.mac,
      vtepId: this.id,
      epoch: this.epoch,
      mobilitySeq,
    });
    this.trackMem();
  }

  noteGen(k, gen) {
    const cur = this.routeGen.get(k);
    if (!cur || dominates(gen, cur)) this.routeGen.set(k, gen);
  }

  receiveRoute(route) {
    if (!this.alive || route.vtepId === this.id) return;
    const k = this.key(route.vni, route.mac);
    if (route.kind === 'adv') {
      const seen = this.routeGen.get(k);
      if (seen && !dominates(route, seen)) {
        // Stale announcement (e.g. old VTEP re-advertising after a move).
        this.stats.rejectedStale++;
        return;
      }
      const cur = this.fdb.get(k);
      if (cur && cur.location === 'local' && cur.attached) {
        // Remote claims a MAC we still have attached: duplicate-MAC conflict.
        this.stats.rejectedStale++;
        return;
      }
      if (cur && cur.location === 'local' && !cur.attached) {
        this.addCleanup(k); // our stale local mapping is now garbage
      }
      this.noteGen(k, route);
      this.fdb.set(k, {
        vni: route.vni,
        mac: route.mac,
        location: 'remote',
        vtepId: route.vtepId,
        epoch: route.epoch,
        mobilitySeq: route.mobilitySeq,
        source: 'control',
        lastHit: this.now,
        expiresAt: Infinity,
      });
      this.pendingCleanup.delete(k);
      this.boundFdb();
      this.flushBuffer(k, route.vtepId);
      this.trackMem();
    } else if (route.kind === 'wd') {
      const cur = this.fdb.get(k);
      if (
        cur &&
        cur.location === 'remote' &&
        cur.vtepId === route.vtepId &&
        cur.epoch === route.epoch &&
        cur.mobilitySeq <= route.mobilitySeq
      ) {
        this.fdb.delete(k);
        this.addCleanup(k);
      }
    }
  }

  purgeVtep(vtepId) {
    for (const [k, e] of [...this.fdb]) {
      if (e.location === 'remote' && e.vtepId === vtepId) {
        this.fdb.delete(k);
        this.addCleanup(k);
      }
    }
    this.trackMem();
  }

  // --- Bounded state ---

  boundFdb() {
    while (this.fdb.size > this.caps.fdbMax) {
      let victimKey = null;
      let victimHit = Infinity;
      for (const [k, e] of this.fdb) {
        if (e.location === 'local' && e.attached) continue;
        if (e.lastHit < victimHit) {
          victimHit = e.lastHit;
          victimKey = k;
        }
      }
      if (victimKey === null) break;
      this.fdb.delete(victimKey);
      this.stats.fdbEvictions++;
    }
    this.trackMem();
  }

  addCleanup(k) {
    if (this.pendingCleanup.size >= this.caps.cleanupMax) {
      const oldest = this.pendingCleanup.keys().next().value;
      this.pendingCleanup.delete(oldest);
      this.stats.cleanupForced++;
    }
    this.pendingCleanup.set(k, this.now + this.fabric.cleanupMs);
    this.trackMem();
  }

  sweep() {
    const now = this.now;
    for (const [k, exp] of [...this.pendingCleanup]) {
      if (exp <= now) this.pendingCleanup.delete(k);
    }
    for (const [k, e] of [...this.fdb]) {
      if (e.expiresAt <= now && !(e.location === 'local' && e.attached)) {
        this.fdb.delete(k); // FDB aging of data-plane-learned entries
      }
    }
    this.trackMem();
  }

  // --- Data plane ---

  learnRemote(vni, mac, fromVtepId) {
    const k = this.key(vni, mac);
    const e = this.fdb.get(k);
    if (e && e.source === 'control') {
      e.lastHit = this.now;
      return;
    }
    if (e && e.location === 'local') return;
    this.fdb.set(k, {
      vni,
      mac,
      location: 'remote',
      vtepId: fromVtepId,
      epoch: 0,
      mobilitySeq: 0,
      source: 'data',
      lastHit: this.now,
      expiresAt: this.now + this.fabric.fdbAgingMs,
    });
    this.boundFdb();
  }

  ingressFromVm(vm, frame) {
    if (!this.alive) return;
    this.learnLocal(vm);
    frame.path.push(this.id);
    const k = this.key(frame.vni, frame.dstMac);
    const localDst = this.localMacs.get(k);
    if (localDst !== undefined) {
      this.countSent(frame);
      this.fabric.deliverToVm(this.localVms.get(localDst), frame);
      return;
    }
    const e = this.fdb.get(k);
    if (e && e.location === 'remote') {
      e.lastHit = this.now;
      this.countSent(frame);
      this.sendTunnel(frame, e.vtepId);
    } else if (e && e.location === 'local' && !e.attached) {
      this.countSent(frame);
      this.bufferFrame(k, frame); // MAC moved away, redirect once route lands
    } else {
      // Unknown unicast / BUM: flooded best-effort, accounted separately so
      // flood copies never pollute unicast loss accounting.
      if (frame.bum) this.fabric.metrics.bumSent++;
      else this.fabric.metrics.floodSent++;
      frame.flooded = true;
      this.flood(frame, null);
    }
  }

  countSent(frame) {
    const m = this.fabric.metrics;
    m.sent++;
    m.vniSentInc(frame.vni);
    if (frame.switchTracked) m.switchSent++;
  }

  receiveTunnel(frame, fromVtepId) {
    if (!this.alive) {
      this.drop(frame, 'tunnel-rx-dead');
      return;
    }
    frame.path.push(this.id);
    this.learnRemote(frame.vni, frame.srcMac, fromVtepId);
    if (frame.bum || frame.flooded) {
      // Split horizon: tunneled BUM / flooded unicast is delivered locally
      // and never re-forwarded, so replication can neither loop nor duplicate.
      this.deliverLocal(frame);
      return;
    }
    const k = this.key(frame.vni, frame.dstMac);
    const localDst = this.localMacs.get(k);
    if (localDst !== undefined) {
      this.fabric.deliverToVm(this.localVms.get(localDst), frame);
      return;
    }
    const e = this.fdb.get(k);
    if (e && e.location === 'remote') {
      // Triangular routing during a migration may legitimately hairpin a
      // frame back through its ingress VTEP, where it terminates. A hop
      // limit is the safety valve: an unbounded path means the control
      // plane formed a real forwarding loop.
      if (frame.path.length > 8) {
        this.fabric.metrics.loops++;
        this.fabric.metrics.violations.push(
          `loop: frame ${frame.id} exceeded hop limit (path=${frame.path})`
        );
        this.drop(frame, 'loop');
        return;
      }
      this.sendTunnel(frame, e.vtepId); // redirect (e.g. old VTEP after a move)
    } else if (e && e.location === 'local' && !e.attached) {
      this.bufferFrame(k, frame);
    } else {
      this.drop(frame, 'no-fdb');
    }
  }

  deliverLocal(frame) {
    for (const vm of this.localVms.values()) {
      if (vm.vni !== frame.vni) continue;
      if (vm.mac === frame.srcMac) continue;
      if (!frame.bum && vm.mac !== frame.dstMac) continue;
      this.fabric.deliverToVm(vm, frame);
    }
  }

  flood(frame, ingressVtepId) {
    this.deliverLocal(frame);
    const rec = this.vnis.get(frame.vni);
    if (!rec) return;
    for (const peerId of rec.peers) {
      if (peerId === ingressVtepId) continue; // split horizon
      if (rec.queue.length >= this.caps.queueMax) {
        this.stats.queueDrops++;
        this.drop(frame, 'queue-full');
        continue;
      }
      rec.queue.push({ frame, peerId });
      this.trackMem();
    }
    this.pumpQueue(frame.vni);
  }

  pumpQueue(vni) {
    const rec = this.vnis.get(vni);
    if (!rec || rec.processing) return;
    rec.processing = true;
    const step = () => {
      const item = rec.queue.shift();
      if (!item) {
        rec.processing = false;
        return;
      }
      this.sendTunnel(item.frame, item.peerId, true);
      this.fabric.scheduler.schedule(this.fabric.serializationMs, step);
    };
    step();
  }

  sendTunnel(frame, toVtepId, isReplica = false) {
    const to = this.fabric.vteps.get(toVtepId);
    if (!to || !to.alive) {
      this.drop(frame, 'tunnel-tx-dead');
      return;
    }
    this.fabric.scheduler.schedule(this.fabric.linkDelay(), () => {
      to.receiveTunnel(frame, this.id);
    });
  }

  bufferFrame(k, frame) {
    if (this.buffered >= this.caps.queueMax) {
      this.drop(frame, 'buffer-full');
      return;
    }
    let buf = this.redirectBuffer.get(k);
    if (!buf) {
      buf = [];
      this.redirectBuffer.set(k, buf);
    }
    buf.push(frame);
    this.buffered++;
    this.trackMem();
    this.fabric.scheduler.schedule(STALE_BUFFER_MS, () => {
      const b = this.redirectBuffer.get(k);
      if (!b) return;
      const i = b.indexOf(frame);
      if (i >= 0) {
        b.splice(i, 1);
        this.buffered--;
        this.drop(frame, 'buffer-timeout');
      }
    });
  }

  flushBuffer(k, toVtepId) {
    const buf = this.redirectBuffer.get(k);
    if (!buf || buf.length === 0) return;
    this.redirectBuffer.delete(k);
    for (const frame of buf) {
      this.buffered--;
      this.sendTunnel(frame, toVtepId);
    }
    this.trackMem();
  }

  drop(frame, reason) {
    const m = this.fabric.metrics;
    if (frame.bum) {
      m.bumDropped++;
      return;
    }
    if (frame.flooded) return; // best-effort flood copy, not a unicast loss
    m.lost++;
    m.vniLostInc(frame.vni);
    if (frame.switchTracked) m.switchLost++;
    frame.dropReason = reason;
  }

  // --- Restart ---

  resetState() {
    for (const [, rec] of this.vnis) {
      while (rec.queue.length > 0) {
        const item = rec.queue.shift();
        this.drop(item.frame, 'restart');
      }
      rec.processing = false;
    }
    for (const [, buf] of this.redirectBuffer) {
      for (const frame of buf) this.drop(frame, 'restart');
    }
    this.redirectBuffer.clear();
    this.buffered = 0;
    this.fdb.clear();
    this.mobility.clear();
    this.routeGen.clear();
    this.pendingCleanup.clear();
    this.trackMem();
  }
}
