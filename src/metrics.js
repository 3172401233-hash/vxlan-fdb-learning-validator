// Central metrics sink. The validator and the tests both read from here.
export class Metrics {
  constructor() {
    // Unicast accounting (BUM tracked separately).
    this.sent = 0;
    this.delivered = 0;
    this.lost = 0;
    this.latencies = [];
    this.floodSent = 0;
    this.floodDelivered = 0;

    // Switchover window (frames destined to a migrating MAC).
    this.switchSent = 0;
    this.switchLost = 0;

    // BUM replication.
    this.bumSent = 0;
    this.bumDelivered = 0;
    this.bumDropped = 0;

    // Per-VNI loss accounting (for "unaffected VNIs keep forwarding").
    this.vniSent = new Map();
    this.vniLost = new Map();

    // Invariant violation counters — every one of these must stay zero.
    this.violations = [];
    this.dupDeliveries = 0;
    this.loops = 0;
    this.crossVniDeliveries = 0;
    this.staleOverrides = 0;

    this.deliveredOnce = new Set(); // `${frameId}:${vmId}` dedup witness
    this.convergences = []; // ms per migration event
  }

  vniSentInc(vni) {
    this.vniSent.set(vni, (this.vniSent.get(vni) || 0) + 1);
  }

  vniLostInc(vni) {
    this.vniLost.set(vni, (this.vniLost.get(vni) || 0) + 1);
  }

  p99() {
    if (this.latencies.length === 0) return 0;
    const sorted = [...this.latencies].sort((a, b) => a - b);
    return sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * 0.99))];
  }
}
