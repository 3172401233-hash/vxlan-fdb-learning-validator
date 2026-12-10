import { runScenario } from './sim.js';

export const SLO = {
  maxConvergenceMs: 5000,
  maxSwitchLossRate: 0.001,
  minThroughputRatio: 0.75,
  maxP99Ratio: 1.15,
};

const UNAFFECTED_VNIS = [12, 13];

export function checkInvariants(fabric) {
  const m = fabric.metrics;
  const results = [];
  const push = (name, ok, detail) => results.push({ name, ok, detail });

  push('no-duplicate-delivery', m.dupDeliveries === 0, `dup=${m.dupDeliveries}`);
  push('no-replication-loop', m.loops === 0, `loops=${m.loops}`);
  push('no-cross-vni-delivery', m.crossVniDeliveries === 0, `cross=${m.crossVniDeliveries}`);
  push('no-stale-override', m.staleOverrides === 0, `stale=${m.staleOverrides}`);
  push('no-violations-logged', m.violations.length === 0, m.violations.slice(0, 3).join('; '));

  // One MAC maps to exactly one valid VTEP per generation: at quiescence all
  // VTEPs serving a VNI agree on every control-plane mapping.
  let disagreements = 0;
  for (const [vni, vtepIds] of fabric.vniVteps) {
    const mappings = new Map();
    for (const id of vtepIds) {
      const v = fabric.vteps.get(id);
      for (const [k, e] of v.fdb) {
        const [kvni, mac] = k.split('|');
        if (Number(kvni) !== vni) continue; // checked in its own VNI pass
        if (e.source !== 'control') continue; // data-plane gap entries may lag
        const loc = e.location === 'local' ? id : e.vtepId;
        const canon = `${loc}@${e.epoch}:${e.mobilitySeq}`;
        if (!mappings.has(mac)) mappings.set(mac, canon);
        else if (mappings.get(mac) !== canon) disagreements++;
      }
    }
  }
  push('single-mapping-per-generation', disagreements === 0, `disagreements=${disagreements}`);

  // Tunnel state is per-VNI: peer sets only contain VTEPs serving that VNI.
  let tunnelLeak = 0;
  for (const v of fabric.vteps.values()) {
    for (const [vni, rec] of v.vnis) {
      for (const peerId of rec.peers) {
        if (!fabric.vniVteps.get(vni).has(peerId)) tunnelLeak++;
      }
    }
  }
  push('no-cross-vni-tunnel-state', tunnelLeak === 0, `leaks=${tunnelLeak}`);

  // Memory bounds are real: high-water marks never exceed the caps.
  let memOk = true;
  const memDetail = [];
  for (const v of fabric.vteps.values()) {
    const caps = {
      fdb: v.caps.fdbMax,
      tunnels: v.caps.tunnelMax * v.vnis.size,
      cleanup: v.caps.cleanupMax,
      queue: v.caps.queueMax,
    };
    for (const [name, cap] of Object.entries(caps)) {
      if (v.memHigh[name] > cap) memOk = false;
      memDetail.push(`${v.id}.${name}=${v.memHigh[name]}/${cap}`);
    }
  }
  push('memory-bounds-respected', memOk, memDetail.join(' '));

  // Accounting: every unicast frame is either delivered or lost.
  push(
    'unicast-accounting',
    m.sent === m.delivered + m.lost,
    `sent=${m.sent} delivered=${m.delivered} lost=${m.lost}`
  );

  // Unaffected VNIs keep forwarding with zero loss.
  let unaffectedLoss = 0;
  for (const vni of UNAFFECTED_VNIS) unaffectedLoss += m.vniLost.get(vni) || 0;
  push('unaffected-vnis-lossless', unaffectedLoss === 0, `lost=${unaffectedLoss}`);

  return results;
}

export function checkSlos(scenario, baseline) {
  const m = scenario.metrics;
  const b = baseline.metrics;
  const results = [];
  const push = (name, ok, detail) => results.push({ name, ok, detail });

  const maxConv = m.convergences.length > 0 ? Math.max(...m.convergences) : 0;
  push(
    'convergence<=5s',
    m.convergences.length > 0 && maxConv <= SLO.maxConvergenceMs,
    `max=${maxConv.toFixed(1)}ms over ${m.convergences.length} migrations`
  );

  const switchLoss = m.switchSent > 0 ? m.switchLost / m.switchSent : 0;
  push(
    'switchover-loss<0.1%',
    m.switchSent > 0 && switchLoss < SLO.maxSwitchLossRate,
    `${m.switchLost}/${m.switchSent} = ${(switchLoss * 100).toFixed(4)}%`
  );

  const tput = m.delivered / (m.sent || 1);
  const baseTput = b.delivered / (b.sent || 1);
  const tputRatio = baseTput > 0 ? tput / baseTput : 0;
  push(
    'throughput>=75%-baseline',
    tputRatio >= SLO.minThroughputRatio,
    `ratio=${(tputRatio * 100).toFixed(2)}% (delivered ${m.delivered}/${m.sent})`
  );

  const p99 = m.p99();
  const baseP99 = b.p99();
  const p99Ratio = baseP99 > 0 ? p99 / baseP99 : 0;
  push(
    'p99-increase<=15%',
    p99Ratio <= SLO.maxP99Ratio,
    `p99=${p99.toFixed(3)}ms baseline=${baseP99.toFixed(3)}ms ratio=${p99Ratio.toFixed(3)}`
  );

  return results;
}

export function validate(seed = 42) {
  const baseline = runScenario(seed, { events: false });
  const scenario = runScenario(seed, { events: true });
  const invariants = checkInvariants(scenario);
  const slos = checkSlos(scenario, baseline);
  const all = [...invariants, ...slos];
  const ok = all.every((r) => r.ok);
  return { ok, invariants, slos, scenario, baseline };
}

function main() {
  const seedArg = process.argv.find((a) => a.startsWith('--seed='));
  const seed = seedArg ? Number(seedArg.split('=')[1]) : 42;
  const { ok, invariants, slos } = validate(seed);
  console.log(`VXLAN FDB learning validation (seed=${seed})\n`);
  console.log('Invariants:');
  for (const r of invariants) {
    console.log(`  [${r.ok ? 'PASS' : 'FAIL'}] ${r.name}  ${r.detail}`);
  }
  console.log('SLOs:');
  for (const r of slos) {
    console.log(`  [${r.ok ? 'PASS' : 'FAIL'}] ${r.name}  ${r.detail}`);
  }
  console.log(`\nResult: ${ok ? 'PASS' : 'FAIL'}`);
  process.exit(ok ? 0 : 1);
}

if (import.meta.url === `file://${process.argv[1]}`) main();
