# vxlan-fdb-learning-validator

Deterministic discrete-event validator for VXLAN FDB learning. It stresses a
simulated fabric with interleaved **VM migrations**, **remote VTEP restarts**
and **FDB aging**, then checks control-plane/data-plane invariants and SLOs.

## Usage

```sh
npm test              # unit + scenario tests (node:test, no dependencies)
npm run validate      # full invariant + SLO report, exit 1 on failure
node src/validate.js --seed=2026
```

## Model

- `src/vtep.js` — VTEP: bounded FDB keyed by `(vni, mac)`, per-VNI tunnel peer
  sets, bounded BUM replication queues, bounded pending-cleanup set, and a
  bounded redirect buffer used during migration switchover.
- `src/fabric.js` — topology, route broadcast, frame delivery, migration /
  restart events, convergence tracking.
- `src/sim.js` — traffic generation and the stress scenario.
- `src/validate.js` — invariant checks and SLO report.

### Consistency rules

- Every mapping carries a generation `{epoch, mobilitySeq}`. A VTEP installs a
  control-plane route only if it strictly dominates every generation it has
  ever seen for that `(vni, mac)`, so a stale VTEP can never override a
  migrated location. VTEP restarts bump `epoch`; mobility sequences continue
  across moves so a migrated-back MAC still dominates.
- Data-plane learning may fill gaps but never overrides a control-plane
  mapping; data entries age out, control entries persist until withdrawn.
- BUM / flooded frames are delivered locally and never re-forwarded
  (split horizon), so replication cannot loop or duplicate; unicast frames
  carry a hop limit as a safety valve against control-plane loops.
- All state is keyed per VNI: no tunnel or FDB state is shared across
  network identifiers, so fast MAC reuse across tenants is safe.

### Checked guarantees

- One MAC maps to exactly one valid VTEP per generation; stale mappings never
  override the migrated location; no duplicate delivery, no replication loops,
  no cross-VNI delivery or tunnel-state sharing.
- Migration convergence ≤ 5 s; switchover loss < 0.1%; throughput ≥ 75% of
  baseline; P99 latency increase ≤ 15%.
- FDB, tunnel, pending-cleanup and replication-queue memory have hard,
  verified high-water bounds; unaffected VNIs forward without loss.
