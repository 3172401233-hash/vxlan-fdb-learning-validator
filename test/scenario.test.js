import { test } from 'node:test';
import assert from 'node:assert/strict';
import { runScenario } from '../src/sim.js';
import { checkInvariants, checkSlos, validate, SLO } from '../src/validate.js';

test('stress scenario satisfies every invariant', () => {
  const fabric = runScenario(42, { events: true });
  const results = checkInvariants(fabric);
  for (const r of results) {
    assert.ok(r.ok, `${r.name}: ${r.detail}`);
  }
});

test('stress scenario meets convergence, loss, throughput and p99 SLOs', () => {
  const baseline = runScenario(42, { events: false });
  const scenario = runScenario(42, { events: true });
  const results = checkSlos(scenario, baseline);
  for (const r of results) {
    assert.ok(r.ok, `${r.name}: ${r.detail}`);
  }
});

test('every migration converges within the 5s bound', () => {
  const fabric = runScenario(42, { events: true });
  assert.equal(fabric.trackers.length, 5);
  for (const t of fabric.trackers) assert.ok(t.done, 'migration never converged');
  for (const c of fabric.metrics.convergences) {
    assert.ok(c <= SLO.maxConvergenceMs, `convergence ${c}ms`);
  }
});

test('validation is stable across seeds', () => {
  for (const seed of [1, 7, 2026, 31337]) {
    const { ok, invariants, slos } = validate(seed);
    const failed = [...invariants, ...slos].filter((r) => !r.ok);
    assert.ok(ok, `seed ${seed}: ${failed.map((f) => `${f.name} (${f.detail})`).join(', ')}`);
  }
});
