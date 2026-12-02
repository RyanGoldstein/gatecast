import { describe, it, expect, afterEach } from 'vitest';
import { globMatch, globToRegex } from '../src/router.js';
import { findSubscribers } from '../src/topics.js';
import {
  clearConnections,
  findSubscribersLinear,
  populateExact,
} from '../bench/support/scenarios.js';

/**
 * Guards for the performance work, as ordinary tests.
 *
 * The benchmarks in `bench/` report numbers; these stop a regression landing.
 * Two properties make them reliable enough to gate on:
 *
 * 1. **Relative, never absolute.** Both implementations are measured in the same
 *    process, on the same machine, moments apart. An absolute "must exceed N
 *    ops/sec" threshold measures the CI runner's mood; a ratio measures the code.
 * 2. **Margins far below what was measured.** The fan-out index benchmarks at
 *    ~1540x and is asserted at 20x. That still catches the regression that
 *    matters — removing the index drops the ratio to roughly 1 — without flaking
 *    when the machine is busy.
 */

/**
 * Nanoseconds per call, after a warmup so the JIT has settled: the fastest of
 * several samples. Load from other work only ever slows a sample down, so the
 * fastest is the one closest to the code's own cost.
 */
function nsPerOp(fn: () => void, iterations: number, samples = 5): number {
  for (let i = 0; i < Math.min(iterations, 1_000); i++) fn();
  let best = Infinity;
  for (let sample = 0; sample < samples; sample++) {
    const started = process.hrtime.bigint();
    for (let i = 0; i < iterations; i++) fn();
    best = Math.min(best, Number(process.hrtime.bigint() - started) / iterations);
  }
  return best;
}

afterEach(clearConnections);

describe('the compiled-pattern cache is still doing its job', () => {
  it('beats recompiling per call by a wide margin', () => {
    // `globMatch` used to call `globToRegex` on every invocation — for every
    // glob route, path rule, origin check and topic match. Benchmarked at ~6x;
    // asserted at 2x.
    const cases: [string, string][] = [
      ['user.*', 'user.42'],
      ['/api/**', '/api/users/1/detail'],
      ['/static/*.json', '/static/config.json'],
    ];

    let i = 0;
    const cached = nsPerOp(() => {
      const [pattern, value] = cases[i++ % cases.length];
      globMatch(pattern, value);
    }, 200_000);

    let j = 0;
    const recompiled = nsPerOp(() => {
      const [pattern, value] = cases[j++ % cases.length];
      globToRegex(pattern).test(value);
    }, 200_000);

    expect(recompiled / cached).toBeGreaterThan(2);
  });
});

describe('the subscription index is still doing its job', () => {
  it('beats a linear scan at 2,000 connections', () => {
    // `findSubscribers` was `getAllConnections().filter(...)`, so its cost grew
    // with the FLEET rather than with the number of recipients. Benchmarked at
    // ~170x for 1,000 connections; asserted at 20x for 2,000.
    populateExact(2_000);
    const topic = 'user.1999';

    const indexed = nsPerOp(() => { findSubscribers(topic); }, 20_000);
    const linear = nsPerOp(() => { findSubscribersLinear(topic); }, 2_000);

    expect(linear / indexed).toBeGreaterThan(20);
  });

  it('does not degrade as the fleet grows', () => {
    // The property that actually matters: an exact lookup is O(1), so ten times
    // the connections must not cost ten times as much. Asserted at 4x to leave
    // room for cache effects at the larger size.
    populateExact(1_000);
    const small = nsPerOp(() => { findSubscribers('user.999'); }, 50_000);

    clearConnections();
    populateExact(10_000);
    const large = nsPerOp(() => { findSubscribers('user.9999'); }, 50_000);

    expect(large / small).toBeLessThan(4);
  });

  it('returns the same subscribers as an exhaustive scan', () => {
    // A guard that only checked speed would pass an index that found nothing.
    populateExact(500);
    for (const topic of ['user.0', 'user.499', 'user.250', 'nobody']) {
      const indexed = findSubscribers(topic).length;
      const scanned = findSubscribersLinear(topic).length;
      expect({ topic, indexed }).toEqual({ topic, indexed: scanned });
    }
  });
});
