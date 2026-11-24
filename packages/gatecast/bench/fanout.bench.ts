import { bench, describe } from 'vitest';
import { findSubscribers } from '../src/topics.js';
import { getAllConnections } from '../src/connections.js';
import {
  clearConnections,
  findSubscribersLinear,
  populateExact,
  populateMixed,
} from './support/scenarios.js';

/**
 * Publish fan-out — the operation whose cost used to grow with the FLEET rather
 * than with the number of recipients.
 *
 * ⚠ **Population happens in each benchmark's `setup`, NOT in `beforeAll`.**
 * `beforeAll` does not run for benchmarks in vitest 3.2 — it is silently
 * skipped, so both implementations measured an EMPTY registry and reported ~26M
 * ops/sec, with the linear scan looking marginally faster. A benchmark that
 * measures nothing still produces plausible numbers, which is the whole danger.
 */

/** Guards against the population silently not happening again. */
function assertPopulated(expected: number): void {
  const actual = getAllConnections().length;
  if (actual !== expected) {
    throw new Error(
      `benchmark population failed: expected ${expected} connections, found ${actual}`,
    );
  }
}

function exactScenario(count: number) {
  return {
    setup: (_task: unknown, mode: string) => {
      if (mode === 'warmup') return;
      populateExact(count);
      assertPopulated(count);
    },
    teardown: (_task: unknown, mode: string) => {
      if (mode !== 'warmup') clearConnections();
    },
  };
}

describe('fan-out — 1,000 connections, all exact', () => {
  bench('indexed findSubscribers', () => {
    findSubscribers('user.999');
  }, exactScenario(1_000));

  bench('linear scan — what it used to do', () => {
    findSubscribersLinear('user.999');
  }, exactScenario(1_000));
});

describe('fan-out — 10,000 connections, all exact', () => {
  bench('indexed findSubscribers', () => {
    findSubscribers('user.9999');
  }, exactScenario(10_000));

  bench('linear scan — what it used to do', () => {
    findSubscribersLinear('user.9999');
  }, exactScenario(10_000));
});

describe('fan-out — 10,000 connections, 10% wildcard', () => {
  // Wildcards still need matching, so the index only removes the exact
  // subscribers from the scan. The realistic worst case.
  const mixed = {
    setup: (_t: unknown, mode: string) => {
      if (mode === 'warmup') return;
      populateMixed(10_000, 0.1);
      assertPopulated(10_000);
    },
    teardown: (_t: unknown, mode: string) => {
      if (mode !== 'warmup') clearConnections();
    },
  };

  bench('indexed findSubscribers', () => {
    findSubscribers('user.9999');
  }, mixed);

  bench('linear scan — what it used to do', () => {
    findSubscribersLinear('user.9999');
  }, mixed);
});
