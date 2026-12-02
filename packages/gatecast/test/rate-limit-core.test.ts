/**
 * Rate-limit core against the shared corpus `fixtures/rate-limit.json`
 * (Rust: `crates/gatecast-core/tests/rate_limit.rs`). The expectations come
 * from an independent reference, not from either runtime.
 */
import { describe, expect, it } from 'vitest';
import { readFileSync } from 'node:fs';
import { decide, keyFor, LocalStore, parseKeyKind, parseRate, retryAfterSecs } from '../src/rate-limit-core.js';

interface Event { t: number; allow: boolean; tat?: number; retryAfterUs?: number; retryAfterSecs?: number }
const corpus = JSON.parse(readFileSync(new URL('./fixtures/rate-limit.json', import.meta.url), 'utf8')) as {
  rates: { rate: string; intervalUs: number | null }[];
  sequences: { name: string; intervalUs: number; burst: number; events: Event[] }[];
  keys: { kind: string; address: string | null; user: string | null; route: string; headers: Record<string, string>; expected: string | null }[];
  badKinds: string[];
};

describe('parseRate', () => {
  it.each(corpus.rates)('$rate → $intervalUs', ({ rate, intervalUs }) => {
    if (intervalUs === null) expect(() => parseRate(rate)).toThrow(/rate/);
    else expect(parseRate(rate)).toBe(intervalUs);
  });
});

describe('decide (GCRA)', () => {
  it.each(corpus.sequences)('$name', ({ intervalUs, burst, events }) => {
    let tat: number | undefined;
    for (const event of events) {
      const got = decide(tat, event.t, intervalUs, burst);
      if (got.allow) {
        expect(event).toMatchObject({ allow: true, tat: got.tat });
        tat = got.tat;
      } else {
        expect(event).toMatchObject({ allow: false, retryAfterUs: got.retryAfterUs, retryAfterSecs: retryAfterSecs(got.retryAfterUs) });
      }
    }
  });

  it('LocalStore keeps one bucket per key and sweeps full ones', () => {
    const store = new LocalStore();
    expect(store.check('a', 0, 100, 1).allow).toBe(true);
    expect(store.check('a', 0, 100, 1).allow).toBe(false);
    expect(store.check('b', 0, 100, 1).allow).toBe(true);
    // Each key's bucket has refilled by the time the next arrives: the sweep at
    // 10 000 entries drops all of them; only the few after it remain.
    for (let i = 0; i < 10_000; i++) store.check(`k${i}`, 1_000 * (i + 1), 100, 1);
    expect(store.size).toBeLessThan(10);
  });
});

describe('keyFor', () => {
  it.each(corpus.keys)('$kind for $user / $address → $expected', (c) => {
    const kind = parseKeyKind(c.kind);
    expect(kind).toBeDefined();
    expect(keyFor(kind!, { address: c.address ?? undefined, user: c.user ?? undefined, route: c.route, header: (n) => c.headers[n] }) ?? null).toBe(c.expected);
  });
  it.each(corpus.badKinds)('refuses %j', (bad) => {
    expect(parseKeyKind(bad)).toBeUndefined();
  });
});
