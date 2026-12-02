/**
 * The fleet store (`limits.store: 'redis'`, `docs/LIMITS.md` §2):
 * - its Redis script is Rust's, character for character;
 * - ⚠ with Redis unreachable, this process's buckets decide (the limit still
 *   holds), the failure is reported once, and Redis rests;
 * - live (set RATE_REDIS_URL): two instances share one bucket.
 *     RATE_REDIS_URL=redis://127.0.0.1:16379 npx vitest run test/rate-store.test.ts
 */
import { describe, expect, it, vi } from 'vitest';
import { readFileSync } from 'node:fs';
import { FleetStore, GCRA_LUA } from '../src/rate-store.js';
import { Limiter, resolveRateLimit } from '../src/rate-limit-core.js';
import { globMatch } from '../src/glob.js';

const caller = { address: '198.51.100.1', route: 'r', header: () => undefined };
const limiterWith = (fleet?: FleetStore) =>
  new Limiter([resolveRateLimit({ name: 'n', count: 'requests', key: 'global', rate: '1/min', burst: 2 })], (p, v) => globMatch(p, v), fleet);

describe('the fleet store', () => {
  it('runs the same script as Rust', () => {
    const rust = readFileSync(new URL('../../../crates/gatecast-core/src/rate_limit.rs', import.meta.url), 'utf8');
    const start = rust.indexOf('pub const GCRA_LUA: &str = r#"') + 'pub const GCRA_LUA: &str = r#"'.length;
    expect(rust.slice(start, rust.indexOf('"#;', start))).toBe(GCRA_LUA);
  });

  it('⚠ Redis unreachable: the local bucket decides, the failure is reported once', async () => {
    const errors = vi.spyOn(console, 'error').mockImplementation(() => undefined);
    try {
      const limiter = limiterWith(new FleetStore('redis://127.0.0.1:1', 'gc'));
      const decisions = [];
      for (let i = 0; i < 4; i++) decisions.push((await limiter.check('requests', '/', caller)) === undefined);
      expect(decisions).toEqual([true, true, false, false]);
      expect(errors.mock.calls.filter((c) => String(c[0]).includes('rate-limit store')).length).toBe(1);
    } finally {
      errors.mockRestore();
    }
  });
});

const live = process.env.RATE_REDIS_URL;

describe.skipIf(!live)('the fleet store, live', () => {
  it('two instances draw from one bucket', async () => {
    const prefix = `gc-test-${Date.now()}`;
    const a = limiterWith(new FleetStore(live!, prefix));
    const b = limiterWith(new FleetStore(live!, prefix));
    const allowed = [
      (await a.check('requests', '/', caller)) === undefined,
      (await b.check('requests', '/', caller)) === undefined,
      (await a.check('requests', '/', caller)) === undefined,
      (await b.check('requests', '/', caller)) === undefined,
    ];
    expect(allowed).toEqual([true, true, false, false]);
    const refused = await a.check('requests', '/', caller);
    expect(refused?.retryAfterSecs).toBeGreaterThanOrEqual(1);
  });
});
