import { describe, it, expect } from 'vitest';
import { createRequire } from 'node:module';
import { hostMatches, hostMatchesAny, normaliseHost } from '../../src/host.js';
import { nativeAvailable } from '../../src/native.js';

/**
 * Host matching, TypeScript against Rust.
 *
 * ⚠ The comparison that stops an engine setting from becoming a routing bypass.
 * The same route configuration is read by both pipelines. If TypeScript strips a
 * port and Rust does not — or either is case-sensitive, or `*` stops at a
 * different character — then a request routes one way under
 * `ENGINE_LISTENER=js` and another under `native`, and the difference appears
 * only when somebody changes a setting that reads like a performance knob.
 *
 * This is also the matcher that replaced the regex behind the production
 * authentication bypass of 2026-09-22, so "both agree" is not enough on its own:
 * the last block asserts that both REFUSE the strings that were used.
 */

interface NativeHost {
  hostMatches(pattern: string, host: string): boolean;
}

const loadNative = (): NativeHost =>
  createRequire(import.meta.url)('@gatecast/native') as NativeHost;

const available = nativeAvailable();

/** Patterns and hosts drawn from the host application's real routes, plus the attacks. */
const PATTERNS = [
  'apm.example.com',
  'apm.*.example.com',
  'apm.*.*.example.com',
  'apm.**.example.com',
  'messages.*.example.com',
  '*.example.com',
  '**.example.com',
  'exact.example.com',
  'APM.Example.com',
];

const HOSTS = [
  'apm.example.com',
  'apm.dev.example.com',
  'apm.us-west-2.dev.example.com',
  'apm.a.b.c.example.com',
  'APM.EXAMPLE.COM',
  'apm.example.com:443',
  'apm.example.com:8080',
  '  apm.example.com  ',
  // ⚠ The strings used against production.
  'apm.example.com.evil.com',
  'evilapm.example.com',
  'apm.example.com.',
  // IPv6 and edge shapes.
  '[::1]',
  '[::1]:8080',
  '[2001:db8::1]:443',
  'localhost',
  'localhost:3000',
  '',
  ':443',
  'a.b',
];

describe('host matching — TypeScript vs Rust', () => {
  it.skipIf(!available)('⚠ agrees on every pattern against every host', () => {
    const native = loadNative();
    const disagreements: string[] = [];
    for (const pattern of PATTERNS) {
      for (const host of HOSTS) {
        const mine = hostMatches(pattern, host);
        const theirs = native.hostMatches(pattern, host);
        if (mine !== theirs) {
          disagreements.push(`${pattern} vs ${JSON.stringify(host)}: ts=${mine} rust=${theirs}`);
        }
      }
    }
    expect(disagreements).toEqual([]);
  });

  it.skipIf(!available)('agrees on a generated corpus', () => {
    // Beyond the hand-picked cases: label counts, wildcards and separators in
    // combination, which is where a `*` that stops at the wrong character shows.
    const native = loadNative();
    const labels = ['a', 'bb', 'c-d', '*', '**'];
    const disagreements: string[] = [];
    for (const one of labels) {
      for (const two of labels) {
        const pattern = `${one}.${two}.example.com`;
        for (const host of ['a.bb.example.com', 'a.b.c.example.com', 'a.example.com', 'x.y.example.com:80']) {
          const mine = hostMatches(pattern, host);
          const theirs = native.hostMatches(pattern, host);
          if (mine !== theirs) disagreements.push(`${pattern} vs ${host}: ts=${mine} rust=${theirs}`);
        }
      }
    }
    expect(disagreements).toEqual([]);
  });
});

describe('the properties the regex lacked', () => {
  it('⚠ is ANCHORED — the production bypass strings are refused', () => {
    // Not merely "both agree": both must agree on NO.
    for (const host of ['apm.example.com.evil.com', 'evilapm.example.com']) {
      expect(hostMatches('apm.example.com', host), host).toBe(false);
      expect(hostMatches('apm.*.example.com', host), host).toBe(false);
    }
  });

  it('⚠ `*` is ONE label and stops at a dot', () => {
    expect(hostMatches('apm.*.example.com', 'apm.dev.example.com')).toBe(true);
    expect(hostMatches('apm.*.example.com', 'apm.a.b.example.com')).toBe(false);
    // ...including hyphens, which the `\w` in the old regex excluded.
    expect(hostMatches('apm.*.example.com', 'apm.us-west-2.example.com')).toBe(true);
  });

  it('is port-tolerant and case-insensitive', () => {
    expect(hostMatches('apm.example.com', 'APM.Example.com:443')).toBe(true);
    expect(normaliseHost('APM.example.com:8080')).toBe('apm.example.com');
  });

  it('⚠ an IPv6 literal is parsed by its BRACKETS, not its colons', () => {
    // Splitting on the first colon truncates every IPv6 host to `[`.
    expect(normaliseHost('[::1]:8080')).toBe('::1');
    expect(normaliseHost('[2001:db8::1]:443')).toBe('2001:db8::1');
  });
});

describe('a list widens what is EXPRESSIBLE, not what a pattern matches', () => {
  const APM = [
    'apm.example.com',
    'apm.*.example.com',
    'apm.*.*.example.com',
  ];

  it('⚠ reproduces the old regex exactly — zero to two labels', () => {
    // /^apm\.(?:[a-z0-9-]+\.){0,2}example\.com(?::\d+)?$/i
    const regex = /^apm\.(?:[a-z0-9-]+\.){0,2}example\.com(?::\d+)?$/i;
    for (const host of HOSTS) {
      expect(hostMatchesAny(APM, host), host).toBe(regex.test(host.trim()));
    }
  });

  it('⚠ still refuses a third label, which `**` would admit', () => {
    expect(hostMatchesAny(APM, 'apm.a.b.c.example.com')).toBe(false);
    expect(hostMatches('apm.**.example.com', 'apm.a.b.c.example.com')).toBe(true);
  });
});
