import { describe, it, expect } from 'vitest';
import { createRequire } from 'node:module';
import { matchesPathRule, parsePathRule, pathOf } from '../../src/paths.js';
import { nativeAvailable } from '../../src/native.js';

/**
 * Path policy, TypeScript against Rust, over a generated corpus.
 *
 * This is the suite that makes a second implementation safe to have. Path rules
 * are the proxy's kill switch — they run before routing, on every surface, and
 * they are what closed a live production incident with no deploy. Two
 * implementations that disagree about which paths a rule covers is not a
 * performance bug; it is a path reachable in one pipeline and not the other.
 *
 * The corpus is CROSSED rather than hand-listed: every rule against every path,
 * so the cases nobody thought to write are covered by construction. The
 * hand-written cases below it are the ones with a known history.
 */

interface NativePaths {
  pathRuleMatches(rule: string, path: string): boolean;
  pathRuleScope(rule: string): string | null;
  pathOf(url: string): string;
}

function loadNative(): NativePaths {
  const require = createRequire(import.meta.url);
  return require('@gatecast/native') as NativePaths;
}

/** Rules chosen to exercise every branch of the matcher. */
const RULES = [
  '/events', '/events/', '/eventsourcing', '/_proxy/client', '/_proxy',
  '/api/*', '/api/**', '/**', '*', '/v1/write', '/a:b', 'apm:/v1/write',
  'elastic:/v1/*', '/', '/x.y', '/deep/a/b',
] as const;

/** Paths chosen to sit on each side of every boundary the rules imply. */
const PATHS = [
  '/events', '/events/', '/events/x', '/events/x/y', '/eventsourcing',
  '/eventsourcing/x', '/_proxy/client', '/_proxy/client.js', '/_proxy/clientx',
  '/_proxy', '/_proxy/', '/api/a', '/api/a/b', '/v1/write', '/v1/writex',
  '/a:b', '/', '/x.y', '/x.yz', '/deep/a/b', '/deep/a/b/c', '',
] as const;

describe('path rules — TypeScript vs Rust', () => {
  const available = nativeAvailable();

  it.skipIf(!available)('agrees on every rule × path in the corpus', () => {
    const native = loadNative();
    const disagreements: string[] = [];

    for (const rule of RULES) {
      // The TypeScript matcher takes the PATTERN, with any scope already
      // stripped; the Rust binding parses the whole rule. Feeding the raw rule
      // to both would compare two different questions and agree by accident.
      const { pattern } = parsePathRule(rule);
      for (const path of PATHS) {
        const js = matchesPathRule(pattern, path);
        const rust = native.pathRuleMatches(rule, path);
        if (js !== rust) disagreements.push(`${rule} vs ${path}: js=${js} rust=${rust}`);
      }
    }

    expect(disagreements, disagreements.join('\n')).toEqual([]);
  });

  it.skipIf(!available)('agrees on which rules are route-scoped', () => {
    const native = loadNative();
    for (const rule of RULES) {
      const js = parsePathRule(rule).route ?? null;
      expect(native.pathRuleScope(rule), rule).toBe(js);
    }
  });

  it.skipIf(!available)('agrees on where the path ends', () => {
    const native = loadNative();
    const urls = [
      '/a?b=c', '/a#f', '/a?b#c', '/a', '/', '?only', '#only', '/a?b=/c/d',
    ];
    for (const url of urls) {
      expect(native.pathOf(url), url).toBe(pathOf(url));
    }
  });

  it.skipIf(!available)('agrees on the cases with a history', () => {
    const native = loadNative();
    const known: Array<[string, string, boolean]> = [
      // A prefix rule is segment-aware.
      ['/events', '/events/x', true],
      ['/events', '/eventsourcing', false],
      // `.` is a boundary too: /_proxy/client and /_proxy/client.js are one
      // endpoint, and a switch covering only one would look like it worked.
      ['/_proxy/client', '/_proxy/client.js', true],
      ['/_proxy/client', '/_proxy/clientx', false],
      // A trailing slash means "beneath this" only.
      ['/events/', '/events', false],
      ['/events/', '/events/x', true],
      // `*` stops at a separator; `**` does not.
      ['/api/*', '/api/a', true],
      ['/api/*', '/api/a/b', false],
      ['/api/**', '/api/a/b', true],
    ];
    for (const [rule, path, expected] of known) {
      const { pattern } = parsePathRule(rule);
      expect(matchesPathRule(pattern, path), `js ${rule} ${path}`).toBe(expected);
      expect(native.pathRuleMatches(rule, path), `rust ${rule} ${path}`).toBe(expected);
    }
  });
});

/**
 * Host matching has NO TypeScript counterpart to compare against, and that is
 * the point.
 *
 * 2.x matched the client-controlled `Host` header with a bare `RegExp.test`,
 * which is what made the production bypass reachable: no `^`, so any Host
 * *containing* the string matched, and those routes carried `auth: false`. The
 * Rust implementation deliberately does NOT reproduce that, so the oracle here
 * is the incident itself rather than the old code.
 */
describe('host matching — against the bypass corpus, not the old implementation', () => {
  const available = nativeAvailable();

  it.skipIf(!available)('refuses every Host that reached production', () => {
    const native = loadNative() as unknown as { hostMatches(p: string, h: string): boolean };
    const pattern = 'apm.example.com';
    for (const host of [
      'apm.example.com.evil.com',
      'evilapm.example.com',
      'x.apm.example.com',
      'apm.example.com.attacker.test',
    ]) {
      expect(native.hostMatches(pattern, host), host).toBe(false);
    }
  });

  it.skipIf(!available)('still admits the hosts that are supposed to work', () => {
    const native = loadNative() as unknown as { hostMatches(p: string, h: string): boolean };
    expect(native.hostMatches('apm.example.com', 'apm.example.com')).toBe(true);
    // A port is a legitimate spelling, not a bypass.
    expect(native.hostMatches('apm.example.com', 'apm.example.com:443')).toBe(true);
    // The `\w` bug: regional names contain hyphens. A label wildcard has no
    // character class to get wrong.
    expect(native.hostMatches('apm.*.example.com', 'apm.us-west-2.example.com')).toBe(true);
  });
});
