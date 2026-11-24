import { describe, it, expect } from 'vitest';
import { createRequire } from 'node:module';
import { matchesRule, normalizeAddress } from '../../src/auth/net.js';
import { nativeAvailable } from '../../src/native.js';

/**
 * Provenance matching, TypeScript against Rust.
 *
 * This decides whether a caller is *internal*, and an internal caller may assert
 * any identity — the `internal` plugin reads a principal header and trusts it
 * precisely because provenance already passed. So a rule that matches too widely
 * is not a networking bug; it is an authentication bypass.
 *
 * The malformed rules matter as much as the valid ones, and arguably more: a
 * valid rule was reviewed by whoever wrote it, while `10.0.0.0/33` is a typo
 * nobody looked at twice. If one implementation interprets it generously and the
 * other refuses, the two pipelines disagree about who is inside.
 */

interface NativeNet {
  cidrMatches(address: string, rule: string): boolean;
  normalizeAddress(address: string): string;
}

function loadNative(): NativeNet {
  const require = createRequire(import.meta.url);
  return require('@gatecast/native') as NativeNet;
}

/** Valid rules, boundary rules, and rules that are wrong in instructive ways. */
const RULES = [
  '10.0.0.0/8', '10.0.0.0/32', '10.0.0.0/0', '0.0.0.0/0',
  '172.16.0.0/12', '192.168.0.0/16', '127.0.0.0/8',
  '10.1.2.3', '::1', 'fe80::1', '*', '',
  // Malformed — each would be a bypass if read generously.
  '10.0.0.0/33', '10.0.0.0/-1', '10.0.0.0/abc', '10.0.0.0/', '/8',
  '10.0.0.256/8', '10.0.0/8', '10.0.0.0.0/8', 'notanaddress/8',
  '10.0.0.01/8', ' 10.0.0.0/8 ', '10.0.0.0 /8', '10.0.0.0/ 8',
  '10.0.0.0/08', '+10.0.0.0/8', '1e1.0.0.0/8',
] as const;

/** Addresses on each side of the boundaries above, plus the shapes a socket reports. */
const ADDRESSES = [
  '10.0.0.0', '10.0.0.1', '10.255.255.255', '11.0.0.0', '9.255.255.255',
  '172.15.255.255', '172.16.0.0', '172.31.255.255', '172.32.0.0',
  '192.168.0.1', '192.169.0.1', '127.0.0.1', '8.8.8.8',
  '::1', '::2', 'fe80::1', 'fe80::1%eth0', 'FE80::1',
  '::ffff:10.0.0.1', '::FFFF:10.0.0.1', '::ffff:8.8.8.8', '::ffff:notquad',
  '10.0.0.01', '010.0.0.1', '', ' 10.0.0.1 ',
] as const;

describe('CIDR rules — TypeScript vs Rust', () => {
  const available = nativeAvailable();

  it.skipIf(!available)('agrees on every address × rule in the corpus', () => {
    const native = loadNative();
    const disagreements: string[] = [];

    for (const address of ADDRESSES) {
      for (const rule of RULES) {
        const js = matchesRule(address, rule);
        const rust = native.cidrMatches(address, rule);
        if (js !== rust) {
          disagreements.push(`addr=${JSON.stringify(address)} rule=${JSON.stringify(rule)}: js=${js} rust=${rust}`);
        }
      }
    }

    expect(disagreements, disagreements.join('\n')).toEqual([]);
  });

  it.skipIf(!available)('agrees on address normalisation', () => {
    const native = loadNative();
    for (const address of ADDRESSES) {
      expect(native.normalizeAddress(address), address).toBe(normalizeAddress(address));
    }
  });

  it.skipIf(!available)('refuses every malformed rule in BOTH implementations', () => {
    // Not just "they agree" — they must agree on *false*. Two implementations
    // that both read `/33` as `/32` would agree perfectly and both be wrong.
    const native = loadNative();
    const malformed = ['10.0.0.0/33', '10.0.0.0/abc', '10.0.0.0/', '10.0.0.256/8', 'notanaddress/8'];
    for (const rule of malformed) {
      expect(matchesRule('10.1.2.3', rule), `js ${rule}`).toBe(false);
      expect(native.cidrMatches('10.1.2.3', rule), `rust ${rule}`).toBe(false);
    }
  });

  it.skipIf(!available)('agrees over a randomised corpus', () => {
    // Deterministic seed: a differential test that fails only sometimes is a
    // test nobody trusts, and a flake here reads as a security finding.
    const native = loadNative();
    let seed = 0x5eed_1234;
    const next = () => {
      seed = (seed * 1_103_515_245 + 12_345) & 0x7fff_ffff;
      return seed;
    };
    const octet = () => next() % 260; // deliberately overshoots 255

    const disagreements: string[] = [];
    for (let i = 0; i < 4000; i += 1) {
      const address = `${octet()}.${octet()}.${octet()}.${octet()}`;
      const rule = `${octet()}.${octet()}.${octet()}.${octet()}/${next() % 40}`;
      const js = matchesRule(address, rule);
      const rust = native.cidrMatches(address, rule);
      if (js !== rust) disagreements.push(`${address} vs ${rule}: js=${js} rust=${rust}`);
    }

    expect(disagreements.slice(0, 5), disagreements.join('\n')).toEqual([]);
  });
});
