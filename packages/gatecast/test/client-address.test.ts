/**
 * The client's address from trusted proxies' forwarding headers — the shared
 * corpus (`fixtures/client-address.json`), which Rust's
 * `crates/gatecast-core/tests/client_address.rs` holds to as well.
 */
import { describe, expect, it } from 'vitest';
import { readFileSync } from 'node:fs';
import { checkTrustedProxies, clientAddress, type ClientHeader } from '../src/client-address.js';
import { expandRules } from '../src/auth/net.js';

interface Case { name: string; peer: string | null; trusted: string[]; header: ClientHeader; values: string[]; expected: string | null }
const corpus = JSON.parse(readFileSync(new URL('./fixtures/client-address.json', import.meta.url), 'utf8')) as {
  cases: Case[];
  checkTrustedProxies: { valid: string[][]; invalid: string[][] };
};

describe('clientAddress', () => {
  it.each(corpus.cases)('$name', (c) => {
    expect(clientAddress(c.peer ?? undefined, expandRules(c.trusted), c.header, c.values) ?? null).toBe(c.expected);
  });
});

describe('checkTrustedProxies', () => {
  it.each(corpus.checkTrustedProxies.valid)('accepts %j', (...rules) => {
    expect(() => checkTrustedProxies(rules)).not.toThrow();
  });
  it.each(corpus.checkTrustedProxies.invalid)('⚠ refuses %j', (...rules) => {
    expect(() => checkTrustedProxies(rules)).toThrow(/trustedProxies/);
  });
});
