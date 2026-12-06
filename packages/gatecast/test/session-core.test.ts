/**
 * The session-handoff core against the shared corpus (`fixtures/session.json`),
 * which Rust's `crates/gatecast-core/tests/session.rs` runs too. Tokens are
 * signed with a fixed Ed25519 seed: the signature is deterministic, so both
 * runtimes must produce the same token byte for byte.
 */
import { describe, expect, it } from 'vitest';
import { readFileSync, writeFileSync } from 'node:fs';
import { createPrivateKey, sign } from 'node:crypto';
import * as s from '../src/session-core.js';

const FILE = new URL('./fixtures/session.json', import.meta.url);
interface Case { fn: string; args: unknown[]; expect?: unknown }
const corpus = JSON.parse(readFileSync(FILE, 'utf8')) as { about: string; cases: Case[] };

/** An Ed25519 private key from a 32-byte seed (PKCS#8 DER around it). */
const keyFromSeed = (seedHex: string) =>
  createPrivateKey({ key: Buffer.concat([Buffer.from('302e020100300506032b657004220420', 'hex'), Buffer.from(seedHex, 'hex')]), format: 'der', type: 'pkcs8' });

function run(c: Case): unknown {
  const a = c.args as never[];
  switch (c.fn) {
    case 'hostMatches': return s.hostMatches(a[0], a[1]);
    case 'route': return s.sessionRoute(a[0], a[1], a[2], a[3]);
    case 'originAllowed': return s.sessionOriginAllowed(a[0] ?? undefined, a[1]);
    case 'cors': return s.sessionCorsHeaders(a[0] ?? undefined, a[1]);
    case 'token': {
      const input = s.sessionSigningInput(a[0] ?? undefined, a[1], a[2], a[3], a[4], a[6]);
      return { signingInput: input, token: s.sessionAssemble(input, sign(null, Buffer.from(input), keyFromSeed(a[5]))) };
    }
    case 'mintBody': return s.sessionMintBody(a[0], a[1]);
    case 'setCookie': return s.sessionSetCookie(a[0], a[1], a[2]);
    case 'clearCookie': return s.sessionClearCookie(a[0]);
    case 'tokenFromBody': return s.sessionTokenFromBody(Buffer.from(a[0] as string, 'utf8')) ?? null;
    case 'cookieValue': return s.cookieValue(a[0], a[1]) ?? null;
    case 'stripCookie': return s.stripCookie(a[0], a[1]) ?? null;
    default: throw new Error(`unknown fn ${c.fn}`);
  }
}

if (process.env.SESSION_GOLDEN === 'write') {
  for (const c of corpus.cases) c.expect = run(c);
  writeFileSync(FILE, JSON.stringify(corpus, null, 1) + '\n');
}

describe('session handoff — the shared corpus', () => {
  it.each(corpus.cases.map((c, i) => [`${i} ${c.fn}`, c] as const))('%s', (_n, c) => {
    expect(c.expect, 'no expectation recorded (SESSION_GOLDEN=write)').toBeDefined();
    expect(run(c)).toEqual(c.expect);
  });
});
