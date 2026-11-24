/**
 * The `signed` auth method, TypeScript (`src/auth/plugins/signed.ts`, jose
 * underneath) against Rust (`gatecast_core::oidc::verify_signed`), over the
 * same jose-minted fixtures (`scripts/gen-signed-fixtures.mjs`). Both must
 * accept exactly the same tokens, as the same anonymous principal.
 */
import { describe, expect, it } from 'vitest';
import { createRequire } from 'node:module';
import { readFileSync } from 'node:fs';
import { verifySigned } from '../../src/auth/plugins/signed.js';
import { nativeAvailable } from '../../src/native.js';
import { rustSource, rustSourcesPresent } from '../support/rust-sources.js';

interface Fixture {
  now: number;
  policy: { audience: string; maxLifetimeSec: number; leewaySec: number };
  jwks: { keys: object[] };
  expected: Record<string, string>;
  tokens: Record<string, string>;
}
const F = JSON.parse(readFileSync(rustSource('crates/gatecast-core/tests/fixtures/signed.json'), 'utf8')) as Fixture;

const native = () => createRequire(import.meta.url)('@gatecast/native') as {
  signedVerify(token: string, jwks: string, audience: string, maxLifetime: number, leeway: number, now: number): string;
};

async function tsVerdict(token: string): Promise<string> {
  const r = await verifySigned(token, F.jwks, F.policy, F.now);
  return r.ok ? `ok:${r.principal.id}` : 'reject';
}

describe.runIf(rustSourcesPresent)('signed tokens (TypeScript)', () => {
  it('accepts exactly the expected tokens, as the anonymous principal', async () => {
    for (const [name, token] of Object.entries(F.tokens)) {
      expect(await tsVerdict(token), name).toBe(F.expected[name] ?? 'reject');
    }
  });
});

describe.runIf(rustSourcesPresent && nativeAvailable())('signed tokens — TypeScript vs Rust', () => {
  it('⚠ the same verdict for every fixture', async () => {
    for (const [name, token] of Object.entries(F.tokens)) {
      const rust = native().signedVerify(token, JSON.stringify(F.jwks), F.policy.audience,
        F.policy.maxLifetimeSec, F.policy.leewaySec, F.now);
      expect(rust.startsWith('ok:') ? rust : 'reject', name).toBe(await tsVerdict(token));
    }
  });
});
