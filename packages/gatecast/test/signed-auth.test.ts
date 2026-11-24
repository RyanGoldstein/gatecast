import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { createServer, Server, IncomingHttpHeaders } from 'node:http';
import { mkdtemp, writeFile, mkdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { SignJWT, generateKeyPair, exportJWK } from 'jose';
import { startServer, type StartServerResult } from '../src/server.js';
import { DEFAULT_PRINCIPAL_HEADER } from '../src/principal-header.js';

/**
 * The `signed` method end to end — application-minted EdDSA tokens through
 * startServer. The Rust twin is `crates/gatecast-proxy/tests/authenticated.rs`
 * (`SIGNED_*`); the decision itself is pinned by
 * `test/conformance/signed.conformance.test.ts`.
 */
let backend: Server;
let proxy: StartServerResult;
let port: number;
let root: string;
const seen: IncomingHttpHeaders[] = [];
let privateKey: CryptoKey;

async function token(lifetime: number, aud = 'gateway'): Promise<string> {
  const now = Math.floor(Date.now() / 1000);
  return new SignJWT({ sub: 'page:/pricing' })
    .setProtectedHeader({ alg: 'EdDSA', kid: 'test-ed' })
    .setAudience(aud).setIssuedAt(now).setExpirationTime(now + lifetime)
    .sign(privateKey);
}

beforeAll(async () => {
  const pair = await generateKeyPair('EdDSA', { crv: 'Ed25519' });
  privateKey = pair.privateKey as CryptoKey;
  const jwk = { ...(await exportJWK(pair.publicKey)), kid: 'test-ed', alg: 'EdDSA' };

  backend = createServer((req, res) => { seen.push(req.headers); res.end('ok'); });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  const backendPort = (backend.address() as { port: number }).port;

  root = await mkdtemp(join(tmpdir(), 'signed-auth-'));
  const handlersDir = join(root, 'handlers');
  await mkdir(handlersDir, { recursive: true });
  await writeFile(join(handlersDir, 'telemetry.js'), `export default { shouldHandle: '/', backend: 'collector', auth: 'signed' };`);

  proxy = await startServer({
    port: 0,
    logPrefix: 'signed-auth',
    handlersDir,
    backends: { collector: `http://127.0.0.1:${backendPort}` },
    authConfig: { signed: { keys: [jwk], audience: 'gateway', leewaySec: 5 } },
  });
  port = (proxy.server.address() as { port: number }).port;
});

afterAll(async () => {
  await new Promise<void>((r) => proxy.server.close(() => r()));
  await new Promise<void>((r) => backend.close(() => r()));
  await rm(root, { recursive: true, force: true });
});

async function send(authorization?: string): Promise<{ status: number; principal: unknown }> {
  const before = seen.length;
  const res = await fetch(`http://127.0.0.1:${port}/v1/traces`, {
    method: 'POST', body: '{}', headers: authorization ? { authorization } : {},
  });
  await res.text();
  return { status: res.status, principal: seen.length > before ? seen[seen.length - 1][DEFAULT_PRINCIPAL_HEADER] : 'NOT FORWARDED' };
}

describe('the signed method', () => {
  it('admits a valid token as the ANONYMOUS principal', async () => {
    expect(await send(`Signed ${await token(300)}`)).toEqual({ status: 200, principal: 'anonymous:gateway' });
  });

  it('refuses no token, a long-lived one, another audience, and a Bearer', async () => {
    for (const auth of [undefined, `Signed ${await token(3600)}`, `Signed ${await token(300, 'elsewhere')}`, `Bearer ${await token(300)}`]) {
      const r = await send(auth);
      expect(r.principal, String(auth).slice(0, 12)).toBe('NOT FORWARDED');
      // 403 here; the Rust pipeline answers 401 (and 503 when keys are unreachable) —
      // an existing divergence on every required method, in ROADMAP for a decision.
      expect(r.status, String(auth).slice(0, 12)).toBe(403);
    }
  });
});
