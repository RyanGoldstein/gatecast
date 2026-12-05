/**
 * `session.mint.claims` (docs/SESSION.md): the caller's verified claims copied
 * into the session token — `'all'` but the token's own identity and expiry, or
 * a list — and back out of it on the hosts that accept it, through `signed`
 * (`principal.claims`). Why: a host behind session tokens decides on the
 * caller's claims (fd-proxy asks fd-web-lambda about a document with the
 * caller's `tenant_id`), and the session token carried only `uid`. A token too
 * big for a cookie is refused at mint, not set and silently dropped.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createServer, request as httpRequest, type Server } from 'node:http';
import { generateKeyPairSync } from 'node:crypto';
import type { AddressInfo } from 'node:net';
import { startServer, type StartServerResult } from '../src/server.js';
import { copiedClaims, localEd25519Signer, MAX_SESSION_TOKEN_BYTES, resolveSession } from '../src/session.js';
import { verifySignedAny } from '../src/auth/plugins/signed.js';
import type { AuthPlugin } from '../src/auth/types.js';

const key = generateKeyPairSync('ed25519');
const jwk = key.publicKey.export({ format: 'jwk' }) as Record<string, unknown>;
const pem = key.privateKey.export({ format: 'pem', type: 'pkcs8' }) as string;

/** An identity provider's verified token, as the oidc method puts it on the principal. */
const IDP_CLAIMS = {
  iss: 'https://idp.example', aud: 'api://default', exp: 4_000_000_000, iat: 1_700_000_000, nbf: 1_700_000_000, jti: 'j1',
  sub: 'alice@example.com', uid: 'spoofed', tenant_id: 't-42', groups: ['editors'], data_share: true,
};
let bigClaim = '';
const idp: AuthPlugin = {
  name: 'idp',
  authenticate: (req) => req.headers['x-user'] === 'alice'
    ? { id: 'alice', claims: { ...IDP_CLAIMS, ...(bigClaim ? { big: bigClaim } : {}) } }
    : null,
};

let backend: Server;
const servers: StartServerResult[] = [];

beforeAll(async () => {
  backend = createServer((_req, res) => res.end('ok'));
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
});
afterAll(async () => {
  for (const s of servers) await s.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  await new Promise<void>((r) => backend.close(() => r()));
});

async function start(claims?: 'all' | string[]): Promise<StartServerResult> {
  const server = await startServer({
    port: 0, logPrefix: 'session-claims', handlersDir: false, hooks: { name: 'x', auth: false, backend: 'web' },
    backends: { web: `http://127.0.0.1:${(backend.address() as AddressInfo).port}` },
    authPlugins: [idp],
    session: { mint: { hosts: ['site.test'], auth: 'idp', audience: 'fd-proxy', sign: localEd25519Signer(pem), ...(claims ? { claims } : {}) } },
  });
  servers.push(server);
  return server;
}

function mint(server: StartServerResult): Promise<{ status: number; body: string }> {
  return new Promise((resolve, reject) => {
    httpRequest({ host: '127.0.0.1', port: (server.server.address() as AddressInfo).port, method: 'POST', path: '/_/session', headers: { host: 'site.test', 'x-user': 'alice' } }, (res) => {
      let body = '';
      res.on('data', (c: Buffer) => { body += c.toString(); });
      res.on('end', () => resolve({ status: res.statusCode!, body }));
    }).on('error', reject).end();
  });
}

const payloadOf = (token: string) => JSON.parse(Buffer.from(token.split('.')[1], 'base64url').toString()) as Record<string, unknown>;

describe('session.mint.claims', () => {
  it('⚠ all: every claim but iss, aud, exp, nbf, iat and jti; the session keeps its own aud, uid and times', async () => {
    const r = await mint(await start('all'));
    expect(r.status).toBe(200);
    const payload = payloadOf((JSON.parse(r.body) as { token: string }).token);
    expect(payload).toMatchObject({ aud: 'fd-proxy', uid: 'alice', sub: 'alice@example.com', tenant_id: 't-42', groups: ['editors'], data_share: true });
    for (const gone of ['iss', 'jti', 'nbf']) expect(payload).not.toHaveProperty(gone);
    expect(payload.exp as number).toBeLessThan(IDP_CLAIMS.exp);
    expect(payload.iat as number).toBeGreaterThan(IDP_CLAIMS.iat);
  });

  it('a list: only those', async () => {
    const payload = payloadOf((JSON.parse((await mint(await start(['tenant_id']))).body) as { token: string }).token);
    expect(Object.keys(payload).sort()).toEqual(['aud', 'exp', 'iat', 'tenant_id', 'uid']);
  });

  it('none by default: as before', async () => {
    const payload = payloadOf((JSON.parse((await mint(await start())).body) as { token: string }).token);
    expect(Object.keys(payload).sort()).toEqual(['aud', 'exp', 'iat', 'uid']);
  });

  it('⚠ the accepting host sees them: signed puts every claim but its audience and times on the principal', async () => {
    const token = (JSON.parse((await mint(await start('all'))).body) as { token: string }).token;
    const verified = await verifySignedAny(token, [jwk], { audience: 'fd-proxy', maxLifetimeSec: 900, leewaySec: 60, userClaim: 'uid' }, Math.floor(Date.now() / 1000));
    expect(verified.ok).toBe(true);
    if (!verified.ok) return;
    expect(verified.principal.id).toBe('alice');
    expect(verified.principal.claims).toMatchObject({ tenant_id: 't-42', groups: ['editors'], sub: 'alice@example.com', uid: 'alice', via: 'signed' });
    expect(verified.principal.claims).not.toHaveProperty('aud');
  });

  it('⚠ a token too big for a cookie is refused at mint (500), not set and dropped by the browser', async () => {
    bigClaim = 'x'.repeat(MAX_SESSION_TOKEN_BYTES);
    try {
      const r = await mint(await start('all'));
      expect(r.status).toBe(500);
      expect(r.body).toMatch(/too large/);
    } finally {
      bigClaim = '';
    }
  });

  it('refuses a bad option at start-up', () => {
    const base = { hosts: ['site.test'], auth: 'idp', audience: 'fd-proxy', sign: localEd25519Signer(pem) };
    expect(() => resolveSession({ mint: { ...base, claims: ['exp'] } })).toThrow(/exp is the token's own/);
    expect(() => resolveSession({ mint: { ...base, claims: ['uid'] } })).toThrow(/uid is the token's own/);
    expect(() => resolveSession({ mint: { ...base, claims: 'everything' as never } })).toThrow(/'all' or a list/);
  });

  it('copiedClaims', () => {
    expect(copiedClaims(undefined, 'all')).toBeUndefined();
    expect(copiedClaims({ a: 1 }, undefined)).toBeUndefined();
    expect(copiedClaims({ iss: 'x', exp: 1 }, 'all')).toBeUndefined();
    expect(copiedClaims({ a: 1, b: 2 }, ['b', 'c'])).toEqual({ b: 2 });
  });
});
