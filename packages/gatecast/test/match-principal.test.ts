import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { createServer, request as httpReq, IncomingMessage, Server } from 'node:http';
import { mkdtemp, writeFile, mkdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { startServer, type StartServerResult } from '../src/server.js';
import type { AuthPlugin } from '../src/auth/types.js';

/** Counts verifications, so memoisation is observable rather than assumed. */
let verifications = 0;

/** Identity provider A: `Bearer <id>:<tier>`. */
const tokenPlugin: AuthPlugin = {
  name: 'token',
  canActivate: () => true,
  authenticate: (req) => {
    const auth = req.headers['authorization'];
    if (typeof auth !== 'string' || !auth.startsWith('Bearer ')) return null;
    const [id, tier] = auth.slice(7).split(':');
    if (!id || id === 'forged') return null;   // verification failure
    verifications += 1;
    return { id, claims: { tier } };
  },
};

/**
 * Identity provider B, reading a different header entirely.
 *
 * Its presence is the point: two routes on one path authenticated by DIFFERENT
 * schemes is exactly what a single deployment-wide routing identity could not
 * express, and what asking each candidate with its own `auth` does.
 */
const partnerPlugin: AuthPlugin = {
  name: 'partner',
  canActivate: () => true,
  authenticate: (req) => {
    const key = req.headers['x-partner-key'];
    if (typeof key !== 'string' || !key.startsWith('partner-')) return null;
    verifications += 1;
    return { id: key, claims: { tier: 'partner' } };
  },
};

function get(port: number, path: string, headers: Record<string, string> = {}) {
  return new Promise<{ statusCode: number; body: string }>((resolve, reject) => {
    httpReq({ hostname: '127.0.0.1', port, path, headers }, (res) => {
      const chunks: Buffer[] = [];
      res.on('data', (c: Buffer) => chunks.push(c));
      res.on('end', () => resolve({
        statusCode: res.statusCode ?? 0, body: Buffer.concat(chunks).toString(),
      }));
    }).on('error', reject).end();
  });
}

let enterprise: Server;
let standard: Server;
let proxy: StartServerResult;
let port: number;
let root: string;

beforeAll(async () => {
  enterprise = createServer((_q, r) => r.writeHead(200).end('enterprise'));
  standard = createServer((_q, r) => r.writeHead(200).end('standard'));
  await new Promise<void>((r) => enterprise.listen(0, '127.0.0.1', r));
  await new Promise<void>((r) => standard.listen(0, '127.0.0.1', r));
  const ePort = (enterprise.address() as { port: number }).port;
  const sPort = (standard.address() as { port: number }).port;

  // Two routes on the SAME path, separated only by who is asking.
  root = await mkdtemp(join(tmpdir(), 'claims-routing-'));
  const handlersDir = join(root, 'handlers');
  await mkdir(handlersDir, { recursive: true });
  // All three match the SAME path in phase 1; only phase 2 separates them, and
  // the partner route is authenticated by a different provider than the others.
  await writeFile(join(handlersDir, 'a-partner.js'),
    `export default {
       backend: 'enterprise',
       shouldHandle: '/',
       auth: 'partner',
       matchPrincipal: ({ principal }) => principal?.claims?.tier === 'partner',
     };`);
  await writeFile(join(handlersDir, 'b-enterprise.js'),
    `export default {
       backend: 'enterprise',
       shouldHandle: '/',
       auth: 'token',
       matchPrincipal: ({ principal }) => principal?.claims?.tier === 'enterprise',
     };`);
  await writeFile(join(handlersDir, 'c-standard.js'),
    `export default {
       backend: 'standard',
       shouldHandle: '/',
       auth: 'token',
       matchPrincipal: ({ principal }) => principal?.claims?.tier === 'standard',
     };`);

  proxy = await startServer({
    port: 0,
    logPrefix: 'claims-routing',
    handlersDir,
    builtinPlugins: false,
    authPlugins: [tokenPlugin, partnerPlugin],
    auth: 'token',
    backends: {
      enterprise: `http://127.0.0.1:${ePort}`,
      standard: `http://127.0.0.1:${sPort}`,
    },
  });
  port = (proxy.server.address() as { port: number }).port;
});

afterAll(async () => {
  await new Promise<void>((r) => proxy.server.close(() => r()));
  await new Promise<void>((r) => enterprise.close(() => r()));
  await new Promise<void>((r) => standard.close(() => r()));
  await rm(root, { recursive: true, force: true });
});

describe('two-phase route matching', () => {
  it('resolves a claim-conditioned route by who is asking', async () => {
    expect((await get(port, '/', { authorization: 'Bearer alice:enterprise' })).body).toBe('enterprise');
    expect((await get(port, '/', { authorization: 'Bearer bob:standard' })).body).toBe('standard');
  });

  it('routes a caller whose identity comes from a DIFFERENT provider', async () => {
    // The case a deployment-wide routing identity could not express: this route
    // names `partner`, its neighbours name `token`, and each candidate is asked
    // with the scheme it declared.
    expect((await get(port, '/', { 'x-partner-key': 'partner-acme' })).body).toBe('enterprise');
  });

  it('falls through to the fallback when no condition holds', async () => {
    // An unauthenticated caller must not drop into whichever route is listed
    // first — every condition simply fails to hold.
    expect((await get(port, '/')).statusCode).toBe(404);
  });

  it('does not let a rejected credential pick a route', async () => {
    // Conditions are evaluated on VERIFIED claims. Matching on a decoded token
    // would let the caller choose their own route.
    expect((await get(port, '/', { authorization: 'Bearer forged:enterprise' })).statusCode).toBe(404);
  });

  it('authenticates the caller exactly ONCE for the whole request', async () => {
    // Three candidates, two of them naming `token`, then the auth gate admitting
    // the winner — and one verification covers all of it.
    //
    // The memo lives on the request and is keyed by the whole question (scheme,
    // authConfig, surface, trust, request kind), so the gate reuses the router's
    // answer only when it is asking something identical. An AUTH_PATHS rule that
    // overrides the scheme, or a different surface, is a different key and
    // authenticates properly.
    verifications = 0;
    await get(port, '/', { authorization: 'Bearer bob:standard' });
    expect(verifications).toBe(1);
  });

  it('costs no authentication at all when nothing conditions on claims', async () => {
    verifications = 0;
    expect((await get(port, '/unrouted')).statusCode).toBe(404);
    expect(verifications).toBe(0);
  });
});

describe('the request-scoped auth memo', () => {
  const conn = (over: Record<string, unknown> = {}) =>
    ({ encrypted: false, surface: 'main', trusted: false, kind: 'http', ...over }) as never;

  it('answers one question once, sharing a concurrent ask', async () => {
    const { authKey, rememberAuth } = await import('../src/auth/memo.js');
    const req = {} as IncomingMessage;
    let calls = 0;
    const ask = () => rememberAuth(req, authKey('oidc', undefined, conn()), async () => {
      calls += 1;
      return { ok: true, principal: { id: 'alice' } };
    });
    await Promise.all([ask(), ask(), ask()]);
    expect(calls).toBe(1);
  });

  it('does NOT share between different schemes', async () => {
    const { authKey } = await import('../src/auth/memo.js');
    expect(authKey('oidc', undefined, conn())).not.toBe(authKey('mtls', undefined, conn()));
  });

  it('does NOT share between routes configuring the same scheme differently', async () => {
    // Two routes both naming `oidc` with different audiences: sharing would
    // accept a token the second was configured to reject.
    const { authKey } = await import('../src/auth/memo.js');
    expect(authKey('oidc', { oidc: { audience: 'a' } }, conn()))
      .not.toBe(authKey('oidc', { oidc: { audience: 'b' } }, conn()));
  });

  it('does NOT share across surface, trust or request kind', async () => {
    // Provenance plugins authenticate on exactly these: the `internal` plugin
    // admits a caller BECAUSE the surface is trusted, so reusing an untrusted
    // answer on a trusted surface would be an authentication bypass.
    const { authKey } = await import('../src/auth/memo.js');
    const base = authKey('internal', undefined, conn());
    expect(authKey('internal', undefined, conn({ trusted: true }))).not.toBe(base);
    expect(authKey('internal', undefined, conn({ surface: 'internal' }))).not.toBe(base);
    expect(authKey('internal', undefined, conn({ kind: 'ws' }))).not.toBe(base);
  });

  it('does not cache a failure, so a transient outage is retried', async () => {
    const { authKey, rememberAuth } = await import('../src/auth/memo.js');
    const req = {} as IncomingMessage;
    const key = authKey('oidc', undefined, conn());
    await expect(rememberAuth(req, key, () => Promise.reject(new Error('down')))).rejects.toThrow();
    await expect(rememberAuth(req, key, async () => ({ ok: true, principal: { id: 'a' } })))
      .resolves.toMatchObject({ ok: true });
  });
});
