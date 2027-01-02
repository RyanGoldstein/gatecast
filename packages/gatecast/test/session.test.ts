/**
 * The session handoff end to end (docs/SESSION.md): mint on the main site,
 * accept on a target host, the cookie identifying the caller on that host's
 * route through `signed` — and the backend never seeing it. Every refusal:
 * wrong method (405 + Allow), no caller (401), bad or expired or forged token
 * (401), wrong audience (403), origin not allowed (403), wrong type (415),
 * too big (413), and a trusted surface refused at startup.
 *
 * Every case runs on the JavaScript listener AND the native one: there the
 * session path is handed over (the signer is a JavaScript callback) while the
 * `signed` route, cookie and stripping included, is served in Rust.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { createServer, request as httpRequest, type IncomingMessage, type Server } from 'node:http';
import { generateKeyPairSync, sign } from 'node:crypto';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { startServer, type StartServerOptions, type StartServerResult } from '../src/server.js';
import { nativeAvailable } from '../src/native.js';
import { localEd25519Signer } from '../src/session.js';
import { sessionAssemble, sessionSigningInput } from '../src/session-core.js';

const COOKIE = '__Host-gatecast-session';
const key = generateKeyPairSync('ed25519');
const other = generateKeyPairSync('ed25519');
const spki = key.publicKey.export({ format: 'der', type: 'spki' }).toString('base64');
const jwk = key.publicKey.export({ format: 'jwk' });

let backend: Server;
let dir: string;
const seen: { principal?: string; cookie?: string }[] = [];

beforeAll(async () => {
  backend = createServer((req, res) => {
    seen.push({ principal: req.headers['proxy-principal-id'] as string | undefined, cookie: req.headers.cookie });
    req.resume();
    res.end('ok');
  });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  // A catch-all route: the session path must still reach the endpoint.
  dir = mkdtempSync(join(tmpdir(), 'gatecast-session-'));
  writeFileSync(join(dir, 'apm.js'), `export default { name: 'apm', shouldHandle: '/', backend: 'web', auth: 'signed' };`);
});

afterAll(async () => {
  await new Promise<void>((r) => backend.close(() => r()));
  rmSync(dir, { recursive: true, force: true });
});

const options = (): StartServerOptions => ({
  port: 0,
  handlersDir: dir,
  backends: { web: `http://127.0.0.1:${(backend.address() as AddressInfo).port}` },
  authConfig: {
    internal: { cidrs: '127.0.0.1/32' },
    signed: { keys: [jwk], audience: 'apm', userClaim: 'uid', cookieName: COOKIE, maxLifetimeSec: 900 },
  },
  session: {
    mint: { hosts: ['site.test'], auth: 'internal', audience: 'apm', keyId: 'k1', sign: localEd25519Signer(key.privateKey.export({ format: 'pem', type: 'pkcs8' }) as string) },
    accept: { hosts: ['apm.test'], audience: 'apm', keys: [spki], origins: ['https://site.test'] },
  },
});

interface Reply { status: number; headers: IncomingMessage['headers']; body: string }

let port: number;

function send(method: string, host: string, path: string, headers: Record<string, string> = {}, body?: string, address = '127.0.0.1'): Promise<Reply> {
  return new Promise((resolve, reject) => {
    const req = httpRequest({ host: address, port, method, path, headers: { host, ...headers } }, (res) => {
      let text = '';
      res.on('data', (c: Buffer) => { text += c.toString(); });
      res.on('end', () => resolve({ status: res.statusCode!, headers: res.headers, body: text }));
    });
    req.on('error', reject);
    if (body !== undefined) req.write(body);
    req.end();
  });
}

const put = (token: string, headers: Record<string, string> = {}) =>
  send('PUT', 'apm.test', '/_/session', { 'content-type': 'application/json', origin: 'https://site.test', ...headers }, JSON.stringify({ token }));

function signedToken(aud: string[], exp: number, iat = exp - 900, signer = key.privateKey): string {
  const input = sessionSigningInput('k1', aud, 'alice', iat, exp);
  return sessionAssemble(input, sign(null, Buffer.from(input), signer));
}
const now = () => Math.floor(Date.now() / 1000);

const engines = nativeAvailable() ? (['javascript', 'native'] as const) : (['javascript'] as const);

describe.each(engines)('session handoff (%s listener)', (engine) => {
  let server: StartServerResult;
  let token: string;

  beforeAll(async () => {
    const log = vi.spyOn(console, 'log');
    try {
      server = await startServer({ ...options(), logPrefix: `session-${engine}`, ...(engine === 'native' ? { listener: { engine: 'native' } } : {}) });
      if (engine === 'native') {
        const line = log.mock.calls.map((c) => String(c[0])).find((l) => l.includes('served in Rust')) ?? '';
        expect(line).toMatch(/served in Rust: .*apm/);
      }
    } finally {
      log.mockRestore();
    }
    port = (server.server.address() as AddressInfo).port;
  });

  afterAll(async () => {
    await server?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  });

  it('mints for the authenticated caller: { token, expiresAt }, no-store', async () => {
    const r = await send('POST', 'site.test', '/_/session', { 'x-internal-principal': 'alice' });
    expect(r.status).toBe(200);
    expect(r.headers['cache-control']).toBe('no-store');
    const body = JSON.parse(r.body) as { token: string; expiresAt: number };
    token = body.token;
    const payload = JSON.parse(Buffer.from(token.split('.')[1], 'base64url').toString()) as Record<string, unknown>;
    expect(payload).toMatchObject({ aud: 'apm', uid: 'alice' });
    expect(body.expiresAt).toBe((payload.exp as number) * 1000);
  });

  it('⚠ mints for no one it cannot authenticate (401)', async () => {
    expect((await send('POST', 'site.test', '/_/session', { 'x-internal-principal': 'alice' }, undefined, '::1')).status).toBe(401);
  });

  it('wrong method: 405 with Allow, per host', async () => {
    const a = await send('PUT', 'site.test', '/_/session');
    expect([a.status, a.headers.allow]).toEqual([405, 'POST']);
    const b = await send('POST', 'apm.test', '/_/session');
    expect([b.status, b.headers.allow]).toEqual([405, 'PUT, DELETE, OPTIONS']);
    expect((await send('POST', 'other.test', '/_/session')).status).toBe(404);
  });

  it('accepts: a host-only HttpOnly Secure SameSite=Strict cookie, CORS for the site', async () => {
    const r = await put(token);
    expect(r.status).toBe(204);
    expect(r.headers['set-cookie']?.[0]).toMatch(new RegExp(`^${COOKIE}=${token.replace(/\./g, '\\.')}; Path=/; HttpOnly; Secure; SameSite=Strict; Max-Age=\\d+$`));
    expect(r.headers['access-control-allow-origin']).toBe('https://site.test');
    expect(r.headers['access-control-allow-credentials']).toBe('true');
  });

  it('the preflight, and clearing at sign-out', async () => {
    const p = await send('OPTIONS', 'apm.test', '/_/session', { origin: 'https://site.test', 'access-control-request-method': 'PUT' });
    expect([p.status, p.headers['access-control-allow-methods']]).toEqual([204, 'PUT, DELETE']);
    const d = await send('DELETE', 'apm.test', '/_/session', { origin: 'https://site.test' });
    expect([d.status, d.headers['set-cookie']?.[0]]).toEqual([204, `${COOKIE}=; Path=/; HttpOnly; Secure; SameSite=Strict; Max-Age=0`]);
  });

  it('⚠ refuses: another origin (403), another audience (403), expired, forged, malformed (401), wrong type (415), too big (413)', async () => {
    expect((await put(token, { origin: 'https://evil.example' })).status).toBe(403);
    expect((await put(signedToken(['metrics'], now() + 600))).status).toBe(403);
    expect((await put(signedToken(['apm'], now() - 120))).status).toBe(401);
    expect((await put(signedToken(['apm'], now() + 600, undefined, other.privateKey))).status).toBe(401);
    expect((await put('not.a.token')).status).toBe(401);
    expect((await send('PUT', 'apm.test', '/_/session', { 'content-type': 'text/plain', origin: 'https://site.test' }, token)).status).toBe(415);
    expect((await send('PUT', 'apm.test', '/_/session', { 'content-type': 'application/json' }, JSON.stringify({ token: 'x'.repeat(5000) }))).status).toBe(413);
  });

  it('⚠ the cookie identifies the caller on the route, and the backend never sees it', async () => {
    seen.length = 0;
    const ok = await send('GET', 'apm.test', '/intake', { cookie: `a=1; ${COOKIE}=${token}; b=2` });
    expect(ok.status).toBe(200);
    expect(seen.at(-1)).toEqual({ principal: 'alice', cookie: 'a=1; b=2' });
    expect((await send('GET', 'apm.test', '/intake', { cookie: 'a=1' })).status).toBe(401);
  });

  it('⚠ is refused on a trusted surface at startup', async () => {
    await expect(startServer({
      port: 0, logPrefix: 'session-trusted', handlersDir: false, hooks: { name: 'x', auth: false }, backends: { default: 'http://127.0.0.1:9' },
      surfaces: { main: { proxy: true, trusted: true } },
      session: { accept: { hosts: ['a.test'], audience: 'a', keys: [spki] } },
    })).rejects.toThrow(/trusted/);
  });
});

describe('anonymous tokens (mint auth optional or false)', () => {
  const uidOf = (body: string) => (JSON.parse(Buffer.from((JSON.parse(body) as { token: string }).token.split('.')[1], 'base64url').toString()) as { uid: string }).uid;

  it('optional: a verified caller is named, anyone else gets anonymous:<uuid>; false: always anonymous', async () => {
    const backendPort = (backend.address() as AddressInfo).port;
    const start = (auth: unknown) => startServer({
      port: 0, logPrefix: 'session-anon', handlersDir: false, hooks: { name: 'x', auth: false, backend: 'web' },
      backends: { web: `http://127.0.0.1:${backendPort}` }, authConfig: { internal: { cidrs: '127.0.0.1/32' } },
      session: { mint: { hosts: ['site.test'], auth: auth as never, audience: 'apm', sign: localEd25519Signer(key.privateKey.export({ format: 'pem', type: 'pkcs8' }) as string) } },
    });
    const optional = await start({ methods: ['internal'], required: false });
    const never = await start(false);
    try {
      const mint = (s: StartServerResult, headers: Record<string, string>, address?: string) => new Promise<{ status: number; body: string }>((resolve, reject) => {
        httpRequest({ host: address ?? '127.0.0.1', port: (s.server.address() as AddressInfo).port, method: 'POST', path: '/_/session', headers: { host: 'site.test', ...headers } }, (res) => {
          let body = '';
          res.on('data', (c: Buffer) => { body += c.toString(); });
          res.on('end', () => resolve({ status: res.statusCode!, body }));
        }).on('error', reject).end();
      });
      const named = await mint(optional, { 'x-internal-principal': 'alice' });
      expect([named.status, uidOf(named.body)]).toEqual([200, 'alice']);
      const outside = await mint(optional, { 'x-internal-principal': 'alice' }, '::1');
      expect(outside.status).toBe(200);
      expect(uidOf(outside.body)).toMatch(/^anonymous:[0-9a-f-]{36}$/);
      const anyone = await mint(never, { 'x-internal-principal': 'alice' });
      expect(uidOf(anyone.body)).toMatch(/^anonymous:/);
    } finally {
      await optional.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
      await never.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    }
  });

  it('⚠ a signer that fails (a KMS call, say) answers 503 and logs why, never a token (⇄ Rust)', async () => {
    const errors = vi.spyOn(console, 'error').mockImplementation(() => {});
    const s = await startServer({
      port: 0, logPrefix: 'session-signfail', handlersDir: false, hooks: { name: 'x', auth: false, backend: 'web' },
      backends: { web: `http://127.0.0.1:${(backend.address() as AddressInfo).port}` },
      session: { mint: { hosts: ['site.test'], auth: false, audience: 'apm', sign: async () => { throw new Error('KMS Sign: HTTP 400 AccessDeniedException'); } } },
    });
    try {
      const reply = await new Promise<{ status: number; body: string }>((resolve, reject) => {
        httpRequest({ host: '127.0.0.1', port: (s.server.address() as AddressInfo).port, method: 'POST', path: '/_/session', headers: { host: 'site.test' } }, (res) => {
          let body = '';
          res.on('data', (c: Buffer) => { body += c.toString(); });
          res.on('end', () => resolve({ status: res.statusCode!, body }));
        }).on('error', reject).end();
      });
      expect(reply).toEqual({ status: 503, body: JSON.stringify({ error: 'Service unavailable' }) });
      expect(errors.mock.calls.map((c) => String(c[0])).join('\n')).toContain('session: signing failed: KMS Sign: HTTP 400 AccessDeniedException');
    } finally {
      errors.mockRestore();
      await s.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    }
  });

  it('⚠ a missing mint auth still refuses to start', async () => {
    await expect(startServer({
      port: 0, logPrefix: 'session-noauth', handlersDir: false, hooks: { name: 'x', auth: false }, backends: { default: 'http://127.0.0.1:9' },
      session: { mint: { hosts: ['s.test'], audience: 'a', sign: () => new Uint8Array(64) } as never },
    })).rejects.toThrow(/mint.auth is required/);
  });
});
