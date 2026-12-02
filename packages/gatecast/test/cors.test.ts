/**
 * A route's `cors` (`docs/CORS.md`), on the JavaScript listener and the native
 * one (the hostname-list route served in Rust):
 * - a preflight is answered before authentication and never forwarded: with
 *   the CORS headers for an allowed origin, without them for any other;
 * - an allowed origin's responses carry the headers — ⚠ a 401 too, so the page
 *   can read it;
 * - without `cors` a preflight is an ordinary request: forwarded on an open
 *   route, refused on one requiring auth;
 * - a RegExp origin (TypeScript's; that route is handed over natively).
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { createServer, request as httpRequest, type Server } from 'node:http';
import { generateKeyPairSync, sign } from 'node:crypto';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { startServer, type StartServerResult } from '../src/server.js';
import { nativeAvailable } from '../src/native.js';
import { sessionAssemble, sessionSigningInput } from '../src/session-core.js';

const key = generateKeyPairSync('ed25519');
let backend: Server;
let forwarded = 0;
let dir: string;
const started: StartServerResult[] = [];

beforeAll(async () => {
  backend = createServer((req, res) => {
    forwarded += 1;
    req.resume();
    req.on('end', () => res.writeHead(200, { 'x-backend': 'yes' }).end('ok'));
  });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  dir = mkdtempSync(join(tmpdir(), 'gatecast-cors-'));
  writeFileSync(join(dir, 'a-api.js'), `export default { name: 'api', shouldHandle: '/api', backend: 'web', auth: 'signed',
    cors: { origins: ['site.test', '*.site.test'], credentials: true, exposeHeaders: ['x-backend'], maxAge: 600 } };`);
  writeFileSync(join(dir, 'b-plain.js'), `export default { name: 'plain', shouldHandle: '/plain', backend: 'web', auth: false };`);
  writeFileSync(join(dir, 'c-secured.js'), `export default { name: 'secured', shouldHandle: '/secured', backend: 'web', auth: 'signed' };`);
  writeFileSync(join(dir, 'd-pattern.js'), `export default { name: 'pattern', shouldHandle: '/pattern', backend: 'web', auth: false, cors: { origins: [/^https:\\/\\/[a-z]+\\.example$/] } };`);
});

afterAll(async () => {
  for (const s of started) await s.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  await new Promise<void>((r) => backend.close(() => r()));
  rmSync(dir, { recursive: true, force: true });
});

function token(): string {
  const now = Math.floor(Date.now() / 1000);
  const input = sessionSigningInput(undefined, ['gw'], 'alice', now, now + 120);
  return sessionAssemble(input, sign(null, Buffer.from(input), key.privateKey));
}

function send(server: StartServerResult, method: string, path: string, headers: Record<string, string> = {}): Promise<{ status: number; headers: Record<string, string | string[] | undefined> }> {
  return new Promise((resolve, reject) => {
    httpRequest({ host: '127.0.0.1', port: (server.server.address() as AddressInfo).port, method, path, agent: false, headers }, (res) => {
      res.resume();
      res.on('end', () => resolve({ status: res.statusCode!, headers: res.headers }));
    }).on('error', reject).end();
  });
}

const preflight = (origin: string) => ({ origin, 'access-control-request-method': 'POST', 'access-control-request-headers': 'content-type' });
const engines = nativeAvailable() ? (['javascript', 'native'] as const) : (['javascript'] as const);

describe.each(engines)('cors (%s listener)', (engine) => {
  let server: StartServerResult;

  beforeAll(async () => {
    const log = vi.spyOn(console, 'log');
    try {
      server = await startServer({
        port: 0, handlersDir: dir, backends: { web: `http://127.0.0.1:${(backend.address() as AddressInfo).port}` },
        authConfig: { signed: { keys: [key.publicKey.export({ format: 'jwk' })], audience: 'gw', userClaim: 'uid' } },
        logPrefix: `cors-${engine}`, ...(engine === 'native' ? { listener: { engine: 'native' as const } } : {}),
      });
      if (engine === 'native') expect(log.mock.calls.map((c) => String(c[0])).join('\n')).toMatch(/served in Rust: .*api/);
    } finally {
      log.mockRestore();
    }
    started.push(server);
  });

  it('⚠ a preflight is answered before authentication and never forwarded', async () => {
    const before = forwarded;
    const ok = await send(server, 'OPTIONS', '/api/x', preflight('https://app.site.test'));
    expect(ok.status).toBe(204);
    expect(ok.headers['access-control-allow-origin']).toBe('https://app.site.test');
    expect(ok.headers['access-control-allow-methods']).toBe('GET, HEAD, POST, PUT, PATCH, DELETE');
    expect(ok.headers['access-control-allow-headers']).toBe('content-type');
    expect(ok.headers['access-control-allow-credentials']).toBe('true');
    expect(ok.headers['access-control-max-age']).toBe('600');
    const refused = await send(server, 'OPTIONS', '/api/x', preflight('https://evil.test'));
    expect(refused.status).toBe(204);
    expect(refused.headers['access-control-allow-origin']).toBeUndefined();
    expect(forwarded).toBe(before);
  });

  it('an allowed origin\'s responses carry the headers — ⚠ a 401 included', async () => {
    const denied = await send(server, 'GET', '/api/x', { origin: 'https://site.test' });
    expect(denied.status).toBe(401);
    expect(denied.headers['access-control-allow-origin']).toBe('https://site.test');
    const ok = await send(server, 'GET', '/api/x', { origin: 'https://site.test', authorization: `Signed ${token()}` });
    expect(ok.status).toBe(200);
    expect(ok.headers['access-control-allow-origin']).toBe('https://site.test');
    expect(ok.headers['access-control-allow-credentials']).toBe('true');
    expect(ok.headers['access-control-expose-headers']).toBe('x-backend');
    expect(String(ok.headers.vary)).toMatch(/Origin/);
    const other = await send(server, 'GET', '/api/x', { origin: 'https://evil.test', authorization: `Signed ${token()}` });
    expect(other.status).toBe(200);
    expect(other.headers['access-control-allow-origin']).toBeUndefined();
  });

  it('without cors: a preflight is an ordinary request (forwarded if open, refused if auth is required)', async () => {
    const before = forwarded;
    expect((await send(server, 'OPTIONS', '/plain/x', preflight('https://site.test'))).status).toBe(200);
    expect(forwarded).toBe(before + 1);
    expect((await send(server, 'OPTIONS', '/secured/x', preflight('https://site.test'))).status).toBe(401);
  });

  it('a RegExp origin', async () => {
    expect((await send(server, 'OPTIONS', '/pattern/x', preflight('https://app.example'))).headers['access-control-allow-origin']).toBe('https://app.example');
    expect((await send(server, 'OPTIONS', '/pattern/x', preflight('https://app.example.evil'))).headers['access-control-allow-origin']).toBeUndefined();
  });
});
