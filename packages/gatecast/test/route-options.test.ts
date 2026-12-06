/**
 * A route's own `limits` and `session` (`docs/LIMITS.md`, `docs/SESSION.md`):
 * - a route's rate limit applies to that route only (on the native listener
 *   too, the route served in Rust);
 * - a route's connection cap counts connections opened on it;
 * - `<prefix>/session` is routed like any request: the matched route's
 *   `mint`/`accept` decides, by method (405 with what it serves); a route
 *   without one does not serve it;
 * - a wrong option refuses to start, naming the route.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { createServer, request as httpRequest, type Server } from 'node:http';
import { generateKeyPairSync } from 'node:crypto';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { WebSocket } from 'ws';
import { startServer, type StartServerOptions, type StartServerResult } from '../src/server.js';
import { nativeAvailable } from '../src/native.js';

const key = generateKeyPairSync('ed25519');
const pem = key.privateKey.export({ format: 'pem', type: 'pkcs8' }) as string;
const spki = key.publicKey.export({ format: 'der', type: 'spki' }).toString('base64');
const jwk = key.publicKey.export({ format: 'jwk' });
let backend: Server;
let dir: string;
let routes: string;
let base: StartServerOptions;
const started: StartServerResult[] = [];

beforeAll(async () => {
  backend = createServer((req, res) => { req.resume(); req.on('end', () => res.end('ok')); });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  dir = mkdtempSync(join(tmpdir(), 'gatecast-route-options-'));
  routes = join(dir, 'routes');
  mkdirSync(routes);
  writeFileSync(join(routes, 'a-limited.js'), `export default { name: 'limited', shouldHandle: '/limited', backend: 'web', auth: false,
    limits: { rate: [{ name: 'calls', count: 'requests', key: 'global', rate: '1/min', burst: 2 }] } };`);
  writeFileSync(join(routes, 'b-free.js'), `export default { name: 'free', shouldHandle: '/free', backend: 'web', auth: false };`);
  writeFileSync(join(routes, 'c-rooms.js'), `export default { name: 'rooms', shouldHandle: '/rooms', backend: 'web', auth: false, messaging: true,
    limits: { connections: { perKey: 1, key: 'global' } } };`);
  writeFileSync(join(routes, 'd-site.js'), `import { localEd25519Signer } from ${JSON.stringify(new URL('../src/session.ts', import.meta.url).pathname)};
    export default { name: 'site', shouldHandle: { host: 'site.test' }, backend: 'web', auth: false,
      limits: { rate: [{ name: 'mint', count: 'requests', key: 'ip', rate: '1/min', burst: 2 }] },
      session: { mint: { auth: 'internal', audience: 'apm', sign: localEd25519Signer(${JSON.stringify(pem)}) } } };`);
  writeFileSync(join(routes, 'e-apm.js'), `export default { name: 'apm', shouldHandle: { host: 'apm.test' }, backend: 'web',
    auth: { methods: ['signed'], required: false }, authConfig: undefined,
    session: { accept: { audience: 'apm', keys: [${JSON.stringify(spki)}], origins: ['https://site.test'] } } };`);
  base = {
    port: 0, handlersDir: routes, backends: { web: `http://127.0.0.1:${(backend.address() as AddressInfo).port}` },
    authConfig: { internal: { cidrs: '127.0.0.1/32' }, signed: { keys: [jwk], audience: 'apm', userClaim: 'uid', cookieName: '__Host-gatecast-session' } },
  };
});

afterAll(async () => {
  for (const s of started) await s.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  await new Promise<void>((r) => backend.close(() => r()));
  rmSync(dir, { recursive: true, force: true });
});

const portOf = (s: StartServerResult) => (s.server.address() as AddressInfo).port;

function send(server: StartServerResult, method: string, host: string, path: string, headers: Record<string, string> = {}, body?: string): Promise<{ status: number; headers: Record<string, string | string[] | undefined>; body: string }> {
  return new Promise((resolve, reject) => {
    const req = httpRequest({ host: '127.0.0.1', port: portOf(server), method, path, agent: false, headers: { host, ...headers } }, (res) => {
      let text = '';
      res.on('data', (c: Buffer) => { text += c.toString(); });
      res.on('end', () => resolve({ status: res.statusCode!, headers: res.headers, body: text }));
    });
    req.on('error', reject);
    req.end(body);
  });
}

const engines = nativeAvailable() ? (['javascript', 'native'] as const) : (['javascript'] as const);

describe.each(engines)('route options (%s listener)', (engine) => {
  let server: StartServerResult;

  beforeAll(async () => {
    const log = vi.spyOn(console, 'log');
    try {
      server = await startServer({ ...base, logPrefix: `route-options-${engine}`, ...(engine === 'native' ? { listener: { engine: 'native' as const } } : {}) });
      if (engine === 'native') expect(log.mock.calls.map((c) => String(c[0])).join('\n')).toMatch(/served in Rust: .*limited/);
    } finally {
      log.mockRestore();
    }
    started.push(server);
  });

  it('a route\'s rate limit applies to that route only', async () => {
    const statuses = [];
    for (let i = 0; i < 3; i++) statuses.push((await send(server, 'GET', 'x.test', '/limited/x')).status);
    expect(statuses).toEqual([200, 200, 429]);
    expect((await send(server, 'GET', 'x.test', '/free/x')).status).toBe(200);
  });

  it('a route\'s connection cap counts connections opened on it', async () => {
    const open = () => new Promise<WebSocket | number>((resolve) => {
      const ws = new WebSocket(`ws://127.0.0.1:${portOf(server)}/rooms`, 'gatecast.json.v1');
      ws.once('open', () => resolve(ws));
      ws.once('unexpected-response', (_q, r) => { r.resume(); resolve(r.statusCode!); });
      ws.once('error', () => undefined);
    });
    const first = await open();
    expect(first).toBeInstanceOf(WebSocket);
    expect(await open()).toBe(429);
    (first as WebSocket).close();
  });

  it('session: the route matched by host mints or accepts; the cookie then identifies the caller', async () => {
    const minted = await send(server, 'POST', 'site.test', '/_/session', { 'x-internal-principal': 'alice' });
    expect(minted.status).toBe(200);
    const { token } = JSON.parse(minted.body) as { token: string };
    const accepted = await send(server, 'PUT', 'apm.test', '/_/session', { 'content-type': 'application/json', origin: 'https://site.test' }, JSON.stringify({ token }));
    expect(accepted.status).toBe(204);
    expect(String(accepted.headers['set-cookie'])).toMatch(/^__Host-gatecast-session=/);
    // By method: the accepting route does not mint, the minting one does not accept.
    const wrong = await send(server, 'POST', 'apm.test', '/_/session');
    expect([wrong.status, wrong.headers.allow]).toEqual([405, 'PUT, DELETE, OPTIONS']);
    expect((await send(server, 'PUT', 'site.test', '/_/session')).headers.allow).toBe('POST');
    // A route with no session does not serve it.
    expect((await send(server, 'POST', 'x.test', '/_/session')).status).toBe(404);
    // ⚠ The minting route's request limit covers its session endpoint (burst 2:
    // the mint and the PUT-on-site above; this third one is refused).
    const limited = await send(server, 'POST', 'site.test', '/_/session', { 'x-internal-principal': 'alice' });
    expect([limited.status, Number(limited.headers['retry-after']) >= 1]).toEqual([429, true]);
  });
});

describe('route options at startup', () => {
  const bad = async (file: string, body: string) => {
    const at = join(dir, `bad-${Math.random().toString(36).slice(2)}`);
    mkdirSync(at);
    writeFileSync(join(at, file), `export default ${body};`);
    return startServer({ ...base, handlersDir: at, logPrefix: 'route-options-bad' });
  };
  it('⚠ refuses a wrong limit, naming the route', async () => {
    await expect(bad('r.js', `{ name: 'r', shouldHandle: '/r', backend: 'web', auth: false, limits: { rate: [{ name: 'x', count: 'requests', key: 'ip', rate: '1/day' }] } }`)).rejects.toThrow(/route "r".*rate/);
    await expect(bad('r.js', `{ name: 'r', shouldHandle: '/r', backend: 'web', auth: false, limits: { rate: [{ name: 'x', count: 'requests', key: 'ip', rate: '1/s', routes: ['other'] }] } }`)).rejects.toThrow(/route "r".*routes/);
    await expect(bad('r.js', `{ name: 'r', shouldHandle: '/r', backend: 'web', auth: false, limits: { conections: {} } }`)).rejects.toThrow(/route "r".*unknown field/);
  });
});
