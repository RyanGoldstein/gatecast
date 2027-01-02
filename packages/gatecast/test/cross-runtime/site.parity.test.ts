/**
 * The site presets, a route's allow lists and the version stamp on every
 * runtime: a TypeScript server (handler files) and `gatecast-server` (its
 * JSON, when built) with the same configuration — one session shared by a
 * minting route and a browser route, a mount, an allow-listed route — and
 * the same requests, compared by reply and by what the BACKEND received.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createServer, request as httpRequest, type Server } from 'node:http';
import { spawn, type ChildProcess } from 'node:child_process';
import { generateKeyPairSync } from 'node:crypto';
import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createServer as createNetServer, type AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { startServer, type StartServerResult } from '../../src/server.js';

const RUST_BIN = new URL('../../../../target/debug/gatecast-server', import.meta.url).pathname;

const key = generateKeyPairSync('ed25519');
const pem = key.privateKey.export({ format: 'pem', type: 'pkcs8' }) as string;
const spki = key.publicKey.export({ format: 'der', type: 'spki' }).toString('base64');
const SITE = { origins: ['https://app.test'] };
const INTAKE = { allowPaths: ['=/intake/v2/events', '/intake/config'], allowMethods: ['POST'] };

let dir: string;
let backend: Server;
const seen = new Map<string, string>();

function freePort(): Promise<number> {
  return new Promise((resolve) => {
    const s = createNetServer();
    s.listen(0, '127.0.0.1', () => { const p = (s.address() as AddressInfo).port; s.close(() => resolve(p)); });
  });
}

beforeAll(async () => {
  dir = mkdtempSync(join(tmpdir(), 'gatecast-site-parity-'));
  writeFileSync(join(dir, 'session.pem'), pem);
  backend = createServer((req, res) => {
    seen.set(String(req.headers['x-case']), `${req.method} ${req.url}`);
    req.resume();
    req.on('end', () => res.end('ok'));
  });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
});

afterAll(async () => {
  await new Promise<void>((r) => backend.close(() => r()));
  rmSync(dir, { recursive: true, force: true });
});

interface Target { port: number; stop(): Promise<void> }

async function typescript(): Promise<Target> {
  const routes = join(dir, 'routes');
  mkdirSync(routes, { recursive: true });
  const session = new URL('../../src/session.ts', import.meta.url).pathname;
  writeFileSync(join(routes, 'a-apm.js'), `export default { name: 'apm', shouldHandle: { host: 'apm.test' }, backend: 'web', browser: true, mount: '/_/apm' };`);
  writeFileSync(join(routes, 'b-intake.js'), `export default { name: 'intake', shouldHandle: '/intake', backend: 'web', auth: false, ...${JSON.stringify(INTAKE)} };`);
  writeFileSync(join(routes, 'z-mint.js'), `export default { name: 'mint', sessionMint: true };`);
  const { localEd25519Signer } = await import(session);
  const server: StartServerResult = await startServer({
    port: 0, logPrefix: 'site-parity', handlersDir: routes,
    backends: { web: `http://127.0.0.1:${(backend.address() as AddressInfo).port}` },
    site: SITE, version: '1.2.3', versionHeader: 'x-build-version',
    session: {
      mint: { auth: false, audience: 'apm', sign: localEd25519Signer(pem) },
      accept: { audience: 'apm', keys: [spki] },
    },
  });
  return { port: (server.server.address() as AddressInfo).port, stop: () => server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }) };
}

async function rust(): Promise<Target> {
  const port = await freePort();
  const config = join(dir, 'gatecast-server.json');
  const web = `127.0.0.1:${(backend.address() as AddressInfo).port}`;
  writeFileSync(config, JSON.stringify({
    port, backend: web, backends: { web },
    site: SITE, version: '1.2.3', versionHeader: 'x-build-version',
    session: {
      mint: { auth: false, audience: 'apm', privateKeyFile: join(dir, 'session.pem') },
      accept: { audience: 'apm', keys: [spki] },
    },
    routes: [
      { name: 'apm', host: 'apm.test', backend: 'web', browser: true, mount: '/_/apm' },
      { name: 'intake', path: '/intake', backend: 'web', auth: false, ...INTAKE },
      { name: 'mint', sessionMint: true },
    ],
  }));
  const child: ChildProcess = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
  let err = '';
  child.stderr!.on('data', (c: Buffer) => { err += c.toString(); });
  await new Promise<void>((resolve, reject) => {
    const t = setTimeout(() => reject(new Error(`gatecast-server did not start: ${err}`)), 10_000);
    child.stdout!.on('data', (c: Buffer) => { if (c.toString().includes('listening on tcp')) { clearTimeout(t); resolve(); } });
    child.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}: ${err}`)));
  });
  return { port, stop: async () => { child.kill(); } };
}

function send(port: number, id: string, method: string, host: string, path: string, headers: Record<string, string> = {}, body?: string) {
  return new Promise<{ status: number; headers: Record<string, string | string[] | undefined>; body: string }>((resolve, reject) => {
    const req = httpRequest({ host: '127.0.0.1', port, method, path, agent: false, headers: { host, 'x-case': id, ...headers } }, (res) => {
      let text = '';
      res.on('data', (c: Buffer) => { text += c.toString(); });
      res.on('end', () => resolve({ status: res.statusCode!, headers: res.headers, body: text }));
    });
    req.on('error', reject);
    req.end(body);
  });
}

async function transcript(port: number, label: string) {
  const out: Record<string, unknown> = {};
  let n = 0;
  const step = async (name: string, method: string, host: string, path: string, headers: Record<string, string> = {}, body?: string) => {
    const id = `${label}:${n++}`;
    const res = await send(port, id, method, host, path, headers, body);
    out[name] = {
      status: res.status,
      version: res.headers['x-build-version'] ?? null,
      allowOrigin: res.headers['access-control-allow-origin'] ?? null,
      allowCredentials: res.headers['access-control-allow-credentials'] ?? null,
      cookie: res.headers['set-cookie'] ? 'set' : null,
      backend: seen.get(id) ?? null,
    };
    return res;
  };
  const minted = await step('mint on the site host', 'POST', 'app.test', '/_/session', { origin: 'https://app.test' });
  const token = JSON.parse(minted.body).token as string;
  await step('⚠ another path on the site host', 'GET', 'app.test', '/anything');
  await step('⚠ another method at the session path', 'GET', 'app.test', '/_/session');
  const accepted = await step('accept on the browser host, from the site', 'PUT', 'apm.test', '/_/session', { origin: 'https://app.test', 'content-type': 'application/json' }, JSON.stringify({ token }));
  await step('⚠ accept from another origin', 'PUT', 'apm.test', '/_/session', { origin: 'https://evil.test', 'content-type': 'application/json' }, JSON.stringify({ token }));
  const cookie = String(accepted.headers['set-cookie']).split(';')[0];
  await step('⚠ the browser route without a credential', 'GET', 'apm.test', '/x');
  await step('the browser route with the session cookie', 'GET', 'apm.test', '/x', { cookie, origin: 'https://app.test' });
  await step('the browser route under its mount, stripped', 'GET', 'app.test', '/_/apm/intake/v2', { cookie });
  await step('a CORS preflight on the browser route', 'OPTIONS', 'apm.test', '/x', { origin: 'https://app.test', 'access-control-request-method': 'POST' });
  await step('an allowed path and method', 'POST', 'x.test', '/intake/v2/events', {}, '{}');
  await step('an allowed prefix', 'POST', 'x.test', '/intake/config/a', {}, '{}');
  await step('⚠ off the exact path', 'POST', 'x.test', '/intake/v2/events/more', {}, '{}');
  await step('⚠ a method not allowed', 'GET', 'x.test', '/intake/v2/events');
  return out;
}

describe.skipIf(!existsSync(RUST_BIN))('site presets, allow lists and the version stamp — TypeScript and gatecast-server', () => {
  let ts: Target;
  let rs: Target;

  beforeAll(async () => {
    ts = await typescript();
    rs = await rust();
  }, 30_000);

  afterAll(async () => {
    await ts?.stop();
    await rs?.stop();
  });

  it('⚠ the same replies, and the backend sees the same — nothing, for a refusal', async () => {
    const fromTs = await transcript(ts.port, 'ts');
    if (process.env.PARITY_DUMP) console.log(JSON.stringify(fromTs, null, 1));
    const fromRust = await transcript(rs.port, 'rust');
    expect(fromRust).toEqual(fromTs);
    const byName = fromTs as Record<string, { status: number; backend: string | null; version: string | null }>;
    for (const [name, r] of Object.entries(byName)) {
      expect(r.version, name).toBe('1.2.3');
      if (name.startsWith('⚠')) expect(r.backend, name).toBeNull();
    }
    expect(byName['mint on the site host'].status).toBe(200);
    expect(byName['the browser route with the session cookie']).toMatchObject({ status: 200, backend: 'GET /x', allowOrigin: 'https://app.test', allowCredentials: 'true' });
    expect(byName['the browser route under its mount, stripped']).toMatchObject({ status: 200, backend: 'GET /intake/v2' });
    expect(byName['⚠ the browser route without a credential'].status).toBe(401);
    expect(byName['⚠ another path on the site host'].status).toBe(404);
    expect(byName['⚠ a method not allowed'].status).toBe(404);
  }, 30_000);
});
