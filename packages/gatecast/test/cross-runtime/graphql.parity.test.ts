/**
 * The GraphQL guard over HTTP on every listener: a TypeScript server on the
 * JavaScript listener, the same on the native one (the guard runs in Rust
 * there), and `gatecast-server` (when built) — the same requests, compared by
 * reply and by what the BACKEND received (nothing, for a refusal; the
 * filled-in query, for a persisted one). The decision itself is pinned
 * case by case by the shared corpus (`graphql-guard.test.ts`).
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { createServer, type IncomingMessage, type Server } from 'node:http';
import { spawn, type ChildProcess } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createServer as createNetServer, type AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { startServer, type StartServerResult } from '../../src/server.js';
import { nativeAvailable } from '../../src/native.js';

const RUST_BIN = new URL('../../../../target/debug/gatecast-server', import.meta.url).pathname;

const ME = 'query Me { me { id name } }';
const ME_HASH = createHash('sha256').update(ME).digest('hex');
const GUARD = { path: '/graphql', maxDepth: 3, maxAliases: 2, introspection: false, persisted: { queries: { [ME_HASH]: ME } } };
/** `requireAuth` on a route that admits everyone anonymously: mutations refused, queries open. */
const GATED = { path: '/gated', requireAuth: ['mutation'] };

let dir: string;
let backend: Server;
const seen = new Map<string, { method: string; url: string; body: string }>();

function freePort(): Promise<number> {
  return new Promise((resolve) => {
    const s = createNetServer();
    s.listen(0, '127.0.0.1', () => { const p = (s.address() as AddressInfo).port; s.close(() => resolve(p)); });
  });
}

beforeAll(async () => {
  dir = mkdtempSync(join(tmpdir(), 'gatecast-graphql-'));
  backend = createServer((req: IncomingMessage, res) => {
    let body = '';
    req.on('data', (c: Buffer) => { body += c.toString(); });
    req.on('end', () => {
      seen.set(String(req.headers['x-case']), { method: req.method!, url: req.url!, body });
      res.writeHead(200, { 'content-type': 'application/json' }).end('{"data":{"ok":true}}');
    });
  });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
});

afterAll(async () => {
  await new Promise<void>((r) => backend.close(() => r()));
  rmSync(dir, { recursive: true, force: true });
});

interface Target { base: string; stop(): Promise<void> }

async function typescript(engine: 'js' | 'native'): Promise<Target & { served: string }> {
  const routes = join(dir, `routes-${engine}`);
  mkdirSync(routes, { recursive: true });
  writeFileSync(join(routes, 'api.js'), `export default { name: 'api', shouldHandle: '/', backend: 'web', auth: false, graphql: ${JSON.stringify(GUARD)} };`);
  writeFileSync(join(routes, 'aa-gated.js'), `export default { name: 'gated', shouldHandle: '/gated', backend: 'web', auth: false, graphql: ${JSON.stringify(GATED)} };`);
  const log = vi.spyOn(console, 'log');
  let server: StartServerResult;
  let served = '';
  try {
    server = await startServer({
      port: 0, logPrefix: `graphql-${engine}`, handlersDir: routes,
      backends: { web: `http://127.0.0.1:${(backend.address() as AddressInfo).port}` },
      ...(engine === 'native' ? { listener: { engine: 'native' as const } } : {}),
    });
    served = log.mock.calls.map((c) => String(c[0])).find((l) => l.includes('native listener on tcp/')) ?? '';
  } finally {
    log.mockRestore();
  }
  return { base: `http://127.0.0.1:${(server.server.address() as AddressInfo).port}`, served, stop: () => server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }) };
}

async function rust(): Promise<Target> {
  const port = await freePort();
  const config = join(dir, 'gatecast-server.json');
  const web = `127.0.0.1:${(backend.address() as AddressInfo).port}`;
  writeFileSync(config, JSON.stringify({
    port, backend: web, backends: { web },
    routes: [
      { name: 'gated', path: '/gated', backend: 'web', auth: false, graphql: GATED },
      { name: 'api', path: '/', backend: 'web', auth: false, graphql: GUARD },
    ],
  }));
  const child: ChildProcess = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
  await new Promise<void>((resolve, reject) => {
    const t = setTimeout(() => reject(new Error('gatecast-server did not start')), 10_000);
    child.stdout!.on('data', (c: Buffer) => { if (c.toString().includes('listening on tcp')) { clearTimeout(t); resolve(); } });
    child.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}`)));
  });
  return { base: `http://127.0.0.1:${port}`, stop: async () => { child.kill(); } };
}

const json = (body: unknown) => ({ method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });

const CASES: [string, string, RequestInit][] = [
  ['a query within the limits', '/graphql', json({ query: '{ me { id } }' })],
  ['⚠ too deep', '/graphql', json({ query: '{ a { b { c { d } } } }' })],
  ['⚠ too many aliases, through a fragment', '/graphql', json({ query: '{ ...F ...F } fragment F on T { a: x b: x }' })],
  ['⚠ introspection behind an alias', '/graphql', json({ query: '{ x: __schema { types { name } } }' })],
  ['⚠ a batch hiding a deep query', '/graphql', json([{ query: '{ a }' }, { query: '{ a { b { c { d } } } }' }])],
  ['⚠ a cheap body with a costly query in the URL', '/graphql?query=%7Ba%7Bb%7Bc%7Bd%7D%7D%7D%7D', json({ query: '{ a }' })],
  ['⚠ GET repeating query', '/graphql?query=%7Ba%7D&query=%7Ba%7Bb%7Bc%7Bd%7D%7D%7D%7D', { method: 'GET' }],
  ['⚠ GET mutation', '/graphql?query=mutation+%7B+a+%7D', { method: 'GET' }],
  ['a known persisted hash is filled in', '/graphql', json({ operationName: 'Me', variables: { n: 1.0 }, extensions: { persistedQuery: { version: 1, sha256Hash: ME_HASH } } })],
  ['GET with a known persisted hash', `/graphql?extensions=${encodeURIComponent(JSON.stringify({ persistedQuery: { version: 1, sha256Hash: ME_HASH } }))}`, { method: 'GET' }],
  ['⚠ an unknown persisted hash', '/graphql', json({ extensions: { persistedQuery: { version: 1, sha256Hash: '0'.repeat(64) } } })],
  ['⚠ text/plain', '/graphql', { method: 'POST', headers: { 'content-type': 'text/plain' }, body: '{ a }' }],
  ['GET without GraphQL parameters passes', '/graphql?page=1', { method: 'GET' }],
  ['another path is not guarded', '/other', json({ query: '{ a { b { c { d } } } }' })],
  ['requireAuth: a query stays open to an anonymous caller', '/gated', json({ query: '{ me { id } }' })],
  ['⚠ requireAuth: an anonymous mutation is refused 401', '/gated', json({ query: 'mutation { rename(name: "x") { id } }' })],
  ['⚠ requireAuth: a batch hiding a mutation is refused', '/gated', json([{ query: '{ a }' }, { query: 'mutation { b }' }])],
  ['⚠ requireAuth: a hash forwarded unchecked counts as needing a caller', '/gated', json({ extensions: { persistedQuery: { version: 1, sha256Hash: '0'.repeat(64) } } })],
];

async function transcript(base: string, label: string) {
  const out: [string, unknown][] = [];
  for (const [i, [name, path, init]] of CASES.entries()) {
    const id = `${label}:${i}`;
    const res = await fetch(`${base}${path}`, { ...init, headers: { ...(init.headers as Record<string, string> ?? {}), 'x-case': id } });
    out.push([name, { status: res.status, type: res.headers.get('content-type'), body: await res.text(), backend: seen.get(id) ?? null }]);
  }
  return out;
}

describe.skipIf(!nativeAvailable())('GraphQL guard — the same requests on every listener', () => {
  let js: Awaited<ReturnType<typeof typescript>>;
  let native: Awaited<ReturnType<typeof typescript>>;
  let gatecastServer: Target | undefined;

  beforeAll(async () => {
    js = await typescript('js');
    native = await typescript('native');
    if (existsSync(RUST_BIN)) gatecastServer = await rust();
  }, 30_000);

  afterAll(async () => {
    await js?.stop();
    await native?.stop();
    await gatecastServer?.stop();
  });

  it('the native listener serves the guarded route in Rust', () => {
    expect(native.served).toContain('served in Rust: gated, api');
  });

  it('⚠ the same replies, and the backend sees the same — nothing, for a refusal', async () => {
    const fromJs = await transcript(js.base, 'js');
    if (process.env.PARITY_DUMP) console.log(JSON.stringify(fromJs, null, 1));
    expect(await transcript(native.base, 'native')).toEqual(fromJs);
    if (gatecastServer) expect(await transcript(gatecastServer.base, 'rust')).toEqual(fromJs);

    const byName = Object.fromEntries(fromJs) as Record<string, { status: number; body: string; backend: { url: string; body: string } | null }>;
    for (const [name, r] of Object.entries(byName)) {
      if (name.startsWith('⚠')) expect(r.backend, name).toBeNull();
    }
    expect(byName['a query within the limits']).toMatchObject({ status: 200, backend: { body: '{"query":"{ me { id } }"}' } });
    expect(JSON.parse(byName['a known persisted hash is filled in'].backend!.body)).toMatchObject({ query: ME, variables: { n: 1 } });
    expect(byName['GET with a known persisted hash'].backend!.url).toContain(`query=${encodeURIComponent(ME)}`);
    expect(byName['⚠ an unknown persisted hash'].status).toBe(200);
    expect(byName['another path is not guarded'].status).toBe(200);
  }, 30_000);
});
