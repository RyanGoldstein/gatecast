import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { createServer, Server, IncomingHttpHeaders } from 'node:http';
import { mkdtemp, writeFile, mkdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { startServer, type StartServerResult } from '../src/server.js';
import { DEFAULT_PRINCIPAL_HEADER } from '../src/principal-header.js';
import type { AuthPlugin } from '../src/auth/types.js';

/**
 * OPTIONAL authentication on a route, end to end — `{ methods, required: false }`:
 * an offered credential is verified and its principal forwarded; nothing
 * verified (absent, forged, or a method that cannot decide) admits the caller
 * anonymously, never with a principal it did not prove.
 *
 * The Rust twin is `crates/gatecast-proxy/tests/authenticated.rs` (`OPTIONAL_*`).
 * This is what lets a public telemetry route attribute signed-in users without
 * turning anyone away.
 */

/** `Bearer <id>` verifies; `Bearer forged` fails; `Bearer down` cannot decide. */
const tokenPlugin: AuthPlugin = {
  name: 'token',
  canActivate: () => true,
  authenticate: (req) => {
    const auth = req.headers['authorization'];
    if (typeof auth !== 'string' || !auth.startsWith('Bearer ')) return null;
    const id = auth.slice(7);
    if (id === 'down') throw new Error('key supply unreachable');
    if (!id || id === 'forged') return null;
    return { id, claims: {} };
  },
};

let backend: Server;
let proxy: StartServerResult;
let port: number;
let root: string;
const seen: IncomingHttpHeaders[] = [];

beforeAll(async () => {
  backend = createServer((req, res) => {
    seen.push(req.headers);
    res.writeHead(200).end('ok');
  });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  const backendPort = (backend.address() as { port: number }).port;

  root = await mkdtemp(join(tmpdir(), 'optional-auth-'));
  const handlersDir = join(root, 'handlers');
  await mkdir(handlersDir, { recursive: true });
  await writeFile(join(handlersDir, 'collector.js'),
    `export default {
       backend: 'collector',
       shouldHandle: '/',
       auth: { methods: ['token'], required: false },
     };`);

  proxy = await startServer({
    port: 0,
    logPrefix: 'optional-auth',
    handlersDir,
    builtinPlugins: false,
    authPlugins: [tokenPlugin],
    backends: { collector: `http://127.0.0.1:${backendPort}` },
  });
  port = (proxy.server.address() as { port: number }).port;
});

afterAll(async () => {
  await new Promise<void>((r) => proxy.server.close(() => r()));
  await new Promise<void>((r) => backend.close(() => r()));
  await rm(root, { recursive: true, force: true });
});

async function send(headers: Record<string, string>): Promise<{ status: number; principal: unknown }> {
  const before = seen.length;
  const res = await fetch(`http://127.0.0.1:${port}/v1/traces`, { method: 'POST', headers, body: '{}' });
  await res.text();
  return { status: res.status, principal: seen.length > before ? seen[seen.length - 1][DEFAULT_PRINCIPAL_HEADER] : 'NOT FORWARDED' };
}

describe('an OPTIONAL route', () => {
  it('verifies an offered credential and forwards its principal', async () => {
    expect(await send({ authorization: 'Bearer user-42' })).toEqual({ status: 200, principal: 'user-42' });
  });

  it('admits a caller with no credential, with NO principal', async () => {
    expect(await send({})).toEqual({ status: 200, principal: undefined });
  });

  it('⚠ admits a FORGED credential anonymously — never as what it claims', async () => {
    expect(await send({ authorization: 'Bearer forged' })).toEqual({ status: 200, principal: undefined });
  });

  it('⚠ strips a caller-supplied principal header', async () => {
    expect(await send({ [DEFAULT_PRINCIPAL_HEADER]: 'admin' })).toEqual({ status: 200, principal: undefined });
  });

  it('admits anonymously when the method cannot decide (not a 503)', async () => {
    expect(await send({ authorization: 'Bearer down' })).toEqual({ status: 200, principal: undefined });
  });
});
