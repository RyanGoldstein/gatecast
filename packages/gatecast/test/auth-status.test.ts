import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { createServer, Server } from 'node:http';
import { mkdtemp, writeFile, mkdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { startServer, type StartServerResult } from '../src/server.js';

/**
 * What a refused HTTP request is told — ⇄ Rust's AuthModule
 * (`crates/gatecast-proxy/tests/authenticated.rs`):
 *   401  no valid credential
 *   503  the credential could not be checked (the key supply is unreachable) —
 *        our outage; a caller told their good token is bad resets a password
 *        that was fine
 *   403  authentication passed but the route's own onAuthorize said no
 */
let backend: Server;
let proxy: StartServerResult;
let port: number;
let root: string;

beforeAll(async () => {
  backend = createServer((_req, res) => res.end('ok'));
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  const backendPort = (backend.address() as { port: number }).port;
  root = await mkdtemp(join(tmpdir(), 'auth-status-'));
  const handlersDir = join(root, 'handlers');
  await mkdir(handlersDir, { recursive: true });
  await writeFile(join(handlersDir, 'api.js'), `export default { shouldHandle: '/', backend: 'api', auth: 'oidc' };`);
  proxy = await startServer({
    port: 0,
    logPrefix: 'auth-status',
    handlersDir,
    backends: { api: `http://127.0.0.1:${backendPort}` },
    // Nothing listens on port 9: the key supply cannot be reached.
    authConfig: { oidc: { jwksUri: 'http://127.0.0.1:9/jwks' } },
  });
  port = (proxy.server.address() as { port: number }).port;
});

afterAll(async () => {
  await new Promise<void>((r) => proxy.server.close(() => r()));
  await new Promise<void>((r) => backend.close(() => r()));
  await rm(root, { recursive: true, force: true });
});

// A well-formed (unsigned-looking) JWT, so verification reaches the key supply.
const enc = (o: object) => Buffer.from(JSON.stringify(o)).toString('base64url');
const JWT = `${enc({ alg: 'RS256', kid: 'k' })}.${enc({ uid: 'u', exp: 9_999_999_999 })}.${enc({ s: 1 })}`;

describe('refused HTTP requests', () => {
  it('no credential → 401', async () => {
    const res = await fetch(`http://127.0.0.1:${port}/x`);
    await res.text();
    expect(res.status).toBe(401);
  });

  it('⚠ a key supply that cannot be reached → 503, NOT 401', async () => {
    const res = await fetch(`http://127.0.0.1:${port}/x`, { headers: { authorization: `Bearer ${JWT}` } });
    expect(res.status).toBe(503);
    expect(await res.json()).toEqual({ error: 'authentication is temporarily unavailable' });
  });
});
