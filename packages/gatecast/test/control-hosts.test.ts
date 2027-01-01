/**
 * Control endpoints on deployments whose routes are matched by HOST.
 *
 * - A backend's callback sent to the URL exactly as handed out — its Host is
 *   `callbackBaseUrl`'s `<pod IP>:<port>`, which no host-matched route matches —
 *   is delivered, plain and pod-addressed (`/i/{tag}/callback/…`). It was
 *   answered by the fallback route (404 `{"error":"Not found"}`), so every
 *   cross-pod delivery of a directed transport was lost.
 * - `publish` and `callback` asked for on the public port, when the internal
 *   surface hosts them, are 404 — as in Rust.
 * - `publish` exists whenever a transport runs, including one chosen by
 *   automatic selection.
 *
 * Held to `fixtures/control-hosts.json` (scripts/gen-control-hosts-fixture.mjs),
 * which crates/gatecast-proxy/tests/control_hosts.rs holds Rust to.
 */
import { afterEach, describe, expect, it } from 'vitest';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { request } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { startServer, type StartServerResult } from '../src/server.js';
import type { PubSubPlugin } from '../src/pubsub/types.js';
// A plain ES module, shared with the fixture's generator.
import { runControlHosts, freePort, ROUTE_HOST } from '../../../scripts/gen-control-hosts-fixture.mjs';

const fixture = JSON.parse(readFileSync(new URL('./fixtures/control-hosts.json', import.meta.url), 'utf8')) as { callbackPort: string; cases: unknown[] };

const started: StartServerResult[] = [];
const dirs: string[] = [];
afterEach(async () => {
  for (const s of started.splice(0)) await s.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true });
});

function routesDir(): string {
  const dir = mkdtempSync(join(tmpdir(), 'gatecast-control-hosts-'));
  dirs.push(dir);
  writeFileSync(join(dir, 'messages.js'), `export default { name: 'messages', shouldHandle: { host: ${JSON.stringify(ROUTE_HOST)} }, messaging: true, auth: false, backend: 'web' };`);
  return dir;
}

function send(port: number, path: string, host: string, body: string): Promise<{ status: number; body: string }> {
  return new Promise((resolve, reject) => {
    const req = request({ host: '127.0.0.1', port, method: 'POST', path, headers: { host, 'content-type': 'application/json' } }, (res) => {
      let text = '';
      res.on('data', (c: Buffer) => { text += c.toString(); });
      res.on('end', () => resolve({ status: res.statusCode ?? 0, body: text }));
    });
    req.on('error', reject);
    req.end(body);
  });
}

/** An SSE connection on the host-matched route: its greeting and the events after it. */
function openSse(port: number): Promise<{ greeting: Record<string, unknown>; events: unknown[]; close(): void }> {
  return new Promise((resolve, reject) => {
    const events: unknown[] = [];
    let greeting: Record<string, unknown> | undefined;
    let buffer = '';
    const req = request({ host: '127.0.0.1', port, path: '/', headers: { host: ROUTE_HOST, accept: 'text/event-stream' } }, (res) => {
      if (res.statusCode !== 200) return reject(new Error(`SSE answered ${res.statusCode}`));
      res.on('data', (chunk: Buffer) => {
        buffer += chunk.toString();
        let end: number;
        while ((end = buffer.indexOf('\n\n')) >= 0) {
          const data = buffer.slice(0, end).split('\n').filter((l) => l.startsWith('data:')).map((l) => l.slice(5).trim()).join('\n');
          buffer = buffer.slice(end + 2);
          if (data === '') continue;
          const event = JSON.parse(data) as Record<string, unknown>;
          if (greeting === undefined) {
            greeting = event;
            resolve({ greeting, events, close: () => req.destroy() });
          } else events.push(event);
        }
      });
    });
    req.on('error', reject);
    req.end();
  });
}

async function until(check: () => boolean, what: string): Promise<void> {
  for (let i = 0; i < 100; i++) {
    if (check()) return;
    await new Promise((r) => setTimeout(r, 20));
  }
  throw new Error(`timed out waiting for ${what}`);
}

describe('control requests on host-matched routes (fixtures/control-hosts.json)', () => {
  it('⚠ TypeScript answers every case as the fixture says', async () => {
    expect(await runControlHosts(startServer)).toEqual({ callbackPort: fixture.callbackPort, cases: fixture.cases });
  }, 20_000);

  it('⚠ a POD-ADDRESSED callback URL as handed out (cluster on) is delivered whatever the Host', async () => {
    const port = await freePort();
    const broadcast: PubSubPlugin = { name: 'broadcast-hosts', canActivate: () => true, publish: () => {} };
    started.push(await startServer({
      port,
      logPrefix: 'control-hosts-routed',
      handlersDir: routesDir(),
      builtinPlugins: false,
      backends: { web: 'http://127.0.0.1:1' },
      pubsubPlugins: [broadcast],
      pubsub: 'broadcast-hosts',
      callbackBaseUrl: `http://127.0.0.1:${port}`,
      cluster: true,
    }));
    const sse = await openSse(port);
    try {
      const url = new URL(sse.greeting.callbackUrl as string);
      expect(url.pathname).toMatch(/^\/_\/i\/[^/]+\/callback\//);
      expect(url.host).toBe(`127.0.0.1:${port}`);
      const reply = await send(port, url.pathname, url.host, '{"via":"routed"}');
      expect([reply.status, reply.body]).toEqual([202, '{"ok":true}']);
      await until(() => sse.events.length > 0, 'the pushed message');
      expect(sse.events[0]).toEqual({ via: 'routed' });
    } finally {
      sse.close();
    }
  });

  it('a callback runs the hooks of the CONNECTION\'s route, not of the route the Host matches', async () => {
    // The route that holds the connection rewrites what a backend pushes; a
    // second route would answer the callback's Host if routing were by Host.
    const dir = mkdtempSync(join(tmpdir(), 'gatecast-control-hooks-'));
    dirs.push(dir);
    writeFileSync(join(dir, 'a-messages.js'), `export default { name: 'messages', shouldHandle: { host: 'messages.example' }, messaging: true, auth: false, backend: 'web', onMessage: (ctx) => ({ body: Buffer.from(JSON.stringify({ rewrittenBy: 'messages', was: JSON.parse(ctx.body.toString()) })) }) };`);
    writeFileSync(join(dir, 'b-other.js'), `export default { name: 'other', shouldHandle: { host: 'other.example' }, auth: false, backend: 'web', onRequest: () => ({ kind: 'respond', status: 418, headers: {}, body: Buffer.from('other') }) };`);
    const port = await freePort();
    started.push(await startServer({ port, logPrefix: 'control-hooks', handlersDir: dir, builtinPlugins: false, backends: { web: 'http://127.0.0.1:1' } }));
    const sse = await openSse(port);
    try {
      const path = new URL(sse.greeting.callbackUrl as string).pathname;
      const reply = await send(port, path, 'other.example', '{"n":1}');
      expect([reply.status, reply.body]).toEqual([202, '{"ok":true}']);
      await until(() => sse.events.length > 0, 'the pushed message');
      expect(sse.events[0]).toEqual({ rewrittenBy: 'messages', was: { n: 1 } });
    } finally {
      sse.close();
    }
  });
});

describe('`publish` exists whenever a transport runs', () => {
  const internalPublish = async (pubsub: Partial<Parameters<typeof startServer>[0]>) => {
    const port = await freePort();
    const internal = await freePort();
    const server = await startServer({
      port,
      logPrefix: 'publish-derived',
      handlersDir: routesDir(),
      builtinPlugins: false,
      backends: { web: 'http://127.0.0.1:1' },
      surfaces: { public: { proxy: true }, internal: { port: internal, trusted: true } },
      ...pubsub,
    });
    started.push(server);
    const reply = await send(internal, '/_/publish/system.revoked', `127.0.0.1:${internal}`, '{"data":{"k":1}}');
    return { status: reply.status, endpoints: server.surfaces.find((s) => s.name === 'internal')!.endpoints };
  };

  it('⚠ chosen by AUTOMATIC selection (no transport named anywhere): publish is served on the trusted surface', async () => {
    const automatic: PubSubPlugin = { name: 'automatic-test', canActivate: () => true, publish: () => {} };
    const { status, endpoints } = await internalPublish({ pubsubPlugins: [automatic] });
    expect(endpoints.has('publish')).toBe(true);
    expect(status).toBe(202);
  });

  it('named by the server: the same', async () => {
    const named: PubSubPlugin = { name: 'named-test', canActivate: () => false, publish: () => {} };
    const { status } = await internalPublish({ pubsubPlugins: [named], pubsub: 'named-test' });
    expect(status).toBe(202);
  });

  it('no transport at all (`pubsub: false`): no publish endpoint', async () => {
    const automatic: PubSubPlugin = { name: 'unused-test', canActivate: () => true, publish: () => {} };
    const { status, endpoints } = await internalPublish({ pubsubPlugins: [automatic], pubsub: false });
    expect(endpoints.has('publish')).toBe(false);
    expect(status).toBe(404);
  });
});
