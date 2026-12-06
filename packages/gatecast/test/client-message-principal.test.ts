/**
 * ⚠ A client message never names its own principal to the backend.
 *
 * The HTTP pipeline strips the principal header unconditionally. Client
 * messages did not: an SSE client's POST forwarded every header it sent, and a
 * WebSocket RPC's `request.headers` were merged in — so on a route with no
 * principal the client chose the identity the backend trusts. The Rust twin is
 * `gatecast_proxy::client_message`, pinned by `tests/client_messages.rs`.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createServer, type Server } from 'node:http';

import { startServer, type StartServerResult } from '../src/server.js';

describe('client messages and the principal header', () => {
  let backend: Server;
  const seen: Record<string, unknown>[] = [];
  let server: StartServerResult;
  let base = '';

  beforeAll(async () => {
    backend = createServer((req, res) => {
      seen.push({ ...req.headers });
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end('{"ok":true}');
    });
    await new Promise<void>((r) => backend.listen(0, '127.0.0.1', () => r()));
    const port = (backend.address() as { port: number }).port;
    server = await startServer({
      port: 0,
      logPrefix: 'principal-test',
      handlersDir: false,
      hooks: { messaging: true },
      builtinPlugins: false,
      backends: { default: `http://127.0.0.1:${port}` },
    });
    base = `127.0.0.1:${(server.server.address() as { port: number }).port}`;
  });
  afterAll(async () => {
    await server?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    backend?.close();
  });

  it('⚠ an RPC request cannot set it, in any casing', async () => {
    const ws = new WebSocket(`ws://${base}/`, 'gatecast.json.v1');
    const frames: string[] = [];
    ws.onmessage = (e) => frames.push(String(e.data));
    await new Promise<void>((r) => { ws.onopen = () => r(); });
    ws.send(JSON.stringify({ _ref: 'a', request: { path: '/x', headers: { 'Proxy-Principal-Id': 'mallory' } } }));
    for (let i = 0; i < 100 && !frames.some((f) => f.includes('"_ref":"a"')); i++) await new Promise((r) => setTimeout(r, 10));
    ws.close();
    expect(seen.at(-1)?.['proxy-principal-id']).toBeUndefined();
  });

  it('⚠ an SSE client\'s POST cannot set it', async () => {
    const sse = await fetch(`http://${base}/`, { headers: { accept: 'text/event-stream' } });
    const reader = sse.body!.getReader();
    const details = JSON.parse(new TextDecoder().decode((await reader.read()).value).replace(/^data: /, '').trim()) as { messageUrl: string };
    const before = seen.length;
    const res = await fetch(details.messageUrl, { method: 'POST', headers: { 'content-type': 'application/json', 'proxy-principal-id': 'mallory' }, body: '{"note":1}' });
    expect(res.status).toBe(202);
    expect(seen.length).toBe(before + 1);
    expect(seen.at(-1)?.['proxy-principal-id']).toBeUndefined();
    await reader.cancel();
  });
});
