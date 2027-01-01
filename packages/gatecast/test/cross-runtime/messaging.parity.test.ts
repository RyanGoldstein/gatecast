/**
 * The SAME realtime session against both runtimes — the TypeScript server
 * (`startServer`) and the Rust one (`gatecast-server`) — compared reply for reply.
 *
 * Every other parity check compares a rule. This compares what a CLIENT sees:
 * connection details, subscribe / publish / unsubscribe replies, the message a
 * subscriber receives (sender stamping included), credential refresh refusals,
 * peer-mesh signaling, and an SSE client acting through the message endpoint.
 * Connection ids and ports differ by nature; they are normalized away, and
 * everything else must match exactly (key order aside — JSON objects).
 *
 * Needs the Rust binary: `cargo build -p gatecast-server` at the repository root.
 * Skipped when it is absent, so this suite never fails for want of a build.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { createServer as createHttpServer, type Server as HttpServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { startServer, type StartServerResult } from '../../src/server.js';

const RUST_BIN = new URL('../../../../target/debug/gatecast-server', import.meta.url).pathname;
const rustBuilt = existsSync(RUST_BIN);

type Frame = Record<string, unknown>;

function freePort(): Promise<number> {
  return new Promise((resolve) => {
    const s = createServer();
    s.listen(0, '127.0.0.1', () => {
      const port = (s.address() as { port: number }).port;
      s.close(() => resolve(port));
    });
  });
}

/** A WebSocket client that queues every frame it receives. */
async function socket(url: string): Promise<{ send(f: Frame): void; next(): Promise<Frame>; close(): void }> {
  const ws = new WebSocket(url, 'gatecast.json.v1');
  const queue: Frame[] = [];
  const waiters: ((f: Frame) => void)[] = [];
  ws.onmessage = (e) => {
    const frame = JSON.parse(String(e.data)) as Frame;
    const w = waiters.shift();
    if (w) w(frame); else queue.push(frame);
  };
  await new Promise<void>((resolve, reject) => { ws.onopen = () => resolve(); ws.onerror = () => reject(new Error(`ws ${url}`)); });
  return {
    send: (f) => ws.send(JSON.stringify(f)),
    next: () => {
      const f = queue.shift();
      if (f) return Promise.resolve(f);
      return new Promise((resolve, reject) => {
        const t = setTimeout(() => reject(new Error('no frame within 3s')), 3000);
        waiters.push((frame) => { clearTimeout(t); resolve(frame); });
      });
    },
    close: () => ws.close(),
  };
}

/** One scripted session; returns the transcript, normalized. */
async function session(base: string): Promise<unknown[]> {
  const wsBase = base.replace(/^http/, 'ws');
  const out: unknown[] = [];
  const ids = new Map<string, string>();
  const norm = (v: unknown): unknown => JSON.parse(
    JSON.stringify(v)
      .replace(/[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}/g, (id) => {
        if (!ids.has(id)) ids.set(id, `<conn${ids.size + 1}>`);
        return ids.get(id)!;
      })
      .replace(/\/callback\/(<conn\d+>)\/[0-9a-f]+/g, '/callback/$1/<sig>')
      .replace(/https?:\/\/127\.0\.0\.1:\d+/g, '<base>'),
  );

  const a = await socket(`${wsBase}/`);
  const b = await socket(`${wsBase}/`);
  const helloA = await a.next();
  const helloB = await b.next();
  out.push(['hello', norm(helloA)], ['hello', norm(helloB)]);
  const aId = helloA.connectionId as string;
  const bId = helloB.connectionId as string;

  b.send({ topic: 'room', action: 'subscribe', _ref: 's1' });
  out.push(['subscribe', norm(await b.next())]);

  a.send({ topic: 'room', data: { x: 1 }, sender: 'forged', _ref: 'p1' });
  out.push(['publish-ack', norm(await a.next())], ['received', norm(await b.next())]);

  // `echo: true` — a shared (SharedWorker) connection asks for its own copy:
  // the publisher, subscribed, receives it too; `echo` is not delivered.
  a.send({ topic: 'room', action: 'subscribe', _ref: 's2' });
  await a.next();
  a.send({ topic: 'room', data: { y: 2 }, echo: true, _ref: 'p2' });
  const echoed = [norm(await a.next()), norm(await a.next())].sort((x, y) => JSON.stringify(x).localeCompare(JSON.stringify(y)));
  out.push(['echo-publisher', echoed], ['echo-subscriber', norm(await b.next())]);

  b.send({ topic: 'room', action: 'unsubscribe', _ref: 'u1' });
  out.push(['unsubscribe', norm(await b.next())]);

  a.send({ action: 'auth', token: 'not-a-real-token', _ref: 't1' });
  out.push(['refresh-on-an-unauthenticated-route', norm(await a.next())]);

  // Peer mesh: both join doc.1; a addresses b.
  for (const [c, ref] of [[a, 'ja'], [b, 'jb']] as const) {
    c.send({ topic: 'doc.1', action: 'subscribe', _ref: `${ref}-s` });
    await c.next();
  }
  a.send({ topic: 'doc.1', action: 'signal', data: { type: 'hello', peer: 'pa' }, _ref: 'ha' });
  out.push(['hello-a', norm(await a.next())]);
  b.send({ topic: 'doc.1', action: 'signal', data: { type: 'hello', peer: 'pb' }, _ref: 'hb' });
  out.push(['hello-b', norm(await b.next())], ['a-sees-b-hello', norm(await a.next())]);
  a.send({ topic: 'doc.1', action: 'signal', to: bId, data: { type: 'offer', sdp: 'v=0', peer: 'pa', toPeer: 'pb' }, _ref: 'o1' });
  out.push(['offer-ack', norm(await a.next())], ['b-gets-offer', norm(await b.next())]);
  // The candidate policy (lan): a host candidate goes; a reflexive one, or an SDP carrying one, is refused.
  a.send({ topic: 'doc.1', action: 'signal', to: bId, data: { type: 'candidate', candidate: { candidate: 'candidate:1 1 udp 1 10.0.0.1 9 typ host' }, peer: 'pa', toPeer: 'pb' }, _ref: 'c1' });
  out.push(['host-candidate-ack', norm(await a.next())], ['b-gets-candidate', norm(await b.next())]);
  a.send({ topic: 'doc.1', action: 'signal', to: bId, data: { type: 'candidate', candidate: { candidate: 'candidate:1 1 udp 1 203.0.113.1 9 typ srflx' }, peer: 'pa', toPeer: 'pb' }, _ref: 'c2' });
  out.push(['srflx-candidate-refused', norm(await a.next())]);
  a.send({ topic: 'doc.1', action: 'signal', to: bId, data: { type: 'answer', sdp: 'v=0\r\na=candidate:1 1 udp 1 10.0.0.1 9 typ srflx\r\n', peer: 'pa', toPeer: 'pb' }, _ref: 'c3' });
  out.push(['srflx-sdp-refused', norm(await a.next())]);
  b.send({ topic: 'doc.1', action: 'signal', data: { type: 'bye', peer: 'pb' }, _ref: 'bye' });
  out.push(['bye-ack', norm(await b.next())], ['a-sees-bye', norm(await a.next())]);
  // A directed transport delivers another instance's signal to a member's callback.
  await fetch(helloA.callbackUrl as string, {
    method: 'POST', headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ topic: 'doc.1', action: 'signal', from: 'elsewhere', to: aId, data: { type: 'offer', sdp: 'v=0' } }),
  }).then((r) => r.text());
  out.push(['a-gets-callback-signal', norm(await a.next())]);

  // SSE: connect on the route, act through the message endpoint.
  const sse = await fetch(`${base}/`, { headers: { accept: 'text/event-stream' } });
  const reader = sse.body!.getReader();
  const first = new TextDecoder().decode((await reader.read()).value);
  const details = JSON.parse(first.replace(/^data: /, '').trim()) as Frame;
  out.push(['sse-hello', norm(details)]);
  const reply = await fetch(details.messageUrl as string, {
    method: 'POST', headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ topic: 'room', action: 'subscribe', _ref: 'm1' }),
  });
  out.push(['sse-subscribe', reply.status, norm(await reply.json())]);
  const wrongMethod = await fetch(details.messageUrl as string);
  out.push(['sse-message-get', wrongMethod.status]);
  await reader.cancel();

  // Client messages that are not pub-sub go to the backend: RPC (correlated),
  // bare (pushed as-is), and a backend name that does not exist.
  const c = await socket(`${wsBase}/`);
  const helloOf = new Map([[c, await c.next()]]);
  const keepContentType = (f: Frame): Frame => {
    const response = f.response as { headers?: Record<string, unknown> } | undefined;
    if (response?.headers) response.headers = { 'content-type': response.headers['content-type'] };
    return f;
  };
  c.send({ _ref: 'r1', request: { method: 'PUT', path: '/v1/docs/42', headers: { 'Proxy-Principal-Id': 'mallory' }, body: { k: 1 } } });
  out.push(['rpc', norm(keepContentType(await c.next()))]);
  c.send({ note: 1 });
  out.push(['bare', norm(await c.next())]);
  c.send({ _ref: 'r2', request: { path: '/x', backend: 'nope' } });
  out.push(['unknown-backend', norm(await c.next())]);

  // A backend pushing to ONE connection: JSON as-is, anything else wrapped,
  // a forged signature named.
  const hello = helloOf.get(c)!;
  const callback = async (url: string, body: string, type?: string): Promise<[number, unknown]> => {
    const r = await fetch(url, { method: 'POST', headers: type ? { 'content-type': type } : {}, body });
    return [r.status, await r.json()];
  };
  out.push(['callback-json', ...(await callback(hello.callbackUrl as string, '{"n":1}', 'application/json'))], ['pushed-json', norm(await c.next())]);
  out.push(['callback-text', ...(await callback(hello.callbackUrl as string, 'hi', 'text/plain'))], ['pushed-text', norm(await c.next())]);
  out.push(['callback-forged', ...(await callback(`${hello.callbackUrl as string}00`, '{}', 'application/json'))]);

  // The publish endpoint: a JSON publish arrives as-is; anything else wrapped.
  c.send({ topic: 'news', action: 'subscribe', _ref: 'n' });
  await c.next();
  out.push(['publish-json', ...(await callback(`${base}/_/publish/news`, '{"k":1}', 'application/json'))], ['news-json', norm(await c.next())]);
  out.push(['publish-text', ...(await callback(`${base}/_/publish/news`, '{"k":2}', 'text/plain'))], ['news-text', norm(await c.next())]);

  // Runtime reconfiguration: read, change, and the refusals.
  const config = async (method: string, body?: string): Promise<[number, unknown]> => {
    const r = await fetch(`${base}/_/config`, { method, ...(body === undefined ? {} : { body, headers: { 'content-type': 'application/json' } }) });
    return [r.status, await r.json()];
  };
  out.push(['config-get', ...(await config('GET'))]);
  out.push(['config-optout', ...(await config('POST', '{"http3OptOut":["default"]}'))]);
  out.push(['config-unknown', ...(await config('POST', '{"http3OptOut":["nope"]}'))]);
  out.push(['config-malformed', ...(await config('POST', '{"http3OptOut":"default"}'))]);
  out.push(['config-not-json', ...(await config('POST', 'nope'))]);
  out.push(['config-put', ...(await config('PUT', '{}'))]);
  out.push(['config-after', ...(await config('GET'))]);
  c.close();

  a.close(); b.close();
  return out;
}

describe.skipIf(!rustBuilt)('realtime messaging — the same session against TypeScript and Rust', () => {
  let ts: StartServerResult;
  let rust: ChildProcess;
  let rustBase = '';
  let echo: HttpServer;

  beforeAll(async () => {
    // One backend for both: echoes what it was sent, minus anything volatile.
    echo = createHttpServer((req, res) => {
      let body = '';
      req.on('data', (c: Buffer) => { body += c.toString(); });
      req.on('end', () => {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ method: req.method, path: req.url, body, principal: req.headers['proxy-principal-id'] ?? null }));
      });
    });
    const echoPort = await new Promise<number>((r) => echo.listen(0, '127.0.0.1', () => r((echo.address() as { port: number }).port)));

    ts = await startServer({
      port: 0,
      logPrefix: 'parity-ts',
      handlersDir: false,
      hooks: { messaging: true },
      builtinPlugins: false,
      backends: { default: `http://127.0.0.1:${echoPort}` },
      peerMesh: { iceServers: [], candidates: 'lan' },
      // `publish` is derived only from a transport; named here so both serve it.
      surfaces: { main: { proxy: true, endpoints: ['publish', 'callback', 'message', 'client', 'worker', 'config'] } },
    });

    const port = await freePort();
    const dir = mkdtempSync(join(tmpdir(), 'dp-parity-'));
    const config = join(dir, 'proxy.json');
    writeFileSync(config, JSON.stringify({
      port,
      backend: `127.0.0.1:${echoPort}`,
      routes: [{ name: 'all', path: '/', messaging: true }],
      control: { prefix: '/_', endpoints: ['callback', 'publish', 'message', 'config'] },
      peerMesh: { iceServers: [], candidates: 'lan' },
      // Rust refuses a connectionless publish without provenance (TypeScript
      // serves it and warns); this listener says it is internal.
      provenance: { surfaceTrusted: true },
    }));
    rust = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
    await new Promise<void>((resolve, reject) => {
      const t = setTimeout(() => reject(new Error('gatecast-server did not start')), 10_000);
      rust.stdout!.on('data', (chunk: Buffer) => {
        if (chunk.toString().includes('listening on tcp')) { clearTimeout(t); resolve(); }
      });
      rust.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}`)));
    });
    rustBase = `http://127.0.0.1:${port}`;
  }, 20_000);

  afterAll(async () => {
    rust?.kill();
    await ts?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    echo?.close();
  });

  it('⚠ a client sees the same thing from both — reply for reply', async () => {
    const tsBase = `http://127.0.0.1:${(ts.server.address() as { port: number }).port}`;
    const fromTs = await session(tsBase);
    const fromRust = await session(rustBase);
    if (process.env.PARITY_DUMP) console.log(JSON.stringify(fromTs, null, 0));
    // A signal is pushed as gatecast's own frame; the greeting says the gateway marks its frames.
    const step = (name: string) => (fromTs.find((e) => Array.isArray(e) && e[0] === name) as unknown[])[1] as Frame;
    for (const name of ['a-sees-b-hello', 'b-gets-offer', 'b-gets-candidate', 'a-sees-bye', 'a-gets-callback-signal']) expect(step(name)).toHaveProperty('$gatecast', true);
    expect(step('sse-hello')).toHaveProperty('frames', 1);
    expect(fromRust).toEqual(fromTs);
    // …and in the same KEY ORDER, byte for byte once ids are normalized:
    // `toEqual` ignores order, `JSON.parse` keeps the order frames arrived in.
    expect(JSON.stringify(fromRust)).toBe(JSON.stringify(fromTs));
  }, 20_000);
});
