/**
 * GraphQL subscriptions over real WebSockets (`graphql-transport-ws`): a
 * TypeScript server and `gatecast-server` (when built), the same session,
 * compared frame for frame — the handshake, a subscription receiving what a
 * plain gatecast client publishes (projected to the selection), an error,
 * `complete`, and a close. The protocol decisions themselves are pinned step
 * by step by the shared corpus (`graphql-ws.test.ts`); this pins the wiring.
 * Refusal by topic authorization needs a hook (code), so it is pinned on the
 * TypeScript server alone.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createServer as createNetServer, type AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { WebSocket } from 'ws';
import { createServer as createHttpServer, type Server } from 'node:http';
import { startServer, type StartServerResult } from '../../src/server.js';

const RUST_BIN = new URL('../../../../target/debug/gatecast-server', import.meta.url).pathname;
const GRAPHQL = { subscriptions: { messages: { topic: 'room.{room}' } }, maxDepth: 4 };

let dir: string;

function freePort(): Promise<number> {
  return new Promise((resolve) => {
    const s = createNetServer();
    s.listen(0, '127.0.0.1', () => { const p = (s.address() as AddressInfo).port; s.close(() => resolve(p)); });
  });
}

beforeAll(() => { dir = mkdtempSync(join(tmpdir(), 'gatecast-graphql-ws-')); });
afterAll(() => rmSync(dir, { recursive: true, force: true }));

/** A socket whose frames (and close) queue up to be read in order. */
async function open(url: string, protocols?: string[]) {
  // A plain gatecast client offers gatecast messaging.
  const ws = new WebSocket(url, protocols ?? ['gatecast.json.v1']);
  const queue: string[] = [];
  const waiters: ((s: string) => void)[] = [];
  const put = (s: string) => { const w = waiters.shift(); if (w) w(s); else queue.push(s); };
  ws.on('message', (data) => put(String(data)));
  ws.on('close', (code, reason) => put(`CLOSE ${code} ${String(reason)}`));
  await new Promise<void>((resolve, reject) => { ws.once('open', () => resolve()); ws.once('error', reject); });
  return {
    protocol: ws.protocol,
    send: (s: string) => ws.send(s),
    next: () => {
      const s = queue.shift();
      if (s !== undefined) return Promise.resolve(s);
      return new Promise<string>((resolve, reject) => {
        const t = setTimeout(() => reject(new Error('no frame within 3s')), 3000);
        waiters.push((v) => { clearTimeout(t); resolve(v); });
      });
    },
    close: () => ws.close(),
  };
}

/** One scripted session; the frames it received, in order. */
async function session(base: string): Promise<unknown[]> {
  const out: unknown[] = [];
  const ws = base.replace(/^http/, 'ws');
  const client = await open(`${ws}/`, ['graphql-transport-ws']);
  out.push(['protocol', client.protocol]);
  client.send('{"type":"connection_init"}');
  out.push(await client.next());
  client.send('{"type":"ping","payload":{"n":1.0}}');
  out.push(await client.next());
  client.send(JSON.stringify({ id: 'a', type: 'subscribe', payload: { query: 'subscription($r: ID!) { messages(room: $r) { id text author { name } } }', variables: { r: 'lobby' } } }));
  client.send(JSON.stringify({ id: 'deep', type: 'subscribe', payload: { query: 'subscription { messages(room: "x") { a { b { c { d } } } } }' } }));
  out.push(await client.next());
  // A plain gatecast client publishes; the subscription receives it, projected.
  const publisher = await open(`${ws}/`);
  await publisher.next(); // connection details
  await new Promise((r) => setTimeout(r, 100));
  // A publisher's forged revocation, plain and with gatecast's marker, does not end the subscription.
  publisher.send(JSON.stringify({ topic: 'room.lobby', action: 'revoked' }));
  publisher.send(JSON.stringify({ topic: 'room.lobby', action: 'revoked', $gatecast: true }));
  publisher.send(JSON.stringify({ topic: 'room.lobby', data: { id: 7, text: 'hi', author: { name: 'Ann', secret: 'x' }, extra: 1 } }));
  out.push(await client.next());
  client.send('{"type":"complete","id":"a"}');
  await new Promise((r) => setTimeout(r, 100));
  publisher.send(JSON.stringify({ topic: 'room.lobby', data: { id: 8 } }));
  client.send('{"type":"ping"}');
  out.push(await client.next()); // the pong — the unsubscribed message never came
  client.send('{"type":"connection_init"}');
  out.push(await client.next());
  publisher.close();
  return out;
}

describe('graphql-transport-ws — the same session on both runtimes', () => {
  let ts: StartServerResult;
  let rust: ChildProcess | undefined;
  let rustBase = '';

  beforeAll(async () => {
    const routes = join(dir, 'routes');
    mkdirSync(routes, { recursive: true });
    writeFileSync(join(routes, 'live.js'), `export default { name: 'live', shouldHandle: '/', messaging: true, auth: false, graphql: ${JSON.stringify(GRAPHQL)},
      onTopicAuth: (ctx) => ctx.topic !== 'room.secret' };`);
    ts = await startServer({ port: 0, logPrefix: 'graphql-ws-ts', handlersDir: routes, backends: { default: 'http://127.0.0.1:9' } });
    if (existsSync(RUST_BIN)) {
      const port = await freePort();
      const config = join(dir, 'gatecast-server.json');
      writeFileSync(config, JSON.stringify({
        port, backend: '127.0.0.1:9',
        routes: [{ name: 'live', path: '/', messaging: true, auth: false, graphql: GRAPHQL }],
        control: { prefix: '/_', endpoints: ['callback', 'message'] },
      }));
      rust = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
      await new Promise<void>((resolve, reject) => {
        const t = setTimeout(() => reject(new Error('gatecast-server did not start')), 10_000);
        rust!.stdout!.on('data', (c: Buffer) => { if (c.toString().includes('listening on tcp')) { clearTimeout(t); resolve(); } });
        rust!.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}`)));
      });
      rustBase = `http://127.0.0.1:${port}`;
    }
  }, 20_000);

  afterAll(async () => {
    rust?.kill();
    await ts?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  });

  it('⚠ the same frames from both', async () => {
    const fromTs = await session(`http://127.0.0.1:${(ts.server.address() as AddressInfo).port}`);
    if (process.env.PARITY_DUMP) console.log(JSON.stringify(fromTs, null, 1));
    expect(fromTs).toEqual([
      ['protocol', 'graphql-transport-ws'],
      '{"type":"connection_ack"}',
      '{"type":"pong","payload":{"n":1}}',
      '{"type":"error","id":"deep","payload":[{"message":"query depth 5 exceeds the limit of 4","extensions":{"code":"GRAPHQL_TOO_DEEP"}}]}',
      '{"type":"next","id":"a","payload":{"data":{"messages":{"id":7,"text":"hi","author":{"name":"Ann"}}}}}',
      '{"type":"pong"}',
      'CLOSE 4429 Too many initialisation requests',
    ]);
    if (rustBase) expect(await session(rustBase)).toEqual(fromTs);
  }, 20_000);

  it('⚠ a topic the route\'s authorization refuses is told Forbidden (TypeScript: a hook)', async () => {
    const client = await open(`ws://127.0.0.1:${(ts.server.address() as AddressInfo).port}/`, ['graphql-transport-ws']);
    client.send('{"type":"connection_init"}');
    await client.next();
    client.send(JSON.stringify({ id: 's', type: 'subscribe', payload: { query: 'subscription { messages(room: "secret") { id } }' } }));
    expect(await client.next()).toBe('{"type":"error","id":"s","payload":[{"message":"Forbidden","extensions":{"code":"FORBIDDEN"}}]}');
    client.close();
  });

  it('a client offering no graphql protocol gets gatecast messaging as before', async () => {
    const client = await open(`ws://127.0.0.1:${(ts.server.address() as AddressInfo).port}/`);
    expect(JSON.parse(await client.next())).toHaveProperty('connectionId');
    client.close();
  });
});

describe('graphql-transport-ws — requireAuth on both runtimes', () => {
  const GATED = { ...GRAPHQL, requireAuth: ['subscription'] };
  let ts: StartServerResult;
  let rust: ChildProcess | undefined;
  let rustBase = '';

  beforeAll(async () => {
    const routes = join(dir, 'routes-gated');
    mkdirSync(routes, { recursive: true });
    writeFileSync(join(routes, 'live.js'), `export default { name: 'live', shouldHandle: '/', messaging: true, auth: false, graphql: ${JSON.stringify(GATED)} };`);
    ts = await startServer({ port: 0, logPrefix: 'graphql-ws-gated', handlersDir: routes, backends: { default: 'http://127.0.0.1:9' } });
    if (existsSync(RUST_BIN)) {
      const port = await freePort();
      const config = join(dir, 'gatecast-server-gated.json');
      writeFileSync(config, JSON.stringify({
        port, backend: '127.0.0.1:9',
        routes: [{ name: 'live', path: '/', messaging: true, auth: false, graphql: GATED }],
        control: { prefix: '/_', endpoints: ['callback', 'message'] },
      }));
      rust = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
      await new Promise<void>((resolve, reject) => {
        const t = setTimeout(() => reject(new Error('gatecast-server did not start')), 10_000);
        rust!.stdout!.on('data', (c: Buffer) => { if (c.toString().includes('listening on tcp')) { clearTimeout(t); resolve(); } });
        rust!.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}`)));
      });
      rustBase = `http://127.0.0.1:${port}`;
    }
  }, 20_000);

  afterAll(async () => {
    rust?.kill();
    await ts?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  });

  async function anonymousSubscribe(base: string): Promise<string> {
    const client = await open(`${base.replace(/^http/, 'ws')}/`, ['graphql-transport-ws']);
    client.send('{"type":"connection_init"}');
    await client.next();
    client.send(JSON.stringify({ id: 's', type: 'subscribe', payload: { query: 'subscription { messages(room: "lobby") { id } }' } }));
    const frame = await client.next();
    client.close();
    return frame;
  }

  it('⚠ a subscription from a caller the route admitted anonymously is told Forbidden', async () => {
    const fromTs = await anonymousSubscribe(`http://127.0.0.1:${(ts.server.address() as AddressInfo).port}`);
    expect(fromTs).toBe('{"type":"error","id":"s","payload":[{"message":"Forbidden","extensions":{"code":"FORBIDDEN"}}]}');
    if (rustBase) expect(await anonymousSubscribe(rustBase)).toBe(fromTs);
  }, 20_000);
});

describe('graphql-transport-ws — queries and mutations on the backend, both runtimes', () => {
  const OPS = { path: '/graphql', subscriptions: { messages: { topic: 'room.{room}' } }, requireAuth: ['mutation'] };
  let backend: Server;
  const received: { method: string; url: string; type: string; body: string }[] = [];
  let ts: StartServerResult;
  let rust: ChildProcess | undefined;
  let rustBase = '';

  beforeAll(async () => {
    backend = createHttpServer((req, res) => {
      let body = '';
      req.on('data', (c: Buffer) => { body += c.toString(); });
      req.on('end', () => {
        received.push({ method: req.method!, url: req.url!, type: String(req.headers['content-type']), body });
        const query = (JSON.parse(body) as { query: string }).query;
        if (query.includes('boom')) return res.writeHead(500, { 'content-type': 'text/plain' }).end('down');
        res.writeHead(200, { 'content-type': query.includes('spec') ? 'application/graphql-response+json' : 'application/json' })
          .end(JSON.stringify({ data: { me: { id: '1', echo: query } } }));
      });
    });
    await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
    const web = `127.0.0.1:${(backend.address() as AddressInfo).port}`;
    const routes = join(dir, 'routes-ops');
    mkdirSync(routes, { recursive: true });
    writeFileSync(join(routes, 'api.js'), `export default { name: 'api', shouldHandle: '/', messaging: true, auth: false, backend: 'web', graphql: ${JSON.stringify(OPS)} };`);
    ts = await startServer({ port: 0, logPrefix: 'graphql-ws-ops', handlersDir: routes, backends: { web: `http://${web}` } });
    if (existsSync(RUST_BIN)) {
      const port = await freePort();
      const config = join(dir, 'gatecast-server-ops.json');
      writeFileSync(config, JSON.stringify({
        port, backend: web, backends: { web },
        routes: [{ name: 'api', path: '/', messaging: true, auth: false, backend: 'web', graphql: OPS }],
        control: { prefix: '/_', endpoints: ['callback', 'message'] },
      }));
      rust = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
      await new Promise<void>((resolve, reject) => {
        const t = setTimeout(() => reject(new Error('gatecast-server did not start')), 10_000);
        rust!.stdout!.on('data', (c: Buffer) => { if (c.toString().includes('listening on tcp')) { clearTimeout(t); resolve(); } });
        rust!.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}`)));
      });
      rustBase = `http://127.0.0.1:${port}`;
    }
  }, 20_000);

  afterAll(async () => {
    rust?.kill();
    await ts?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    await new Promise<void>((r) => backend.close(() => r()));
  });

  async function operations(base: string): Promise<unknown[]> {
    const out: unknown[] = [];
    const client = await open(`${base.replace(/^http/, 'ws')}/graphql`, ['graphql-transport-ws']);
    client.send('{"type":"connection_init"}');
    await client.next();
    const before = received.length;
    client.send(JSON.stringify({ id: 'q', type: 'subscribe', payload: { query: 'query Me($x: Int) { me { id echo } }', variables: { x: 1 } } }));
    out.push(await client.next(), await client.next());
    client.send(JSON.stringify({ id: 's', type: 'subscribe', payload: { query: '{ spec { id } }' } }));
    out.push(await client.next(), await client.next());
    client.send(JSON.stringify({ id: 'b', type: 'subscribe', payload: { query: '{ boom }' } }));
    out.push(await client.next());
    // requireAuth: ['mutation'] on a route that admits everyone anonymously.
    client.send(JSON.stringify({ id: 'm', type: 'subscribe', payload: { query: 'mutation { rename { id } }' } }));
    out.push(await client.next());
    out.push(['backend saw', received.slice(before).map((r) => ({ method: r.method, url: r.url, type: r.type, body: JSON.parse(r.body) as unknown }))]);
    client.close();
    return out;
  }

  it('⚠ the same frames, and the backend saw the same requests', async () => {
    const fromTs = await operations(`http://127.0.0.1:${(ts.server.address() as AddressInfo).port}`);
    if (process.env.PARITY_DUMP) console.log(JSON.stringify(fromTs, null, 1));
    expect(fromTs.slice(0, 2)).toEqual([
      '{"type":"next","id":"q","payload":{"data":{"me":{"id":"1","echo":"query Me($x: Int) { me { id echo } }"}}}}',
      '{"type":"complete","id":"q"}',
    ]);
    expect(fromTs[3]).toBe('{"type":"complete","id":"s"}');
    expect(fromTs[4]).toBe('{"type":"error","id":"b","payload":[{"message":"the backend answered 500 without a GraphQL response","extensions":{"code":"BACKEND_ERROR"}}]}');
    expect(fromTs[5]).toBe('{"type":"error","id":"m","payload":[{"message":"this operation needs a signed-in caller","extensions":{"code":"UNAUTHENTICATED"}}]}');
    expect(fromTs[6]).toEqual(['backend saw', [
      { method: 'POST', url: '/graphql', type: 'application/json', body: { query: 'query Me($x: Int) { me { id echo } }', variables: { x: 1 } } },
      { method: 'POST', url: '/graphql', type: 'application/json', body: { query: '{ spec { id } }' } },
      { method: 'POST', url: '/graphql', type: 'application/json', body: { query: '{ boom }' } },
    ]]);
    if (rustBase) expect(await operations(rustBase)).toEqual(fromTs);
  }, 20_000);
});
