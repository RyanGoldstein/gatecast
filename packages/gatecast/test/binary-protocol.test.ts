/**
 * `gatecast.binary.v1` (docs/TYPED-STREAMS.md): binary frames — a JSON header,
 * then the payload as bytes. The same operations as `gatecast.json.v1`; a
 * payload's metadata (`contentType`, `filename`, `correlationId`, `meta`)
 * rides on the message to every subscriber, whatever its protocol (a JSON
 * subscriber gets the bytes as `dataBase64`). Opt-in per route (`protocols`).
 * The frame codec itself is pinned by the shared corpus (`binary-frames.test.ts`).
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { WebSocket } from 'ws';
import { createServer, type Server } from 'node:http';
import { createServer as createNetServer, type AddressInfo } from 'node:net';
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { startServer, type StartServerResult } from '../src/server.js';
import { MessageClient } from '../src/browser/index';
import { decodeBinaryFrame, encodeBinaryFrame, GATECAST_BINARY, GATECAST_JSON } from '../src/browser/protocols.js';

const PNG = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0, 255]);
const seen: { url: string; type: string; body: Buffer }[] = [];
let backend: Server;
let server: StartServerResult;
let base: string;

beforeAll(async () => {
  backend = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', (c: Buffer) => chunks.push(c));
    req.on('end', () => {
      seen.push({ url: req.url!, type: String(req.headers['content-type']), body: Buffer.concat(chunks) });
      res.writeHead(200, { 'content-type': 'application/octet-stream' }).end(Buffer.from([1, 2, 3]));
    });
  });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  server = await startServer({
    port: 0, logPrefix: 'binary', handlersDir: false,
    backends: { default: `http://127.0.0.1:${(backend.address() as AddressInfo).port}` },
    hooks: { name: 'files', shouldHandle: '/', auth: false, messaging: true, protocols: ['json', 'binary'] },
  });
  base = `ws://127.0.0.1:${(server.server.address() as AddressInfo).port}/`;
});
afterAll(async () => {
  await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  await new Promise<void>((r) => backend.close(() => r()));
});

/** A socket whose frames queue up: binary ones decoded, text ones parsed. */
async function open(protocol: string) {
  const ws = new WebSocket(base, protocol);
  const queue: unknown[] = [];
  const waiters: ((v: unknown) => void)[] = [];
  ws.on('message', (data: Buffer, isBinary: boolean) => {
    const item = isBinary ? decodeBinaryFrame(new Uint8Array(data)) : JSON.parse(String(data));
    const w = waiters.shift();
    if (w) w(item); else queue.push(item);
  });
  await new Promise<void>((resolve, reject) => { ws.once('open', () => resolve()); ws.once('error', reject); });
  const next = () => (queue.length ? Promise.resolve(queue.shift()) : new Promise((r) => waiters.push(r)));
  await next(); // the greeting
  return { ws, next, protocol: ws.protocol };
}

const frame = (header: Record<string, unknown>, payload?: Uint8Array) => Buffer.from(encodeBinaryFrame(header, payload));

describe('gatecast.binary.v1', () => {
  it('is agreed when offered on a route that serves it; a route serving only JSON refuses it', async () => {
    const socket = await open(GATECAST_BINARY);
    expect(socket.protocol).toBe(GATECAST_BINARY);
    socket.ws.close();
  });

  it('⚠ a payload published as bytes, with its metadata: binary subscribers get the bytes, JSON subscribers dataBase64', async () => {
    const publisher = await open(GATECAST_BINARY);
    const binarySub = await open(GATECAST_BINARY);
    const jsonSub = await open(GATECAST_JSON);
    binarySub.ws.send(frame({ topic: 'files', action: 'subscribe', _ref: 's' }));
    expect(await binarySub.next()).toMatchObject({ header: { topic: 'files', action: 'subscribed', _ref: 's' } });
    jsonSub.ws.send(JSON.stringify({ topic: 'files', action: 'subscribe', _ref: 's' }));
    expect(await jsonSub.next()).toMatchObject({ action: 'subscribed' });

    const meta = { contentType: 'image/png', filename: 'logo.png', correlationId: 'msg-1', meta: { width: 2 } };
    publisher.ws.send(frame({ topic: 'files', ...meta, _ref: 'p' }, PNG));
    const delivered = await binarySub.next() as { header: Record<string, unknown>; payload: Uint8Array };
    expect(delivered.header).toMatchObject({ topic: 'files', ...meta });
    expect(delivered.header).not.toHaveProperty('dataBase64');
    expect(Array.from(delivered.payload)).toEqual(Array.from(PNG));
    expect(await jsonSub.next()).toMatchObject({ topic: 'files', ...meta, dataBase64: Buffer.from(PNG).toString('base64') });
    for (const s of [publisher, binarySub, jsonSub]) s.ws.close();
  });

  it('an RPC body as bytes reaches the backend untouched, and its answer comes back as bytes', async () => {
    const socket = await open(GATECAST_BINARY);
    seen.length = 0;
    socket.ws.send(frame({ _ref: 'r1', contentType: 'image/png', request: { method: 'PUT', path: '/upload' } }, PNG));
    const answer = await socket.next() as { header: Record<string, unknown>; payload: Uint8Array };
    expect(answer.header).toMatchObject({ _ref: 'r1', response: { status: 200, contentType: 'application/octet-stream' } });
    expect(Array.from(answer.payload)).toEqual([1, 2, 3]);
    expect(seen).toEqual([{ url: '/upload', type: 'image/png', body: Buffer.from(PNG) }]);
    socket.ws.close();
  });

  it('a frame with neither topic nor _ref goes to the backend as raw bytes with its content type', async () => {
    const socket = await open(GATECAST_BINARY);
    seen.length = 0;
    // A payload that looks like a pub-sub envelope is still just bytes here.
    const bytes = new TextEncoder().encode('{"topic":"files","data":1}');
    socket.ws.send(frame({ contentType: 'application/x-thing' }, bytes));
    // The backend's reply, as bytes.
    const reply = await socket.next() as { header: Record<string, unknown>; payload: Uint8Array };
    expect(reply.header).toEqual({ contentType: 'application/octet-stream' });
    expect(Array.from(reply.payload)).toEqual([1, 2, 3]);
    expect(seen).toEqual([{ url: '/', type: 'application/x-thing', body: Buffer.from(bytes) }]);
    socket.ws.close();
  });

  it('a text frame closes it (1003); a malformed frame or metadata closes it (4400)', async () => {
    const cases: [string | Buffer, number][] = [
      ['{"topic":"files"}', 1003],
      [Buffer.from([0, 0]), 4400],
      [Buffer.from([0, 0, 0, 9, 0x7b]), 4400],
      [frame({ topic: 'files', contentType: 7 }, PNG), 4400],
      [frame({ topic: 'files', dataBase64: 'AA==' }), 4400],
    ];
    for (const [sent, code] of cases) {
      const socket = await open(GATECAST_BINARY);
      const closed = new Promise<number>((r) => socket.ws.once('close', (c) => r(c)));
      socket.ws.send(sent);
      expect(await closed).toBe(code);
    }
  });
});

describe('a route serving only JSON', () => {
  it('refuses gatecast.binary.v1, naming what it serves', async () => {
    const plain = await startServer({
      port: 0, logPrefix: 'binary-off', handlersDir: false, backends: { default: 'http://127.0.0.1:9' },
      hooks: { name: 'chat', shouldHandle: '/', auth: false, messaging: true },
    });
    try {
      const status = await new Promise<number>((resolve) => {
        const ws = new WebSocket(`ws://127.0.0.1:${(plain.server.address() as AddressInfo).port}/`, GATECAST_BINARY);
        ws.once('unexpected-response', (_req, res) => resolve(res.statusCode!));
        ws.once('error', () => {});
      });
      expect(status).toBe(400);
    } finally {
      await plain.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    }
  });
});

// ── both runtimes ─────────────────────────────────────────────────────

const RUST_BIN = new URL('../../../target/debug/gatecast-server', import.meta.url).pathname;

describe.skipIf(!existsSync(RUST_BIN))('gatecast.binary.v1 — the same session on gatecast-server (Rust)', () => {
  let child: ChildProcess;
  let dir = '';
  let rustBase = '';

  beforeAll(async () => {
    const port = await new Promise<number>((resolve) => {
      const probe = createNetServer();
      probe.listen(0, '127.0.0.1', () => { const p = (probe.address() as AddressInfo).port; probe.close(() => resolve(p)); });
    });
    dir = mkdtempSync(join(tmpdir(), 'gc-binary-'));
    const config = join(dir, 'proxy.json');
    const web = `127.0.0.1:${(backend.address() as AddressInfo).port}`;
    writeFileSync(config, JSON.stringify({
      port, backend: web,
      routes: [{ name: 'files', path: '/', messaging: true, auth: false, protocols: ['json', 'binary'] }],
      control: { prefix: '/_', endpoints: ['callback', 'message'] },
    }));
    child = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
    await new Promise<void>((resolve, reject) => {
      const t = setTimeout(() => reject(new Error('gatecast-server did not start')), 10_000);
      child.stdout!.on('data', (c: Buffer) => { if (c.toString().includes('listening on tcp')) { clearTimeout(t); resolve(); } });
      child.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}`)));
    });
    rustBase = `ws://127.0.0.1:${port}/`;
  }, 20_000);

  afterAll(() => {
    child?.kill();
    if (dir) rmSync(dir, { recursive: true, force: true });
  });

  /** One scripted session against `at`: what each socket received, and what the backend saw. */
  async function session(at: string): Promise<unknown[]> {
    const connect = async (protocol: string) => {
      const ws = new WebSocket(at, protocol);
      const queue: unknown[] = [];
      const waiters: ((v: unknown) => void)[] = [];
      ws.on('message', (data: Buffer, isBinary: boolean) => {
        let item: unknown;
        if (isBinary) {
          const d = decodeBinaryFrame(new Uint8Array(data));
          item = 'error' in d ? d : { header: d.header, payload: Buffer.from(d.payload).toString('hex') };
        } else {
          item = JSON.parse(String(data));
        }
        const w = waiters.shift();
        if (w) w(item); else queue.push(item);
      });
      await new Promise<void>((resolve, reject) => { ws.once('open', () => resolve()); ws.once('error', reject); });
      const next = () => (queue.length ? Promise.resolve(queue.shift()) : new Promise((r) => waiters.push(r)));
      await next();
      return { ws, next };
    };
    const out: unknown[] = [];
    const publisher = await connect(GATECAST_BINARY);
    const binarySub = await connect(GATECAST_BINARY);
    const jsonSub = await connect(GATECAST_JSON);
    binarySub.ws.send(frame({ topic: 'files', action: 'subscribe', _ref: 's' }));
    out.push(await binarySub.next());
    jsonSub.ws.send(JSON.stringify({ topic: 'files', action: 'subscribe', _ref: 's' }));
    out.push(await jsonSub.next());
    publisher.ws.send(frame({ topic: 'files', contentType: 'image/png', filename: 'logo.png', correlationId: 'm1', meta: { w: 2 }, _ref: 'p' }, PNG));
    out.push(await publisher.next(), await binarySub.next(), await jsonSub.next());
    seen.length = 0;
    publisher.ws.send(frame({ _ref: 'r1', contentType: 'image/png', request: { method: 'PUT', path: '/upload' } }, PNG));
    out.push(await publisher.next());
    publisher.ws.send(frame({ contentType: 'application/x-thing' }, new TextEncoder().encode('{"topic":"files"}')));
    out.push(await publisher.next());
    out.push(['backend saw', seen.map((s) => ({ url: s.url, type: s.type, body: s.body.toString('hex') }))]);
    for (const s of [publisher, binarySub, jsonSub]) s.ws.close();
    return out;
  }

  it('⚠ the same frames from both, and the backend saw the same bytes', async () => {
    // The backend's Date header is the clock's, not the gateway's: two runs a
    // second apart differ there (it failed the gate across a second boundary).
    const strip = (v: unknown) => JSON.parse(JSON.stringify(v).replace(/"id":"[^"]+"/g, '"id":"<id>"').replace(/"recipients":\d+/g, '"recipients":"<n>"').replace(/"date":"[^"]+"/g, '"date":"<date>"')) as unknown;
    const fromTs = strip(await session(base));
    const fromRust = strip(await session(rustBase));
    if (process.env.PARITY_DUMP) console.log(JSON.stringify(fromTs, null, 1));
    expect(fromRust).toEqual(fromTs);
  }, 20_000);
});

describe('MessageClient with bytes (both protocols)', () => {
  type Client = InstanceType<typeof MessageClient>;
  const connected = (c: Client) => new Promise<void>((resolve, reject) => {
    const off = c.on('connect', () => { off(); resolve(); });
    c.on('error', (err: unknown) => reject(err instanceof Error ? err : new Error(String(err))));
    c.connect();
  });
  const http = () => base.replace('ws', 'http').replace(/\/$/, '');

  it('⚠ bytes with metadata, binary to JSON and back; each message has bytes', async () => {
    const binary = new MessageClient({ baseUrl: http(), protocol: 'binary', reconnect: false });
    const json = new MessageClient({ baseUrl: http(), reconnect: false });
    const toJson: unknown[] = [];
    const toBinary: unknown[] = [];
    json.on('topic', 'shared', (m: { bytes?: Uint8Array; filename?: string; correlationId?: string; meta?: unknown; contentType?: string }) => toJson.push({ bytes: Array.from(m.bytes ?? []), filename: m.filename, correlationId: m.correlationId, meta: m.meta, contentType: m.contentType }));
    binary.on('topic', 'shared', (m: { bytes?: Uint8Array; contentType?: string; data?: unknown }) => toBinary.push({ bytes: m.bytes ? Array.from(m.bytes) : undefined, contentType: m.contentType, data: m.data }));
    try {
      await Promise.all([connected(binary), connected(json)]);
      await binary.subscribe('shared');
      await json.subscribe('shared');
      await binary.publish('shared', PNG, { contentType: 'image/png', filename: 'logo.png', correlationId: 'm1', meta: { w: 2 } });
      await json.publish('shared', new Uint8Array([7, 8]), { contentType: 'application/x-pair' });
      await json.publish('shared', { text: 'plain JSON still works' });
      for (let i = 0; i < 100 && (toJson.length < 1 || toBinary.length < 2); i++) await new Promise((r) => setTimeout(r, 10));
      expect(toJson[0]).toEqual({ bytes: Array.from(PNG), filename: 'logo.png', correlationId: 'm1', meta: { w: 2 }, contentType: 'image/png' });
      // A publisher never receives its own message: the binary client sees the JSON client's two.
      expect(toBinary).toEqual([
        { bytes: [7, 8], contentType: 'application/x-pair', data: undefined },
        { bytes: undefined, contentType: undefined, data: { text: 'plain JSON still works' } },
      ]);
    } finally {
      binary.disconnect();
      json.disconnect();
    }
  });

  it('request() with a body as bytes, on either protocol; a binary socket answers with bytes', async () => {
    for (const protocol of ['binary', 'json'] as const) {
      const client = new MessageClient({ baseUrl: http(), protocol, reconnect: false });
      try {
        await connected(client);
        seen.length = 0;
        const result = await client.request({ method: 'PUT', path: '/upload', headers: { 'content-type': 'image/png' }, body: PNG }) as { status: number; body: unknown };
        expect(result.status).toBe(200);
        expect(seen).toEqual([{ url: '/upload', type: 'image/png', body: Buffer.from(PNG) }]);
        if (protocol === 'binary') expect(Array.from(result.body as Uint8Array)).toEqual([1, 2, 3]);
      } finally {
        client.disconnect();
      }
    }
  });
});
