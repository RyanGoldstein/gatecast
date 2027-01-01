/**
 * A MIXED fleet — one TypeScript pod (`startServer`) and one Rust pod
 * (`gatecast-server`) — sharing one transport, as during a rollout from one runtime
 * to the other. Each runtime's own suite proves its transport works; only
 * this proves the two speak the same wire format: Redis channel names and
 * envelope (`{...message, _source}`), and the Elasticsearch registry's
 * document ids, document shape, queries and the directed callback POST.
 *
 * The broker and registry are in-process fakes that implement exactly the
 * commands and APIs the transports use, so the test needs no service.
 *
 * Needs the Rust binary: `cargo build -p gatecast-server` at the repository root
 * (with `--features transport-multicast` for the multicast case). Skipped
 * when it is absent.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync, writeFileSync } from 'node:fs';
import { createServer as createHttpServer, type Server as HttpServer } from 'node:http';
import { createServer as createNetServer, type Server as NetServer, type Socket } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { startServer, type StartServerResult } from '../../src/server.js';

const RUST_BIN = new URL('../../../../target/debug/gatecast-server', import.meta.url).pathname;
const rustBuilt = existsSync(RUST_BIN);

type Frame = Record<string, unknown>;

function listen(server: NetServer | HttpServer): Promise<number> {
  return new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve((server.address() as { port: number }).port)));
}

async function freePort(): Promise<number> {
  const s = createNetServer();
  const port = await listen(s);
  await new Promise((r) => s.close(r));
  return port;
}

// ── A fake Redis: RESP2, enough for node-redis and the Rust client ────────

function resp(value: string | number | null | (string | number)[]): string {
  if (Array.isArray(value)) return `*${value.length}\r\n${value.map((v) => resp(v)).join('')}`;
  if (typeof value === 'number') return `:${value}\r\n`;
  if (value === null) return '$-1\r\n';
  return `$${Buffer.byteLength(value)}\r\n${value}\r\n`;
}

/** Parse every complete RESP array in `buf`; return them and the remainder. */
function parseCommands(buf: Buffer): [string[][], Buffer] {
  const out: string[][] = [];
  let at = 0;
  const line = (from: number): [string, number] | null => {
    const end = buf.indexOf('\r\n', from);
    return end < 0 ? null : [buf.subarray(from, end).toString(), end + 2];
  };
  for (;;) {
    const head = line(at);
    if (!head || !head[0].startsWith('*')) break;
    const count = Number(head[0].slice(1));
    let pos = head[1];
    const args: string[] = [];
    let complete = true;
    for (let i = 0; i < count; i++) {
      const len = line(pos);
      if (!len) { complete = false; break; }
      const n = Number(len[0].slice(1));
      if (buf.length < len[1] + n + 2) { complete = false; break; }
      args.push(buf.subarray(len[1], len[1] + n).toString());
      pos = len[1] + n + 2;
    }
    if (!complete) break;
    out.push(args);
    at = pos;
  }
  return [out, buf.subarray(at)];
}

function fakeRedis(): { server: NetServer; published: [string, string][] } {
  const patterns = new Map<Socket, string[]>();
  const published: [string, string][] = [];
  const server = createNetServer((socket) => {
    let pending = Buffer.alloc(0);
    socket.on('data', (chunk) => {
      const [commands, rest] = parseCommands(Buffer.concat([pending, chunk]));
      pending = rest;
      for (const [name, ...args] of commands) {
        const cmd = name.toUpperCase();
        if (cmd === 'PSUBSCRIBE') {
          const mine = patterns.get(socket) ?? [];
          for (const p of args) { mine.push(p); socket.write(resp(['psubscribe', p, mine.length])); }
          patterns.set(socket, mine);
        } else if (cmd === 'PUBLISH') {
          const [channel, message] = args;
          published.push([channel, message]);
          let n = 0;
          for (const [sub, list] of patterns) {
            for (const p of list) {
              if (p.endsWith('*') ? channel.startsWith(p.slice(0, -1)) : channel === p) {
                sub.write(resp(['pmessage', p, channel, message]));
                n += 1;
              }
            }
          }
          socket.write(resp(n));
        } else if (cmd === 'PING') {
          socket.write('+PONG\r\n');
        } else {
          socket.write('+OK\r\n');
        }
      }
    });
    socket.on('close', () => patterns.delete(socket));
    socket.on('error', () => {});
  });
  return { server, published };
}

// ── A fake Elasticsearch: the five APIs the transport uses ────────────────

interface Doc { [k: string]: unknown }
function fakeElasticsearch(): { server: HttpServer; docs: Map<string, Doc> } {
  const docs = new Map<string, Doc>();
  let indexed = false;
  const server = createHttpServer((req, res) => {
    let body = '';
    req.on('data', (c) => { body += c; });
    req.on('end', () => {
      const url = new URL(req.url ?? '/', 'http://es');
      const parts = url.pathname.split('/').filter(Boolean);
      const json = (status: number, value: unknown): void => {
        res.writeHead(status, { 'content-type': 'application/json' });
        res.end(JSON.stringify(value));
      };
      if (req.method === 'PUT' && parts.length === 1) {
        if (indexed) return json(400, { error: { type: 'resource_already_exists_exception' } });
        indexed = true;
        return json(200, { acknowledged: true });
      }
      if (parts[1] === '_doc' && parts.length === 3) {
        const id = decodeURIComponent(parts[2]);
        if (req.method === 'PUT') { docs.set(id, JSON.parse(body) as Doc); return json(201, { result: 'created' }); }
        if (req.method === 'DELETE') return docs.delete(id) ? json(200, { result: 'deleted' }) : json(404, { result: 'not_found' });
      }
      if (parts[1] === '_search') {
        const now = new Date().toISOString();
        return json(200, { hits: { hits: [...docs].filter(([, d]) => String(d.expiresAt) > now).map(([id, d]) => ({ _id: id, _source: d })) } });
      }
      if (parts[1] === '_delete_by_query') {
        const query = (JSON.parse(body) as { query: { term?: Record<string, string>; range?: { expiresAt: { lte: string } } } }).query;
        let deleted = 0;
        for (const [id, d] of docs) {
          const term = query.term && Object.entries(query.term)[0];
          const hit = term ? d[term[0]] === term[1] : query.range ? String(d.expiresAt) <= query.range.expiresAt.lte : false;
          if (hit) { docs.delete(id); deleted += 1; }
        }
        return json(200, { deleted });
      }
      if (parts[0] === '_bulk') {
        for (const line of body.split('\n').filter(Boolean)) docs.delete((JSON.parse(line) as { delete: { _id: string } }).delete._id);
        return json(200, { errors: false });
      }
      json(404, { error: 'unhandled' });
    });
  });
  return { server, docs };
}

// ── Clients and pods ──────────────────────────────────────────────────────

async function socket(url: string): Promise<{ id: string; send(f: Frame): void; frames: Frame[]; close(): void }> {
  const ws = new WebSocket(url, 'gatecast.json.v1');
  const frames: Frame[] = [];
  ws.onmessage = (e) => frames.push(JSON.parse(String(e.data)) as Frame);
  await new Promise<void>((resolve, reject) => { ws.onopen = () => resolve(); ws.onerror = () => reject(new Error(`ws ${url}`)); });
  await until(() => frames.length > 0);
  const hello = frames.shift()!;
  return { id: hello.connectionId as string, send: (f) => ws.send(JSON.stringify(f)), frames, close: () => ws.close() };
}

async function until(check: () => boolean, what = 'condition'): Promise<void> {
  for (let i = 0; i < 300 && !check(); i++) await new Promise((r) => setTimeout(r, 10));
  if (!check()) throw new Error(`timed out waiting for ${what}`);
}

const take = (frames: Frame[], action: string): Frame | undefined => {
  const i = frames.findIndex((f) => f.action === action || (action === 'message' && f.action === undefined));
  return i < 0 ? undefined : frames.splice(i, 1)[0];
};

async function rustPod(pubsub: object): Promise<{ proc: ChildProcess; base: string }> {
  const port = await freePort();
  const dir = mkdtempSync(join(tmpdir(), 'dp-pubsub-'));
  const config = join(dir, 'proxy.json');
  writeFileSync(config, JSON.stringify({
    port,
    backend: '127.0.0.1:9',
    routes: [{ name: 'all', path: '/', messaging: true }],
    control: { prefix: '/_', endpoints: ['callback', 'publish', 'message'] },
    pubsub,
  }));
  const proc = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
  let log = '';
  proc.stderr!.on('data', (c: Buffer) => { log += c.toString(); });
  await new Promise<void>((resolve, reject) => {
    const t = setTimeout(() => reject(new Error(`gatecast-server did not start: ${log}`)), 10_000);
    proc.stdout!.on('data', (c: Buffer) => { if (c.toString().includes('listening on tcp')) { clearTimeout(t); resolve(); } });
    proc.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}: ${log}`)));
  });
  return { proc, base: `ws://127.0.0.1:${port}` };
}

async function tsPod(pubsub: string, config: Record<string, object>): Promise<{ server: StartServerResult; base: string }> {
  const server = await startServer({
    port: 0,
    logPrefix: `parity-${pubsub}`,
    handlersDir: false,
    hooks: { messaging: true },
    backends: { default: 'http://127.0.0.1:9' },
    pubsub,
    pubsubConfig: config,
  });
  return { server, base: `ws://127.0.0.1:${(server.server.address() as { port: number }).port}` };
}

/** Both directions: a message published on one runtime reaches the other's subscriber, once. */
async function exchange(tsBase: string, rustBase: string, ready: () => Promise<void>): Promise<void> {
  const onTs = await socket(`${tsBase}/`);
  const onRust = await socket(`${rustBase}/`);
  const rustPublisher = await socket(`${rustBase}/`);
  const tsPublisher = await socket(`${tsBase}/`);
  for (const c of [onTs, onRust]) c.send({ topic: 'room', action: 'subscribe', _ref: 's' });
  await until(() => [onTs, onRust].every((c) => c.frames.some((f) => f.action === 'subscribed')), 'subscribed');
  for (const c of [onTs, onRust]) take(c.frames, 'subscribed');
  await ready();

  rustPublisher.send({ topic: 'room', data: { from: 'rust' }, _ref: 'p1' });
  await until(() => onTs.frames.length > 0 && onRust.frames.length > 0, 'rust publish delivered');
  tsPublisher.send({ topic: 'room', data: { from: 'ts' }, _ref: 'p2' });
  await until(() => onTs.frames.length > 1 && onRust.frames.length > 1, 'ts publish delivered');
  await new Promise((r) => setTimeout(r, 150)); // room for a duplicate echo to show up

  // Exactly one copy of each, identical on both runtimes, and as published.
  const expected = [{ topic: 'room', data: { from: 'rust' } }, { topic: 'room', data: { from: 'ts' } }];
  const strip = (f: Frame): Frame => { const { _ref: _r, ...rest } = f; return rest; };
  expect(onTs.frames.map(strip)).toEqual(expected);
  expect(onRust.frames.map(strip)).toEqual(expected);
  for (const c of [onTs, onRust, rustPublisher, tsPublisher]) c.close();
}

describe.runIf(rustBuilt)('a mixed TypeScript + Rust fleet on one transport', () => {
  describe('redis (broadcast)', () => {
    const redis = fakeRedis();
    let ts: { server: StartServerResult; base: string };
    let rust: { proc: ChildProcess; base: string };
    beforeAll(async () => {
      const port = await listen(redis.server);
      const url = `redis://127.0.0.1:${port}`;
      ts = await tsPod('redis', { redis: { url } });
      rust = await rustPod({ plugin: 'redis', redis: { url } });
    }, 20_000);
    afterAll(async () => {
      rust?.proc.kill();
      await ts?.server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
      redis.server.close();
    });

    it('⚠ delivers across runtimes, once, on the same channel and envelope', async () => {
      await exchange(ts.base, rust.base, async () => {});
      const channels = new Set(redis.published.map(([c]) => c));
      expect([...channels]).toEqual(['proxy:connections:pubsub:room']);
      const envelopes = redis.published.map(([, m]) => JSON.parse(m) as Frame);
      // The same envelope from both runtimes. The publisher's `_ref` does not
      // travel: only the publisher's own echo carries it (docs/LEADERSHIP.md "The wire").
      for (const e of envelopes) expect(Object.keys(e).sort()).toEqual(['_source', 'data', 'topic']);
      expect(new Set(envelopes.map((e) => e._source)).size).toBe(2);
    }, 20_000);
  });

  describe('elasticsearch (directed)', () => {
    const es = fakeElasticsearch();
    let ts: { server: StartServerResult; base: string };
    let rust: { proc: ChildProcess; base: string };
    beforeAll(async () => {
      const url = `http://127.0.0.1:${await listen(es.server)}`;
      ts = await tsPod('elasticsearch', { elasticsearch: { url, index: 'subs' } });
      rust = await rustPod({ plugin: 'elasticsearch', elasticsearch: { url, index: 'subs' } });
    }, 20_000);
    afterAll(async () => {
      rust?.proc.kill();
      await ts?.server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
      es.server.close();
    });

    it('⚠ shares one registry: same document ids and shape, delivered through callbacks', async () => {
      await exchange(ts.base, rust.base, async () => {
        await until(() => es.docs.size === 2, 'two subscription documents');
        const docs = [...es.docs];
        for (const [id, doc] of docs) {
          expect(id).toBe(`${String(doc.connectionId)}:room`);
          expect(Object.keys(doc).sort()).toEqual(['callbackUrl', 'connectionId', 'createdAt', 'exact', 'expiresAt', 'instanceId', 'topic']);
          expect(doc.exact).toBe('room');
          expect(String(doc.callbackUrl)).toMatch(/^http:\/\/127\.0\.0\.1:\d+\/_\/callback\//);
        }
        expect(new Set(docs.map(([, d]) => d.instanceId)).size).toBe(2);
      });
      // Closing a connection takes its document with it, on either runtime.
      await until(() => es.docs.size === 0, 'documents removed on close');
    }, 20_000);
  });

  describe('multicast (brokerless, signed)', () => {
    let ts: { server: StartServerResult; base: string } | undefined;
    let rust: { proc: ChildProcess; base: string } | undefined;
    let unavailable = '';
    beforeAll(async () => {
      const multicast = {
        address: '239.255.42.99',
        port: await freePort(),
        interfaceAddress: '127.0.0.1',
        loopback: true,
        secret: 'shared-secret',
      };
      try {
        rust = await rustPod({ plugin: 'multicast', multicast });
      } catch (err) {
        // A gatecast-server built without the feature refuses, naming it.
        if (/transport-multicast/.test(String(err))) { unavailable = 'gatecast-server built without transport-multicast'; return; }
        throw err;
      }
      ts = await tsPod('multicast', { multicast });
    }, 20_000);
    afterAll(async () => {
      rust?.proc.kill();
      await ts?.server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    });

    it('⚠ delivers across runtimes, once, through signed datagrams', async (ctx) => {
      if (unavailable) ctx.skip();
      // Datagrams are fire-and-forget: give both group memberships a moment.
      await exchange(ts!.base, rust!.base, async () => { await new Promise((r) => setTimeout(r, 300)); });
    }, 20_000);
  });

  // ── Live brokers: skipped unless the URL is set (as the Rust live tests) ──
  // KAFKA_TEST_BROKERS / AMQP_TEST_URL / POSTGRES_TEST_URL, gatecast-server built
  // with --features transports-all, and the optional client (kafkajs, amqplib,
  // pg) installed. Fresh names per run, so earlier runs cannot interfere.
  const run = Date.now().toString(36);
  const live: Array<[string, string | undefined, (url: string) => { ts: object; rust: object }]> = [
    ['kafka', process.env.KAFKA_TEST_BROKERS, (brokers) => {
      const kafka = { brokers, topic: `gatecast-parity-${run}` };
      return { ts: { kafka }, rust: { plugin: 'kafka', kafka } };
    }],
    ['amqp', process.env.AMQP_TEST_URL, (url) => {
      const amqp = { url, exchange: `gatecast-parity-${run}` };
      return { ts: { amqp }, rust: { plugin: 'amqp', amqp } };
    }],
    ['postgres', process.env.POSTGRES_TEST_URL, (url) => {
      const postgres = { url, channel: `gatecast_parity_${run}` };
      return { ts: { postgres }, rust: { plugin: 'postgres', postgres } };
    }],
  ];
  for (const [name, url, configs] of live) {
    describe.runIf(Boolean(url))(`${name} (LIVE broker)`, () => {
      let ts: { server: StartServerResult; base: string } | undefined;
      let rust: { proc: ChildProcess; base: string } | undefined;
      beforeAll(async () => {
        const { ts: tsConfig, rust: rustConfig } = configs(url!);
        rust = await rustPod(rustConfig);
        ts = await tsPod(name, tsConfig as Record<string, object>);
      }, 30_000);
      afterAll(async () => {
        rust?.proc.kill();
        await ts?.server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
      });

      it('⚠ delivers across runtimes, once, through a real broker', async () => {
        // Consumers join asynchronously and read from LATEST, so anything sent
        // before they are assigned is (correctly) never delivered. A new Kafka
        // consumer group takes seconds to join; the others are quick.
        const settle = name === 'kafka' ? 10_000 : 2_000;
        await exchange(ts!.base, rust!.base, async () => { await new Promise((r) => setTimeout(r, settle)); });
      }, 40_000);
    });
  }
});
