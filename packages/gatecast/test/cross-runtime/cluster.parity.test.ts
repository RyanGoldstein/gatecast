/**
 * The cluster across runtimes (docs/CLUSTER.md): a TypeScript pod
 * (`startServer`) and a Rust pod (`gatecast-server`) on one Redis — the
 * transport and the leases — hear each other's `hello`, keep their leases, and
 * each forwards the other's pod-addressed callback URL to it, as one hop.
 *
 * The Redis is an in-process fake implementing exactly the commands used.
 * Needs the Rust binary (`cargo build -p gatecast-server`); skipped without it.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync, writeFileSync } from 'node:fs';
import { createServer as createNetServer, type Server as NetServer, type Socket } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { CLUSTER_TOPIC } from '../../src/cluster-route.js';
import { getCluster } from '../../src/cluster.js';
import { startServer, type StartServerResult } from '../../src/server.js';

const RUST_BIN = new URL('../../../../target/debug/gatecast-server', import.meta.url).pathname;
const rustBuilt = existsSync(RUST_BIN);

type Frame = Record<string, unknown>;

function listen(server: NetServer): Promise<number> {
  return new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve((server.address() as { port: number }).port)));
}

async function freePort(): Promise<number> {
  const s = createNetServer();
  const port = await listen(s);
  await new Promise((r) => s.close(r));
  return port;
}

async function until(check: () => boolean, what: string): Promise<void> {
  for (let i = 0; i < 1000 && !check(); i++) await new Promise((r) => setTimeout(r, 10));
  if (!check()) throw new Error(`timed out waiting for ${what}`);
}

// ── A fake Redis: pub-sub plus SET/GET/DEL ────────────────────────────────

function resp(value: string | number | null | (string | number)[]): string {
  if (Array.isArray(value)) return `*${value.length}\r\n${value.map((v) => resp(v)).join('')}`;
  if (typeof value === 'number') return `:${value}\r\n`;
  if (value === null) return '$-1\r\n';
  return `$${Buffer.byteLength(value)}\r\n${value}\r\n`;
}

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

function fakeRedis(): { server: NetServer; published: [string, string][]; keys: Map<string, string> } {
  const patterns = new Map<Socket, string[]>();
  const published: [string, string][] = [];
  const keys = new Map<string, string>();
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
        } else if (cmd === 'SET') {
          keys.set(args[0], args[1]);
          socket.write('+OK\r\n');
        } else if (cmd === 'GET') {
          socket.write(resp(keys.get(args[0]) ?? null));
        } else if (cmd === 'DEL') {
          socket.write(resp(keys.delete(args[0]) ? 1 : 0));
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
  return { server, published, keys };
}

async function socket(url: string): Promise<{ id: string; callbackUrl: string; send(f: Frame): void; frames: Frame[]; close(): void }> {
  const ws = new WebSocket(url, 'gatecast.json.v1');
  const frames: Frame[] = [];
  ws.onmessage = (e) => frames.push(JSON.parse(String(e.data)) as Frame);
  await new Promise<void>((resolve, reject) => { ws.onopen = () => resolve(); ws.onerror = () => reject(new Error(`ws ${url}`)); });
  await until(() => frames.length > 0, 'greeting');
  const hello = frames.shift()!;
  return { id: hello.connectionId as string, callbackUrl: hello.callbackUrl as string, send: (f) => ws.send(JSON.stringify(f)), frames, close: () => ws.close() };
}

describe.runIf(rustBuilt)('the cluster across runtimes (redis transport and leases)', () => {
  const redis = fakeRedis();
  let ts: StartServerResult;
  let rust: ChildProcess;
  let tsPort: number;
  let rustPort: number;

  beforeAll(async () => {
    const url = `redis://127.0.0.1:${await listen(redis.server)}`;
    tsPort = await freePort();
    ts = await startServer({
      port: tsPort,
      logPrefix: 'cluster-parity',
      handlersDir: false,
      hooks: { messaging: true },
      backends: { default: 'http://127.0.0.1:9' },
      pubsub: 'redis',
      pubsubConfig: { redis: { url } },
      callbackBaseUrl: `http://127.0.0.1:${tsPort}`,
      cluster: true,
    });

    rustPort = await freePort();
    const dir = mkdtempSync(join(tmpdir(), 'gc-cluster-'));
    const config = join(dir, 'proxy.json');
    writeFileSync(config, JSON.stringify({
      port: rustPort,
      backend: '127.0.0.1:9',
      routes: [{ name: 'all', path: '/', messaging: true }],
      control: { prefix: '/_', endpoints: ['callback', 'publish', 'message'] },
      pubsub: { plugin: 'redis', redis: { url } },
      callbackBaseUrl: `http://127.0.0.1:${rustPort}`,
      cluster: true,
    }));
    rust = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
    let log = '';
    rust.stderr!.on('data', (c: Buffer) => { log += c.toString(); });
    await new Promise<void>((resolve, reject) => {
      const t = setTimeout(() => reject(new Error(`gatecast-server did not start: ${log}`)), 10_000);
      rust.stdout!.on('data', (c: Buffer) => { if (c.toString().includes('listening on tcp')) { clearTimeout(t); resolve(); } });
      rust.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}: ${log}`)));
    });
  }, 20_000);

  afterAll(async () => {
    rust?.kill();
    await ts?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    redis.server.close();
  });

  /** The hellos seen on the transport, by base. */
  const hellos = (): Frame[] => redis.published
    .filter(([channel]) => channel.endsWith(CLUSTER_TOPIC))
    .map(([, m]) => JSON.parse(m) as Frame);

  it('⚠ each hears the other\'s hello, in one format, and both keep a lease', async () => {
    await until(() => hellos().some((h) => h.base === `http://127.0.0.1:${rustPort}`), 'the Rust hello');
    await until(() => hellos().some((h) => h.base === `http://127.0.0.1:${tsPort}`), 'the TypeScript hello');
    const rustHello = hellos().find((h) => h.base === `http://127.0.0.1:${rustPort}`)!;
    const tsHello = hellos().find((h) => h.base === `http://127.0.0.1:${tsPort}`)!;
    // The same message from both, in the transport's envelope.
    const shape = (h: Frame): string[] => Object.keys(h).filter((k) => k !== '_source' && k !== 'topic').sort();
    expect(shape(rustHello)).toEqual(['base', 'from', 'op']);
    expect(shape(tsHello)).toEqual(['base', 'from', 'op']);
    expect(rustHello.op).toBe('hello');
    expect(rustHello.from).toMatch(/^[a-z0-9]{32}$/);
    expect(tsHello.from).toBe(getCluster()!.tag);

    await until(() => getCluster()!.registry.baseOf(rustHello.from as string, Date.now()) === `http://127.0.0.1:${rustPort}`, 'TypeScript registers Rust');
    await until(() => [...redis.keys].some(([k, v]) => k.endsWith(`:inst:${rustHello.from as string}`) && v === `http://127.0.0.1:${rustPort}`), 'the Rust lease');
    await until(() => [...redis.keys].some(([k, v]) => k.endsWith(`:inst:${tsHello.from as string}`) && v === `http://127.0.0.1:${tsPort}`), 'the TypeScript lease');
    // Both use one key layout.
    const prefixes = new Set([...redis.keys.keys()].filter((k) => k.includes(':inst:')).map((k) => k.slice(0, k.indexOf(':inst:'))));
    expect(prefixes.size).toBe(1);
  }, 20_000);

  it('⚠ a Rust connection\'s callback, posted to the TypeScript pod, reaches it', async () => {
    await until(() => hellos().some((h) => h.base === `http://127.0.0.1:${tsPort}`), 'hellos');
    const onRust = await socket(`ws://127.0.0.1:${rustPort}/`);
    expect(onRust.callbackUrl).toMatch(new RegExp(`^http://127\\.0\\.0\\.1:${rustPort}/_/i/[a-z0-9]+/callback/`));
    await until(() => getCluster()!.registry.others(Date.now()).length > 0, 'TypeScript knows Rust');
    const viaTs = onRust.callbackUrl.replace(`:${rustPort}/`, `:${tsPort}/`);
    const answer = await fetch(viaTs, { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{"to":"rust"}' });
    expect(answer.status).toBe(202);
    await until(() => onRust.frames.length > 0, 'delivered on Rust');
    expect(onRust.frames[0]).toEqual({ to: 'rust' });
    onRust.close();
  }, 20_000);

  it('⚠ a TypeScript connection\'s callback, posted to the Rust pod, reaches it', async () => {
    const onTs = await socket(`ws://127.0.0.1:${tsPort}/`);
    expect(onTs.callbackUrl).toMatch(new RegExp(`^http://127\\.0\\.0\\.1:${tsPort}/_/i/${getCluster()!.tag}/callback/`));
    const viaRust = onTs.callbackUrl.replace(`:${tsPort}/`, `:${rustPort}/`);
    let status = 0;
    // The Rust pod may not have heard the TypeScript hello yet: it answers 404 until it has.
    for (let i = 0; i < 100 && status !== 202; i++) {
      status = (await fetch(viaRust, { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{"to":"ts"}' })).status;
      if (status !== 202) await new Promise((r) => setTimeout(r, 100));
    }
    expect(status).toBe(202);
    await until(() => onTs.frames.length > 0, 'delivered on TypeScript');
    expect(onTs.frames[0]).toEqual({ to: 'ts' });
    onTs.close();
  }, 20_000);

  it('both refuse a client gatecast\'s own topics', async () => {
    for (const port of [tsPort, rustPort]) {
      const client = await socket(`ws://127.0.0.1:${port}/`);
      client.send({ topic: CLUSTER_TOPIC, action: 'subscribe', _ref: 's' });
      await until(() => client.frames.length > 0, `refusal on ${port}`);
      expect(client.frames[0].action).toBe('error');
      client.close();
    }
  }, 20_000);
});
