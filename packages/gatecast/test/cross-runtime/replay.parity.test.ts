/**
 * Replay (docs/REPLAY.md): the SAME resume session against both runtimes — the
 * TypeScript server (`startServer`) and the Rust one (`gatecast-server`) —
 * compared reply for reply, key order included. Connection ids, replay ids and
 * ports differ by nature; they are normalized away.
 *
 * With `REPLAY_REDIS_URL` set (a scratch Redis), a mixed fleet too: one store,
 * written by one runtime and resumed from by the other.
 *
 * Needs the Rust binary: `cargo build -p gatecast-server` at the repository root.
 * Skipped when it is absent, so this suite never fails for want of a build.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { startServer, type StartServerResult } from '../../src/server.js';

const RUST_BIN = new URL('../../../../target/debug/gatecast-server', import.meta.url).pathname;
const rustBuilt = existsSync(RUST_BIN);
const REDIS_URL = process.env.REPLAY_REDIS_URL;

type Frame = Record<string, unknown>;

/** The routes, as a TypeScript handler and as Rust route JSON. */
const REPLAY = { maxMessages: 3, topics: { 'presence.*': false, '**': true } };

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

/** Connection ids, replay ids and addresses, numbered in order of appearance. */
function normalizer() {
  const conns = new Map<string, string>();
  const ids = new Map<string, string>();
  return (v: unknown): unknown => JSON.parse(
    JSON.stringify(v)
      .replace(/[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}/g, (id) => {
        if (!conns.has(id)) conns.set(id, `<conn${conns.size + 1}>`);
        return conns.get(id)!;
      })
      .replace(/"id":"([0-9a-z]+-[0-9a-z]+-[0-9a-z]+)"/g, (_m, id: string) => {
        if (!ids.has(id)) ids.set(id, `<id${ids.size + 1}>`);
        return `"id":"${ids.get(id)!}"`;
      })
      .replace(/\/callback\/(<conn\d+>)\/[0-9a-f]+/g, '/callback/$1/<sig>')
      // A pattern subscription's `at`: each server's clock.
      .replace(/"at":\d+/g, '"at":"<at>"')
      .replace(/https?:\/\/127\.0\.0\.1:\d+/g, '<base>'),
  );
}

/** One scripted session; returns the transcript, normalized. */
async function session(base: string): Promise<unknown[]> {
  const ws = base.replace(/^http/, 'ws');
  const norm = normalizer();
  const out: unknown[] = [];
  const open = async (path: string) => { const c = await socket(`${ws}${path}`); await c.next(); return c; };

  const writer = await open('/chat');
  let reader = await open('/chat');
  reader.send({ topic: 'chat.1', action: 'subscribe', _ref: 's1' });
  out.push(['subscribe', norm(await reader.next())]);

  // A client cannot choose the id; the gateway appends one.
  writer.send({ topic: 'chat.1', data: { n: 1 }, id: 'forged', _ref: 'p1' });
  out.push(['publish-ack', norm(await writer.next())]);
  const first = await reader.next();
  out.push(['received', norm(first)]);

  // Away while two more are published; back, resuming from the last id.
  reader.close();
  for (const n of [2, 3]) {
    writer.send({ topic: 'chat.1', data: { n }, _ref: `p${n}` });
    await writer.next();
  }
  reader = await open('/chat');
  reader.send({ topic: 'chat.1', action: 'subscribe', since: first.id, _ref: 's2' });
  out.push(['replayed-1', norm(await reader.next())], ['replayed-2', norm(await reader.next())], ['resumed', norm(await reader.next())]);

  // Missed more than is kept (maxMessages 3): a gap.
  for (const n of [4, 5, 6]) {
    writer.send({ topic: 'chat.1', data: { n }, _ref: `p${n}` });
    await writer.next();
    await reader.next();
  }
  const late = await open('/chat');
  late.send({ topic: 'chat.1', action: 'subscribe', since: first.id, _ref: 's3' });
  out.push(['aged-out', norm(await late.next())]);

  // What a resume cannot answer is a gap.
  late.send({ topic: 'chat.1', action: 'subscribe', since: 'nope-1-x', _ref: 's4' });
  out.push(['unknown-since', norm(await late.next())]);
  late.send({ topic: 'presence.1', action: 'subscribe', since: 'nope-1-x', _ref: 's5' });
  out.push(['unrecorded-topic', norm(await late.next())]);
  late.send({ topic: 'chat.*', action: 'subscribe', since: 'nope-1-x', _ref: 's6' });
  out.push(['pattern', norm(await late.next())]);
  const plain = await open('/plain');
  plain.send({ topic: 'chat.1', action: 'subscribe', since: first.id, _ref: 's7' });
  out.push(['route-without-replay', norm(await plain.next())]);

  // A pattern: told `at`; resumed per topic it saw, and a new topic from at.
  // The resume's at is moved past the clock margin so it starts after this
  // server's memory began (otherwise, rightly, a gap).
  let watcherP = await open('/chat');
  watcherP.send({ topic: 'room.*', action: 'subscribe', _ref: 'sp1' });
  const subscribedP = await watcherP.next();
  out.push(['pattern-subscribed', norm(subscribedP)]);
  const atP = (subscribedP.data as { at: number }).at + 2_000;
  writer.send({ topic: 'room.a', data: { n: 1 }, _ref: 'pp1' });
  await writer.next();
  const seenP = await watcherP.next();
  watcherP.close();
  writer.send({ topic: 'room.a', data: { n: 2 }, _ref: 'pp2' });
  await writer.next();
  writer.send({ topic: 'room.b', data: { n: 1 }, _ref: 'pp3' });
  await writer.next();
  watcherP = await open('/chat');
  watcherP.send({ topic: 'room.*', action: 'subscribe', since: { topics: { 'room.a': seenP.id }, at: atP }, _ref: 'sp2' });
  out.push(['pattern-replayed-1', norm(await watcherP.next())], ['pattern-replayed-2', norm(await watcherP.next())], ['pattern-resumed', norm(await watcherP.next())]);
  watcherP.send({ topic: 'room.*', action: 'subscribe', since: { topics: { 'room.a': seenP.id } }, _ref: 'sp3' });
  out.push(['pattern-no-at', norm(await watcherP.next())]);
  watcherP.close();

  // An unrecorded topic's messages carry no id.
  late.send({ topic: 'presence.1', data: { here: true }, echo: true, _ref: 'p7' });
  const presence = [norm(await late.next()), norm(await late.next())]
    .sort((x, y) => JSON.stringify(x).localeCompare(JSON.stringify(y)));
  out.push(['presence', presence]);

  // The publish endpoint records too: resumed across two of its publishes.
  const viaEndpoint = (k: number) => fetch(`${base}/_/publish/chat.9`, {
    method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ k }),
  }).then((r) => r.status);
  const watcher = await open('/chat');
  watcher.send({ topic: 'chat.9', action: 'subscribe', _ref: 's8' });
  await watcher.next();
  out.push(["publish-endpoint", await viaEndpoint(1)]);
  const fromEndpoint = await watcher.next();
  out.push(["endpoint-received", norm(fromEndpoint)]);
  watcher.close();
  await viaEndpoint(2);
  const fresh = await open('/chat');
  fresh.send({ topic: 'chat.9', action: 'subscribe', since: fromEndpoint.id, _ref: 's9' });
  out.push(['endpoint-replayed', norm(await fresh.next())], ['endpoint-resumed', norm(await fresh.next())]);

  // Ephemeral (a frame's or the endpoint's `ephemeral: true`): delivered and
  // acknowledged without an id, and never replayed.
  const eph = await open('/chat');
  eph.send({ topic: 'chat.e', action: 'subscribe', _ref: 'se1' });
  await eph.next();
  writer.send({ topic: 'chat.e', data: { n: 1 }, _ref: 'pe1' });
  await writer.next();
  const kept = await eph.next();
  writer.send({ topic: 'chat.e', data: { n: 2 }, ephemeral: true, id: 'forged', _ref: 'pe2' });
  out.push(['ephemeral-ack', norm(await writer.next())], ['ephemeral-received', norm(await eph.next())]);
  out.push(['ephemeral-endpoint', await fetch(`${base}/_/publish/chat.e`, {
    method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ k: 3, ephemeral: true }),
  }).then((r) => r.status)]);
  out.push(['ephemeral-endpoint-received', norm(await eph.next())]);
  writer.send({ topic: 'chat.e', data: { n: 4 }, _ref: 'pe4' });
  await writer.next();
  await eph.next();
  eph.send({ topic: 'chat.e', action: 'subscribe', since: kept.id, _ref: 'se2' });
  out.push(['ephemeral-not-replayed', norm(await eph.next())], ['ephemeral-resumed', norm(await eph.next())]);

  for (const c of [writer, reader, late, plain, fresh, eph]) c.close();
  return out;
}

/** Start `gatecast-server` with these routes; resolves to its base URL. */
async function startRust(routes: unknown[], extra: Record<string, unknown> = {}): Promise<{ base: string; child: ChildProcess; dir: string }> {
  const port = await freePort();
  const dir = mkdtempSync(join(tmpdir(), 'gc-replay-parity-'));
  const config = join(dir, 'proxy.json');
  writeFileSync(config, JSON.stringify({
    port,
    backend: '127.0.0.1:9',
    routes,
    control: { prefix: '/_', endpoints: ['callback', 'publish', 'message'] },
    // Rust refuses a connectionless publish without provenance (TypeScript
    // serves it and warns); this listener says it is internal.
    provenance: { surfaceTrusted: true },
    ...extra,
  }));
  const child = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
  await new Promise<void>((resolve, reject) => {
    const t = setTimeout(() => reject(new Error('gatecast-server did not start')), 10_000);
    child.stdout!.on('data', (chunk: Buffer) => {
      if (chunk.toString().includes('listening on tcp')) { clearTimeout(t); resolve(); }
    });
    child.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}`)));
  });
  return { base: `http://127.0.0.1:${port}`, child, dir };
}

/** Start the TypeScript server with the same routes, as handler files. */
async function startTs(dir: string, redis?: { url: string; keyPrefix: string }): Promise<StartServerResult> {
  writeFileSync(join(dir, 'a-chat.js'), `export default { name: 'chat', shouldHandle: '/chat', auth: false, messaging: true, replay: ${JSON.stringify(REPLAY)} };`);
  writeFileSync(join(dir, 'b-plain.js'), `export default { name: 'plain', shouldHandle: '/plain', auth: false, messaging: true };`);
  return startServer({
    port: 0,
    logPrefix: 'replay-parity-ts',
    handlersDir: dir,
    // The Redis transport is a built-in plugin: on only for the fleet.
    builtinPlugins: Boolean(redis),
    backends: { default: 'http://127.0.0.1:9' },
    surfaces: { main: { proxy: true, endpoints: ['publish', 'callback', 'message'] } },
    ...(redis ? { pubsubConfig: { redis } } : {}),
  });
}

const RUST_ROUTES = [
  { name: 'chat', path: '/chat', messaging: true, replay: REPLAY },
  { name: 'plain', path: '/plain', messaging: true },
];

describe.skipIf(!rustBuilt)('replay — the same resume session against TypeScript and Rust', () => {
  let ts: StartServerResult;
  let tsDir: string;
  let rust: { base: string; child: ChildProcess; dir: string };

  beforeAll(async () => {
    tsDir = mkdtempSync(join(tmpdir(), 'gc-replay-parity-ts-'));
    ts = await startTs(tsDir);
    rust = await startRust(RUST_ROUTES);
  }, 20_000);

  afterAll(async () => {
    rust?.child.kill();
    await ts?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    for (const dir of [tsDir, rust?.dir]) if (dir) rmSync(dir, { recursive: true, force: true });
  });

  it('⚠ a client sees the same thing from both — reply for reply, key order included', async () => {
    const fromTs = await session(`http://127.0.0.1:${(ts.server.address() as { port: number }).port}`);
    const fromRust = await session(rust.base);
    if (process.env.PARITY_DUMP) console.log(JSON.stringify(fromTs, null, 0));
    expect(fromRust).toEqual(fromTs);
    expect(JSON.stringify(fromRust)).toBe(JSON.stringify(fromTs));
  }, 20_000);
});

describe.skipIf(!rustBuilt || !REDIS_URL)('replay — a mixed fleet shares one Redis store', () => {
  const keyPrefix = `gc-replay-parity-${Date.now().toString(36)}:`;
  let ts: StartServerResult;
  let tsDir: string;
  let rust: { base: string; child: ChildProcess; dir: string };

  beforeAll(async () => {
    tsDir = mkdtempSync(join(tmpdir(), 'gc-replay-fleet-ts-'));
    ts = await startTs(tsDir, { url: REDIS_URL!, keyPrefix });
    rust = await startRust(RUST_ROUTES, { pubsub: { redis: { url: REDIS_URL, keyPrefix } } });
  }, 20_000);

  afterAll(async () => {
    rust?.child.kill();
    await ts?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    for (const dir of [tsDir, rust?.dir]) if (dir) rmSync(dir, { recursive: true, force: true });
  });

  /** Publish three on `from` (the first seen by a subscriber), resume on `to`. */
  async function across(from: string, to: string, topic: string): Promise<{ frames: Frame[]; ack: Frame }> {
    const ws = (b: string) => b.replace(/^http/, 'ws');
    const open = async (b: string) => { const c = await socket(`${ws(b)}/chat`); await c.next(); return c; };
    const writer = await open(from);
    const reader = await open(from);
    reader.send({ topic, action: 'subscribe', _ref: 's' });
    await reader.next();
    // A subscriber on the other instance: it receives them through the transport.
    const listener = await open(to);
    listener.send({ topic, action: 'subscribe', _ref: 'l' });
    await listener.next();
    await new Promise((r) => setTimeout(r, 100)); // the transport's subscription
    writer.send({ topic, data: { n: 1 }, _ref: 'p1' });
    await writer.next();
    const first = await reader.next();
    reader.close();
    for (const n of [2, 3]) {
      writer.send({ topic, data: { n }, _ref: `p${n}` });
      await writer.next();
    }
    // Redis writes are in the background: wait until the store holds all three.
    for (let i = 0; i < 300 && (await stored(topic)).length < 3; i++) await new Promise((r) => setTimeout(r, 10));
    const other = await open(to);
    other.send({ topic, action: 'subscribe', since: first.id, _ref: 'r' });
    // Everything up to the reply, so a failure shows what came back.
    const frames: Frame[] = [];
    let ack = await other.next();
    while (ack.action !== 'subscribed') { frames.push(ack); ack = await other.next(); }
    writer.close(); other.close(); listener.close();
    return { frames, ack };
  }

  /** The store's entries for `topic`: written once, by the instance that gave the id. */
  async function stored(topic: string): Promise<unknown[]> {
    const { createClient } = (await import('redis')) as unknown as {
      createClient(o: { url: string }): { connect(): Promise<unknown>; lRange(k: string, a: number, b: number): Promise<string[]>; quit(): Promise<unknown> };
    };
    const client = createClient({ url: REDIS_URL! });
    await client.connect();
    try {
      const key = `${keyPrefix.replace(/:$/, '')}:replay:${topic}`;
      return (await client.lRange(key, 0, -1)).map((raw) => (JSON.parse((JSON.parse(raw) as { frame: string }).frame) as Frame).data);
    } finally {
      await client.quit();
    }
  }

  it('TypeScript records, Rust resumes', async () => {
    const tsBase = `http://127.0.0.1:${(ts.server.address() as { port: number }).port}`;
    const { frames, ack } = await across(tsBase, rust.base, 'fleet.1');
    expect(frames.map((f) => f.data)).toEqual([{ n: 2 }, { n: 3 }]);
    expect(ack).toEqual({ topic: 'fleet.1', action: 'subscribed', _ref: 'r', data: { replayed: 2 } });
    // The other instance received them through the transport too — and did not write them again.
    await new Promise((r) => setTimeout(r, 200));
    expect(await stored('fleet.1')).toEqual([{ n: 1 }, { n: 2 }, { n: 3 }]);
  }, 20_000);

  it('Rust records, TypeScript resumes', async () => {
    const tsBase = `http://127.0.0.1:${(ts.server.address() as { port: number }).port}`;
    const { frames, ack } = await across(rust.base, tsBase, 'fleet.2');
    expect(frames.map((f) => f.data)).toEqual([{ n: 2 }, { n: 3 }]);
    expect(ack).toEqual({ topic: 'fleet.2', action: 'subscribed', _ref: 'r', data: { replayed: 2 } });
    // The other instance received them through the transport too — and did not write them again.
    await new Promise((r) => setTimeout(r, 200));
    expect(await stored('fleet.2')).toEqual([{ n: 1 }, { n: 2 }, { n: 3 }]);
  }, 20_000);
});
