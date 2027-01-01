/**
 * Presence (docs/PRESENCE.md): the SAME session against both runtimes — the
 * TypeScript server (`startServer`) and the Rust one (`gatecast-server`) —
 * compared frame for frame, key order included. Connection ids and `since`
 * (each server's clock) are normalized away.
 *
 * With `LEADERSHIP_REDIS_URL` set (a scratch Redis), a mixed fleet too: members
 * on a TypeScript pod and a Rust pod see each other, and a killed pod's members
 * leave after the lease.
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

type Frame = Record<string, unknown>;

const PRESENCE = { topics: { 'doc.*': { maxDataBytes: 32 }, 'room.*': { data: 'all' } } };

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

/** Connection ids numbered in order of appearance; `since` is each server's clock; ports and signatures. */
function normalizer() {
  const conns = new Map<string, string>();
  return (v: unknown): unknown => JSON.parse(
    JSON.stringify(v)
      .replace(/[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}/g, (id) => {
        if (!conns.has(id)) conns.set(id, `<conn${conns.size + 1}>`);
        return conns.get(id)!;
      })
      .replace(/\/callback\/(<conn\d+>)\/[0-9a-f]+/g, '/callback/$1/<sig>')
      .replace(/https?:\/\/127\.0\.0\.1:\d+/g, '<base>')
      .replace(/"since":\d+(\.\d+)?/g, '"since":"<since>"'),
  );
}

const tick = (): Promise<void> => new Promise((r) => setTimeout(r, 5));

/** One scripted session; returns the transcript, normalized. */
async function session(base: string): Promise<unknown[]> {
  const ws = base.replace(/^http/, 'ws');
  const norm = normalizer();
  const out: unknown[] = [];
  const open = async () => {
    const c = await socket(`${ws}/docs`);
    out.push(['hello', norm(await c.next())]);
    return c;
  };

  // The first member: the list (only itself), then the reply.
  const a = await open();
  a.send({ topic: 'doc.1', action: 'subscribe', _ref: 'sa' });
  out.push(['a-list', norm(await a.next())], ['a-subscribed', norm(await a.next())]);
  await tick();

  // A second: it is told both; the first is told it joined.
  const b = await open();
  b.send({ topic: 'doc.1', action: 'subscribe', _ref: 'sb' });
  out.push(['b-list', norm(await b.next())], ['b-subscribed', norm(await b.next())]);
  out.push(['a-join', norm(await a.next())]);

  // Set: the setter's reply and the update, in the order each runtime sends them.
  a.send({ topic: 'doc.1', action: 'presence', data: { name: 'A' }, _ref: 'p1' });
  out.push(['a-set-1', norm(await a.next())], ['a-set-2', norm(await a.next())]);
  out.push(['b-update', norm(await b.next())]);

  // The same data again: acknowledged, no update.
  a.send({ topic: 'doc.1', action: 'presence', data: { name: 'A' }, _ref: 'p2' });
  out.push(['a-same', norm(await a.next())]);

  // Refusals: too large (32 bytes), no data, not a member.
  a.send({ topic: 'doc.1', action: 'presence', data: { name: 'x'.repeat(40) }, _ref: 'p3' });
  out.push(['too-large', norm(await a.next())]);
  a.send({ topic: 'doc.1', action: 'presence', _ref: 'p4' });
  out.push(['invalid', norm(await a.next())]);
  a.send({ topic: 'doc.2', action: 'presence', data: 1, _ref: 'p5' });
  out.push(['not-member', norm(await a.next())]);

  // null clears the data.
  b.send({ topic: 'doc.1', action: 'presence', data: null, _ref: 'p6' });
  out.push(['b-clear-unchanged', norm(await b.next())]);
  a.send({ topic: 'doc.1', action: 'presence', data: null, _ref: 'p7' });
  out.push(['a-clear-1', norm(await a.next())], ['a-clear-2', norm(await a.next())]);
  out.push(['b-cleared', norm(await b.next())]);

  // A topic without a presence rule: `presence` is an ordinary publish.
  a.send({ topic: 'chat.1', action: 'presence', data: { x: 1 }, _ref: 'p8' });
  out.push(['no-rule', norm(await a.next())]);

  // A pattern subscriber is not a member.
  const c = await open();
  c.send({ topic: 'doc.*', action: 'subscribe', _ref: 'sc' });
  out.push(['c-pattern', norm(await c.next())]);
  c.send({ topic: 'doc.1', action: 'presence', data: 1, _ref: 'p9' });
  out.push(['c-not-member', norm(await c.next())]);

  // Leaving: unsubscribe, then a closed socket.
  b.send({ topic: 'doc.1', action: 'unsubscribe', _ref: 'ub' });
  out.push(['b-unsubscribed', norm(await b.next())]);
  out.push(['a-leave', norm(await a.next())]);
  await tick();
  b.send({ topic: 'doc.1', action: 'subscribe', _ref: 'sb2' });
  out.push(['b-list-2', norm(await b.next())], ['b-subscribed-2', norm(await b.next())]);
  out.push(['a-join-2', norm(await a.next())]);
  a.close();
  out.push(['b-leave', norm(await b.next())]);

  for (const s of [b, c]) s.close();
  return out;
}

async function startRust(routes: unknown[], extra: Record<string, unknown> = {}): Promise<{ base: string; child: ChildProcess; dir: string }> {
  const port = (extra.port as number | undefined) ?? await freePort();
  const dir = mkdtempSync(join(tmpdir(), 'gc-presence-parity-'));
  const config = join(dir, 'proxy.json');
  writeFileSync(config, JSON.stringify({
    port,
    backend: '127.0.0.1:9',
    routes,
    control: { prefix: '/_', endpoints: ['callback', 'publish', 'message'] },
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

async function startTs(dir: string, extra: Record<string, unknown> = {}): Promise<StartServerResult> {
  writeFileSync(join(dir, 'docs.js'), `export default { name: 'docs', shouldHandle: '/docs', auth: false, messaging: true, presence: ${JSON.stringify(PRESENCE)} };`);
  return startServer({
    port: 0,
    logPrefix: 'presence-parity-ts',
    handlersDir: dir,
    builtinPlugins: false,
    backends: { default: 'http://127.0.0.1:9' },
    surfaces: { main: { proxy: true, endpoints: ['publish', 'callback', 'message'] } },
    ...extra,
  });
}

describe.skipIf(!rustBuilt)('presence — the same session against TypeScript and Rust', () => {
  let ts: StartServerResult;
  let tsDir: string;
  let rust: { base: string; child: ChildProcess; dir: string };

  beforeAll(async () => {
    tsDir = mkdtempSync(join(tmpdir(), 'gc-presence-parity-ts-'));
    ts = await startTs(tsDir);
    rust = await startRust([{ name: 'docs', path: '/docs', messaging: true, presence: PRESENCE }]);
  }, 20_000);

  afterAll(async () => {
    rust?.child.kill();
    await ts?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    for (const dir of [tsDir, rust?.dir]) if (dir) rmSync(dir, { recursive: true, force: true });
  });

  it('⚠ a client sees the same thing from both — frame for frame, key order included', async () => {
    const fromTs = await session(`http://127.0.0.1:${(ts.server.address() as { port: number }).port}`);
    const fromRust = await session(rust.base);
    if (process.env.PARITY_DUMP) console.log(JSON.stringify(fromTs, null, 0));
    expect(fromRust).toEqual(fromTs);
    expect(JSON.stringify(fromRust)).toBe(JSON.stringify(fromTs));
  }, 20_000);
});

const REDIS_URL = process.env.LEADERSHIP_REDIS_URL;
const TIMING = { intervalMs: 100, leaseMs: 1000 };

/** Frames until one matches, or 3 s. */
async function until(client: { next(): Promise<Frame> }, match: (f: Frame) => boolean): Promise<Frame> {
  for (;;) {
    const f = await client.next();
    if (match(f)) return f;
  }
}

describe.skipIf(!rustBuilt || !REDIS_URL)('presence — a mixed fleet over Redis', () => {
  const keyPrefix = `gc-presence-parity-${Date.now().toString(36)}:`;
  let ts: StartServerResult;
  let tsDir: string;
  let tsBase: string;
  let rust: { base: string; child: ChildProcess; dir: string };

  beforeAll(async () => {
    tsDir = mkdtempSync(join(tmpdir(), 'gc-presence-fleet-ts-'));
    const tsPort = await freePort();
    tsBase = `http://127.0.0.1:${tsPort}`;
    ts = await startTs(tsDir, {
      port: tsPort,
      builtinPlugins: true,
      pubsubConfig: { redis: { url: REDIS_URL!, keyPrefix } },
      callbackBaseUrl: tsBase,
      clusterTiming: TIMING,
    });
    const rustPort = await freePort();
    rust = await startRust([{ name: 'docs', path: '/docs', messaging: true, presence: PRESENCE }], {
      port: rustPort,
      pubsub: { redis: { url: REDIS_URL, keyPrefix } },
      callbackBaseUrl: `http://127.0.0.1:${rustPort}`,
      clusterTiming: TIMING,
    });
    // Both pods' cluster subscriptions are up before anyone joins.
    await new Promise((r) => setTimeout(r, 3 * TIMING.intervalMs));
  }, 20_000);

  afterAll(async () => {
    rust?.child.kill('SIGKILL');
    await ts?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    for (const dir of [tsDir, rust?.dir]) if (dir) rmSync(dir, { recursive: true, force: true });
  });

  it('⚠ members on both runtimes see each other, data included; a killed pod\'s members leave after the lease', async () => {
    const ws = (base: string): string => `${base.replace(/^http/, 'ws')}/docs`;
    const a = await socket(ws(tsBase));
    const aId = (await a.next()).connectionId as string;
    a.send({ topic: 'doc.fleet', action: 'subscribe', _ref: 'sa' });
    await until(a, (f) => f._ref === 'sa');

    // Rust hears TypeScript's list on the change; b is told a in its list.
    await new Promise((r) => setTimeout(r, 3 * TIMING.intervalMs));
    const b = await socket(ws(rust.base));
    const bId = (await b.next()).connectionId as string;
    b.send({ topic: 'doc.fleet', action: 'subscribe', _ref: 'sb' });
    const list = await until(b, (f) => f.action === 'presence' && Array.isArray(f.members));
    expect((list.members as Frame[]).map((m) => m.connectionId)).toEqual([aId, bId]);
    const joined = await until(a, (f) => f.action === 'presence' && Array.isArray(f.join));
    expect(joined.join).toMatchObject([{ connectionId: bId }]);

    // Data set on Rust reaches TypeScript, and the reverse.
    b.send({ topic: 'doc.fleet', action: 'presence', data: { n: 'b' }, _ref: 'pb' });
    const update = await until(a, (f) => f.action === 'presence' && Array.isArray(f.update));
    expect(update.update).toEqual([expect.objectContaining({ connectionId: bId, data: { n: 'b' } })]);
    a.send({ topic: 'doc.fleet', action: 'presence', data: { n: 'a' }, _ref: 'pa' });
    const back = await until(b, (f) => f.action === 'presence' && Array.isArray(f.update) && (f.update as Frame[])[0].connectionId === aId);
    expect(back.update).toEqual([expect.objectContaining({ data: { n: 'a' } })]);
    expect((await ts.presence('doc.fleet')).map((m) => [m.connectionId, m.data])).toEqual([[aId, { n: 'a' }], [bId, { n: 'b' }]]);

    // The Rust pod is killed: within the lease b is still a member; after it, b leaves.
    const killed = Date.now();
    rust.child.kill('SIGKILL');
    await new Promise((r) => setTimeout(r, TIMING.leaseMs / 2));
    expect((await ts.presence('doc.fleet')).map((m) => m.connectionId)).toEqual([aId, bId]);
    const left = await until(a, (f) => f.action === 'presence' && Array.isArray(f.leave));
    expect(left.leave).toEqual([bId]);
    expect(Date.now() - killed).toBeGreaterThanOrEqual(TIMING.leaseMs - TIMING.intervalMs);
    a.close();
  }, 20_000);
});
