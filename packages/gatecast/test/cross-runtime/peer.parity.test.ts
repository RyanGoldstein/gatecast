/**
 * The peer transport across runtimes (docs/PEER-TRANSPORT.md): TypeScript
 * gateways (test/peer-fleet/instance.ts, each its own process) and Rust ones
 * (`gatecast-server`) in ONE fleet, no Redis. The handshake interoperates both
 * ways and refuses a wrong secret; messages cross both ways; a late instance
 * of either runtime resumes from the other's replay memory (docs/REPLAY.md);
 * leadership agrees across the mix and hands over.
 *
 * Needs the Rust binary (`cargo build -p gatecast-server`); skipped without it.
 */
import { randomUUID } from 'node:crypto';
import type { ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync } from 'node:fs';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';

import { PeerTransport } from '../../src/peer.js';
import type { PubSubPluginContext } from '../../src/pubsub/types.js';
import { SECRET, acquainted, cleanup, client, freePort, instance, sleep, until, type Client, type Frame } from '../peer-fleet/harness.js';
import { GATECAST_SERVER_BIN as RUST_BIN, startGatecastServer } from '../support/gatecast-server.js';

const rustBuilt = existsSync(RUST_BIN);
const url = (p: number): string => `http://127.0.0.1:${p}`;

const rusts: ChildProcess[] = [];
const stops: (() => Promise<unknown>)[] = [];

afterEach(async () => {
  for (const stop of stops.splice(0)) await stop();
  for (const r of rusts.splice(0)) r.kill('SIGKILL');
  await cleanup();
});

/** A Rust gateway on the peer transport. */
async function rust(port: number, urls: string[], extra: { replay?: object; leadership?: object; secret?: string } = {}): Promise<{ base: string; child: ChildProcess; stop(): Promise<void> }> {
  const dir = mkdtempSync(join(tmpdir(), 'gc-peer-'));
  // The fleet's other instances already name this port: started once, no retry.
  const server = await startGatecastServer({
    port,
    configPath: join(dir, 'proxy.json'),
    config: () => ({
      port,
      backend: '127.0.0.1:9',
      routes: [{ name: 'all', path: '/', messaging: true, ...(extra.replay ? { replay: extra.replay } : {}), ...(extra.leadership ? { leadership: extra.leadership } : {}) }],
      control: { prefix: '/_', endpoints: ['callback', 'publish', 'message'] },
      provenance: { internalCidrs: ['127.0.0.0/8', '::1'] },
      pubsub: { plugin: 'peer', peer: { urls, secret: extra.secret ?? SECRET } },
      callbackBaseUrl: url(port),
      cluster: true,
      clusterTiming: { intervalMs: 100, leaseMs: 1000 },
    }),
    timeoutMs: 15_000,
  });
  rusts.push(server.child);
  return { base: server.base, child: server.child, stop: server.stop };
}

/** A bare TypeScript transport in this process, to watch the handshake from one end. */
async function bare(urls: string[], secret = SECRET): Promise<{ transport: PeerTransport; base: string; delivered: [string, Record<string, unknown>][] }> {
  const delivered: [string, Record<string, unknown>][] = [];
  const server = createServer((_q, s) => { s.writeHead(404); s.end(); });
  const transport = new PeerTransport({ urls, secret }, { interest: { patterns: () => ['**'], onChange: () => () => {} }, noteHole: () => {} });
  server.on('upgrade', (req, socket, head) => transport.handleUpgrade(req, socket, head, false));
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', () => r()));
  const port = (server.address() as { port: number }).port;
  transport.listenOn({ hosted: true, trusted: false, prefix: '/_', internalCidrs: ['127.0.0.0/8', '::1'] });
  transport.setTiming(100, 1000);
  const ctx: PubSubPluginContext = {
    deliver: (topic, message) => { delivered.push([topic, message]); return 0; },
    publishPath: '/_/publish', instanceId: randomUUID(), config: {} as never, log: { info: () => {}, warn: () => {}, error: () => {} },
  };
  transport.start(ctx);
  stops.push(async () => { await transport.stop(); server.closeAllConnections(); await new Promise((r) => server.close(r)); });
  return { transport, base: url(port), delivered };
}

/** Publish until `sub` has it: interest crosses asynchronously. */
async function deliverUntil(pub: Client, sub: Client, topic: string, n: number): Promise<void> {
  await until(() => {
    if (sub.frames.some((f) => f.topic === topic && (f.data as Frame | undefined)?.n === n)) return true;
    pub.send({ action: 'publish', topic, data: { n } });
    return false;
  }, `${topic} #${n} delivered`);
}

const leaderOf = (c: Client, topic: string): string | null | undefined => {
  const frame = c.last((f) => (f.action === 'leader' || f.action === 'subscribed') && f.topic === topic && 'leader' in f);
  if (!frame) return undefined;
  return (frame.leader as { connectionId?: string } | null)?.connectionId ?? null;
};

describe.runIf(rustBuilt)('the peer transport across runtimes', () => {
  it('⚠ the handshake interoperates both ways, and a wrong secret is refused by Rust', async () => {
    const rp = await freePort();
    const ts = await bare([url(rp)]);
    const r = await rust(rp, [ts.base]);
    await until(() => ts.transport.stats().connected.length === 1, 'TypeScript and Rust connected');
    // One connection per pair, agreed by both ends: it stays.
    await sleep(500);
    expect(ts.transport.stats().connected.length).toBe(1);
    expect(ts.transport.stats().reconnects).toBe(0);
    // Rust's full interest round arrives and is read.
    const sub = await client(r.base);
    await sub.ask({ action: 'subscribe', topic: 'x.*' });
    await until(() => ts.transport.stats().interest >= 1, 'Rust\'s interest');
    ts.transport.publish('x.1', { topic: 'x.1', n: 1 });
    await until(() => sub.frames.some((f) => f.topic === 'x.1'), 'Rust delivered it');
    // Its hellos cross too.
    await until(() => ts.delivered.some(([t, m]) => t === '$gatecast.cluster' && m.op === 'hello'), 'a Rust hello');

    const wrong = await bare([r.base], 'a-different-secret-xyz');
    await until(() => wrong.transport.stats().refusedUnauthorized >= 1, 'refused');
    expect(wrong.transport.stats().connected).toEqual([]);
  }, 60_000);

  it('⚠ messages cross both ways in a mixed fleet', async () => {
    const [tp, r1p, r2p] = [await freePort(), await freePort(), await freePort()];
    const ts = await instance({ name: 'mix-ts', port: tp, urls: [url(r1p), url(r2p)] });
    const r1 = await rust(r1p, [url(tp), url(r2p)]);
    const r2 = await rust(r2p, [url(tp), url(r1p)]);
    const onTs = await client(ts.base);
    const onR1 = await client(r1.base);
    const onR2 = await client(r2.base);
    for (const c of [onTs, onR1, onR2]) await c.ask({ action: 'subscribe', topic: 'room.*' });
    await deliverUntil(onR1, onTs, 'room.a', 1); // Rust → TypeScript
    await deliverUntil(onTs, onR2, 'room.b', 2); // TypeScript → Rust
    await deliverUntil(onR2, onR1, 'room.c', 3); // Rust → Rust, in a fleet with TypeScript
  }, 90_000);

  it('⚠ REPLAY: a late instance of either runtime resumes from the other\'s memory', async () => {
    const replay = { maxMessages: 10 };
    const [rp, tp, lateTs, lateRust] = [await freePort(), await freePort(), await freePort(), await freePort()];
    const r = await rust(rp, [url(tp)], { replay });
    const ts = await instance({ name: 'replay-ts', port: tp, urls: [url(rp)], replay });
    // Connected, and each has the other's address (its `hello`): what a
    // `replay.request` and its answer need. ⚠ Not a fixed sleep: under load
    // the peer connection takes longer, and a resume before it is a gap.
    await acquainted([r.base, ts.base]);

    // Published on Rust: a late TypeScript instance resumes from Rust's memory.
    const onRust = await client(r.base);
    const rustIds: string[] = [];
    for (let n = 1; n <= 3; n++) rustIds.push(((await onRust.ask({ action: 'publish', topic: 'room.r', data: { n } })).data as { id: string }).id);
    // Published on TypeScript: a late Rust instance resumes from it.
    const onTs = await client(ts.base);
    const tsIds: string[] = [];
    for (let n = 1; n <= 3; n++) tsIds.push(((await onTs.ask({ action: 'publish', topic: 'room.t', data: { n } })).data as { id: string }).id);
    await sleep(300);

    // Each late one knows only the OTHER runtime's instance: only it can answer.
    const t2 = await instance({ name: 'replay-late-ts', port: lateTs, urls: [url(rp)], replay });
    const r2 = await rust(lateRust, [url(tp)], { replay });
    // Each late one asks the instance it knows, which answers only to an
    // address it has heard announced: both must know each other first.
    await acquainted([t2.base, r.base]);
    await acquainted([r2.base, ts.base]);
    // ⚠ The other instance has REPLAY_REQUEST_WAIT_MS (1 s) to answer; later
    // is a gap, rightly. Under load an answer can miss it, so a gap is tried
    // again from a fresh client: what is checked is that a resume across
    // runtimes works, not that it beats the wait on a busy machine.
    const resume = async (base: string, topic: string, since: string): Promise<[Client, unknown]> => {
      for (let attempt = 1; ; attempt++) {
        const c = await client(base);
        const data = (await c.ask({ action: 'subscribe', topic, since })).data as { gap?: boolean };
        if (!data.gap || attempt === 5) return [c, data];
        c.close();
        await sleep(200);
      }
    };
    const [s1, r1Data] = await resume(t2.base, 'room.r', rustIds[0]);
    expect(r1Data).toEqual({ replayed: 2 });
    expect(s1.frames.filter((f) => f.topic === 'room.r' && f.action !== 'subscribed').map((f) => (f.data as Frame).n)).toEqual([2, 3]);
    const [s2, r2Data] = await resume(r2.base, 'room.t', tsIds[0]);
    expect(r2Data).toEqual({ replayed: 2 });
    await until(() => s2.frames.filter((f) => f.topic === 'room.t' && f.action !== 'subscribed').length === 2, 'two replayed on Rust');
    // Nobody holds it: a gap in both.
    const g = await client(t2.base);
    expect((await g.ask({ action: 'subscribe', topic: 'room.r', since: 'nobody-has-this' })).data).toEqual({ replayed: 0, gap: true });
  }, 120_000);

  it('⚠ LEADERSHIP: a mixed fleet agrees, and hands over when the leader\'s TypeScript instance stops', async () => {
    const leadership = { topics: { 'doc.*': {} } };
    const [tp, r1p, r2p] = [await freePort(), await freePort(), await freePort()];
    const ts = await instance({ name: 'lead-ts', port: tp, urls: [url(r1p), url(r2p)], leadership });
    const r1 = await rust(r1p, [url(tp), url(r2p)], { leadership });
    const r2 = await rust(r2p, [url(tp), url(r1p)], { leadership });
    const a = await client(ts.base);
    const b = await client(r1.base);
    const c = await client(r2.base);
    await acquainted([ts.base, r1.base, r2.base]);
    await a.ask({ action: 'subscribe', topic: 'doc.1' });
    await sleep(300);
    await b.ask({ action: 'subscribe', topic: 'doc.1' });
    await sleep(300);
    await c.ask({ action: 'subscribe', topic: 'doc.1' });
    await until(() => [a, b, c].every((x) => leaderOf(x, 'doc.1') === a.id), 'all agree on a');
    await ts.stop();
    await until(() => {
      const x = leaderOf(b, 'doc.1');
      return typeof x === 'string' && x !== a.id && x === leaderOf(c, 'doc.1');
    }, 'the Rust instances agree on a new leader');
  }, 90_000);
});
