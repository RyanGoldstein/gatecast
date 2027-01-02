/**
 * The gossip layer at work (docs/GOSSIP.md): a fleet of about twenty on
 * loopback joins from ONE seed, finds a crashed member dead and a stopped one
 * gone, and feeds the cluster's registry; bad datagrams are dropped, counted
 * and never answered; and the peer transport, with gossip carrying interest
 * digests, asks for a full list when its view of a peer does not match —
 * and converges.
 */
import { randomUUID } from 'node:crypto';
import { createSocket } from 'node:dgram';
import { createServer } from 'node:http';
import { afterEach, describe, expect, it } from 'vitest';

import { ClusterRegistry } from '../src/cluster-route.js';
import { Gossip } from '../src/gossip.js';
import { encodeGossip, interestHash, type GossipSettings } from '../src/gossip-rules.js';
import { PeerTransport } from '../src/peer.js';
import type { PubSubPluginContext } from '../src/pubsub/types.js';
import { startServer } from '../src/server.js';

const SECRET = 'gossip-test-secret-0123';
const INTERVAL = 100;

async function until(check: () => boolean, what: string, ms = 15_000): Promise<void> {
  const end = Date.now() + ms;
  while (!check()) {
    if (Date.now() > end) throw new Error(`timed out: ${what}`);
    await new Promise((r) => setTimeout(r, 20));
  }
}

const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

const cleanups: (() => Promise<unknown>)[] = [];
afterEach(async () => {
  for (const c of cleanups.splice(0).reverse()) await c();
});

function settings(seeds: string[]): GossipSettings {
  return { port: 0, seeds, secret: SECRET, cidrs: ['127.0.0.0/8'], intervalMs: INTERVAL };
}

interface Member {
  tag: string;
  gossip: Gossip;
  registry: ClusterRegistry;
}

async function member(n: number, seeds: string[]): Promise<Member> {
  const tag = `m${String(n).padStart(2, '0')}x${randomUUID().replace(/-/g, '').slice(0, 20)}`;
  const base = `http://127.0.0.1:${10_000 + n}`;
  const registry = new ClusterRegistry(tag, base, 5_000);
  const gossip = new Gossip({ tag, base, settings: settings(seeds), registry });
  cleanups.push(() => gossip.stop(false));
  await gossip.start();
  return { tag, gossip, registry };
}

const stateOf = (m: Member, tag: string): string | undefined => m.gossip.stats().members.find((r) => r.i === tag)?.st;

describe('a gossip fleet', () => {
  it('⚠ twenty join from one seed, a crash is found dead, a stop is heard as leaving, and the registry follows', async () => {
    const first = await member(0, []);
    const seed = `127.0.0.1:${first.gossip.port}`;
    const fleet: Member[] = [first];
    for (let n = 1; n < 20; n += 1) fleet.push(await member(n, [seed]));
    const tags = fleet.map((m) => m.tag);

    // Everyone knows everyone, alive — from a single seed.
    await until(() => fleet.every((m) => tags.every((t) => t === m.tag || stateOf(m, t) === 'alive')), 'every member knows every other');
    const now = Date.now();
    for (const m of fleet) expect(m.registry.others(now).sort()).toEqual(tags.filter((t) => t !== m.tag).sort());
    expect(fleet[3].registry.baseOf(fleet[7].tag, now)).toBe('http://127.0.0.1:10007');

    // A crash: no leave. Suspected, then dead, everywhere; and out of every registry.
    const crashed = fleet[5];
    await crashed.gossip.stop(false);
    const rest = fleet.filter((m) => m !== crashed);
    await until(() => rest.every((m) => stateOf(m, crashed.tag) === 'dead'), 'the crashed member found dead by all');
    expect(rest.reduce((n, m) => n + m.gossip.stats().suspicions, 0)).toBeGreaterThan(0);
    expect(rest.every((m) => !m.registry.others(Date.now()).includes(crashed.tag))).toBe(true);

    // A stop in order: every member is told directly — it left, it did not die.
    const leaving = fleet[9];
    await leaving.gossip.stop();
    const stayed = rest.filter((m) => m !== leaving);
    await until(() => stayed.every((m) => stateOf(m, leaving.tag) === 'left'), 'the stopped member heard as leaving', 3_000);
    expect(stayed.every((m) => !m.registry.others(Date.now()).includes(leaving.tag))).toBe(true);
    await sleep(5 * INTERVAL);
    expect(stayed.every((m) => stateOf(m, leaving.tag) === 'left')).toBe(true);
  }, 60_000);

  it('a member wrongly suspected refutes it, with a higher incarnation', async () => {
    const a = await member(0, []);
    const b = await member(1, [`127.0.0.1:${a.gossip.port}`]);
    await until(() => stateOf(a, b.tag) === 'alive' && stateOf(b, a.tag) === 'alive', 'two know each other');
    // A suspicion of b, signed with the fleet secret, as a third member would gossip it.
    const udp = createSocket('udp4');
    cleanups.push(() => new Promise<void>((r) => udp.close(() => r())));
    await new Promise<void>((r) => udp.bind(0, '127.0.0.1', () => r()));
    const body = {
      k: 'ping' as const, f: 'zzzz9999', s: Date.now() * 1000, t: Date.now(), p: 1,
      m: [{ i: b.tag, n: 0, st: 'suspect' as const, v: 0, a: '127.0.0.1:1' }],
    };
    udp.send(encodeGossip(SECRET, body, 0), b.gossip.port!, '127.0.0.1');
    await until(() => b.gossip.stats().refutations === 1, 'b refuted it');
    expect(b.gossip.stats().self.n).toBe(1);
    await until(() => a.gossip.stats().members.find((m) => m.i === b.tag)?.n === 1, 'a heard the refutation');
    expect(stateOf(a, b.tag)).toBe('alive');
  }, 20_000);
});

describe('datagrams that fail the checks', () => {
  it('⚠ are dropped and counted, and never answered', async () => {
    const a = await member(0, []);
    const udp = createSocket('udp4');
    cleanups.push(() => new Promise<void>((r) => udp.close(() => r())));
    const answers: Buffer[] = [];
    udp.on('message', (msg) => answers.push(msg));
    await new Promise<void>((r) => udp.bind(0, '127.0.0.1', () => r()));
    const send = (buf: Buffer): void => { udp.send(buf, a.gossip.port!, '127.0.0.1'); };
    const ping = (secret: string, t = Date.now()): Buffer =>
      encodeGossip(secret, { k: 'ping', f: 'zzzz9999', s: Date.now() * 1000 + Math.floor(Math.random() * 1000), t, p: 1 }, 1150);

    send(ping('not-the-fleet-secret-000'));
    send(Buffer.from('GCG1 garbage'));
    send(Buffer.alloc(2000, 1));
    send(ping(SECRET, Date.now() - 60_000));
    const replayed = ping(SECRET);
    send(replayed);
    await until(() => answers.length === 1, 'the one good ping answered');
    send(replayed);
    await until(() => Object.values(a.gossip.stats().dropped).reduce((x, y) => x + (y ?? 0), 0) === 5, 'five dropped');
    expect(a.gossip.stats().dropped).toEqual({ signature: 1, malformed: 1, oversize: 1, stale: 1, replay: 1 });
    await sleep(3 * INTERVAL);
    expect(answers.length).toBe(1);
    // No answer larger than the question.
    expect(answers[0].length).toBeLessThanOrEqual(1150);
  });

  it('a port in use is refused when binding', async () => {
    const a = await member(0, []);
    const b = new Gossip({ tag: 'bbbb2222', settings: { ...settings([]), port: a.gossip.port! } });
    await expect(b.bind()).rejects.toThrow();
  });
});

/** A peer transport in this process, on loopback, wanting `patterns`. */
async function peer(urls: string[], patterns: string[]): Promise<{ transport: PeerTransport; base: string }> {
  const server = createServer((_q, s) => { s.writeHead(404); s.end(); });
  const transport = new PeerTransport({ urls, secret: SECRET }, { interest: { patterns: () => patterns, onChange: () => () => {} }, noteHole: () => {}, gossip: true });
  server.on('upgrade', (req, socket, head) => transport.handleUpgrade(req, socket, head, false));
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', () => r()));
  const port = (server.address() as { port: number }).port;
  transport.listenOn({ hosted: true, trusted: false, prefix: '/_', internalCidrs: ['127.0.0.0/8', '::1'] });
  transport.setTiming(INTERVAL, 1000);
  const ctx: PubSubPluginContext = {
    deliver: () => 0,
    publishPath: '/_/publish', instanceId: randomUUID(), config: {} as never, log: { info: () => {}, warn: () => {}, error: () => {} },
  };
  transport.useGossip();
  transport.start(ctx);
  cleanups.push(async () => { await transport.stop(); server.closeAllConnections(); await new Promise((r) => server.close(r)); });
  return { transport, base: `http://127.0.0.1:${port}` };
}

describe('the peer transport with gossip carrying interest digests', () => {
  it('⚠ a view that does not match the digest asks for the full list, and converges', async () => {
    const b = await peer([], ['chat.*', 'doc.1']);
    const a = await peer([b.base], ['x.1']);
    await until(() => a.transport.stats().connected.length === 1 && a.transport.stats().interest === 2, 'a has b\'s list');
    const bTag = a.transport.stats().connected[0];
    // With gossip on, no full list goes every interval.
    const interest = b.transport.interestDigest();
    expect(interest.hash).toBe(interestHash(['chat.*', 'doc.1']));
    // a loses its view of b (a delta lost, say); gossip still says what b's list is.
    (a.transport as unknown as { table: { forget(tag: string): void } }).table.forget(bTag);
    expect(a.transport.stats().interest).toBe(0);
    await sleep(4 * INTERVAL);
    // Without a digest, nothing asks: the view stays as it is.
    expect(a.transport.stats().interest).toBe(0);
    expect(a.transport.stats().syncs).toBe(0);
    a.transport.peerDigest(bTag, interest.version, interest.hash);
    await until(() => a.transport.stats().interest === 2, 'a asked for b\'s full list and has it again', 5_000);
    expect(a.transport.stats().syncs).toBe(1);
    // Matching again: nothing more is asked.
    await sleep(4 * INTERVAL);
    expect(a.transport.stats().syncs).toBe(1);
  }, 20_000);
});

describe('startServer with gossip', () => {
  it('refuses `cluster: false`, and a configuration gossip cannot run', async () => {
    await expect(startServer({ port: 0, handlersDir: false, builtinPlugins: false, backends: { default: 'http://127.0.0.1:9' }, cluster: false, gossip: { seeds: '127.0.0.1:1', secret: SECRET } } as never))
      .rejects.toThrow(/gossip needs the cluster/);
    await expect(startServer({ port: 0, handlersDir: false, builtinPlugins: false, backends: { default: 'http://127.0.0.1:9' }, gossip: { seeds: '127.0.0.1:1', secret: 'short' } } as never))
      .rejects.toThrow(/at least 16 characters/);
    await expect(startServer({ port: 0, handlersDir: false, builtinPlugins: false, backends: { default: 'http://127.0.0.1:9' }, gossip: { secret: SECRET } } as never))
      .rejects.toThrow(/at least one seed/);
  });
});
