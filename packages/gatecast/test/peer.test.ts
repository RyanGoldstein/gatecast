/**
 * The peer transport (peer.ts, docs/PEER-TRANSPORT.md), instances in one
 * process: each a `PeerTransport` on its own HTTP listener, with a recording
 * `deliver`, its own interest and its own replay-hole counter. What a whole
 * gateway does with it (subscribers, leadership, replay across instances) is
 * in peer-fleet.test.ts; the mixed TypeScript + Rust fleet in
 * cross-runtime/peer.parity.test.ts. ⇄ Rust crates/gatecast-proxy/tests/peer.rs.
 */
import { randomUUID } from 'node:crypto';
import { createServer, type Server } from 'node:http';
import { createServer as createNetServer, connect as netConnect, type Server as NetServer, type Socket } from 'node:net';
import { afterEach, describe, expect, it } from 'vitest';
import { WebSocket, WebSocketServer } from 'ws';

import { CLUSTER_TOPIC, helloMessage, instanceTag } from '../src/cluster-route.js';
import {
  LOST_FRAME, PEER_SUBPROTOCOL, authFrame, challengeFrame, decodePeerFrame, interestFrames,
} from '../src/peer-rules.js';
import { PeerTransport, type PeerLookup } from '../src/peer.js';
import type { PubSubPluginContext } from '../src/pubsub/types.js';

const SECRET = 'test-secret-0123456789';

async function until(check: () => boolean, what: string, ms = 10_000): Promise<void> {
  const end = Date.now() + ms;
  while (!check()) {
    if (Date.now() > end) throw new Error(`timed out: ${what}`);
    await new Promise((r) => setTimeout(r, 10));
  }
}

const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

function listen(server: Server | NetServer, port = 0): Promise<number> {
  return new Promise((resolve, reject) => {
    server.once('error', reject);
    // ⚠ A port chosen again (an instance restarted at the same address) is
    // bound on every address, not 127.0.0.1 alone: meanwhile another test's
    // server may have been given it, and on macOS a 127.0.0.1 bind would
    // silently take that server's traffic (this listener answers 404), where
    // a bind on every address is refused, as everywhere.
    if (port === 0) server.listen(0, '127.0.0.1', () => resolve((server.address() as { port: number }).port));
    else server.listen(port, () => resolve((server.address() as { port: number }).port));
  });
}

async function freePort(): Promise<number> {
  const s = createNetServer();
  const port = await listen(s);
  await new Promise((r) => s.close(r));
  return port;
}

/** An HTTP listener whose `/_/peer` upgrades go to whichever transport is attached. */
interface Listener {
  port: number;
  base: string;
  server: Server;
  sockets: Set<Socket>;
  attach(transport: PeerTransport, trusted: boolean): void;
  /** Every connection cut at once, no close frames (a crash, or a partition). */
  cut(): void;
  close(): Promise<void>;
}

async function listener(port = 0): Promise<Listener> {
  let transport: PeerTransport | undefined;
  let trusted = false;
  const sockets = new Set<Socket>();
  const server = createServer((_req, res) => { res.writeHead(404); res.end(); });
  server.on('connection', (s: Socket) => { sockets.add(s); s.on('close', () => sockets.delete(s)); });
  server.on('upgrade', (req, socket, head) => {
    if (transport && (req.url ?? '').split('?')[0] === '/_/peer') transport.handleUpgrade(req, socket, head, trusted);
    else socket.destroy();
  });
  const bound = await listen(server, port);
  return {
    port: bound,
    base: `http://127.0.0.1:${bound}`,
    server,
    sockets,
    attach: (t, tr) => { transport = t; trusted = tr; },
    cut: () => { for (const s of sockets) s.destroy(); },
    close: () => new Promise((r) => { for (const s of sockets) s.destroy(); server.close(() => r()); }),
  };
}

/** A settable interest, as `interest.ts` would report it. */
function fakeInterest() {
  const patterns = new Set<string>();
  const listeners: ((p: string, w: boolean) => void)[] = [];
  return {
    patterns: () => [...patterns].sort(),
    onChange: (l: (p: string, w: boolean) => void) => { listeners.push(l); return () => listeners.splice(listeners.indexOf(l), 1); },
    want(p: string) { if (!patterns.has(p)) { patterns.add(p); for (const l of listeners) l(p, true); } },
    drop(p: string) { if (patterns.delete(p)) for (const l of listeners) l(p, false); },
  };
}

interface Opts {
  listen?: Listener;
  urls?: string[];
  dns?: string;
  lookup?: PeerLookup;
  secret?: string;
  cidrs?: string;
  internalCidrs?: string[];
  trusted?: boolean;
  queueMessages?: number;
  /** The cluster's interval (the full interest round); default 100 ms. */
  intervalMs?: number;
}

interface Node {
  transport: PeerTransport;
  listen: Listener;
  base: string;
  tag: string;
  delivered: [string, Record<string, unknown>][];
  holes: number;
  interest: ReturnType<typeof fakeInterest>;
  stop(): Promise<void>;
}

const nodes: Node[] = [];
const extra: { close(): unknown }[] = [];

afterEach(async () => {
  for (const n of nodes.splice(0)) await n.stop();
  for (const x of extra.splice(0)) await x.close();
});

async function start(opts: Opts = {}): Promise<Node> {
  const listen = opts.listen ?? (await listener());
  const interest = fakeInterest();
  const node = { delivered: [], holes: 0, interest, listen, base: listen.base } as unknown as Node;
  const transport = new PeerTransport(
    { urls: opts.urls, dns: opts.dns, secret: opts.secret ?? SECRET, resolveIntervalMs: 50, cidrs: opts.cidrs, queueMessages: opts.queueMessages },
    { lookup: opts.lookup, interest, noteHole: () => { node.holes += 1; } },
  );
  transport.listenOn({ hosted: true, trusted: opts.trusted ?? false, prefix: '/_', internalCidrs: opts.internalCidrs ?? ['127.0.0.0/8', '::1'] });
  transport.setTiming(opts.intervalMs ?? 100, 1000);
  listen.attach(transport, opts.trusted ?? false);
  const instanceId = randomUUID();
  const ctx: PubSubPluginContext = {
    deliver: (topic, message) => { node.delivered.push([topic, message]); return 0; },
    publishPath: '/_/publish',
    instanceId,
    config: {} as never,
    log: { info: () => {}, warn: () => {}, error: () => {} },
  };
  transport.start(ctx);
  node.transport = transport;
  node.tag = instanceTag(instanceId);
  let stopped = false;
  node.stop = async () => {
    if (stopped) return;
    stopped = true;
    await transport.stop();
    await listen.close();
  };
  nodes.push(node);
  return node;
}

/** Three, each dialing the other two. */
async function mesh(opts: Opts = {}): Promise<[Node, Node, Node]> {
  const ls = [await listener(), await listener(), await listener()];
  const made = [] as Node[];
  for (const [i, l] of ls.entries()) {
    made.push(await start({ ...opts, listen: l, urls: ls.filter((_, j) => j !== i).map((x) => x.base) }));
  }
  for (const n of made) await until(() => n.transport.stats().connected.length === 2, 'a full mesh');
  return made as [Node, Node, Node];
}

const dead = async (): Promise<string[]> => [`http://127.0.0.1:${await freePort()}`];

describe('the peer transport: delivery', () => {
  it('⚠ a message reaches only the peers that want it; recorded and cluster messages reach every peer', async () => {
    // The full interest goes out every 5 s: a change within 2 s is the delta.
    const [a, b, c] = await mesh({ intervalMs: 5_000 });
    // One connection per pair, and it stays: no churn between duplicates.
    await sleep(500);
    for (const n of [a, b, c]) {
      expect(n.transport.stats().connected.length).toBe(2);
      expect(n.transport.stats().reconnects, 'a stable mesh').toBe(0);
    }
    c.interest.want('room.*');
    await until(() => a.transport.stats().interest >= 1, 'A knows C wants room.* (a delta)', 2_000);
    const sentBefore = a.transport.stats().sent;
    a.transport.publish('room.1', { n: 1 });
    await until(() => c.delivered.some(([t, m]) => t === 'room.1' && m.n === 1), 'C got it');
    await until(() => a.transport.stats().sent === sentBefore + 1, 'sent once');
    await sleep(100);
    expect(a.transport.stats().sent, 'only C wanted it').toBe(sentBefore + 1);
    expect(b.transport.stats().received).toBe(0);

    // Let go: the delta reaches A at once; nothing is sent.
    c.interest.drop('room.*');
    await until(() => a.transport.stats().interest === 0, 'A forgot C\'s interest', 2_000);
    a.transport.publish('room.1', { n: 2 });
    await sleep(150);
    expect(a.transport.stats().sent).toBe(sentBefore + 1);

    // Recorded (a string id, not ephemeral) and cluster messages: every peer.
    a.transport.publish('nobody.wants', { id: 'lz-1-abc', n: 3 });
    a.transport.publish(CLUSTER_TOPIC, { op: 'ping', from: a.tag });
    for (const n of [b, c]) {
      await until(() => n.delivered.some(([t]) => t === 'nobody.wants') && n.delivered.some(([t]) => t === CLUSTER_TOPIC), 'every peer');
    }
    // Ephemeral is not recorded: interest only.
    a.transport.publish('nobody.wants', { id: 'lz-2-abc', ephemeral: true });
    await sleep(150);
    expect(b.delivered.filter(([t]) => t === 'nobody.wants').length).toBe(1);
  }, 30_000);

  it('the full interest goes out every interval too, so a missed delta heals', async () => {
    const [a, b] = await mesh();
    b.interest.want('doc.1');
    await until(() => a.transport.stats().interest === 1, 'delta');
    expect(a.transport.stats().localInterest).toEqual([]);
    expect(b.transport.stats().localInterest).toEqual(['doc.1']);
  }, 20_000);

  it('hellos over the peers name more of them to dial', async () => {
    const [la, lb, lc] = [await listener(), await listener(), await listener()];
    const a = await start({ listen: la, urls: [lb.base] });
    const b = await start({ listen: lb, urls: [la.base] });
    const c = await start({ listen: lc, urls: [lb.base] });
    await until(() => b.transport.stats().connected.includes(c.tag), 'C dialed B');
    expect(a.transport.stats().targets).toEqual([lb.base]);
    // C announces itself; B passes it on (as the cluster would), A dials C.
    c.transport.publish(CLUSTER_TOPIC, helloMessage(c.tag, lc.base));
    await until(() => b.delivered.some(([t]) => t === CLUSTER_TOPIC), 'B heard the hello');
    b.transport.publish(CLUSTER_TOPIC, helloMessage(c.tag, lc.base));
    await until(() => a.transport.stats().targets.includes(lc.base), 'A dials C\'s hello base');
    await until(() => a.transport.stats().connected.includes(c.tag), 'A connected to C');
  }, 20_000);

  it('a restarted peer is reconnected and gets messages again; an orderly stop is no hole', async () => {
    const [la, lb] = [await listener(), await listener()];
    const a = await start({ listen: la, urls: [lb.base] });
    const b = await start({ listen: lb, urls: [la.base] });
    await until(() => a.transport.stats().connected[0] === b.tag, 'connected');
    const port = lb.port;
    await b.stop();
    await until(() => a.transport.stats().connected.length === 0, 'A noticed');
    expect(a.holes, 'bye: no hole').toBe(0);

    const b2 = await start({ listen: await listener(port), urls: [la.base] });
    await until(() => a.transport.stats().connected[0] === b2.tag, 'A reconnected to the new B');
    b2.interest.want('room.1');
    await until(() => a.transport.stats().interest >= 1, 'A knows B2 wants room.1');
    a.transport.publish('room.1', { n: 7 });
    await until(() => b2.delivered.some(([, m]) => m.n === 7), 'B2 got it');
  }, 20_000);

  it('a crashed peer (no bye) is a replay hole, and messages queued meanwhile arrive once it is back', async () => {
    const [la, lb] = [await listener(), await listener()];
    const a = await start({ listen: la, urls: [lb.base] });
    const b = await start({ listen: lb, urls: await dead() });
    await until(() => a.transport.stats().connected[0] === b.tag, 'connected');
    lb.cut();
    la.cut();
    await until(() => a.transport.stats().connected.length === 0 && b.transport.stats().connected.length === 0, 'both noticed');
    expect(a.holes).toBeGreaterThanOrEqual(1);
    expect(b.holes).toBeGreaterThanOrEqual(1);
    // Recorded while apart: queued for B, delivered on reconnect, in order.
    a.transport.publish('room.1', { id: 'lz-1-a', n: 1 });
    a.transport.publish('room.1', { id: 'lz-2-a', n: 2 });
    await until(() => a.transport.stats().connected[0] === b.tag, 'reconnected');
    await until(() => b.delivered.filter(([t]) => t === 'room.1').length === 2, 'queued messages delivered');
    expect(b.delivered.filter(([t]) => t === 'room.1').map(([, m]) => m.n)).toEqual([1, 2]);
    expect(a.transport.stats().reconnects).toBeGreaterThanOrEqual(1);
  }, 20_000);
});

/** Bytes between two ends, cut and healed at will (a network partition). */
async function relay(targetPort: number): Promise<{ base: string; cut(): void; heal(): void; close(): void }> {
  let open = true;
  const links = new Set<Socket>();
  const server = createNetServer((inbound) => {
    if (!open) { inbound.destroy(); return; }
    const outbound = netConnect(targetPort, '127.0.0.1');
    for (const s of [inbound, outbound]) { links.add(s); s.on('error', () => {}); s.on('close', () => { links.delete(s); inbound.destroy(); outbound.destroy(); }); }
    inbound.pipe(outbound);
    outbound.pipe(inbound);
  });
  const port = await listen(server);
  return {
    base: `http://127.0.0.1:${port}`,
    cut: () => { open = false; for (const s of links) s.destroy(); },
    heal: () => { open = true; },
    close: () => { for (const s of links) s.destroy(); server.close(); },
  };
}

describe('the peer transport: failures', () => {
  it('⚠ a partition heals: the same peer reconnects and both ends note a replay hole', async () => {
    const lb = await listener();
    const r = await relay(lb.port);
    extra.push(r);
    const a = await start({ urls: [r.base] });
    const b = await start({ listen: lb, urls: await dead() });
    await until(() => a.transport.stats().connected[0] === b.tag, 'connected through the relay');
    r.cut();
    await until(() => a.transport.stats().connected.length === 0 && b.transport.stats().connected.length === 0, 'both noticed');
    expect(a.holes, 'lost without bye: a hole').toBeGreaterThanOrEqual(1);
    expect(b.holes, 'lost without bye: a hole').toBeGreaterThanOrEqual(1);
    r.heal();
    await until(() => a.transport.stats().connected[0] === b.tag, 'healed');
    expect(a.transport.stats().reconnects).toBeGreaterThanOrEqual(1);
    expect(b.transport.stats().reconnects).toBeGreaterThanOrEqual(1);
  }, 20_000);

  it('⚠ a peer that stops reading loses the OLDEST messages and hears `lost` first; memory stays bounded', async () => {
    const a = await start({ urls: await dead(), queueMessages: 20 });
    const raw = await rawPeer(a.listen.port, 'ffff9999', SECRET);
    expect(decodePeerFrame(await raw.next())?.op).toBe('accept');
    for (const frame of interestFrames(['**'], 1)) raw.ws.send(frame);
    await until(() => a.transport.stats().interest >= 1, 'A knows the raw peer wants everything');
    raw.ws.pause();
    const big = 'x'.repeat(64 * 1024);
    for (let n = 0; n < 600; n++) a.transport.publish('big.x', { n, data: big });
    await until(() => a.transport.stats().droppedQueueFull > 0, 'the queue overflowed');
    const queued = a.transport.stats().queued.find(([t]) => t === 'ffff9999')![1];
    expect(queued, 'bounded').toBeLessThanOrEqual(20);
    raw.ws.resume();
    let lost = false;
    let last = -1;
    for (;;) {
      const text = await raw.next(5_000);
      if (text === undefined) break;
      if (text === LOST_FRAME) lost = true;
      const frame = decodePeerFrame(text);
      if (frame?.op === 'msg') {
        last = frame.message.n as number;
        if (last === 599) break;
      }
    }
    expect(lost, 'the peer heard it lost messages').toBe(true);
    expect(last).toBe(599);
    raw.ws.terminate();
  }, 60_000);

  it('DNS: a name resolved again adds new instances and stops dialing gone ones', async () => {
    const b = await start({ urls: await dead() });
    const c = await start({ urls: await dead() });
    let answer = [b.base];
    const lookup: PeerLookup = async (dns) => { expect(dns).toBe('http://peers.test:3000'); return answer; };
    const a = await start({ dns: 'http://peers.test:3000', lookup });
    await until(() => a.transport.stats().connected[0] === b.tag, 'A dials B from DNS');
    expect(a.transport.stats().targets).toEqual([b.base]);

    answer = [c.base];
    await until(() => a.transport.stats().targets.join() === c.base, 'C added, B no longer a target');
    await until(() => a.transport.stats().connected.includes(c.tag), 'A connected to C');
    // B is not dialed again once its connection ends.
    const port = b.listen.port;
    await b.stop();
    await sleep(500);
    const b2 = await start({ listen: await listener(port), urls: await dead() });
    await sleep(800);
    expect(a.transport.stats().connected, 'gone from DNS: not dialed').not.toContain(b2.tag);
  }, 30_000);
});

// ── A raw peer, to misbehave ─────────────────────────────────────────────

interface Raw {
  ws: WebSocket;
  /** The next text message, or undefined once closed (or after `ms`). */
  next(ms?: number): Promise<string | undefined>;
  closeCode(): Promise<number>;
}

function raw(ws: WebSocket): Raw {
  const inbox: string[] = [];
  const waiters: ((t: string | undefined) => void)[] = [];
  let code: number | undefined;
  const codeWaiters: ((c: number) => void)[] = [];
  ws.on('message', (data, binary) => {
    if (binary) return;
    const w = waiters.shift();
    if (w) w(data.toString()); else inbox.push(data.toString());
  });
  ws.on('close', (c) => {
    code = c;
    for (const w of waiters.splice(0)) w(undefined);
    for (const w of codeWaiters.splice(0)) w(c);
  });
  ws.on('error', () => {});
  return {
    ws,
    next: (ms = 10_000) => {
      if (inbox.length > 0) return Promise.resolve(inbox.shift());
      if (code !== undefined) return Promise.resolve(undefined);
      return new Promise((resolve) => {
        const t = setTimeout(() => { waiters.splice(waiters.indexOf(done), 1); resolve(undefined); }, ms);
        const done = (text: string | undefined): void => { clearTimeout(t); resolve(text); };
        waiters.push(done);
      });
    },
    closeCode: () => (code !== undefined ? Promise.resolve(code) : new Promise((r) => codeWaiters.push(r))),
  };
}

async function rawUpgrade(port: number, protocol = PEER_SUBPROTOCOL): Promise<{ status: number; peer?: Raw }> {
  const ws = new WebSocket(`ws://127.0.0.1:${port}/_/peer`, protocol);
  return new Promise((resolve) => {
    ws.once('open', () => resolve({ status: 101, peer: raw(ws) }));
    ws.once('unexpected-response', (_req, res) => { res.resume(); resolve({ status: res.statusCode ?? 0 }); });
    ws.once('error', () => {});
  });
}

/** Dial as peer `tag` with `secret`: the connection after the challenge was answered. */
async function rawPeer(port: number, tag: string, secret: string): Promise<Raw & { auth: string }> {
  const { status, peer } = await rawUpgrade(port);
  expect(status).toBe(101);
  const challenge = decodePeerFrame((await peer!.next())!);
  if (challenge?.op !== 'challenge') throw new Error('no challenge');
  const auth = authFrame(secret, tag, challenge.from, challenge.nonce, 'Dz0123456789abcdefABCD');
  peer!.ws.send(auth);
  return { ...peer!, auth };
}

describe('the peer transport: security', () => {
  it('⚠ a wrong secret is closed 4401 and counted, at both ends', async () => {
    const b = await start({ urls: await dead() });
    const bad = await rawPeer(b.listen.port, 'cccc3333', 'not-the-secret-at-all!');
    expect(await bad.closeCode()).toBe(4401);
    await until(() => b.transport.stats().refusedUnauthorized === 1, 'B counted it');
    expect(b.transport.stats().connected).toEqual([]);

    const a = await start({ urls: [b.base], secret: 'another-secret-entirely' });
    await until(() => a.transport.stats().refusedUnauthorized >= 1, 'A counted the refusal');
    expect(a.transport.stats().connected).toEqual([]);
    expect(b.transport.stats().connected).toEqual([]);
  }, 20_000);

  it('⚠ a replayed auth frame is refused', async () => {
    const b = await start({ urls: await dead() });
    const first = await rawPeer(b.listen.port, 'dddd4444', SECRET);
    expect(decodePeerFrame((await first.next())!)?.op, 'the real one is accepted').toBe('accept');
    const { peer: second } = await rawUpgrade(b.listen.port);
    await second!.next();
    second!.ws.send(first.auth);
    expect(await second!.closeCode()).toBe(4401);
    await until(() => b.transport.stats().refusedUnauthorized === 1, 'counted');
    first.ws.terminate();
  }, 20_000);

  it('⚠ nothing — no cluster message — is taken before the handshake', async () => {
    const b = await start({ urls: await dead() });
    const { peer } = await rawUpgrade(b.listen.port);
    await peer!.next();
    peer!.ws.send(JSON.stringify({ op: 'msg', topic: CLUSTER_TOPIC, message: { op: 'hello', from: 'evil', base: 'http://evil:1' } }));
    expect(await peer!.closeCode()).toBe(4401);
    await sleep(100);
    expect(b.delivered).toEqual([]);
    expect(b.transport.stats().targets.some((t) => t.includes('evil'))).toBe(false);
  }, 20_000);

  it('⚠ a listener whose acceptance does not verify is refused by the dialer', async () => {
    const fake = new WebSocketServer({ port: 0, host: '127.0.0.1', handleProtocols: () => PEER_SUBPROTOCOL });
    extra.push(fake);
    await new Promise((r) => fake.once('listening', r));
    let closedWith: number | undefined;
    fake.on('connection', (ws) => {
      ws.send(challengeFrame('eeee5555', 'Lz0123456789abcdefABCD'));
      ws.once('message', () => ws.send(JSON.stringify({ op: 'accept', from: 'eeee5555', sig: 'A'.repeat(43) })));
      ws.on('close', (code) => { closedWith ??= code; });
    });
    const a = await start({ urls: [`http://127.0.0.1:${(fake.address() as { port: number }).port}`] });
    await until(() => a.transport.stats().refusedUnauthorized >= 1, 'the dialer refused it');
    await until(() => closedWith === 4401, 'closed 4401');
    expect(a.transport.stats().connected).toEqual([]);
  }, 20_000);

  it('⚠ outside the peer networks is 403; without the subprotocol 400; not running 404', async () => {
    const b = await start({ urls: await dead(), cidrs: '10.0.0.0/8' });
    expect((await rawUpgrade(b.listen.port)).status).toBe(403);
    expect(b.transport.stats().refusedNetwork).toBe(1);

    const c = await start({ urls: await dead() });
    expect((await rawUpgrade(c.listen.port, 'something.else')).status).toBe(400);
    // A trusted surface lets any network reach the handshake.
    const t = await start({ urls: await dead(), cidrs: '10.0.0.0/8', trusted: true });
    const { status, peer } = await rawUpgrade(t.listen.port);
    expect(status).toBe(101);
    peer!.ws.terminate();
    const l = await listener();
    extra.push(l);
    const stopped = await start({ listen: l, urls: await dead() });
    await stopped.transport.stop();
    expect((await rawUpgrade(l.port)).status).toBe(404);
  }, 20_000);

  it('⚠ refuses to start without a secret, a way to find peers, or networks to accept from', () => {
    const urls = ['http://127.0.0.1:1'];
    expect(() => new PeerTransport({ urls })).toThrow(/secret/);
    expect(() => new PeerTransport({ urls, secret: 'short' })).toThrow(/16 characters/);
    expect(() => new PeerTransport({ secret: SECRET })).toThrow(/discovery/);
    const untrusted = new PeerTransport({ urls, secret: SECRET });
    untrusted.listenOn({ hosted: true, trusted: false, prefix: '/_', internalCidrs: [] });
    expect(untrusted.listenError()).toMatch(/networks/);
    const trusted = new PeerTransport({ urls, secret: SECRET });
    trusted.listenOn({ hosted: true, trusted: true, prefix: '/_', internalCidrs: [] });
    expect(trusted.listenError()).toBeUndefined();
    const nowhere = new PeerTransport({ urls, secret: SECRET });
    expect(nowhere.listenError()).toMatch(/callback/);
    // Selected only by name.
    expect(trusted.plugin().canActivate?.({} as never)).toBe(false);
    expect(trusted.plugin().directed).toBe(false);
  });
});
