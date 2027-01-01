/**
 * The peer mesh on the shared connection (docs/SHARED-CONNECTION.md, "The
 * peer mesh"), against a real gateway: "browsers" of two tabs each
 * (SharedClient over in-memory links to one hub, which holds the only
 * socket). Each browser is one member of a topic's mesh, run by the first
 * tab that joined it; direct copies reach every tab subscribed, once; the
 * next tab takes the member over when that tab goes; a read-only browser
 * sends nothing directly, and what it writes to its channels anyway is dropped.
 *
 * WebRTC is an in-process stand-in (as in `browser-peer-mesh.test.ts`).
 */
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import type { AddressInfo } from 'node:net';
import { startServer, type StartServerResult } from '../src/server.js';
import { createHub, type Hub } from '../src/browser/shared/hub';
import { SharedClient } from '../src/browser/shared/shared-client';
import { localLinkPair } from '../src/browser/shared/links';
import type { SharedMesh } from '../src/browser/shared/shared-mesh';
import type { Message } from '../src/browser/client';

// ── A just-enough RTCPeerConnection: offers and answers pair two connections in this process ──

const registry = new Map<string, FakePC>();

class FakeChannel {
  readyState: RTCDataChannelState = 'connecting';
  onopen: (() => void) | null = null;
  onclose: (() => void) | null = null;
  onmessage: ((e: { data: string }) => void) | null = null;
  other?: FakeChannel;
  send(data: string) { if (this.readyState === 'open') queueMicrotask(() => this.other?.onmessage?.({ data })); }
  close() { if (this.readyState === 'closed') return; this.readyState = 'closed'; this.onclose?.(); this.other?.close(); }
  open() { this.readyState = 'open'; this.onopen?.(); }
}

class FakePC {
  static seq = 0;
  static open = 0;
  readonly id = ++FakePC.seq;
  localDescription: RTCSessionDescriptionInit | null = null;
  remoteDescription: RTCSessionDescriptionInit | null = null;
  connectionState: RTCPeerConnectionState = 'new';
  onicecandidate: ((e: { candidate: null }) => void) | null = null;
  ondatachannel: ((e: { channel: FakeChannel }) => void) | null = null;
  onconnectionstatechange: (() => void) | null = null;
  channel?: FakeChannel;
  peer?: FakePC;
  constructor() { FakePC.open += 1; }
  createDataChannel() { this.channel = new FakeChannel(); return this.channel; }
  async createOffer() { return { type: 'offer' as const, sdp: `offer-${this.id}\r\n` }; }
  async createAnswer() { return { type: 'answer' as const, sdp: `answer-${this.id}\r\n` }; }
  async setLocalDescription(d: RTCSessionDescriptionInit) {
    this.localDescription = d;
    if (d.type === 'offer') registry.set(d.sdp!.split('\r\n')[0], this);
    this.tryOpen();
  }
  async setRemoteDescription(d: RTCSessionDescriptionInit) {
    this.remoteDescription = d;
    if (d.type === 'offer') {
      this.peer = registry.get(d.sdp!.split('\r\n')[0]);
      if (this.peer) this.peer.peer = this;
    }
    this.tryOpen();
  }
  async addIceCandidate() { /* none needed */ }
  private tryOpen() {
    const offerer = this.channel ? this : this.peer;
    const answerer = offerer?.peer;
    if (!offerer?.channel || !answerer || answerer.channel) return;
    if (!offerer.localDescription || !offerer.remoteDescription || !answerer.localDescription || !answerer.remoteDescription) return;
    const theirs = new FakeChannel();
    offerer.channel.other = theirs;
    theirs.other = offerer.channel;
    answerer.channel = theirs;
    queueMicrotask(() => {
      answerer.ondatachannel?.({ channel: theirs });
      offerer.channel!.open();
      theirs.open();
    });
  }
  close() { if (this.connectionState === 'closed') return; this.connectionState = 'closed'; FakePC.open -= 1; this.channel?.close(); }
}

let server: StartServerResult;
let base: string;
const hubs: Hub[] = [];
const tabs: SharedClient[] = [];
/** Connections whose publishes are refused: their browser's member is read-only. */
const readers = new Set<string>();

beforeAll(async () => {
  vi.stubGlobal('RTCPeerConnection', FakePC);
  server = await startServer({
    port: 0, logPrefix: 'shared-mesh', handlersDir: false, builtinPlugins: false, auth: false,
    backends: { default: 'http://127.0.0.1:9' },
    peerMesh: { iceServers: [], candidates: 'lan' },
    hooks: {
      name: 'rooms', shouldHandle: '/', auth: false, messaging: true, replay: true,
      onTopicAuth: (ctx: { action: string; connection: { connectionId: string } }) => !(ctx.action === 'publish' && readers.has(ctx.connection.connectionId)),
    },
  });
  base = `http://127.0.0.1:${(server.server.address() as AddressInfo).port}`;
});
afterAll(async () => {
  await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  vi.unstubAllGlobals();
});
afterEach(() => {
  for (const t of tabs.splice(0)) t.disconnect();
  for (const h of hubs.splice(0)) h.close();
  readers.clear();
});

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function until(check: () => boolean, what: string, ms = 5000): Promise<void> {
  const end = Date.now() + ms;
  while (!check()) {
    if (Date.now() > end) throw new Error(`timed out: ${what}`);
    await sleep(10);
  }
}

interface Tab { client: SharedClient; mesh: SharedMesh; got: string[]; dups: string[] }

/** A browser: one hub, `n` tabs, each subscribed to `topic` and joined to its mesh. */
async function browser(topic: string, n = 2, reader = false): Promise<{ hub: Hub; tabs: Tab[] }> {
  const hub = createHub({ mode: 'test' });
  hubs.push(hub);
  const out: Tab[] = [];
  for (let i = 0; i < n; i++) {
    const [tabEnd, hubEnd] = localLinkPair();
    hub.attach(hubEnd);
    const client = new SharedClient(tabEnd, 'test', { baseUrl: base, reconnect: false });
    tabs.push(client);
    await new Promise<void>((resolve) => { const off = client.on('connect', () => { off(); resolve(); }); client.connect(); });
    if (reader && i === 0) readers.add(client.connectionId!);
    const got: string[] = [];
    const dups: string[] = [];
    client.on('topic', topic, (m: Message) => got.push(`${JSON.stringify(m.data)}:${m.via}`));
    client.on('duplicate', topic, (m: Message) => dups.push(`${JSON.stringify(m.data)}:${m.via}`));
    await client.subscribe(topic);
    out.push({ client, mesh: client.mesh(topic), got, dups });
  }
  for (const t of out) await t.mesh.join();
  return { hub, tabs: out };
}

const directTo = (t: Tab, connectionId: string) => t.mesh.peers.some((p) => p.connectionId === connectionId && p.route === 'direct');

describe('the peer mesh on the shared connection', () => {
  it('⚠ each browser is ONE member, run by its first tab; a direct publish from any tab reaches every tab of the other browser once, direct first', async () => {
    const a = await browser('room.m1');
    const b = await browser('room.m1');
    const [idA, idB] = [a.tabs[0].client.connectionId!, b.tabs[0].client.connectionId!];
    for (const t of [...a.tabs, ...b.tabs]) expect(t.mesh.state).toBe('joined');
    expect(a.tabs.map((t) => t.mesh.runsMesh)).toEqual([true, false]);
    await until(() => directTo(a.tabs[0], idB) && directTo(b.tabs[0], idA) && directTo(a.tabs[1], idB) && directTo(b.tabs[1], idA), 'one open channel between the browsers, seen in every tab');
    // One member each: the other browser, once — never a member per tab.
    for (const t of a.tabs) expect(t.mesh.peers.map((p) => p.connectionId)).toEqual([idB]);
    for (const t of b.tabs) expect(t.mesh.peers.map((p) => p.connectionId)).toEqual([idA]);
    expect(FakePC.open).toBe(2);

    // From the tab that does not run the member: out over the member's channel.
    await a.tabs[1].client.publish('room.m1', { n: 1 }, { direct: true });
    await until(() => b.tabs.every((t) => t.dups.length === 1), 'the gateway\'s copy, a duplicate in each tab');
    for (const t of b.tabs) {
      expect(t.got).toEqual(['{"n":1}:direct']);
      expect(t.dups).toEqual(['{"n":1}:server']);
    }
    // The sibling tab in the publishing browser: through the hub, once.
    await until(() => a.tabs[0].got.length === 1, 'the sibling');
    expect(a.tabs[0].got).toEqual(['{"n":1}:tab']);
    expect(a.tabs[1].got).toEqual([]);
  });

  it('mesh messages: sent from a tab that does not run the member, received in every tab of the other browser', async () => {
    const a = await browser('room.m2');
    const b = await browser('room.m2');
    const idB = b.tabs[0].client.connectionId!;
    await until(() => directTo(a.tabs[1], idB), 'a channel');
    const heard = b.tabs.map(() => [] as unknown[]);
    b.tabs.forEach((t, i) => t.mesh.on('message', (m) => heard[i].push([m.data, m.via])));
    a.tabs[1].mesh.send({ cursor: 7 });
    await until(() => heard.every((h) => h.length === 1), 'the message in both tabs');
    expect(heard).toEqual([[[{ cursor: 7 }, 'direct']], [[{ cursor: 7 }, 'direct']]]);
  });

  it('⚠ closing the tab that runs the member hands it to the next: the peers drop the old one, meet the new, and direct delivery resumes', async () => {
    const a = await browser('room.m3');
    const b = await browser('room.m3');
    const idA = a.tabs[0].client.connectionId!;
    await until(() => directTo(b.tabs[0], idA) && directTo(a.tabs[1], b.tabs[0].client.connectionId!), 'a channel');
    const keyBefore = b.tabs[0].mesh.peers[0].key;

    a.tabs[0].client.disconnect();
    tabs.splice(tabs.indexOf(a.tabs[0].client), 1);
    await until(() => a.tabs[1].mesh.runsMesh, 'the next tab runs it');
    await until(() => b.tabs[0].mesh.peers.length === 1 && b.tabs[0].mesh.peers[0].key !== keyBefore && b.tabs[0].mesh.peers[0].route === 'direct', 'the peers met the new member');
    expect(b.tabs[0].mesh.peers.map((p) => p.connectionId)).toEqual([idA]);
    expect(a.tabs[1].mesh.state).toBe('joined');

    await a.tabs[1].client.publish('room.m3', { n: 2 }, { direct: true });
    await until(() => b.tabs.every((t) => t.dups.length === 1), 'the gateway\'s copy');
    for (const t of b.tabs) expect(t.got).toEqual(['{"n":2}:direct']);
  });

  it('⚠ a new hub (the leader\'s tab closed): the next tab joins the mesh again once the new connection has the topic, and the peers meet it', async () => {
    const a = await browser('room.m7');
    const b = await browser('room.m7');
    const idA = a.tabs[0].client.connectionId!;
    await until(() => directTo(b.tabs[0], idA) && directTo(a.tabs[1], b.tabs[0].client.connectionId!), 'a channel');

    // The leader's tab goes, with its hub and socket; the other tab runs a hub of its own.
    a.tabs[0].client.disconnect();
    hubs[0].close();
    const hub = createHub({ mode: 'test' });
    hubs.push(hub);
    const [tabEnd, hubEnd] = localLinkPair();
    hub.attach(hubEnd);
    a.tabs[1].client.rejoin(tabEnd);
    await until(() => a.tabs[1].mesh.runsMesh && a.tabs[1].mesh.state === 'joined', 'the tab runs the member on the new connection');
    const idA2 = a.tabs[1].client.connectionId!;
    expect(idA2).not.toBe(idA);
    await until(() => b.tabs.every((t) => t.mesh.peers.length === 1 && directTo(t, idA2)), 'the peers met the new member, and dropped the old');

    await a.tabs[1].client.publish('room.m7', { n: 7 }, { direct: true });
    await until(() => b.tabs.every((t) => t.dups.length === 1), 'the gateway\'s copy');
    for (const t of b.tabs) expect(t.got).toEqual(['{"n":7}:direct']);
  });

  it('⚠ only the tab that runs the member signals: another tab\'s signal is refused, so the browser never has two members', async () => {
    const a = await browser('room.m4');
    const second = a.tabs[1].client as unknown as { _call(method: string, args: unknown[]): Promise<unknown> };
    await expect(second._call('meshSignal', ['room.m4', { data: { type: 'hello', peer: 'second' } }])).rejects.toMatchObject({ code: 'not_host' });
    await expect(second._call('meshDeliver', ['room.m4', { topic: 'room.m4', data: 1, mid: 'x.1' }])).rejects.toMatchObject({ code: 'not_host' });
  });

  it('the hub checks the member\'s copies again: this topic, a message id; replay id and `$gatecast` stripped; every tab subscribed gets it once', async () => {
    const a = await browser('room.m8');
    const host = a.tabs[0].client as unknown as { _call(method: string, args: unknown[]): Promise<unknown> };
    const seen: Record<string, unknown>[] = [];
    a.tabs[1].client.on('topic', 'room.m8', (m: Message) => seen.push({ ...m } as unknown as Record<string, unknown>));
    await host._call('meshDeliver', ['room.m8', { topic: 'room.other', data: 1, mid: 'c.1' }]);
    await host._call('meshDeliver', ['room.m8', { topic: 'room.m8', data: 2, mid: 'no-seq' }]);
    await host._call('meshDeliver', ['room.m8', { topic: 'room.m8', data: 3, mid: 'c.3', id: '9-0', $gatecast: 1, via: 'server', action: 'publish' }]);
    await host._call('meshDeliver', ['room.m8', { topic: 'room.m8', data: 3, mid: 'c.3' }]);
    await sleep(50);
    for (const t of a.tabs) expect(t.got).toEqual(['3:direct']);
    expect(a.tabs[1].dups).toEqual(['3:direct']);
    expect(seen[0]).not.toHaveProperty('$gatecast');
    expect(seen[0].id).toBeUndefined();
  });

  it('⚠ a read-only browser: every tab sees writer false, sends nothing directly, and what it writes to its channel anyway is dropped', async () => {
    const w = await browser('room.m5');
    const r = await browser('room.m5', 2, true);
    const [idW, idR] = [w.tabs[0].client.connectionId!, r.tabs[0].client.connectionId!];
    await until(() => directTo(r.tabs[1], idW) && directTo(w.tabs[1], idR), 'a channel');
    for (const t of r.tabs) expect(t.mesh.writer).toBe(false);
    for (const t of w.tabs) expect(t.mesh.peers[0]).toMatchObject({ connectionId: idR, writer: false });
    expect(() => r.tabs[1].mesh.send('x')).toThrow(/read-only/);
    expect(() => r.tabs[0].mesh.send('x')).toThrow(/read-only/);

    await expect(r.tabs[1].client.publish('room.m5', { n: 3 }, { direct: true })).rejects.toMatchObject({ code: 'forbidden' });
    // A modified reader writes to its open channel: the writer's end drops it.
    const inner = (r.tabs[0].mesh as unknown as { _mesh: { byKey: Map<string, { channel: { send(s: string): void } }> } })._mesh;
    const channel = inner.byKey.values().next().value!.channel;
    channel.send(JSON.stringify({ pub: { topic: 'room.m5', data: { n: 4 }, mid: `${idR}.9` } }));
    channel.send(JSON.stringify({ data: 'forged' }));
    const heard: unknown[] = [];
    w.tabs[0].mesh.on('message', (m) => heard.push(m.data));
    await sleep(100);
    for (const t of w.tabs) expect(t.got).toEqual([]);
    expect(heard).toEqual([]);

    // It still receives the writer's copies, in every tab.
    await w.tabs[1].client.publish('room.m5', { n: 5 }, { direct: true });
    await until(() => r.tabs.every((t) => t.dups.length === 1), 'the gateway\'s copy');
    for (const t of r.tabs) expect(t.got).toEqual(['{"n":5}:direct']);
  });

  it('collab on the shared connection joins the mesh by itself, and two browsers converge', async () => {
    const Y = await import('yjs');
    const { setYjsLoader } = await import('../src/browser/client');
    setYjsLoader(async () => Y);
    try {
      const hubA = createHub({ mode: 'test' });
      const hubB = createHub({ mode: 'test' });
      hubs.push(hubA, hubB);
      const tab = async (hub: Hub) => {
        const [tabEnd, hubEnd] = localLinkPair();
        hub.attach(hubEnd);
        const c = new SharedClient(tabEnd, 'test', { baseUrl: base, reconnect: false });
        tabs.push(c);
        await new Promise<void>((resolve) => { const off = c.on('connect', () => { off(); resolve(); }); c.connect(); });
        return c;
      };
      const [a, b] = [await tab(hubA), await tab(hubB)];
      const [ca, cb] = [a.collab('room.co', { batchMs: 5, coversLagMs: 0 }), b.collab('room.co', { batchMs: 5, coversLagMs: 0 })];
      await Promise.all([ca.whenSynced(5000), cb.whenSynced(5000)]);
      await until(() => a.mesh('room.co').state === 'joined' && directTo({ mesh: a.mesh('room.co') } as Tab, b.connectionId!), 'collab joined the mesh');
      const via: string[] = [];
      b.on('topic', 'room.co', (m: Message) => { if (m.via) via.push(m.via); });
      ca.doc!.getText('t').insert(0, 'hello');
      await until(() => cb.doc!.getText('t').toString() === 'hello', 'b has a\'s edit');
      expect(via).toContain('direct');
      await Promise.all([ca.close(), cb.close()]);
    } finally {
      setYjsLoader(undefined);
    }
  });
});
