/**
 * The fastest route against a real gateway (docs/PEER-MESH.md "Direct
 * publishes"): two clients whose topic mesh has an open channel get each
 * other's `publish(…, { direct: true })` once, the direct copy first, and the
 * gateway's copy (with its replay id) as a duplicate; `client.collab(topic)`
 * with the embedded Yjs joins the mesh, converges, and a late joiner still
 * gets everything — the leader's `covers` counted the gateway's copies of
 * updates it had applied from direct ones. `client-fastest-route.test.ts`
 * holds the rules against a mock socket.
 *
 * WebRTC is an in-process stand-in (as in `browser-peer-mesh.test.ts`): what
 * is under test is the client and the gateway, not WebRTC.
 */
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import type { AddressInfo } from 'node:net';
import * as Y from 'yjs';
import { startServer, type StartServerResult } from '../src/server.js';
import { MessageClient, setYjsLoader, type Collab, type Message } from '../src/browser/index';
import type { PeerMesh } from '../src/browser/peer-mesh';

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
  readonly id = ++FakePC.seq;
  localDescription: RTCSessionDescriptionInit | null = null;
  remoteDescription: RTCSessionDescriptionInit | null = null;
  connectionState: RTCPeerConnectionState = 'new';
  onicecandidate: ((e: { candidate: null }) => void) | null = null;
  ondatachannel: ((e: { channel: FakeChannel }) => void) | null = null;
  onconnectionstatechange: (() => void) | null = null;
  channel?: FakeChannel;
  peer?: FakePC;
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
  close() { this.connectionState = 'closed'; this.channel?.close(); }
}

let server: StartServerResult;
let base: string;
const clients: MessageClient[] = [];
const collabs: Collab[] = [];

beforeAll(async () => {
  vi.stubGlobal('RTCPeerConnection', FakePC);
  setYjsLoader(async () => Y);
  server = await startServer({
    port: 0, logPrefix: 'fastest-route', handlersDir: false, builtinPlugins: false, auth: false,
    backends: { default: 'http://127.0.0.1:9' },
    peerMesh: { iceServers: [], candidates: 'lan' },
    hooks: {
      name: 'rooms', shouldHandle: '/', auth: false, messaging: true,
      replay: true,
      leadership: { topics: { 'co.*': { state: true } } },
      onTopicAuth: () => true,
    },
  });
  base = `http://127.0.0.1:${(server.server.address() as AddressInfo).port}`;
});
afterAll(async () => {
  await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  vi.unstubAllGlobals();
  setYjsLoader(undefined);
});
afterEach(async () => {
  await Promise.all(collabs.splice(0).map((c) => c.close()));
  for (const c of clients.splice(0)) c.disconnect();
});

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function until(check: () => boolean, what: string, ms = 8000): Promise<void> {
  const end = Date.now() + ms;
  while (!check()) {
    if (Date.now() > end) throw new Error(`timed out: ${what}`);
    await sleep(10);
  }
}

async function client(): Promise<MessageClient> {
  const c = new MessageClient({ baseUrl: base, reconnect: false });
  clients.push(c);
  await new Promise<void>((resolve) => { const off = c.on('connect', () => { off(); resolve(); }); c.connect(); });
  return c;
}

const direct = (mesh: PeerMesh) => mesh.peers.some((p) => p.route === 'direct');

describe('publish(…, { direct: true }) over an open mesh channel', () => {
  it('⚠ arrives once, the direct copy first; the gateway\'s copy, with the replay id the publisher was told, is the duplicate', async () => {
    const [a, b] = [await client(), await client()];
    for (const c of [a, b]) await c.subscribe('room.1');
    const [meshA, meshB] = [a.mesh('room.1'), b.mesh('room.1')];
    await meshA.join();
    await meshB.join();
    await until(() => direct(meshA) && direct(meshB), 'an open channel both ways');
    expect(meshA.peers).toEqual([expect.objectContaining({ connectionId: b.connectionId, route: 'direct', writer: true })]);

    const got: { data: unknown; via?: string; id?: string; mid?: string }[] = [];
    const duplicates: { data: unknown; via?: string; id?: string; mid?: string }[] = [];
    const keep = (into: typeof got) => (m: Message) => into.push({ data: m.data, via: m.via, id: m.id, mid: m.mid });
    b.on('topic', keep(got));
    b.on('duplicate', keep(duplicates));
    const ack = await a.publish('room.1', { n: 1 }, { direct: true }) as { data: { id: string } };
    await until(() => duplicates.length === 1, 'the gateway\'s copy');
    const mid = `${a.connectionId}.1`;
    expect(got).toEqual([{ data: { n: 1 }, via: 'direct', id: undefined, mid }]);
    expect(duplicates).toEqual([{ data: { n: 1 }, via: 'server', id: ack.data.id, mid }]);

    // Without direct: only the gateway's copy, once.
    await a.publish('room.1', { n: 2 });
    await until(() => got.length === 2, 'the plain publish');
    await sleep(50);
    expect(got[1]).toMatchObject({ data: { n: 2 }, via: 'server', mid: `${a.connectionId}.2` });
    expect(duplicates).toHaveLength(1);

    // Ephemeral too: the direct copy first, the gateway's (no replay id) dropped.
    await a.publish('room.1', { cursor: 3 }, { direct: true, ephemeral: true });
    await until(() => duplicates.length === 2, 'the ephemeral copy');
    expect(got[2]).toMatchObject({ data: { cursor: 3 }, via: 'direct' });
    expect(duplicates[1]).toMatchObject({ data: { cursor: 3 }, via: 'server', id: undefined });
  });
});

describe('client.collab(topic) over the mesh, with the embedded Yjs', () => {
  it('⚠ two editors converge with updates going direct; a late joiner gets the whole document from the state and the replay after its covers', async () => {
    const [a, b] = [await client(), await client()];
    const [ca, cb] = [a.collab('co.1', { batchMs: 5, coversLagMs: 0 }), b.collab('co.1', { batchMs: 5, coversLagMs: 0 })];
    collabs.push(ca, cb);
    await Promise.all([ca.whenSynced(5000), cb.whenSynced(5000)]);
    const meshOf = (c: MessageClient) => (c as unknown as { _meshes: Map<string, PeerMesh> })._meshes.get('co.1')!;
    await until(() => direct(meshOf(a)) && direct(meshOf(b)), 'collab joined the mesh, channels open');

    const via: string[] = [];
    b.on('topic', 'co.1', (m) => { if (m.via) via.push(m.via); });
    let duplicates = 0;
    b.on('duplicate', 'co.1', () => { duplicates += 1; });
    ca.doc!.getText('t').insert(0, 'hello');
    await until(() => cb.doc!.getText('t').toString() === 'hello', 'b has a\'s edit');
    cb.doc!.getText('t').insert(5, ' world');
    await until(() => ca.doc!.getText('t').toString() === 'hello world', 'a has b\'s edit');
    await until(() => duplicates >= 1, 'the gateway\'s copy of a\'s update, dropped');
    expect(via).toContain('direct');

    // A late joiner, with no mesh channel yet: the leader's state and the replay after it.
    const c = await client();
    const cc = c.collab('co.1', { batchMs: 5 });
    collabs.push(cc);
    await cc.whenSynced(5000);
    await until(() => cc.doc!.getText('t').toString() === 'hello world', 'the joiner has the whole document');
  }, 20_000);
});
