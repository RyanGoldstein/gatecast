/**
 * The browser mesh (src/browser/peer-mesh.ts) against a signaling hub with the
 * proxy's delivery rules and an in-process RTCPeerConnection.
 *
 * The fake WebRTC is deliberately small: offers and answers pair two
 * connections, a data channel opens when both sides hold both descriptions,
 * and each side emits one host and one server-reflexive candidate. What is
 * under test is the mesh's own logic — who offers, what is relayed, which
 * candidates leave the browser — not WebRTC.
 */
import { describe, expect, it } from 'vitest';

import { PeerMesh, type CandidatePolicy, type MeshMessage, type MeshOptions, type MeshTransport } from '../src/browser/peer-mesh.js';

// ── Signaling hub: the proxy's rules, in memory ─────────────────────────────

type Signal = { topic: string; action: 'signal'; from: string; sender?: string; writer?: boolean; to?: string; data: Record<string, unknown> & { type: string } };

class Hub {
  readonly meshes = new Map<string, PeerMesh[]>(); // connectionId → meshes on it
  readonly log: Signal[] = [];
  /** Connections the proxy would decide read-only (publish denied). */
  readonly readers = new Set<string>();
  constructor(readonly config: { candidates: CandidatePolicy; iceServers: RTCIceServer[] }) {}

  transport(connectionId: string, sender: string): MeshTransport {
    return {
      signal: async (topic, body) => {
        const writer = !this.readers.has(connectionId);
        const msg: Signal = { topic, action: 'signal', from: connectionId, sender, writer, ...(body.to ? { to: body.to } : {}), data: body.data as Signal['data'] };
        this.log.push(msg);
        // Delivered asynchronously, like a socket.
        queueMicrotask(() => {
          for (const [id, meshes] of this.meshes) {
            if (id === connectionId) continue;
            if (msg.to !== undefined && msg.to !== id) continue;
            for (const mesh of meshes) mesh.handleSignal(msg);
          }
        });
        return body.data.type === 'hello'
          ? { data: { connectionId, writer, iceServers: this.config.iceServers, candidates: this.config.candidates } }
          : { data: {} };
      },
    };
  }

  /** The proxy's own bye on disconnect/revocation names no peer. */
  bye(connectionId: string): void {
    for (const [id, meshes] of this.meshes) {
      if (id === connectionId) continue;
      for (const mesh of meshes) mesh.handleSignal({ topic: 'doc.1', action: 'signal', from: connectionId, data: { type: 'bye', reason: 'revoked' } });
    }
  }
}

// ── A just-enough RTCPeerConnection ──────────────────────────────────────────

const registry = new Map<string, FakePC>(); // sdp → offerer
let directWorks = true;
const constructed: RTCConfiguration[] = [];

class FakeChannel {
  readyState: RTCDataChannelState = 'connecting';
  onopen: (() => void) | null = null;
  onclose: (() => void) | null = null;
  onmessage: ((e: { data: string }) => void) | null = null;
  other?: FakeChannel;
  send(data: string) { queueMicrotask(() => this.other?.onmessage?.({ data })); }
  close() { this.readyState = 'closed'; this.onclose?.(); }
  open() { this.readyState = 'open'; this.onopen?.(); }
}

class FakePC {
  static seq = 0;
  readonly id = ++FakePC.seq;
  localDescription: RTCSessionDescriptionInit | null = null;
  remoteDescription: RTCSessionDescriptionInit | null = null;
  connectionState: RTCPeerConnectionState = 'new';
  onicecandidate: ((e: { candidate: { candidate: string; toJSON(): RTCIceCandidateInit } | null }) => void) | null = null;
  ondatachannel: ((e: { channel: FakeChannel }) => void) | null = null;
  onconnectionstatechange: (() => void) | null = null;
  channel?: FakeChannel;
  peer?: FakePC;
  readonly added: RTCIceCandidateInit[] = [];
  constructor(config: RTCConfiguration) { constructed.push(config); }
  createDataChannel() { this.channel = new FakeChannel(); return this.channel; }
  /** Each description carries a private and a public candidate line, as a browser's may once gathering has begun. */
  private sdp(kind: string) { return `${kind}-${this.id}\r\na=candidate:1 1 udp 1 10.0.1.${this.id} 9 typ srflx\r\na=candidate:1 1 udp 1 203.0.113.${this.id} 9 typ srflx\r\n`; }
  async createOffer() { return { type: 'offer' as const, sdp: this.sdp('offer') }; }
  async createAnswer() { return { type: 'answer' as const, sdp: this.sdp('answer') }; }
  async setLocalDescription(d: RTCSessionDescriptionInit) {
    this.localDescription = d;
    if (d.type === 'offer') registry.set(d.sdp!.split('\r\n')[0], this);
    queueMicrotask(() => {
      for (const [typ, address] of [['host', `10.0.0.${this.id}`], ['srflx', `10.0.0.${this.id}`], ['srflx', `203.0.113.${this.id}`]]) {
        const candidate = `candidate:1 1 udp 1 ${address} 5000 typ ${typ}`;
        this.onicecandidate?.({ candidate: { candidate, toJSON: () => ({ candidate, sdpMid: '0' }) } });
      }
    });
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
  async addIceCandidate(c: RTCIceCandidateInit) { this.added.push(c); }
  private tryOpen() {
    const offerer = this.channel ? this : this.peer;
    const answerer = offerer?.peer;
    if (!directWorks || !offerer?.channel || !answerer) return;
    if (!offerer.localDescription || !offerer.remoteDescription || !answerer.localDescription || !answerer.remoteDescription) return;
    if (answerer.channel) return;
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
  close() { this.connectionState = 'closed'; }
}

const settle = async () => { for (let i = 0; i < 30; i += 1) await new Promise((r) => setTimeout(r, 0)); };

async function meshes(names: string[], config: Hub['config'] = { candidates: 'all', iceServers: [{ urls: 'stun:stun.test:3478' }] }, readers: string[] = [], options: Record<string, MeshOptions> = {}) {
  const hub = new Hub(config);
  for (const r of readers) hub.readers.add(`conn-${r}`);
  const out: Record<string, { mesh: PeerMesh; got: MeshMessage[] }> = {};
  for (const name of names) {
    const mesh = new PeerMesh('doc.1', hub.transport(`conn-${name}`, name), { RTCPeerConnection: FakePC as unknown as typeof RTCPeerConnection, ...options[name] });
    hub.meshes.set(`conn-${name}`, [...(hub.meshes.get(`conn-${name}`) ?? []), mesh]);
    const got: MeshMessage[] = [];
    mesh.on('message', (m) => got.push(m));
    out[name] = { mesh, got };
    await mesh.join();
    await settle();
  }
  return { hub, ...out };
}

describe('PeerMesh', () => {
  it('two members connect directly, and a message arrives once, stamped with the vouched sender', async () => {
    directWorks = true;
    const { alice, bob, hub } = await meshes(['alice', 'bob']);
    expect(alice.mesh.members()).toEqual([expect.objectContaining({ connectionId: 'conn-bob', sender: 'bob', writer: true, direct: true })]);
    alice.mesh.send({ cursor: 1 });
    await settle();
    expect(bob.got).toEqual([{ data: { cursor: 1 }, from: 'conn-alice', sender: 'alice', via: 'direct' }]);
    // Nothing went through the proxy for it.
    expect(hub.log.filter((s) => s.data.type === 'relay')).toHaveLength(0);
  });

  it('exactly one offer per pair — the smaller key offers, so there is no glare', async () => {
    directWorks = true;
    const { hub } = await meshes(['alice', 'bob', 'carol']);
    expect(hub.log.filter((s) => s.data.type === 'offer')).toHaveLength(3);
  });

  it('when a direct connection cannot be made, messages are relayed through the proxy', async () => {
    directWorks = false;
    const { alice, bob } = await meshes(['alice', 'bob']);
    alice.mesh.send('hi');
    await settle();
    expect(bob.got).toEqual([{ data: 'hi', from: 'conn-alice', sender: 'alice', via: 'relay' }]);
    directWorks = true;
  });

  it('⚠ mixed: a directly-reached member does not ALSO take the relayed copy', async () => {
    directWorks = true;
    const { alice, bob, carol } = await meshes(['alice', 'bob']).then(async (m) => {
      directWorks = false; // carol cannot connect directly to anyone
      const hubMesh = new PeerMesh('doc.1', m.hub.transport('conn-carol', 'carol'), { RTCPeerConnection: FakePC as unknown as typeof RTCPeerConnection });
      m.hub.meshes.set('conn-carol', [hubMesh]);
      const got: MeshMessage[] = [];
      hubMesh.on('message', (x) => got.push(x));
      await hubMesh.join();
      await settle();
      return { ...m, carol: { mesh: hubMesh, got } };
    });
    alice.mesh.send('once');
    await settle();
    expect(bob.got.map((m) => m.via)).toEqual(['direct']);
    expect(carol.got.map((m) => m.via)).toEqual(['relay']);
    directWorks = true;
  });

  it('⚠ lan: no ICE servers are used and no non-host candidate leaves the browser', async () => {
    directWorks = true;
    constructed.length = 0;
    const { hub } = await meshes(['alice', 'bob'], { candidates: 'lan', iceServers: [{ urls: 'stun:stun.test:3478' }] });
    expect(constructed.every((c) => (c.iceServers ?? []).length === 0)).toBe(true);
    const sent = hub.log.filter((s) => s.data.type === 'candidate').map((s) => (s.data.candidate as { candidate: string }).candidate);
    expect(sent.length).toBeGreaterThan(0);
    expect(sent.every((c) => c.includes('typ host'))).toBe(true);
  });

  it('⚠ private: STUN servers are used, but only host and PRIVATE reflexive candidates leave the browser — in candidates and in SDP', async () => {
    directWorks = true;
    constructed.length = 0;
    const { alice, bob, hub } = await meshes(['alice', 'bob'], { candidates: 'private', iceServers: [{ urls: 'stun:stun.internal:3478' }] });
    expect(constructed[0].iceServers).toEqual([{ urls: 'stun:stun.internal:3478' }]);
    const sent = hub.log.filter((s) => s.data.type === 'candidate').map((s) => (s.data.candidate as { candidate: string }).candidate);
    expect(sent.some((c) => c.includes('typ srflx'))).toBe(true);
    expect(sent.some((c) => c.includes('203.0.113.'))).toBe(false);
    const sdps = hub.log.filter((s) => s.data.type === 'offer' || s.data.type === 'answer').map((s) => String(s.data.sdp));
    expect(sdps.length).toBe(2);
    expect(sdps.every((sdp) => sdp.includes('10.0.1.') && !sdp.includes('203.0.113.'))).toBe(true);
    expect(alice.mesh.members()[0].direct).toBe(true);
    alice.mesh.send('hi');
    await settle();
    expect(bob.got.map((m) => m.via)).toEqual(['direct']);
  });

  it('⚠ the receiving end drops what the policy keeps back, from a member that ignores it', async () => {
    directWorks = true;
    const { alice } = await meshes(['alice'], { candidates: 'private', iceServers: [] });
    // A hand-written member: hello, then an offer and candidates the policy refuses.
    alice.mesh.handleSignal({ topic: 'doc.1', action: 'signal', from: 'conn-0', writer: true, data: { type: 'hello', peer: 'x' } });
    await settle();
    const pc = new FakePC({});
    const offer = await pc.createOffer();
    await pc.setLocalDescription(offer);
    alice.mesh.handleSignal({ topic: 'doc.1', action: 'signal', from: 'conn-0', writer: true, data: { type: 'offer', peer: 'x', sdp: offer.sdp } });
    for (const address of ['203.0.113.50', '10.9.9.9']) {
      alice.mesh.handleSignal({ topic: 'doc.1', action: 'signal', from: 'conn-0', writer: true, data: { type: 'candidate', peer: 'x', candidate: { candidate: `candidate:1 1 udp 1 ${address} 9 typ srflx` } } });
    }
    await settle();
    const answerer = [...registry.values()].find((p) => p === pc)?.peer;
    expect(answerer).toBeDefined();
    expect(String(answerer!.remoteDescription!.sdp)).not.toContain('203.0.113.');
    expect(answerer!.added.map((c) => c.candidate)).toEqual(['candidate:1 1 udp 1 10.9.9.9 9 typ srflx']);
  });

  it('⚠ none: no RTCPeerConnection, no offer or candidate — every message through the relay', async () => {
    directWorks = true;
    constructed.length = 0;
    const { alice, bob, hub } = await meshes(['alice', 'bob'], { candidates: 'none', iceServers: [{ urls: 'stun:stun.test:3478' }] });
    expect(constructed).toHaveLength(0);
    expect(hub.log.filter((s) => ['offer', 'answer', 'candidate'].includes(s.data.type))).toHaveLength(0);
    alice.mesh.send('hi');
    await settle();
    expect(bob.got).toEqual([{ data: 'hi', from: 'conn-alice', sender: 'alice', via: 'relay' }]);
  });

  it('direct: false makes one member relay-only; it never dials, and still receives and sends', async () => {
    directWorks = true;
    constructed.length = 0;
    const { alice, bob, hub } = await meshes(['alice', 'bob'], undefined, [], { alice: { direct: false } });
    expect(hub.log.filter((s) => s.from === 'conn-alice' && ['offer', 'answer', 'candidate'].includes(s.data.type))).toHaveLength(0);
    alice.mesh.send('from alice');
    bob.mesh.send('from bob');
    await settle();
    expect(bob.got.map((m) => [m.data, m.via])).toEqual([['from alice', 'relay']]);
    expect(alice.got.map((m) => [m.data, m.via])).toEqual([['from bob', 'relay']]);
  });

  it('all: STUN servers from the proxy are used, and reflexive candidates are exchanged', async () => {
    directWorks = true;
    constructed.length = 0;
    const { hub } = await meshes(['alice', 'bob']);
    expect(constructed[0].iceServers).toEqual([{ urls: 'stun:stun.test:3478' }]);
    expect(hub.log.some((s) => s.data.type === 'candidate' && String((s.data.candidate as { candidate: string }).candidate).includes('srflx'))).toBe(true);
  });

  it("⚠ the proxy's bye (revocation, disconnect) drops every peer on that connection", async () => {
    directWorks = true;
    const { alice, hub } = await meshes(['alice', 'bob']);
    const states: string[] = [];
    alice.mesh.on('peer', (p) => states.push(p.state));
    hub.bye('conn-bob');
    await settle();
    expect(alice.mesh.members()).toEqual([]);
    expect(states).toEqual(['left']);
  });

  it('a directed signal for another tab on the same connection is ignored', async () => {
    directWorks = true;
    const { alice } = await meshes(['alice']);
    alice.mesh.handleSignal({ topic: 'doc.1', action: 'signal', from: 'conn-x', data: { type: 'relay', peer: 'p', toPeer: 'someone-else', payload: 'x' } });
    expect(alice.got).toEqual([]);
  });

  it('closed meshes refuse to send; a disconnect leaves them ready to rejoin', async () => {
    directWorks = true;
    const { alice } = await meshes(['alice', 'bob']);
    alice.mesh.handleDisconnect();
    expect(alice.mesh.state).toBe('disconnected');
    expect(() => alice.mesh.send('x')).toThrow(/disconnected/);
    await alice.mesh.join();
    expect(alice.mesh.state).toBe('joined');
    alice.mesh.close();
    expect(() => alice.mesh.send('x')).toThrow(/closed/);
  });

  it('⚠ a read-only member receives directly but cannot send — and what it sends anyway is dropped', async () => {
    directWorks = true;
    const { alice, reggie } = await meshes(['alice', 'reggie'], undefined, ['reggie']);
    expect(reggie.mesh.writer).toBe(false);
    alice.mesh.send('to everyone');
    await settle();
    expect(reggie.got).toEqual([{ data: 'to everyone', from: 'conn-alice', sender: 'alice', via: 'direct' }]);

    expect(() => reggie.mesh.send('nope')).toThrow(/read-only/);
    // A modified client can still write to the open channel; the WRITER's end drops it.
    const channel = (reggie.mesh as unknown as { byKey: Map<string, { channel: { send(s: string): void } }> }).byKey.values().next().value!.channel;
    channel.send(JSON.stringify({ data: 'forged' }));
    await settle();
    expect(alice.got).toEqual([]);
  });
});

/** Members whose transports take direct copies of publishes (what `MessageClient` wires), by name. */
async function publishers(names: string[], readers: string[] = []) {
  const hub = new Hub({ candidates: 'all', iceServers: [] });
  for (const r of readers) hub.readers.add(`conn-${r}`);
  const out: Record<string, { mesh: PeerMesh; copies: { message: Record<string, unknown>; from: string }[] }> = {};
  for (const name of names) {
    const copies: { message: Record<string, unknown>; from: string }[] = [];
    const transport: MeshTransport = { ...hub.transport(`conn-${name}`, name), deliver: (message, from) => copies.push({ message, from: from.connectionId }) };
    const mesh = new PeerMesh('doc.1', transport, { RTCPeerConnection: FakePC as unknown as typeof RTCPeerConnection });
    hub.meshes.set(`conn-${name}`, [mesh]);
    out[name] = { mesh, copies };
    await mesh.join();
    await settle();
  }
  return { hub, ...out };
}

describe('PeerMesh direct publishes (publish(…, { direct: true }))', () => {
  it('⚠ a writer\'s copy goes to every member over its channel; the receiver takes it with the vouched sender, without id or $gatecast', async () => {
    directWorks = true;
    const { alice, bob, carol, hub } = await publishers(['alice', 'bob', 'carol']);
    const sent = alice.mesh.publish({ topic: 'doc.1', data: { n: 1 }, mid: 'conn-alice.1', id: 'forged-id', sender: 'mallory', $gatecast: true, action: 'leader' });
    expect(sent).toHaveLength(2);
    await settle();
    for (const member of [bob, carol]) {
      expect(member.copies).toEqual([{ message: { topic: 'doc.1', data: { n: 1 }, mid: 'conn-alice.1', sender: 'alice' }, from: 'conn-alice' }]);
    }
    // Nothing went through the gateway for it.
    expect(hub.log.filter((s) => s.data.type === 'relay')).toHaveLength(0);
  });

  it('⚠ a copy is dropped unless its mid is the sending member\'s own connection and its topic the mesh\'s', async () => {
    directWorks = true;
    const { alice, bob } = await publishers(['alice', 'bob']);
    const channel = (alice.mesh as unknown as { byKey: Map<string, { channel: { send(s: string): void } }> }).byKey.values().next().value!.channel;
    for (const pub of [
      { topic: 'doc.1', data: 1, mid: 'conn-bob.1' },
      { topic: 'doc.1', data: 2, mid: 'conn-carol.1' },
      { topic: 'doc.1', data: 3 },
      { topic: 'doc.1', data: 4, mid: 'conn-alice.01' },
      { topic: 'doc.2', data: 5, mid: 'conn-alice.2' },
      [1, 2],
      'text',
    ]) channel.send(JSON.stringify({ pub }));
    channel.send(JSON.stringify({ pub: { topic: 'doc.1', data: 'ok', mid: 'conn-alice.3' } }));
    await settle();
    expect(bob.copies.map((c) => c.message.data)).toEqual(['ok']);
  });

  it('⚠ a read-only member sends none, and what it writes to its channel anyway is dropped', async () => {
    directWorks = true;
    const { alice, reggie } = await publishers(['alice', 'reggie'], ['reggie']);
    expect(reggie.mesh.publish({ topic: 'doc.1', data: 1, mid: 'conn-reggie.1' })).toEqual([]);
    const channel = (reggie.mesh as unknown as { byKey: Map<string, { channel: { send(s: string): void } }> }).byKey.values().next().value!.channel;
    channel.send(JSON.stringify({ pub: { topic: 'doc.1', data: 'forged', mid: 'conn-reggie.2' } }));
    await settle();
    expect(alice.copies).toEqual([]);
    // It still receives the writers' copies.
    expect(alice.mesh.publish({ topic: 'doc.1', data: 'to reggie', mid: 'conn-alice.1' })).toHaveLength(1);
    await settle();
    expect(reggie.copies.map((c) => c.message.data)).toEqual(['to reggie']);
  });

  it('without a channel (relayed members) nothing is sent: the gateway\'s copy is the only one', async () => {
    directWorks = false;
    const { alice, bob } = await publishers(['alice', 'bob']);
    expect(alice.mesh.publish({ topic: 'doc.1', data: 1, mid: 'conn-alice.1' })).toEqual([]);
    await settle();
    expect(bob.copies).toEqual([]);
    expect(alice.mesh.peers).toEqual([expect.objectContaining({ connectionId: 'conn-bob', route: 'relayed' })]);
    expect(alice.mesh.peers[0].rttMs).toBeUndefined();
    directWorks = true;
  });

  it('peers: each member\'s route and its round trip, measured when the channel opens and on measure()', async () => {
    directWorks = true;
    const { alice } = await publishers(['alice', 'bob']);
    await settle();
    const [bob] = alice.mesh.peers;
    expect(bob).toEqual(expect.objectContaining({ connectionId: 'conn-bob', sender: 'bob', writer: true, direct: true, route: 'direct' }));
    expect(typeof bob.rttMs).toBe('number');
    const measured = await alice.mesh.measure(1000);
    expect(measured[0].route).toBe('direct');
    expect(measured[0].rttMs).toBeGreaterThanOrEqual(0);
  });
});

describe('PeerMesh joining', () => {
  it('⚠ a member\'s hello that overtakes this one\'s answer is kept and handled once joined — two members joining at once still meet', async () => {
    let answer!: () => void;
    const answered = new Promise<void>((r) => { answer = r; });
    const sent: Record<string, unknown>[] = [];
    const transport: MeshTransport = {
      signal: async (_topic, body) => {
        sent.push(body as Record<string, unknown>);
        if ((body.data as { type: string }).type === 'hello' && (body.data as { toPeer?: string }).toPeer === undefined) {
          await answered;
          return { data: { connectionId: 'conn-me', writer: true, iceServers: [], candidates: 'none' } };
        }
        return { data: {} };
      },
    };
    const mesh = new PeerMesh('doc.1', transport);
    const joining = mesh.join();
    // The other member's hello arrives before the gateway's answer to ours.
    mesh.handleSignal({ topic: 'doc.1', action: 'signal', from: 'conn-other', sender: 'other', writer: true, data: { type: 'hello', peer: 'p-other' } });
    expect(mesh.members()).toEqual([]);
    answer();
    await joining;
    expect(mesh.members()).toEqual([expect.objectContaining({ connectionId: 'conn-other', sender: 'other' })]);
  });

  it('⚠ join() again while joining or joined is the same join: one hello, and the signals held meanwhile are kept', async () => {
    let answer!: () => void;
    const answered = new Promise<void>((r) => { answer = r; });
    const hellos: unknown[] = [];
    const transport: MeshTransport = {
      signal: async (_topic, body) => {
        if ((body.data as { type: string }).type === 'hello' && (body.data as { toPeer?: string }).toPeer === undefined) {
          hellos.push(body);
          await answered;
          return { data: { connectionId: 'conn-me', writer: true, iceServers: [], candidates: 'none' } };
        }
        return { data: {} };
      },
    };
    const mesh = new PeerMesh('doc.1', transport);
    const first = mesh.join();
    mesh.handleSignal({ topic: 'doc.1', action: 'signal', from: 'conn-other', sender: 'other', writer: true, data: { type: 'hello', peer: 'p-other' } });
    const second = mesh.join();
    expect(second).toBe(first);
    answer();
    await Promise.all([first, second]);
    expect(hellos).toHaveLength(1);
    expect(mesh.members()).toEqual([expect.objectContaining({ connectionId: 'conn-other' })]);
    // Joined: the same, settled join.
    await mesh.join();
    expect(hellos).toHaveLength(1);
    // After a disconnect, a join is a new one.
    mesh.handleDisconnect();
    await mesh.join();
    expect(hellos).toHaveLength(2);
    expect(mesh.state).toBe('joined');
  });

  it('a join whose hello failed leaves the mesh idle: the next join says hello again', async () => {
    let fail = true;
    const mesh = new PeerMesh('doc.1', { signal: async () => { if (fail) throw new Error('Not connected'); return { data: { connectionId: 'conn-me', writer: true, candidates: 'none' } }; } });
    await expect(mesh.join()).rejects.toThrow('Not connected');
    expect(mesh.state).toBe('idle');
    fail = false;
    await mesh.join();
    expect(mesh.state).toBe('joined');
  });

  it('a mesh closed while joining stays closed, and what arrived meanwhile is dropped', async () => {
    let answer!: () => void;
    const answered = new Promise<void>((r) => { answer = r; });
    const mesh = new PeerMesh('doc.1', { signal: async () => { await answered; return { data: { connectionId: 'conn-me', writer: true, candidates: 'none' } }; } });
    const joining = mesh.join();
    mesh.handleSignal({ topic: 'doc.1', action: 'signal', from: 'conn-other', data: { type: 'hello', peer: 'p-other' } });
    mesh.close();
    answer();
    await joining;
    expect(mesh.state).toBe('closed');
    expect(mesh.members()).toEqual([]);
  });
});
