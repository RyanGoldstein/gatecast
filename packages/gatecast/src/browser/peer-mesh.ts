/**
 * Browser half of the peer mesh (server half: src/peer-mesh.ts).
 *
 *   const mesh = client.mesh('document.42');      // after client.subscribe('document.42')
 *   await mesh.join();
 *   mesh.on('message', ({ data, sender, via }) => …);   // via: 'direct' | 'relay'
 *   mesh.send({ cursor: 120 });
 *
 * Members of a topic's mesh open WebRTC data channels to each other, using the
 * proxy connection they already hold for signaling. A message goes straight to
 * every member with an open channel and through the proxy (one relayed copy,
 * telling directly-reached members to skip it) to the rest — each member
 * receives it exactly once, whichever way it travelled.
 *
 * Same network, no STUN needed: browsers offer their local-network (host)
 * candidates first, so two members inside one office connect directly even
 * with no ICE servers at all. Across NATs, the server-reflexive candidates the
 * proxy's STUN listener discovers let most pairs connect; the rest relay.
 *
 * Which candidates members exchange is the gateway's `peerMesh.candidates`
 * (`all`, `lan`, `private`, `none` — docs/PEER-MESH.md), enforced here on both
 * ends and by the gateway. `direct: false` makes this member relay-only.
 *
 * ⚠ For EPHEMERAL, latency-sensitive traffic — cursors, selections, presence.
 * The mesh is not the topic: server-side topic handlers, backends and members
 * that never joined do not see mesh messages, a member who joins late misses
 * what came before, and there is no ordering across members. Durable changes
 * still go through `publish`.
 */

import { CANDIDATE_POLICIES, candidateAllowed, filterSdp, type CandidatePolicy } from './ice-candidates';

export type { CandidatePolicy } from './ice-candidates';

export type MeshVia = 'direct' | 'relay';

export interface MeshMessage {
  data: unknown;
  /** The sender's proxy connection id, as the proxy vouched for it. */
  from: string;
  /** The sender's verified principal id, when its connection was authenticated. */
  sender?: string;
  via: MeshVia;
}

export interface MeshPeer {
  /** `<connectionId>/<peer id>` — a connection can host several meshes (tabs). */
  key: string;
  connectionId: string;
  sender?: string;
  /** May this member send? Stamped by the proxy from its publish decision. */
  writer: boolean;
  direct: boolean;
}

export interface MeshOptions {
  /** Override the ICE servers the proxy hands out on join. */
  iceServers?: RTCIceServer[];
  /**
   * `false`: never open a data channel — every message goes through the
   * gateway (as `peerMesh.candidates: 'none'` makes it for everyone). No
   * candidates, so no address, leave this browser. Default `true`.
   */
  direct?: boolean;
  /** For tests, or environments with a polyfill. Default: the global `RTCPeerConnection`. */
  RTCPeerConnection?: typeof RTCPeerConnection;
}

/** What the mesh needs from the client: one way to send a signal. */
export interface MeshTransport {
  signal(topic: string, body: { to?: string; data: Record<string, unknown> }): Promise<unknown>;
}

type SignalIn = {
  topic: string;
  action: 'signal';
  from: string;
  sender?: string;
  writer?: boolean;
  to?: string;
  data: { type: string; peer?: string; toPeer?: string; [k: string]: unknown };
};

interface PeerState extends MeshPeer {
  peerId?: string;
  pc?: RTCPeerConnection;
  channel?: RTCDataChannel;
  /**
   * Candidates that arrived before the remote description. Signals can cross
   * pods out of order, and `addIceCandidate` before `setRemoteDescription`
   * throws — so they wait here.
   */
  pending?: RTCIceCandidateInit[];
}

type Listener<T> = (value: T) => void;

const randomId = (): string =>
  typeof crypto !== 'undefined' && 'randomUUID' in crypto ? crypto.randomUUID() : Math.random().toString(36).slice(2);


export class PeerMesh {
  readonly topic: string;
  /** This mesh instance's id; with the connection id it names this member. */
  readonly peerId = randomId();
  state: 'idle' | 'joining' | 'joined' | 'disconnected' | 'closed' = 'idle';

  private connectionId: string | null = null;
  /** Whether THIS member may send — the proxy's publish decision at join. */
  writer = false;
  private iceServers: RTCIceServer[] = [];
  private candidates: CandidatePolicy = 'all';
  private readonly peers = new Map<string, PeerState>();
  private readonly listeners = { message: [] as Listener<MeshMessage>[], peer: [] as Listener<MeshPeer & { state: 'joined' | 'direct' | 'relayed' | 'left' }>[] };

  constructor(
    topic: string,
    private readonly transport: MeshTransport,
    private readonly options: MeshOptions = {},
  ) {
    this.topic = topic;
  }

  private get self(): string {
    return `${this.connectionId}/${this.peerId}`;
  }

  /**
   * Join the topic's mesh. The connection must already be subscribed to the
   * topic. The proxy decides the join as a publish too: allowed makes this
   * member a `writer`; denied joins it read-only — it receives, and `send`
   * throws.
   */
  async join(): Promise<void> {
    if (this.state === 'closed') throw new Error('mesh is closed');
    this.state = 'joining';
    const res = (await this.transport.signal(this.topic, { data: { type: 'hello', peer: this.peerId } })) as {
      data?: { connectionId?: string; writer?: boolean; iceServers?: RTCIceServer[]; candidates?: CandidatePolicy };
    };
    this.connectionId = res.data?.connectionId ?? null;
    this.writer = res.data?.writer === true;
    // A policy this client does not know is taken as `none`: relay only.
    const policy = res.data?.candidates ?? 'all';
    this.candidates = this.options.direct === false || !CANDIDATE_POLICIES.includes(policy) ? 'none' : policy;
    // `lan`: no ICE servers at all, so no public address is even DISCOVERED,
    // let alone sent. `private` uses them (an internal STUN server) and
    // filters what they find.
    this.iceServers = this.candidates === 'lan' || this.candidates === 'none' ? [] : (this.options.iceServers ?? res.data?.iceServers ?? []);
    this.state = 'joined';
  }

  /** Send to every member: directly where a channel is open, relayed once for the rest. */
  send(data: unknown): void {
    if (this.state !== 'joined') throw new Error(`mesh is ${this.state}`);
    if (!this.writer) throw new Error('read-only mesh member: not allowed to send');
    const frame = JSON.stringify({ data });
    const direct: string[] = [];
    let needsRelay = false;
    for (const peer of this.peers.values()) {
      if (peer.channel?.readyState === 'open') {
        peer.channel.send(frame);
        direct.push(peer.key);
      } else {
        needsRelay = true;
      }
    }
    if (needsRelay) {
      void this.transport
        .signal(this.topic, { data: { type: 'relay', peer: this.peerId, payload: data, skip: direct } })
        .catch(() => { /* the relay is best-effort, like the channel */ });
    }
  }

  /** Members currently known, and whether each is reached directly. */
  members(): MeshPeer[] {
    return [...this.peers.values()].map(({ key, connectionId, sender, writer, direct }) => ({ key, connectionId, sender, writer, direct }));
  }

  on(event: 'message', listener: Listener<MeshMessage>): () => void;
  on(event: 'peer', listener: Listener<MeshPeer & { state: 'joined' | 'direct' | 'relayed' | 'left' }>): () => void;
  on(event: 'message' | 'peer', listener: Listener<never>): () => void {
    const list = this.listeners[event] as Listener<never>[];
    list.push(listener);
    return () => {
      const i = list.indexOf(listener);
      if (i >= 0) list.splice(i, 1);
    };
  }

  /** Leave the mesh: peers are told, channels closed. */
  async leave(): Promise<void> {
    if (this.state === 'joined') {
      await this.transport.signal(this.topic, { data: { type: 'bye', peer: this.peerId } }).catch(() => {});
    }
    this.close();
  }

  // ── Called by the client ─────────────────────────────────────────────

  /** A `signal` for this topic arrived from the proxy. */
  handleSignal(msg: SignalIn): void {
    if (this.state !== 'joined') return;
    const d = msg.data;
    if (d.toPeer !== undefined && d.toPeer !== this.peerId) return; // for another tab on this connection
    switch (d.type) {
      case 'hello': return this.onHello(msg);
      case 'offer': void this.onOffer(msg); return;
      case 'answer': void this.onAnswer(msg); return;
      case 'candidate': return this.onCandidate(msg);
      case 'relay': return this.onRelay(msg);
      case 'bye': return this.onBye(msg);
    }
  }

  /**
   * The proxy connection dropped, or the topic was unsubscribed. The proxy
   * tells peers; this drops them locally and suspends the mesh. Re-subscribing
   * to the topic rejoins it (the client does that).
   */
  handleDisconnect(): void {
    if (this.state === 'closed') return;
    this.dropAll();
    this.state = 'disconnected';
  }

  /** Close the mesh for good (left, or the subscription was revoked). */
  close(): void {
    this.dropAll();
    this.state = 'closed';
  }

  // ── Signal handling ──────────────────────────────────────────────────

  private keyOf(msg: SignalIn): string | undefined {
    return msg.data.peer === undefined ? undefined : `${msg.from}/${msg.data.peer}`;
  }

  private peerFor(msg: SignalIn): PeerState | undefined {
    const key = this.keyOf(msg);
    return key === undefined ? undefined : this.peers.get(key);
  }

  private remember(msg: SignalIn): PeerState | undefined {
    const key = this.keyOf(msg);
    if (key === undefined || key === this.self) return undefined;
    let peer = this.peers.get(key);
    if (!peer) {
      peer = { key, connectionId: msg.from, sender: msg.sender, peerId: msg.data.peer, writer: msg.writer === true, direct: false };
      this.peers.set(key, peer);
      this.emitPeer(peer, 'joined');
    }
    // Every signal carries the proxy's current stamp; the latest one wins.
    peer.writer = msg.writer === true;
    return peer;
  }

  /**
   * Glare-free: of any two members, the one with the smaller key offers. A
   * broadcast hello is answered with a directed one, so the newcomer learns
   * about existing members too — by a member that will not offer (relay-only)
   * as well, or the newcomer would never know to relay to it.
   */
  private onHello(msg: SignalIn): void {
    const peer = this.remember(msg);
    if (!peer) return;
    if (this.self < peer.key && this.rtc) {
      if (!peer.pc) void this.offer(peer);
    } else if (msg.data.toPeer === undefined) {
      void this.transport.signal(this.topic, {
        to: peer.connectionId,
        data: { type: 'hello', peer: this.peerId, toPeer: peer.peerId },
      }).catch(() => {});
    }
  }

  /**
   * The RTCPeerConnection to use, or undefined where WebRTC is unavailable
   * (an old browser, a locked-down webview, a test VM). Then the mesh still
   * works — every peer is reached through the relay — rather than failing.
   */
  private get rtc(): typeof RTCPeerConnection | undefined {
    if (this.candidates === 'none') return undefined; // relay only, by policy or by choice
    return this.options.RTCPeerConnection ?? (typeof RTCPeerConnection !== 'undefined' ? RTCPeerConnection : undefined);
  }

  private async offer(peer: PeerState): Promise<void> {
    if (!this.rtc) return; // relay-only
    try {
      await this.sendOffer(peer);
    } catch (err) {
      // A failed setup leaves the peer on the relay; it is not an error to surface.
      console.warn('[PeerMesh] offer failed; using the relay', err);
    }
  }

  private async sendOffer(peer: PeerState): Promise<void> {
    const pc = this.connect(peer);
    this.attach(peer, pc.createDataChannel('mesh', { ordered: true }));
    await pc.setLocalDescription(await pc.createOffer());
    await this.transport.signal(this.topic, {
      to: peer.connectionId,
      data: { type: 'offer', peer: this.peerId, toPeer: peer.peerId, sdp: this.outgoingSdp(pc) },
    });
  }

  private async onOffer(msg: SignalIn): Promise<void> {
    const peer = this.remember(msg);
    if (!peer || !this.rtc) return; // relay-only: the offerer's channel never opens
    try {
      await this.answer(peer, msg);
    } catch (err) {
      console.warn('[PeerMesh] answer failed; using the relay', err);
    }
  }

  private async answer(peer: PeerState, msg: SignalIn): Promise<void> {
    const pc = peer.pc ?? this.connect(peer);
    await pc.setRemoteDescription({ type: 'offer', sdp: filterSdp(this.candidates, String(msg.data.sdp)) });
    this.flushCandidates(peer);
    await pc.setLocalDescription(await pc.createAnswer());
    await this.transport.signal(this.topic, {
      to: peer.connectionId,
      data: { type: 'answer', peer: this.peerId, toPeer: peer.peerId, sdp: this.outgoingSdp(pc) },
    });
  }

  private async onAnswer(msg: SignalIn): Promise<void> {
    const peer = this.peerFor(msg);
    if (!peer?.pc) return;
    await peer.pc.setRemoteDescription({ type: 'answer', sdp: filterSdp(this.candidates, String(msg.data.sdp)) });
    this.flushCandidates(peer);
  }

  private onCandidate(msg: SignalIn): void {
    const peer = this.remember(msg);
    const candidate = msg.data.candidate as RTCIceCandidateInit | undefined;
    if (!peer || !candidate) return;
    // Enforced on BOTH ends: a member that ignores the policy still cannot make
    // this browser dial an address the policy keeps back.
    if (!candidateAllowed(this.candidates, candidate.candidate ?? '')) return;
    if (!peer.pc?.remoteDescription) {
      (peer.pending ??= []).push(candidate);
      return;
    }
    void peer.pc.addIceCandidate(candidate).catch(() => {});
  }

  private flushCandidates(peer: PeerState): void {
    const pending = peer.pending ?? [];
    peer.pending = [];
    for (const candidate of pending) void peer.pc?.addIceCandidate(candidate).catch(() => {});
  }

  private onRelay(msg: SignalIn): void {
    const skip = msg.data.skip;
    if (Array.isArray(skip) && skip.includes(this.self)) return; // already had it directly
    this.remember(msg);
    if (msg.writer !== true) return; // the proxy refuses a reader's relay; defence in depth
    this.emitMessage({ data: msg.data.payload, from: msg.from, sender: msg.sender, via: 'relay' });
  }

  /** A member left. The proxy's own bye (disconnect, revocation) names no peer: drop the whole connection. */
  private onBye(msg: SignalIn): void {
    for (const peer of [...this.peers.values()]) {
      if (peer.connectionId !== msg.from) continue;
      if (msg.data.peer !== undefined && peer.peerId !== msg.data.peer) continue;
      this.drop(peer);
    }
  }

  // ── Connections ──────────────────────────────────────────────────────

  private connect(peer: PeerState): RTCPeerConnection {
    const Ctor = this.rtc!;
    const pc = new Ctor({ iceServers: this.iceServers });
    peer.pc = pc;
    pc.onicecandidate = (event) => {
      const c = event.candidate;
      if (!c) return;
      if (!candidateAllowed(this.candidates, c.candidate)) return;
      void this.transport.signal(this.topic, {
        to: peer.connectionId,
        data: { type: 'candidate', peer: this.peerId, toPeer: peer.peerId, candidate: c.toJSON ? c.toJSON() : c },
      }).catch(() => {});
    };
    pc.ondatachannel = (event) => this.attach(peer, event.channel);
    pc.onconnectionstatechange = () => {
      if (pc.connectionState === 'failed' || pc.connectionState === 'closed') this.setDirect(peer, false);
    };
    return pc;
  }

  /** This side's SDP, without a candidate line the policy keeps back. */
  private outgoingSdp(pc: RTCPeerConnection): string | undefined {
    const sdp = pc.localDescription?.sdp;
    return sdp === undefined ? undefined : filterSdp(this.candidates, sdp);
  }

  private attach(peer: PeerState, channel: RTCDataChannel): void {
    peer.channel = channel;
    channel.onopen = () => this.setDirect(peer, true);
    channel.onclose = () => this.setDirect(peer, false);
    channel.onmessage = (event) => {
      // ⚠ A reader's channel exists so it can RECEIVE. The proxy cannot see
      // this channel, so it is here that a reader's sends are refused.
      if (!peer.writer) return;
      let frame: { data?: unknown };
      try { frame = JSON.parse(String(event.data)) as { data?: unknown }; } catch { return; }
      this.emitMessage({ data: frame.data, from: peer.connectionId, sender: peer.sender, via: 'direct' });
    };
  }

  private setDirect(peer: PeerState, direct: boolean): void {
    if (peer.direct === direct || !this.peers.has(peer.key)) return;
    peer.direct = direct;
    this.emitPeer(peer, direct ? 'direct' : 'relayed');
  }

  private drop(peer: PeerState): void {
    this.peers.delete(peer.key);
    try { peer.channel?.close(); } catch { /* already closed */ }
    try { peer.pc?.close(); } catch { /* already closed */ }
    this.emitPeer(peer, 'left');
  }

  private dropAll(): void {
    for (const peer of [...this.peers.values()]) this.drop(peer);
  }

  private emitMessage(message: MeshMessage): void {
    for (const listener of [...this.listeners.message]) {
      try { listener(message); } catch (err) { console.error('[PeerMesh] message listener', err); }
    }
  }

  private emitPeer(peer: PeerState, state: 'joined' | 'direct' | 'relayed' | 'left'): void {
    const view = { key: peer.key, connectionId: peer.connectionId, sender: peer.sender, writer: peer.writer, direct: peer.direct, state };
    for (const listener of [...this.listeners.peer]) {
      try { listener(view); } catch (err) { console.error('[PeerMesh] peer listener', err); }
    }
  }
}
