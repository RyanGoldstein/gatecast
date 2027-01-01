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
import { parseMid } from './mid';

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

/** A member and how it is reached (`mesh.peers`). */
export interface MeshPeerRoute extends MeshPeer {
  /** `direct`: an open data channel; `relayed`: through the gateway. */
  route: 'direct' | 'relayed';
  /** The last round trip measured over its channel (a ping), in ms; undefined until one is. */
  rttMs?: number;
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

/** What the mesh needs from the client: one way to send a signal, and where direct copies of publishes go. */
export interface MeshTransport {
  signal(topic: string, body: { to?: string; data: Record<string, unknown> }): Promise<unknown>;
  /**
   * A writer's direct copy of a publish on this topic (`publish(…, { direct:
   * true })`), already checked: its `mid` is the sending connection's, its
   * topic the mesh's. The client delivers it (`via: 'direct'`) and drops the
   * gateway's copy by `mid`.
   */
  deliver?(message: Record<string, unknown>, from: MeshPeer): void;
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
  /** It takes direct copies of publishes and pings (its hello, offer or answer said `pub: 1`). */
  pub?: boolean;
  rttMs?: number;
  /** Pings sent and not answered: id → when. */
  pings?: Map<number, number>;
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

/** This client's channel frames beyond `{ data }`: `pub` (a publish's direct copy), `ping`, `pong`. Said in hello, offer and answer. */
const PUB = 1;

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
  private readonly byKey = new Map<string, PeerState>();
  private readonly listeners = { message: [] as Listener<MeshMessage>[], peer: [] as Listener<MeshPeer & { state: 'joined' | 'direct' | 'relayed' | 'left' }>[], peers: [] as Listener<MeshPeerRoute[]>[] };
  private pingSeq = 0;
  /** Signals that arrived while joining (another member's hello can overtake this one's answer): handled once joined. */
  private early: SignalIn[] = [];
  /** The join in flight or done, while `joining` or `joined`: `join()` again returns it. */
  private joining: Promise<void> | undefined;
  /** Hellos sent: an older one's answer, after a disconnect and a new join, is not this join's. */
  private hellos = 0;
  private readonly rttWaiters: (() => void)[] = [];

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
   * throws. Joining while joined or joining is the same join: its promise,
   * and no second `hello` (which would drop the signals held meanwhile).
   */
  join(): Promise<void> {
    if (this.state === 'closed') return Promise.reject(new Error('mesh is closed'));
    if ((this.state === 'joining' || this.state === 'joined') && this.joining) return this.joining;
    const joining = this.hello();
    this.joining = joining;
    joining.catch(() => { if (this.joining === joining) this.joining = undefined; });
    return joining;
  }

  private async hello(): Promise<void> {
    const attempt = ++this.hellos;
    this.state = 'joining';
    this.early = [];
    let res: { data?: { connectionId?: string; writer?: boolean; iceServers?: RTCIceServer[]; candidates?: CandidatePolicy } };
    try {
      res = (await this.transport.signal(this.topic, { data: { type: 'hello', peer: this.peerId, pub: PUB } })) as typeof res;
    } catch (err) {
      this.early = [];
      // Not joined: the next `join()` says hello again.
      if (attempt === this.hellos && this.state === 'joining') this.state = 'idle';
      throw err;
    }
    this.connectionId = res.data?.connectionId ?? null;
    this.writer = res.data?.writer === true;
    // A policy this client does not know is taken as `none`: relay only.
    const policy = res.data?.candidates ?? 'all';
    this.candidates = this.options.direct === false || !CANDIDATE_POLICIES.includes(policy) ? 'none' : policy;
    // `lan`: no ICE servers at all, so no public address is even DISCOVERED,
    // let alone sent. `private` uses them (an internal STUN server) and
    // filters what they find.
    this.iceServers = this.candidates === 'lan' || this.candidates === 'none' ? [] : (this.options.iceServers ?? res.data?.iceServers ?? []);
    if (attempt !== this.hellos) return; // a later join's hello is the one that counts
    if (this.state !== 'joining') { this.early = []; return; } // closed or disconnected meanwhile
    this.state = 'joined';
    const early = this.early;
    this.early = [];
    for (const msg of early) this.handleSignal(msg);
  }

  /** Send to every member: directly where a channel is open, relayed once for the rest. */
  send(data: unknown): void {
    if (this.state !== 'joined') throw new Error(`mesh is ${this.state}`);
    if (!this.writer) throw new Error('read-only mesh member: not allowed to send');
    const frame = JSON.stringify({ data });
    const direct: string[] = [];
    let needsRelay = false;
    for (const peer of this.byKey.values()) {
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

  /**
   * A publish's direct copy (the client's `publish(topic, data, { direct:
   * true })`): sent to every member with an open channel that takes them.
   * Answers the keys it went to; none when this member is not a joined
   * writer. The gateway's own copy still goes to everyone (the client sends
   * it); receivers deliver whichever comes first, once.
   */
  publish(message: Record<string, unknown>): string[] {
    if (this.state !== 'joined' || !this.writer) return [];
    let frame: string;
    try { frame = JSON.stringify({ pub: message }); } catch { return []; }
    const sent: string[] = [];
    for (const peer of this.byKey.values()) {
      if (!peer.pub || peer.channel?.readyState !== 'open') continue;
      try { peer.channel.send(frame); sent.push(peer.key); } catch { /* closing: it gets the gateway's copy */ }
    }
    return sent;
  }

  /** Members currently known, and whether each is reached directly. */
  members(): MeshPeer[] {
    return [...this.byKey.values()].map(({ key, connectionId, sender, writer, direct }) => ({ key, connectionId, sender, writer, direct }));
  }

  /**
   * Each member's route (`direct`: an open data channel; `relayed`: through
   * the gateway) and the last round trip measured over its channel
   * (`rttMs`: a ping when the channel opens and on `measure()`).
   */
  get peers(): MeshPeerRoute[] {
    return [...this.peers_()].map((peer) => {
      const view: MeshPeerRoute = { key: peer.key, connectionId: peer.connectionId, sender: peer.sender, writer: peer.writer, direct: peer.direct, route: peer.direct ? 'direct' : 'relayed' };
      if (peer.rttMs !== undefined) view.rttMs = peer.rttMs;
      return view;
    });
  }

  /** Ping every member with an open channel; resolves with `peers` once each answered, or after `timeoutMs` (default 2000). */
  async measure(timeoutMs = 2000): Promise<MeshPeerRoute[]> {
    const asked = [...this.peers_()].filter((peer) => this.ping(peer));
    if (asked.length > 0) {
      await new Promise<void>((resolve) => {
        const timer = setTimeout(done, timeoutMs);
        const check = () => { if (asked.every((peer) => !peer.pings || peer.pings.size === 0)) done(); };
        function done(): void {
          clearTimeout(timer);
          resolve();
        }
        this.rttWaiters.push(check);
        check();
      });
      this.rttWaiters.length = 0;
    }
    return this.peers;
  }

  private peers_(): IterableIterator<PeerState> {
    return this.byKey.values();
  }

  /** Send a ping over `peer`'s channel; false when it has none open or does not answer pings. */
  private ping(peer: PeerState): boolean {
    if (!peer.pub || peer.channel?.readyState !== 'open') return false;
    const id = ++this.pingSeq;
    (peer.pings ??= new Map()).set(id, now());
    // A ping never answered is forgotten after a while.
    if (peer.pings.size > 8) peer.pings.delete(peer.pings.keys().next().value as number);
    try { peer.channel.send(JSON.stringify({ ping: id })); return true; } catch { peer.pings.delete(id); return false; }
  }

  on(event: 'message', listener: Listener<MeshMessage>): () => void;
  on(event: 'peer', listener: Listener<MeshPeer & { state: 'joined' | 'direct' | 'relayed' | 'left' }>): () => void;
  /** `peers` changed: a member came, went or changed route, or a round trip was measured. */
  on(event: 'peers', listener: Listener<MeshPeerRoute[]>): () => void;
  on(event: 'message' | 'peer' | 'peers', listener: Listener<never>): () => void {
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
    if (this.state === 'joining') { if (this.early.length < 64) this.early.push(msg); return; }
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
    return key === undefined ? undefined : this.byKey.get(key);
  }

  private remember(msg: SignalIn): PeerState | undefined {
    const key = this.keyOf(msg);
    if (key === undefined || key === this.self) return undefined;
    let peer = this.byKey.get(key);
    if (!peer) {
      peer = { key, connectionId: msg.from, sender: msg.sender, peerId: msg.data.peer, writer: msg.writer === true, direct: false };
      this.byKey.set(key, peer);
      this.emitPeer(peer, 'joined');
    }
    // Its hello, offer or answer says whether it takes direct copies and pings.
    if (msg.data.pub === PUB) peer.pub = true;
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
        data: { type: 'hello', peer: this.peerId, toPeer: peer.peerId, pub: PUB },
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
      data: { type: 'offer', peer: this.peerId, toPeer: peer.peerId, sdp: this.outgoingSdp(pc), pub: PUB },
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
      data: { type: 'answer', peer: this.peerId, toPeer: peer.peerId, sdp: this.outgoingSdp(pc), pub: PUB },
    });
  }

  private async onAnswer(msg: SignalIn): Promise<void> {
    const peer = this.peerFor(msg);
    if (!peer?.pc) return;
    if (msg.data.pub === PUB) peer.pub = true;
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
    for (const peer of [...this.byKey.values()]) {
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
    channel.onopen = () => { this.setDirect(peer, true); this.ping(peer); };
    channel.onclose = () => this.setDirect(peer, false);
    channel.onmessage = (event) => {
      let frame: { data?: unknown; pub?: unknown; ping?: unknown; pong?: unknown };
      try { frame = JSON.parse(String(event.data)) as typeof frame; } catch { return; }
      if (!frame || typeof frame !== 'object') return;
      // A ping is answered whoever sends it (a reader measures too); nothing else a reader sends is taken.
      if (typeof frame.ping === 'number') {
        try { channel.send(JSON.stringify({ pong: frame.ping })); } catch { /* closing */ }
        return;
      }
      if (typeof frame.pong === 'number') { this.pong(peer, frame.pong); return; }
      // ⚠ A reader's channel exists so it can RECEIVE. The proxy cannot see
      // this channel, so it is here that a reader's sends are refused.
      if (!peer.writer) return;
      if ('pub' in frame) { this.onPub(peer, frame.pub); return; }
      this.emitMessage({ data: frame.data, from: peer.connectionId, sender: peer.sender, via: 'direct' });
    };
  }

  /**
   * A writer's direct copy of a publish: taken only with a message id of its
   * OWN connection (it cannot speak for another) and on this mesh's topic;
   * its `sender` is the one the gateway stamped on its signals, never what
   * it wrote, and it carries no replay id or `$gatecast`.
   */
  private onPub(peer: PeerState, value: unknown): void {
    if (!value || typeof value !== 'object' || Array.isArray(value)) return;
    const message = value as Record<string, unknown>;
    if (message.topic !== this.topic || parseMid(message.mid)?.sender !== peer.connectionId) return;
    const { id: _id, sender: _sender, _ref, $gatecast: _own, action: _action, ...rest } = message;
    const copy: Record<string, unknown> = peer.sender !== undefined ? { ...rest, sender: peer.sender } : rest;
    try { this.transport.deliver?.(copy, { key: peer.key, connectionId: peer.connectionId, sender: peer.sender, writer: peer.writer, direct: peer.direct }); } catch (err) { console.error('[PeerMesh] deliver', err); }
  }

  private pong(peer: PeerState, id: number): void {
    const sent = peer.pings?.get(id);
    if (sent === undefined) return;
    peer.pings!.delete(id);
    peer.rttMs = Math.max(0, now() - sent);
    for (const check of [...this.rttWaiters]) check();
    this.emitPeers();
  }

  private setDirect(peer: PeerState, direct: boolean): void {
    if (peer.direct === direct || !this.byKey.has(peer.key)) return;
    peer.direct = direct;
    this.emitPeer(peer, direct ? 'direct' : 'relayed');
  }

  private drop(peer: PeerState): void {
    this.byKey.delete(peer.key);
    try { peer.channel?.close(); } catch { /* already closed */ }
    try { peer.pc?.close(); } catch { /* already closed */ }
    this.emitPeer(peer, 'left');
  }

  private dropAll(): void {
    for (const peer of [...this.byKey.values()]) this.drop(peer);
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
    this.emitPeers();
  }

  private emitPeers(): void {
    if (this.listeners.peers.length === 0) return;
    const peers = this.peers;
    for (const listener of [...this.listeners.peers]) {
      try { listener(peers); } catch (err) { console.error('[PeerMesh] peers listener', err); }
    }
  }
}

function now(): number {
  return typeof performance !== 'undefined' ? performance.now() : Date.now();
}
