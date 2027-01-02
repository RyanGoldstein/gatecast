/**
 * `peer` — instances connected to each other, no broker (docs/PEER-TRANSPORT.md).
 * ⇄ Rust `gatecast_proxy::pubsub::peer`; the rules are `peer-rules.ts`'s.
 *
 * Every instance listens at `{callbackPrefix}/peer` on the surface hosting
 * `callback` (a WebSocket, subprotocol `gatecast.peer.v1`) and dials the
 * others, found from `urls`, a DNS name re-resolved every
 * `resolveIntervalMs`, the cluster's `hello`s, and gossip's members
 * (docs/GOSSIP.md). One connection per pair carries messages.
 *
 * ⚠ The secret proves both ends: the listener challenges, the dialer answers
 * with an HMAC over both nonces and both tags, and the listener answers back.
 * Nothing but the handshake is read before both proofs check out — a
 * connection that skips it could deliver a `$gatecast.cluster` message.
 *
 * A message goes to the peers that want it (their interest: the patterns
 * their subscriptions and topic handlers hold), and to every peer when it is
 * a cluster message or one replay records — so every instance's replay memory
 * is whole, and a resume can be answered by any of them (docs/REPLAY.md).
 * Each peer has a bounded queue; a peer that cannot keep up loses the oldest,
 * and both ends note the hole for replay.
 */
import { randomBytes } from 'node:crypto';
import { lookup as dnsLookup } from 'node:dns/promises';
import type { IncomingMessage } from 'node:http';
import type { Duplex } from 'node:stream';

import { WebSocket, WebSocketServer, type RawData } from 'ws';

import { expandRules, parseRules } from './auth/net.js';
import { CLUSTER_TOPIC, HELLO_INTERVAL_MS, LEASE_MS, decodeCluster, instanceTag, isReservedTopic } from './cluster-route.js';
import { debug } from './debug.js';
import type { GossipPeer } from './gossip.js';
import { interestHash } from './gossip-rules.js';
import { interestPatterns, onInterestChange } from './interest.js';
import { logInfo, logPrefix } from './log.js';
import {
  BYE_FRAME, INTEREST_PART_MAX_BYTES, InterestTable, LOST_FRAME, PEER_CLOSE_DUPLICATE, PEER_CLOSE_SELF,
  PEER_CLOSE_UNAUTHORIZED, PEER_HANDSHAKE_MS, PEER_HIGH_WATER_BYTES, PEER_MAX_FRAME_BYTES, PEER_PATH,
  PEER_QUEUE_BYTES, PEER_QUEUE_MAX_AGE_MS, PEER_QUEUE_MESSAGES, PEER_RESOLVE_INTERVAL_MS, PEER_SUBPROTOCOL, SYNC_FRAME,
  acceptFrame, authFrame, challengeFrame, decodePeerFrame, dnsHost, dnsTargets, interestDeltaFrame, interestFrames,
  keepConnection, msgFrame, peerBackoffMs, peerConfigError, peerEndpoint, peerIdleMs, peerListenError,
  peerNetworkAllowed, peerRecipients, peerUrls, peerWantsSync, verifyPeerProof, type PeerConfig,
} from './peer-rules.js';
import type { PubSubPlugin, PubSubPluginContext } from './pubsub/types.js';
import { noteReplayHole } from './replay.js';
import { getInstruments } from './telemetry.js';

/**
 * Resolves the `dns` URL to the base URLs of the instances behind it — the
 * default looks the name up and puts each address on the URL's scheme and
 * port (`dnsTargets`). Replaceable for tests.
 */
export type PeerLookup = (dns: string) => Promise<string[]>;

/** Where this instance listens for peers, from the server's surfaces. ⇄ Rust `PeerListen`. */
export interface PeerListen {
  /** A surface hosts `callback` (the listener rides on it). */
  hosted: boolean;
  /** That surface is trusted (every caller is internal). */
  trusted: boolean;
  /** That surface's control prefix. */
  prefix: string;
  /** The server's internal networks — who may connect when the transport names no `cidrs` of its own. */
  internalCidrs: readonly string[];
}

/** What the transport has seen — for tests and diagnostics. ⇄ Rust `PeerStats`. */
export interface PeerStats {
  /** Tags with a connection carrying messages, sorted. */
  connected: string[];
  /** Base URLs dialed (or to be), sorted. */
  targets: string[];
  /** Messages waiting, per peer tag. */
  queued: [string, number][];
  sent: number;
  received: number;
  droppedQueueFull: number;
  droppedExpired: number;
  refusedNetwork: number;
  refusedUnauthorized: number;
  reconnects: number;
  /** `sync` frames sent: full lists asked for, a view not matching a gossiped digest (docs/GOSSIP.md). */
  syncs: number;
  /** Entries in the table of peers' interest. */
  interest: number;
  /** This instance's own interest, sorted. */
  localInterest: string[];
}

/** What the transport reads of the instance it runs in; each replaceable for tests. */
export interface PeerHost {
  /** Resolve `dns` (default: the system resolver). */
  lookup?: PeerLookup;
  /** This instance's interest now, and its changes (default: `interest.ts`). */
  interest?: { patterns(): string[]; onChange(listener: (pattern: string, wanted: boolean) => void): () => void };
  /** Replay memory may have missed messages (default: `noteReplayHole`). */
  noteHole?: () => void;
  /** Gossip finds the others (docs/GOSSIP.md): `dns` and `urls` become optional. */
  gossip?: boolean;
}

interface Target {
  fromUrls: boolean;
  fromDns: boolean;
  /** When a `hello` (or gossip) last named it. */
  helloAt?: number;
  /** The tag found there. */
  tag?: string;
  /** A dialer runs for it. */
  dialing: boolean;
}

interface Queued {
  frame: string;
  at: number;
}

/** A queue with O(1) removal from the front. */
class Deque<T> {
  private items: T[] = [];
  private head = 0;

  get length(): number {
    return this.items.length - this.head;
  }

  push(item: T): void {
    this.items.push(item);
  }

  peek(): T | undefined {
    return this.items[this.head];
  }

  shift(): T | undefined {
    if (this.head >= this.items.length) return undefined;
    const item = this.items[this.head];
    this.head += 1;
    if (this.head > 1024 && this.head * 2 > this.items.length) {
      this.items = this.items.slice(this.head);
      this.head = 0;
    }
    return item;
  }
}

interface Conn {
  id: number;
  /** The tag of the end that dialed it. */
  dialer: string;
  ws: WebSocket;
  /** Bytes handed to the socket and not yet written. */
  inFlight: number;
  /** Closing: nothing more is sent. */
  closing: boolean;
  /** The peer said `bye`. */
  bye: boolean;
  /** Replaced by another connection to the same peer: its end is no hole. */
  replaced: boolean;
  /** Resolved when the socket has closed. */
  closed: Promise<void>;
  idle?: NodeJS.Timeout;
}

interface Peer {
  active?: Conn;
  queue: Deque<Queued>;
  queueBytes: number;
  /** Messages were dropped: `lost` goes first on the next flush. */
  lost: boolean;
  /** When it was last connected (now, while it is). */
  seenAt: number;
  /** Connected before: the next connection is a reconnect. */
  ever: boolean;
}

function newPeer(): Peer {
  return { queue: new Deque(), queueBytes: 0, lost: false, seenAt: Date.now(), ever: false };
}

function nonce(): string {
  return randomBytes(16).toString('base64url');
}

/** A factor in [0.5, 1]. */
function jitter(): number {
  return 0.5 + 0.5 * Math.random();
}

const defaultLookup: PeerLookup = async (dns) => {
  const host = dnsHost(dns);
  if (!host) return [];
  try {
    const found = await dnsLookup(host, { all: true });
    return dnsTargets(dns, found.map((entry) => entry.address));
  } catch (err) {
    debug('[peer] dns %s: %s', host, (err as Error).message);
    return [];
  }
};

/**
 * One WebSocket's text messages, in order, whether or not anyone is reading
 * yet: `next` during the handshake, `attach` after. ws emits several messages
 * in one tick when they arrive together, so a one-shot listener would lose one.
 */
class Inbox {
  private readonly queue: (string | null)[] = [];
  private waiter: ((text: string | null | undefined) => void) | undefined;
  private handler: ((text: string) => void) | undefined;
  private ended = false;

  constructor(ws: WebSocket) {
    ws.on('message', (data: RawData, isBinary: boolean) => {
      const text = isBinary ? null : data.toString();
      if (this.handler) {
        if (text !== null) this.handler(text);
        return;
      }
      if (this.waiter) {
        const waiter = this.waiter;
        this.waiter = undefined;
        waiter(text);
        return;
      }
      this.queue.push(text);
    });
    ws.on('close', () => {
      this.ended = true;
      const waiter = this.waiter;
      this.waiter = undefined;
      waiter?.(undefined);
    });
  }

  /** The next TEXT message within `ms`; anything else (or nothing) is undefined. */
  next(ms: number): Promise<string | undefined> {
    if (this.queue.length > 0) return Promise.resolve(this.queue.shift() ?? undefined);
    if (this.ended) return Promise.resolve(undefined);
    return new Promise((resolve) => {
      const timer = setTimeout(() => {
        this.waiter = undefined;
        resolve(undefined);
      }, ms);
      timer.unref?.();
      this.waiter = (text) => {
        clearTimeout(timer);
        resolve(text ?? undefined);
      };
    });
  }

  /** From now on every text message goes to `handler`, those waiting first. */
  attach(handler: (text: string) => void): void {
    this.handler = handler;
    for (const text of this.queue.splice(0)) if (text !== null) handler(text);
  }
}

type Dialed = 'self' | 'ran' | 'failed';

/** The `peer` transport. ⇄ Rust `PeerTransport`. */
export class PeerTransport implements GossipPeer {
  private readonly secret: string;
  private readonly urls: string[];
  private readonly dns: string | undefined;
  private readonly resolveMs: number;
  private readonly cidrs: string[] | undefined;
  private readonly queueMessages: number;
  private readonly queueBytes: number;
  private readonly lookup: PeerLookup;
  private readonly interestSource: NonNullable<PeerHost['interest']>;
  private readonly noteHole: () => void;

  private listen: PeerListen | undefined;
  private intervalMs = HELLO_INTERVAL_MS;
  private leaseMs = LEASE_MS;
  private run: { tag: string; ctx: PubSubPluginContext; prefix: string; cidrs: string[] } | undefined;
  private stopped = false;

  private readonly peers = new Map<string, Peer>();
  private readonly targets = new Map<string, Target>();
  private readonly table = new InterestTable();
  private readonly local = new Set<string>();
  private round = 0;
  /** One more for every change to `local`: the version gossip carries (docs/GOSSIP.md). */
  private localVersion = 0;
  /** Gossip carries interest digests: a full list only goes to a peer whose view does not match. */
  private gossip = false;
  /** What each peer gossips of its interest list. */
  private readonly digests = new Map<string, { version: number; hash: string | undefined }>();
  /** Intervals in a row a peer's digest has not matched this instance's view of it. */
  private readonly mismatches = new Map<string, number>();
  /** Bases that turned out to be this instance: never dialed again. */
  private readonly selfBases = new Set<string>();
  private readonly wss: WebSocketServer;
  /** Every socket open, handshaking or not (for `stop`). */
  private readonly sockets = new Set<WebSocket>();
  private readonly sleepers = new Set<{ timer: NodeJS.Timeout; resolve: () => void }>();
  private ticker: NodeJS.Timeout | undefined;
  private offInterest: (() => void) | undefined;
  private nextConn = 1;
  private readonly counters = {
    sent: 0, received: 0, droppedQueueFull: 0, droppedExpired: 0,
    refusedNetwork: 0, refusedUnauthorized: 0, reconnects: 0, syncs: 0,
  };

  /** Validate `config` (`peerConfigError`) and build: throws when it cannot run. */
  constructor(config: PeerConfig, host: PeerHost = {}) {
    const why = peerConfigError(config, host.gossip === true);
    if (why) throw new Error(why);
    this.secret = config.secret!;
    this.urls = peerUrls(config.urls);
    this.dns = config.dns?.trim() ? config.dns.trim().replace(/\/+$/, '') : undefined;
    this.resolveMs = config.resolveIntervalMs ?? PEER_RESOLVE_INTERVAL_MS;
    const cidrs = config.cidrs === undefined ? undefined : expandRules(parseRules(config.cidrs));
    this.cidrs = cidrs && cidrs.length > 0 ? cidrs : undefined;
    this.queueMessages = config.queueMessages ?? PEER_QUEUE_MESSAGES;
    this.queueBytes = config.queueBytes ?? PEER_QUEUE_BYTES;
    this.lookup = host.lookup ?? defaultLookup;
    this.interestSource = host.interest ?? { patterns: interestPatterns, onChange: onInterestChange };
    this.noteHole = host.noteHole ?? noteReplayHole;
    this.wss = new WebSocketServer({
      noServer: true,
      maxPayload: PEER_MAX_FRAME_BYTES,
      perMessageDeflate: false,
      handleProtocols: (offered) => (offered.has(PEER_SUBPROTOCOL) ? PEER_SUBPROTOCOL : false),
    });
  }

  /**
   * Where the listener is (the server's surfaces). Before `start`. With
   * several listeners, the one hosting `callback` is kept whatever the order.
   */
  listenOn(listen: PeerListen): void {
    if (this.listen?.hosted && !listen.hosted) return;
    this.listen = listen;
  }

  /** How often interest goes out, and how long a `hello` keeps a target: the cluster's timing. Before `start`. */
  setTiming(intervalMs: number, leaseMs: number): void {
    this.intervalMs = intervalMs;
    this.leaseMs = leaseMs;
  }

  // ── Gossip (docs/GOSSIP.md) ────────────────────────────────────────────

  /** A member gossip knows, at `base`: dialed while gossip keeps naming it (a `hello`'s lease). */
  discovered(base: string): void {
    if (!this.running || !/^https?:\/\//.test(base)) return;
    this.addTarget(base, (t) => { t.helloAt = Date.now(); });
  }

  /** This instance's interest list: its version and digest. */
  interestDigest(): { version: number; hash: string } {
    return { version: this.localVersion, hash: interestHash(this.local) };
  }

  /** What a member gossips of its interest list. */
  peerDigest(tag: string, version: number, hash: string | undefined): void {
    this.digests.set(tag, { version, hash });
  }

  /** Gossip carries the digests: from now on a full list goes to a peer only when it asks (`sync`). */
  useGossip(): void {
    this.gossip = true;
  }

  /** Who may connect: the transport's `cidrs`, else the server's internal networks. */
  networks(): string[] {
    return this.cidrs ?? [...(this.listen?.internalCidrs ?? [])];
  }

  /** Why peers could not connect, or undefined (`peerListenError`). */
  listenError(): string | undefined {
    const listen = this.listen ?? { hosted: false, trusted: false, prefix: '', internalCidrs: [] };
    return peerListenError(listen.hosted, listen.trusted, this.networks());
  }

  /** Started and not stopped: connections are accepted. */
  get running(): boolean {
    return this.run !== undefined && !this.stopped;
  }

  /** This instance's tag, once started. */
  get tag(): string | undefined {
    return this.run?.tag;
  }

  /** The transport as a pub-sub plugin (`inline`). */
  plugin(): PubSubPlugin {
    return {
      name: 'peer',
      description: 'instances connected to each other, no broker (docs/PEER-TRANSPORT.md)',
      // Selected only by name: never automatically.
      canActivate: () => false,
      directed: false,
      start: (ctx) => this.start(ctx as PubSubPluginContext),
      stop: () => this.stop(),
      publish: (topic, message) => this.publish(topic, message),
    };
  }

  // ── Lifecycle ──────────────────────────────────────────────────────────

  start(ctx: PubSubPluginContext): void {
    if (this.run || this.stopped) return;
    const why = this.listenError();
    if (why) throw new Error(why);
    this.run = { tag: instanceTag(ctx.instanceId), ctx, prefix: this.listen!.prefix, cidrs: this.networks() };
    // What this instance wants, now and as it changes.
    for (const pattern of this.interestSource.patterns()) this.local.add(pattern);
    this.offInterest = this.interestSource.onChange((pattern, wanted) => this.localInterest(pattern, wanted));
    for (const url of this.urls) this.addTarget(url, (t) => { t.fromUrls = true; });
    if (this.dns) void this.resolveLoop(this.dns);
    this.ticker = setInterval(() => this.tick(), Math.max(1, this.intervalMs));
    this.ticker.unref?.();
    logInfo(`${logPrefix()}: peer: listening at ${this.run.prefix}${PEER_PATH} (${this.urls.length} url${this.urls.length === 1 ? '' : 's'}, dns ${this.dns ?? 'off'})`);
  }

  async stop(): Promise<void> {
    if (this.stopped) return;
    this.stopped = true;
    if (this.ticker) clearInterval(this.ticker);
    this.offInterest?.();
    for (const sleeper of this.sleepers) {
      clearTimeout(sleeper.timer);
      sleeper.resolve();
    }
    this.sleepers.clear();
    const conns = [...this.peers.values()].flatMap((peer) => (peer.active ? [peer.active] : []));
    // Flushing is bounded (about a second); then whatever is left is dropped.
    for (const conn of conns) this.closeOrderly(conn);
    const closed = Promise.all(conns.map((conn) => conn.closed));
    let timer: NodeJS.Timeout | undefined;
    await Promise.race([closed, new Promise<void>((resolve) => { timer = setTimeout(resolve, 1_500); })]);
    clearTimeout(timer);
    for (const ws of this.sockets) ws.terminate();
    this.sockets.clear();
    this.wss.close();
  }

  // ── Publishing ─────────────────────────────────────────────────────────

  /** A message published here: queued for each peer that should have it. */
  publish(topic: string, message: Record<string, unknown>): void {
    if (!this.running) return;
    const frame = msgFrame(topic, message);
    const now = Date.now();
    const known = [...this.peers].filter(([, p]) => p.active || now - p.seenAt < PEER_QUEUE_MAX_AGE_MS).map(([tag]) => tag);
    let full = 0;
    for (const tag of peerRecipients(topic, message, known, this.table)) {
      const peer = this.peers.get(tag);
      if (!peer) continue;
      peer.queue.push({ frame, at: now });
      peer.queueBytes += frame.length;
      // Over either bound: the OLDEST goes, and the peer is told.
      while (peer.queue.length > this.queueMessages || (peer.queueBytes > this.queueBytes && peer.queue.length > 1)) {
        const gone = peer.queue.shift()!;
        peer.queueBytes -= gone.frame.length;
        peer.lost = true;
        full += 1;
      }
      this.flush(peer);
    }
    this.dropped('queue_full', full);
  }

  /** Send what waits for `peer`: `lost` first if messages were dropped, then the queue up to the high-water mark. */
  private flush(peer: Peer): void {
    const conn = peer.active;
    if (!conn || conn.closing || conn.ws.readyState !== WebSocket.OPEN) return;
    this.dropped('expired', expire(peer));
    if (peer.lost) {
      peer.lost = false;
      this.sendControl(conn, LOST_FRAME);
    }
    while (conn.inFlight < PEER_HIGH_WATER_BYTES) {
      const queued = peer.queue.shift();
      if (!queued) break;
      peer.queueBytes -= queued.frame.length;
      this.sendMessage(conn, peer, queued.frame);
    }
  }

  private sendMessage(conn: Conn, peer: Peer, frame: string): void {
    const bytes = Buffer.byteLength(frame);
    conn.inFlight += bytes;
    conn.ws.send(frame, (err) => {
      conn.inFlight -= bytes;
      if (err) return;
      this.counters.sent += 1;
      getInstruments().pubsubPeerMessages.add(1, { direction: 'sent' });
      getInstruments().pubsubPeerBytes.add(frame.length, { direction: 'sent' });
      // Below the mark again: the rest of the queue.
      if (peer.active === conn) this.flush(peer);
    });
  }

  private sendControl(conn: Conn, text: string): void {
    if (conn.ws.readyState !== WebSocket.OPEN) return;
    conn.ws.send(text, () => {});
  }

  // ── Interest ───────────────────────────────────────────────────────────

  /** This instance's interest changed: every peer hears at once. */
  private localInterest(pattern: string, wanted: boolean): void {
    const changed = wanted ? !this.local.has(pattern) : this.local.has(pattern);
    if (!changed) return;
    if (wanted) this.local.add(pattern);
    else this.local.delete(pattern);
    this.localVersion += 1;
    const frame = wanted ? interestDeltaFrame([pattern], []) : interestDeltaFrame([], [pattern]);
    for (const peer of this.peers.values()) if (peer.active && !peer.active.closing) this.sendControl(peer.active, frame);
  }

  /** The full interest, in a new round. */
  private fullInterest(): string[] {
    this.round += 1;
    return interestFrames([...this.local].sort(), this.round, INTEREST_PART_MAX_BYTES);
  }

  /**
   * Every interval: the full interest to every peer (with gossip on, a ping
   * instead, and a `sync` to a peer whose digest has not matched this
   * instance's view of it for two intervals), queues aged, peers gone long
   * enough forgotten, `hello` targets expired.
   */
  private tick(): void {
    if (!this.running) return;
    const now = Date.now();
    const frames = this.gossip ? [] : this.fullInterest();
    let expired = 0;
    for (const peer of this.peers.values()) expired += expire(peer);
    for (const [tag, peer] of [...this.peers]) {
      if (peer.active || now - peer.seenAt < PEER_QUEUE_MAX_AGE_MS) continue;
      this.peers.delete(tag);
      this.digests.delete(tag);
      this.mismatches.delete(tag);
      expired += peer.queue.length;
      const before = this.table.size;
      this.table.forget(tag);
      getInstruments().pubsubPeerInterest.add(this.table.size - before);
    }
    this.retainTargets();
    this.dropped('expired', expired);
    let skipped = 0;
    for (const [tag, peer] of this.peers) {
      const conn = peer.active;
      if (!conn || conn.closing) continue;
      if (this.gossip) {
        // Its list is sent when it asks; a ping keeps the connection from idling out.
        skipped += 1;
        if (conn.ws.readyState === WebSocket.OPEN) conn.ws.ping();
        this.checkDigest(tag, conn);
      }
      for (const frame of frames) this.sendControl(conn, frame);
      this.flush(peer);
    }
    if (skipped > 0) getInstruments().gossipInterest.add(skipped, { outcome: 'skipped' });
  }

  /** Gossip says what `tag`'s list is: ask for the full list when this instance's view has not matched for two intervals. */
  private checkDigest(tag: string, conn: Conn): void {
    const digest = this.digests.get(tag);
    if (!digest || digest.hash === undefined) return;
    if (interestHash(this.table.patterns(tag)) === digest.hash) {
      this.mismatches.delete(tag);
      return;
    }
    const mismatches = (this.mismatches.get(tag) ?? 0) + 1;
    if (peerWantsSync(mismatches)) {
      debug('[peer] %s: interest does not match its digest, asking for the full list', tag);
      this.mismatches.delete(tag);
      this.counters.syncs += 1;
      this.sendControl(conn, SYNC_FRAME);
    } else {
      this.mismatches.set(tag, mismatches);
    }
  }

  /** The full list, to one peer (it asked, or it just connected). */
  private sendFull(conn: Conn): void {
    for (const frame of this.fullInterest()) this.sendControl(conn, frame);
    if (this.gossip) getInstruments().gossipInterest.add(1, { outcome: 'sent' });
  }

  // ── Receiving ──────────────────────────────────────────────────────────

  /** A frame from peer `tag`, after the handshake. */
  private receive(tag: string, conn: Conn, raw: string): void {
    const frame = decodePeerFrame(raw);
    if (!frame) return;
    switch (frame.op) {
      case 'msg': {
        this.counters.received += 1;
        getInstruments().pubsubPeerMessages.add(1, { direction: 'received' });
        getInstruments().pubsubPeerBytes.add(raw.length, { direction: 'received' });
        const { topic, message } = frame;
        if (isReservedTopic(topic) && topic !== CLUSTER_TOPIC) return;
        const run = this.run;
        if (!run) return;
        if (topic === CLUSTER_TOPIC) {
          // A `hello` naming where its sender is reached: dial it too.
          const hello = decodeCluster(message);
          if (hello && hello.op === 'hello' && hello.from !== run.tag && typeof hello.base === 'string' && /^https?:\/\//.test(hello.base)) {
            this.addTarget(hello.base, (t) => { t.helloAt = Date.now(); });
          }
        }
        run.ctx.deliver(topic, message);
        return;
      }
      case 'interest': {
        const before = this.table.size;
        this.table.receive(tag, frame);
        getInstruments().pubsubPeerInterest.add(this.table.size - before);
        return;
      }
      case 'lost':
        debug('[peer] %s lost messages for this instance', tag);
        this.noteHole();
        return;
      case 'bye':
        conn.bye = true;
        return;
      case 'sync':
        this.sendFull(conn);
        return;
      default:
        return;
    }
  }

  // ── Discovery ──────────────────────────────────────────────────────────

  private wanted(target: Target, now = Date.now()): boolean {
    return target.fromUrls || target.fromDns || (target.helloAt !== undefined && now - target.helloAt < this.leaseMs);
  }

  private retainTargets(): void {
    for (const [base, target] of [...this.targets]) {
      if (!this.wanted(target) && !target.dialing) this.targets.delete(base);
    }
  }

  /** A base to dial, from one source. A new one gets a dialer. */
  private addTarget(base: string, mark: (target: Target) => void): void {
    const trimmed = base.replace(/\/+$/, '');
    if (this.selfBases.has(trimmed)) return;
    let target = this.targets.get(trimmed);
    if (!target) {
      target = { fromUrls: false, fromDns: false, dialing: false };
      this.targets.set(trimmed, target);
    }
    mark(target);
    if (target.dialing || this.stopped) return;
    target.dialing = true;
    void this.dialLoop(trimmed);
  }

  /** A DNS answer: the bases it names now. Those it no longer names are dropped unless another source still names them. */
  private dnsAnswer(found: readonly string[]): void {
    const names = new Set(found.map((base) => base.replace(/\/+$/, '')));
    for (const [base, target] of this.targets) if (target.fromDns && !names.has(base)) target.fromDns = false;
    this.retainTargets();
    for (const base of names) this.addTarget(base, (t) => { t.fromDns = true; });
  }

  private async resolveLoop(dns: string): Promise<void> {
    while (!this.stopped) {
      const found = await this.lookup(dns).catch(() => [] as string[]);
      if (this.stopped) return;
      this.dnsAnswer(found);
      await this.sleep(Math.max(1, this.resolveMs));
    }
  }

  /** A wait `stop` cuts short. */
  private sleep(ms: number): Promise<void> {
    return new Promise((resolve) => {
      const sleeper = {
        timer: setTimeout(() => {
          this.sleepers.delete(sleeper);
          resolve();
        }, ms),
        resolve,
      };
      sleeper.timer.unref?.();
      this.sleepers.add(sleeper);
    });
  }

  // ── Connections ────────────────────────────────────────────────────────

  /**
   * An upgrade at `{callbackPrefix}/peer`: 404 unless running; 403 unless the
   * network may connect (`peerNetworkAllowed`); 400 unless a WebSocket
   * upgrade offering `gatecast.peer.v1`; else the connection is the
   * transport's. ⇄ Rust `PeerHandle::serve`.
   */
  handleUpgrade(req: IncomingMessage, socket: Duplex, head: Buffer, trusted: boolean): void {
    const run = this.run;
    if (!run || !this.running) {
      refuse(socket, 404, 'Not found');
      return;
    }
    const remote = (socket as { remoteAddress?: string }).remoteAddress;
    if (!peerNetworkAllowed(trusted, remote, run.cidrs)) {
      debug('[peer] refused a connection from %s: network', remote ?? '(unknown)');
      this.refused('network');
      refuse(socket, 403, 'Forbidden');
      return;
    }
    const header = (name: string): string => {
      const value = req.headers[name];
      return Array.isArray(value) ? value.join(',') : value ?? '';
    };
    const offered = header('sec-websocket-protocol').split(',').map((p) => p.trim()).includes(PEER_SUBPROTOCOL);
    const upgrade = header('upgrade').toLowerCase() === 'websocket'
      && header('connection').split(',').some((t) => t.trim().toLowerCase() === 'upgrade');
    if (req.method !== 'GET' || !upgrade || header('sec-websocket-version') !== '13' || !/^[+/0-9A-Za-z]{22}==$/.test(header('sec-websocket-key')) || !offered) {
      refuse(socket, 400, 'Peers connect with a WebSocket offering gatecast.peer.v1');
      return;
    }
    this.wss.handleUpgrade(req, socket, head, (ws) => {
      void this.accepted(ws);
    });
  }

  private track(ws: WebSocket): Promise<void> {
    this.sockets.add(ws);
    ws.on('error', (err) => debug('[peer] socket error: %s', err.message));
    return new Promise((resolve) => {
      ws.once('close', () => {
        this.sockets.delete(ws);
        resolve();
      });
    });
  }

  /** A connection accepted at the listener: challenge, check the proof, accept. */
  private async accepted(ws: WebSocket): Promise<void> {
    const run = this.run;
    if (!run || this.stopped) {
      ws.terminate();
      return;
    }
    const closed = this.track(ws);
    const inbox = new Inbox(ws);
    const challenge = nonce();
    ws.send(challengeFrame(run.tag, challenge));
    const text = await inbox.next(PEER_HANDSHAKE_MS);
    const auth = text === undefined ? null : decodePeerFrame(text);
    if (!auth || auth.op !== 'auth') {
      this.refuse(ws, 'no auth frame');
      return;
    }
    if (auth.to !== run.tag || auth.from === run.tag
      || !verifyPeerProof(this.secret, 'auth', auth.from, auth.to, challenge, auth.nonce, auth.sig)) {
      this.refuse(ws, 'proof did not verify');
      return;
    }
    if (ws.readyState !== WebSocket.OPEN) return;
    ws.send(acceptFrame(this.secret, run.tag, auth.from, auth.nonce, challenge));
    await this.established(auth.from, auth.from, undefined, ws, inbox, closed);
  }

  private refuse(ws: WebSocket, why: string): void {
    if (this.stopped) {
      ws.terminate();
      return;
    }
    debug('[peer] refused a connection: %s', why);
    this.refused('unauthorized');
    ws.close(PEER_CLOSE_UNAUTHORIZED);
  }

  /** Dial `base` until it is no longer a target. */
  private async dialLoop(base: string): Promise<void> {
    let failures = 0;
    while (!this.stopped) {
      const target = this.targets.get(base);
      // Still wanted; and not while the instance there is connected by
      // another way (an alias, or its own dial).
      if (!target || !this.wanted(target) || this.selfBases.has(base)) {
        if (target) target.dialing = false;
        this.retainTargets();
        debug('[peer] %s: no longer a target', base);
        return;
      }
      const connected = target.tag !== undefined && this.peers.get(target.tag)?.active !== undefined;
      let wait: number;
      if (connected) {
        wait = this.intervalMs;
      } else {
        const dialed = await this.dial(base);
        if (this.stopped) return;
        if (dialed === 'self') {
          this.selfBases.add(base);
          this.targets.delete(base);
          debug('[peer] %s is this instance: not dialed again', base);
          return;
        }
        if (dialed === 'ran') {
          failures = 1;
          wait = peerBackoffMs(failures);
        } else {
          failures += 1;
          wait = Math.floor(peerBackoffMs(failures) * jitter());
        }
      }
      await this.sleep(wait);
    }
  }

  /** One connection to `base`: the upgrade, the handshake, then messages until it closes. */
  private async dial(base: string): Promise<Dialed> {
    const run = this.run;
    if (!run) return 'failed';
    const endpoint = peerEndpoint(base, run.prefix);
    const ws = new WebSocket(endpoint, PEER_SUBPROTOCOL, {
      maxPayload: PEER_MAX_FRAME_BYTES,
      perMessageDeflate: false,
      handshakeTimeout: PEER_HANDSHAKE_MS,
      followRedirects: false,
    });
    const closed = this.track(ws);
    const inbox = new Inbox(ws);
    const opened = await new Promise<boolean>((resolve) => {
      ws.once('open', () => resolve(true));
      ws.once('unexpected-response', (_req, res) => {
        debug('[peer] dial %s: refused: %d', endpoint, res.statusCode);
        res.resume();
        resolve(false);
      });
      ws.once('close', () => resolve(false));
    });
    if (!opened || ws.protocol !== PEER_SUBPROTOCOL) {
      ws.terminate();
      return 'failed';
    }
    const first = await inbox.next(PEER_HANDSHAKE_MS);
    const challenge = first === undefined ? null : decodePeerFrame(first);
    if (!challenge || challenge.op !== 'challenge') {
      debug('[peer] %s: no challenge', endpoint);
      this.refuse(ws, 'no challenge');
      return 'failed';
    }
    const there = challenge.from;
    if (there === run.tag) {
      ws.close(PEER_CLOSE_SELF);
      return 'self';
    }
    const mine = nonce();
    ws.send(authFrame(this.secret, run.tag, there, challenge.nonce, mine));
    const answer = await inbox.next(PEER_HANDSHAKE_MS);
    const accepted = answer === undefined ? null : decodePeerFrame(answer);
    const proven = accepted?.op === 'accept' && accepted.from === there
      && verifyPeerProof(this.secret, 'accept', accepted.from, run.tag, mine, challenge.nonce, accepted.sig);
    if (!proven) {
      debug('[peer] %s: acceptance did not verify', endpoint);
      this.refuse(ws, 'acceptance did not verify');
      return 'failed';
    }
    const target = this.targets.get(base);
    if (target) target.tag = there;
    await this.established(there, run.tag, base, ws, inbox, closed);
    return 'ran';
  }

  /** Both ends proven: keep one connection per pair, then run it until it closes. */
  private async established(tag: string, dialer: string, base: string | undefined, ws: WebSocket, inbox: Inbox, closed: Promise<void>): Promise<void> {
    const run = this.run;
    if (!run || this.stopped) {
      ws.terminate();
      return;
    }
    const conn: Conn = { id: this.nextConn++, dialer, ws, inFlight: 0, closing: false, bye: false, replaced: false, closed };
    let peer = this.peers.get(tag);
    if (!peer) {
      peer = newPeer();
      this.peers.set(tag, peer);
    }
    const existing = peer.active;
    if (existing) {
      if (keepConnection(run.tag, tag, existing.dialer, dialer) === 'existing') {
        debug('[peer] %s: a second connection, closed (4009)', tag);
        ws.close(PEER_CLOSE_DUPLICATE);
        await closed;
        return;
      }
      existing.replaced = true;
      existing.closing = true;
      existing.ws.close(PEER_CLOSE_DUPLICATE);
      peer.active = conn;
    } else {
      peer.active = conn;
      peer.seenAt = Date.now();
      getInstruments().pubsubPeerConnected.add(1);
      if (peer.ever) {
        this.counters.reconnects += 1;
        getInstruments().pubsubPeerReconnects.add(1);
      }
      peer.ever = true;
    }
    debug('[peer] connected to %s (%s)', tag, dialer === run.tag ? base ?? 'dialed' : 'accepted');
    this.sendFull(conn);

    // Idle: nothing heard for three intervals (each side sends its interest every one).
    const idleMs = peerIdleMs(this.intervalMs);
    const touch = (): void => {
      if (conn.idle) clearTimeout(conn.idle);
      conn.idle = setTimeout(() => {
        debug('[peer] %s: idle, closing', tag);
        conn.closing = true;
        ws.close(1000);
      }, idleMs);
      conn.idle.unref?.();
    };
    touch();
    ws.on('ping', touch);
    inbox.attach((text) => {
      touch();
      this.receive(tag, conn, text);
    });
    this.flush(peer);

    await closed;
    if (conn.idle) clearTimeout(conn.idle);
    conn.closing = true;
    // Gone: no longer the peer's connection; lost without `bye`, a hole.
    const current = this.peers.get(tag);
    let hole = false;
    if (current && current.active === conn) {
      current.active = undefined;
      current.seenAt = Date.now();
      getInstruments().pubsubPeerConnected.add(-1);
      hole = !conn.bye;
    }
    if (hole && !conn.replaced && !this.stopped) {
      debug('[peer] %s: connection lost without bye', tag);
      this.noteHole();
    }
    debug('[peer] disconnected from %s', tag);
  }

  /** Stopping: what waits is sent, then `bye`, then the close. */
  private closeOrderly(conn: Conn): void {
    if (conn.closing) return;
    conn.closing = true;
    const ws = conn.ws;
    if (ws.readyState !== WebSocket.OPEN) {
      ws.terminate();
      return;
    }
    const peer = [...this.peers.values()].find((p) => p.active === conn);
    if (peer) {
      this.dropped('expired', expire(peer));
      if (peer.lost) {
        peer.lost = false;
        ws.send(LOST_FRAME);
      }
      for (let queued = peer.queue.shift(); queued; queued = peer.queue.shift()) {
        peer.queueBytes -= queued.frame.length;
        const frame = queued.frame;
        ws.send(frame, (err) => {
          if (err) return;
          this.counters.sent += 1;
          getInstruments().pubsubPeerMessages.add(1, { direction: 'sent' });
          getInstruments().pubsubPeerBytes.add(frame.length, { direction: 'sent' });
        });
      }
    }
    ws.send(BYE_FRAME);
    ws.close(1000);
  }

  // ── Counting ───────────────────────────────────────────────────────────

  private refused(reason: 'network' | 'unauthorized'): void {
    if (reason === 'network') this.counters.refusedNetwork += 1;
    else this.counters.refusedUnauthorized += 1;
    getInstruments().pubsubPeerRefused.add(1, { reason });
  }

  private dropped(reason: 'queue_full' | 'expired', count: number): void {
    if (count === 0) return;
    if (reason === 'queue_full') this.counters.droppedQueueFull += count;
    else this.counters.droppedExpired += count;
    getInstruments().pubsubPeerDropped.add(count, { reason });
  }

  /** What the transport has seen. */
  stats(): PeerStats {
    const now = Date.now();
    return {
      connected: [...this.peers].filter(([, p]) => p.active).map(([tag]) => tag).sort(),
      targets: [...this.targets].filter(([, t]) => this.wanted(t, now)).map(([base]) => base).sort(),
      queued: [...this.peers].map(([tag, p]) => [tag, p.queue.length] as [string, number]).sort((a, b) => (a[0] < b[0] ? -1 : 1)),
      ...this.counters,
      interest: this.table.size,
      localInterest: [...this.local].sort(),
    };
  }
}

/** Drop what has waited too long; returns how many. */
function expire(peer: Peer): number {
  const now = Date.now();
  let gone = 0;
  for (let head = peer.queue.peek(); head && now - head.at >= PEER_QUEUE_MAX_AGE_MS; head = peer.queue.peek()) {
    peer.queue.shift();
    peer.queueBytes -= head.frame.length;
    gone += 1;
  }
  if (gone > 0) peer.lost = true;
  return gone;
}

/** Answer an upgrade with a plain HTTP refusal and close, once it is flushed. */
function refuse(socket: Duplex, status: number, message: string): void {
  const body = JSON.stringify({ error: message });
  const reason = status === 404 ? 'Not Found' : status === 403 ? 'Forbidden' : 'Bad Request';
  socket.on('error', () => socket.destroy());
  socket.once('finish', () => socket.destroy());
  socket.end(`HTTP/1.1 ${status} ${reason}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: ${Buffer.byteLength(body)}\r\n\r\n${body}`);
}
