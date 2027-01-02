/**
 * The gossip layer (docs/GOSSIP.md): the cluster's membership and failure
 * detection over unicast UDP, SWIM-style. ⇄ Rust `gatecast_proxy::gossip`;
 * the rules are `gossip-rules.ts`'s.
 *
 * One UDP socket (IPv4) on `port`. Each period one member is probed; a member
 * that stops answering becomes suspect, then dead; membership changes ride on
 * the probes. Joining takes one seed. What it learns feeds the cluster's
 * registry (docs/CLUSTER.md) — so with gossip on the transport carries no
 * `hello` — and, with the peer transport, the addresses peers are dialed at
 * and the interest digests that spare full interest lists
 * (docs/PEER-TRANSPORT.md).
 *
 * ⚠ Every datagram is signed with the fleet secret and checked before it is
 * read (networks, size, signature, timestamp, sequence number); a bad one is
 * dropped and counted, never answered. No answer is larger than what it
 * answers.
 */
import { randomBytes } from 'node:crypto';
import { createSocket, type RemoteInfo, type Socket } from 'node:dgram';
import { lookup as dnsLookup } from 'node:dns/promises';

import type { ClusterRegistry } from './cluster-route.js';
import { debug } from './debug.js';
import {
  GOSSIP_RESOLVE_PERIODS, GossipInbox, GossipMachine, encodeGossip, isIpv4,
  type GossipEvent, type GossipKind, type GossipOut, type GossipReject, type GossipSettings, type MemberRecord, type MemberState,
} from './gossip-rules.js';
import { logInfo, logPrefix, logWarn } from './log.js';
import { getInstruments } from './telemetry.js';

/** What gossip reads of the peer transport, and tells it (docs/PEER-TRANSPORT.md). ⇄ Rust `PeerHandle`'s gossip methods. */
export interface GossipPeer {
  /** A member's base URL: dial it (as long as gossip keeps naming it). */
  discovered(base: string): void;
  /** This instance's interest list: its version and digest. */
  interestDigest(): { version: number; hash: string };
  /** What a member says of its interest list. */
  peerDigest(tag: string, version: number, hash: string | undefined): void;
  /** Gossip carries the digests: full interest lists only when a view does not match. */
  useGossip(): void;
}

/** Resolves a seed's host to IPv4 addresses. Replaceable for tests. */
export type GossipLookup = (host: string) => Promise<string[]>;

const defaultLookup: GossipLookup = async (host) => {
  try {
    return (await dnsLookup(host, { all: true, family: 4 })).map((entry) => entry.address);
  } catch (err) {
    debug('[gossip] dns %s: %s', host, (err as Error).message);
    return [];
  }
};

export interface GossipOptions {
  /** This instance's tag (the cluster's). */
  tag: string;
  /** Where other instances reach it (`callbackBaseUrl`). */
  base?: string;
  settings: GossipSettings;
  /** The cluster's registry, fed with what gossip learns. */
  registry?: ClusterRegistry;
  peer?: GossipPeer;
  lookup?: GossipLookup;
}

/** What gossip has seen — for tests and diagnostics. ⇄ Rust `GossipStats`. */
export interface GossipStats {
  /** This instance's own record. */
  self: MemberRecord;
  /** Every member known, by tag. */
  members: MemberRecord[];
  sent: number;
  received: number;
  dropped: Partial<Record<GossipReject, number>>;
  suspicions: number;
  deaths: number;
  refutations: number;
}

const STATES: readonly MemberState[] = ['alive', 'suspect', 'dead', 'left'];

/** The gossip layer of one instance. ⇄ Rust `Gossip`. */
export class Gossip {
  private readonly options: GossipOptions;
  private readonly inbox: GossipInbox;
  private readonly machine: GossipMachine;
  private readonly lookup: GossipLookup;
  private socket: Socket | undefined;
  private timer: NodeJS.Timeout | undefined;
  private resolver: NodeJS.Timeout | undefined;
  private running = false;
  private stopped = false;
  private readonly counts = new Map<MemberState, number>(STATES.map((st) => [st, 0]));
  private readonly stats_ = { sent: 0, received: 0, dropped: {} as Partial<Record<GossipReject, number>>, suspicions: 0, deaths: 0, refutations: 0 };

  constructor(options: GossipOptions) {
    this.options = options;
    this.inbox = new GossipInbox(options.settings.secret, options.settings.cidrs);
    this.lookup = options.lookup ?? defaultLookup;
    this.machine = new GossipMachine({
      tag: options.tag,
      base: options.base,
      intervalMs: options.settings.intervalMs,
      seed: randomBytes(4).readUInt32LE(0),
      // Above any number an earlier life of this tag can have reached.
      seq: Date.now() * 1000,
      now: Date.now(),
    });
  }

  /** The UDP port it listens on, once bound. */
  get port(): number | undefined {
    return this.socket?.address().port;
  }

  /** Bind the socket (so a port in use fails startup). */
  async bind(): Promise<void> {
    if (this.socket) return;
    const socket = createSocket({ type: 'udp4' });
    await new Promise<void>((resolve, reject) => {
      socket.once('error', reject);
      socket.bind(this.options.settings.port, '0.0.0.0', () => {
        socket.off('error', reject);
        resolve();
      });
    });
    socket.on('error', (err) => debug('[gossip] socket: %s', err.message));
    socket.on('message', (msg, rinfo) => this.onDatagram(msg, rinfo));
    socket.unref();
    this.socket = socket;
  }

  /** Join: resolve the seeds, then run the protocol. */
  async start(): Promise<void> {
    if (this.running || this.stopped) return;
    await this.bind();
    this.running = true;
    this.options.peer?.useGossip();
    this.adjustCounts();
    await this.resolveSeeds();
    if (!this.options.base) logWarn(`${logPrefix()}: gossip: no callbackBaseUrl — members know this instance, but cannot reach it`);
    this.resolver = setInterval(() => { void this.resolveSeeds(); }, GOSSIP_RESOLVE_PERIODS * this.options.settings.intervalMs);
    this.resolver.unref?.();
    logInfo(`${logPrefix()}: gossip: on (udp/${this.port}, ${this.options.settings.seeds.length} seed${this.options.settings.seeds.length === 1 ? '' : 's'}, every ${this.options.settings.intervalMs} ms)`);
    this.poll();
  }

  /**
   * Stop. `leave` (default): every member is told directly, so it is not
   * suspected; without it this is a crash, as far as the others can tell.
   */
  async stop(leave = true): Promise<void> {
    if (this.stopped) return;
    this.stopped = true;
    const wasRunning = this.running;
    this.running = false;
    if (this.timer) clearTimeout(this.timer);
    if (this.resolver) clearInterval(this.resolver);
    const socket = this.socket;
    if (socket && wasRunning && leave) {
      await Promise.all(this.machine.leave(Date.now()).map((out) => this.send(out, socket)));
    }
    for (const [st, n] of this.counts) if (n !== 0) getInstruments().gossipMembers.add(-n, { state: st });
    this.counts.clear();
    if (socket) await new Promise<void>((resolve) => socket.close(() => resolve()));
    this.socket = undefined;
  }

  /** What gossip has seen. */
  stats(): GossipStats {
    return {
      self: this.machine.self(),
      members: this.machine.list(),
      sent: this.stats_.sent,
      received: this.stats_.received,
      dropped: { ...this.stats_.dropped },
      suspicions: this.stats_.suspicions,
      deaths: this.stats_.deaths,
      refutations: this.stats_.refutations,
    };
  }

  // ── The protocol ───────────────────────────────────────────────────────

  private async resolveSeeds(): Promise<void> {
    const found = new Set<string>();
    for (const seed of this.options.settings.seeds) {
      const colon = seed.lastIndexOf(':');
      const host = seed.slice(0, colon);
      const port = seed.slice(colon + 1);
      const addresses = isIpv4(host) ? [host] : await this.lookup(host);
      for (const address of addresses) if (isIpv4(address)) found.add(`${address}:${port}`);
    }
    if (this.stopped) return;
    this.machine.setSeeds([...found]);
  }

  private poll(): void {
    if (!this.running) return;
    const now = Date.now();
    const peer = this.options.peer;
    if (peer) {
      const digest = peer.interestDigest();
      this.machine.setDigest(digest.version, digest.hash);
    }
    this.dispatch(this.machine.poll(now));
    this.settle(now);
    // What gossip knows, fresh: the registry's entries and the peers' targets last a lease.
    for (const m of this.machine.list()) {
      if (m.st !== 'alive' && m.st !== 'suspect') continue;
      this.options.registry?.heard(m.i, m.b, now);
      if (peer) {
        if (m.b !== undefined) peer.discovered(m.b);
        peer.peerDigest(m.i, m.v, m.h);
      }
    }
    if (this.timer) clearTimeout(this.timer);
    this.timer = setTimeout(() => this.poll(), Math.max(1, this.machine.nextWake(Date.now()) - Date.now()));
    this.timer.unref?.();
  }

  private onDatagram(msg: Buffer, rinfo: RemoteInfo): void {
    if (!this.running) return;
    const now = Date.now();
    const accepted = this.inbox.accept(msg, rinfo.address, now);
    if ('reject' in accepted) {
      this.stats_.dropped[accepted.reject] = (this.stats_.dropped[accepted.reject] ?? 0) + 1;
      getInstruments().gossipDropped.add(1, { reason: accepted.reject });
      debug('[gossip] dropped a datagram from %s: %s', rinfo.address, accepted.reject);
      return;
    }
    this.stats_.received += 1;
    getInstruments().gossipDatagrams.add(1, { direction: 'received', kind: accepted.body.k });
    this.dispatch(this.machine.receive(now, `${rinfo.address}:${rinfo.port}`, accepted.body, msg.length));
    this.settle(now);
    // Something may be due sooner (a member learned, a probe answered).
    if (this.timer && this.running) {
      clearTimeout(this.timer);
      this.timer = setTimeout(() => this.poll(), Math.max(1, this.machine.nextWake(Date.now()) - Date.now()));
      this.timer.unref?.();
    }
  }

  private dispatch(outs: GossipOut[]): void {
    const socket = this.socket;
    if (!socket) return;
    for (const out of outs) void this.send(out, socket);
  }

  private send(out: GossipOut, socket: Socket): Promise<void> {
    const colon = out.to.lastIndexOf(':');
    const datagram = encodeGossip(this.options.settings.secret, out.body, out.pad);
    const kind: GossipKind = out.body.k;
    return new Promise((resolve) => {
      socket.send(datagram, Number(out.to.slice(colon + 1)), out.to.slice(0, colon), (err) => {
        if (err) debug('[gossip] send to %s: %s', out.to, err.message);
        else {
          this.stats_.sent += 1;
          getInstruments().gossipDatagrams.add(1, { direction: 'sent', kind });
        }
        resolve();
      });
    });
  }

  /** Events into logs, metrics and the registry; members by state counted again. */
  private settle(now: number): void {
    for (const event of this.machine.takeEvents()) this.note(event, now);
    this.adjustCounts();
  }

  private note(event: GossipEvent, now: number): void {
    if (event.kind === 'refuted') {
      this.stats_.refutations += 1;
      getInstruments().gossipRefutations.add(1);
      logInfo(`${logPrefix()}: gossip: refuted a suspicion of this instance (incarnation ${event.incarnation})`);
      return;
    }
    const { tag, from, to } = event;
    const member = this.machine.list().find((m) => m.i === tag);
    if (to === 'suspect') {
      this.stats_.suspicions += 1;
      getInstruments().gossipSuspicions.add(1);
    }
    if (to === 'dead') {
      this.stats_.deaths += 1;
      getInstruments().gossipDeaths.add(1);
    }
    if (from === null) logInfo(`${logPrefix()}: gossip: ${tag} joined (${member?.b ?? 'no callbackBaseUrl'})`);
    else if (to === null) debug('[gossip] %s forgotten', tag);
    else if (to === 'alive') logInfo(`${logPrefix()}: gossip: ${tag} is alive again`);
    else if (to === 'left') logInfo(`${logPrefix()}: gossip: ${tag} left`);
    else logInfo(`${logPrefix()}: gossip: ${tag} is ${to}`);
    if (from === null && to !== null && member) this.options.registry?.heard(tag, member.b, now);
    if (to === 'dead' || to === 'left' || to === null) this.options.registry?.forget(tag);
  }

  private adjustCounts(): void {
    if (this.stopped) return;
    const next = new Map<MemberState, number>(STATES.map((st) => [st, 0]));
    next.set('alive', 1); // this instance
    for (const m of this.machine.list()) next.set(m.st, (next.get(m.st) ?? 0) + 1);
    for (const st of STATES) {
      const delta = (next.get(st) ?? 0) - (this.counts.get(st) ?? 0);
      if (delta !== 0) getInstruments().gossipMembers.add(delta, { state: st });
      this.counts.set(st, next.get(st) ?? 0);
    }
  }
}
