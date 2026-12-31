/**
 * Topic leadership (docs/LEADERSHIP.md): per topic, the eligible member
 * subscribed longest leads, cluster-wide. The rules are `leadership-rules.ts`;
 * this runs them in one of three stores:
 *
 * - **redis** — when the app's Redis is configured: membership in Redis,
 *   changed only by `leadership.lua`, so instances agree; a change is told to
 *   the others with a `leader` cluster message, and the members of an instance
 *   whose lease is gone are reaped.
 * - **transport** — several instances, no Redis: each broadcasts its members
 *   (`members` cluster messages, every interval and on every change) and works
 *   out the leader itself. Eventually agreed: see "Two leaders for a moment".
 * - **memory** — one instance.
 *
 * ⇄ Rust `gatecast_proxy::leadership`.
 */
import { readFileSync } from 'node:fs';
import { logError, logPrefix } from './log.js';
import { debug } from './debug.js';
import { findSubscribers } from './topics.js';
import type { ConnectionEntry } from './connections.js';
import type { Cluster } from './cluster.js';
import type { ClusterMessage } from './cluster-route.js';
import {
  boardJoin, boardLeave, boardReap, boardRead, compareMembers, emptyBoard, graceHold, leadershipKeys, LEADERSHIP_KEY_TTL_MS,
  memberLive, pickLeader, ruleFor, wireLeader,
  type Board, type LeaderId, type LeadershipRule, type Member, type Outcome, type WireLeader,
} from './leadership-rules.js';

/** Who leads a topic, as the server sees it. */
export interface TopicLeader {
  connectionId: string;
  principal?: string;
  term: number;
}

/** `gateway.on('leader', …)`: a topic's leader changed. */
export interface LeaderChange {
  topic: string;
  leader: TopicLeader | null;
  previous: TopicLeader | null;
}

export type LeadershipMode = 'memory' | 'redis' | 'transport';

// ── The script ───────────────────────────────────────────────────────────

let script: string | undefined;

/**
 * `leadership.lua`: copied into dist/ by the build; read from the Rust core
 * crate, where it lives, when running from the sources.
 */
export function leadershipScript(): string {
  if (script !== undefined) return script;
  for (const candidate of ['./leadership.lua', '../../../crates/gatecast-core/src/leadership.lua']) {
    try {
      script = readFileSync(new URL(candidate, import.meta.url), 'utf8');
      return script;
    } catch {
      // the next candidate
    }
  }
  throw new Error('gatecast: leadership.lua is missing from the package');
}

// ── Redis ────────────────────────────────────────────────────────────────

interface RedisLike {
  connect(): Promise<unknown>;
  eval(script: string, options: { keys: string[]; arguments: string[] }): Promise<unknown>;
  quit?(): Promise<unknown>;
  on?(event: string, listener: (...args: unknown[]) => void): unknown;
}

const REDIS_RETRY_MS = 30_000;
const REDIS_TIMEOUT_MS = 1_000;

function bounded<T>(promise: Promise<T>): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  return Promise.race([
    promise,
    new Promise<T>((_, reject) => { timer = setTimeout(() => reject(new Error('redis: timed out')), REDIS_TIMEOUT_MS); }),
  ]).finally(() => clearTimeout(timer));
}

/** The Lua reply as an outcome. */
function outcomeOf(reply: unknown): Outcome {
  const parsed = JSON.parse(String(reply)) as { changed: boolean; term: number; leader?: { c: string; p?: string } };
  return {
    changed: parsed.changed,
    term: parsed.term,
    ...(parsed.leader ? { leader: parsed.leader.p !== undefined ? { connectionId: parsed.leader.c, principal: parsed.leader.p } : { connectionId: parsed.leader.c } } : {}),
  };
}

class RedisBoards {
  private client: RedisLike | undefined;
  private connecting: Promise<RedisLike | undefined> | undefined;
  private downUntil = 0;

  constructor(private readonly url: string, private readonly keyBase: string) {}

  async run(topic: string, args: string[]): Promise<string | undefined> {
    const client = await this.connect();
    if (!client) return undefined;
    try {
      return String(await bounded(client.eval(leadershipScript(), { keys: leadershipKeys(this.keyBase, topic), arguments: args })));
    } catch (err) {
      debug('[leadership] redis failed: %s', (err as Error).message);
      this.down();
      return undefined;
    }
  }

  async step(topic: string, step: string, now: number, rest: string[]): Promise<Outcome | undefined> {
    const reply = await this.run(topic, [step, String(now), String(LEADERSHIP_KEY_TTL_MS), ...rest]);
    return reply === undefined ? undefined : outcomeOf(reply);
  }

  private async connect(): Promise<RedisLike | undefined> {
    if (Date.now() < this.downUntil) return undefined;
    if (this.client) return this.client;
    this.connecting ??= (async () => {
      try {
        const { createClient } = (await import('redis')) as unknown as {
          createClient(o: { url: string; socket?: { reconnectStrategy?: false; connectTimeout?: number } }): RedisLike;
        };
        const client = createClient({ url: this.url, socket: { reconnectStrategy: false, connectTimeout: REDIS_TIMEOUT_MS } });
        client.on?.('error', () => this.down());
        await bounded(client.connect());
        this.client = client;
        return client;
      } catch {
        this.down();
        return undefined;
      }
    })().finally(() => { this.connecting = undefined; });
    return this.connecting;
  }

  private down(): void {
    this.downUntil = Date.now() + REDIS_RETRY_MS;
    const client = this.client;
    this.client = undefined;
    void client?.quit?.().catch(() => {});
  }

  async close(): Promise<void> {
    await this.client?.quit?.().catch(() => {});
    this.client = undefined;
  }
}

// ── Transport-only: what the others said ─────────────────────────────────

/** A member as `members` messages carry it. */
interface WireMember { c: string; p?: string; e: boolean; j: number; h?: number }

interface RemoteView {
  heard: number;
  topics: Map<string, { members: Member[]; term: number }>;
}

function toWire(member: Member): WireMember {
  return {
    c: member.connectionId,
    ...(member.principal !== undefined ? { p: member.principal } : {}),
    e: member.eligible,
    j: member.join,
    ...(member.heldUntil !== undefined ? { h: member.heldUntil } : {}),
  };
}

function fromWire(value: unknown, instance: string): Member | undefined {
  if (!value || typeof value !== 'object') return undefined;
  const w = value as Record<string, unknown>;
  if (typeof w.c !== 'string' || typeof w.e !== 'boolean' || typeof w.j !== 'number') return undefined;
  if (w.p !== undefined && typeof w.p !== 'string') return undefined;
  if (w.h !== undefined && typeof w.h !== 'number') return undefined;
  return {
    connectionId: w.c,
    eligible: w.e,
    instance,
    join: w.j,
    ...(typeof w.p === 'string' ? { principal: w.p } : {}),
    ...(typeof w.h === 'number' ? { heldUntil: w.h } : {}),
  };
}

// ── The runtime ──────────────────────────────────────────────────────────

export interface LeadershipOptions {
  rules: readonly LeadershipRule[];
  /** This instance's cluster tag (its members' `instance`). */
  tag: string;
  /** The cluster, for notices, member lists and leases. */
  cluster?: Cluster;
  /** The app's Redis: membership is kept there. */
  redis?: { url: string; keyBase: string };
  /** The sweep's interval and how long an instance lasts unheard (the cluster's). */
  intervalMs: number;
  leaseMs: number;
}

export class Leadership {
  readonly mode: LeadershipMode;
  /** Who leads each topic, as this instance last knew it. */
  private readonly known = new Map<string, { term: number; leader?: LeaderId }>();
  /** memory: every topic's board; transport: this instance's own members (places are subscribe times). */
  private readonly boards = new Map<string, Board>();
  /** The topics each local connection is a member of. */
  private readonly joined = new Map<string, Map<string, string | undefined>>();
  /** The topics with a held (disconnected) member of this instance's. */
  private readonly held = new Set<string>();
  private readonly remote = new Map<string, RemoteView>();
  private readonly redis: RedisBoards | undefined;
  private readonly listeners = new Set<(change: LeaderChange) => void>();
  private readonly timers = new Set<NodeJS.Timeout>();
  private sweeper: NodeJS.Timeout | undefined;
  private stopListening: (() => void) | undefined;

  constructor(private readonly options: LeadershipOptions) {
    this.redis = options.redis ? new RedisBoards(options.redis.url, options.redis.keyBase) : undefined;
    this.mode = this.redis ? 'redis' : options.cluster?.active ? 'transport' : 'memory';
  }

  ruleFor(topic: string): LeadershipRule | undefined {
    return ruleFor(this.options.rules, topic);
  }

  start(): void {
    this.stopListening = this.options.cluster?.onMessage((message) => this.receive(message));
    if (this.mode !== 'memory') {
      this.sweeper = setInterval(() => { void this.sweep(); }, this.options.intervalMs);
      this.sweeper.unref?.();
    }
  }

  async stop(): Promise<void> {
    this.stopListening?.();
    if (this.sweeper) clearInterval(this.sweeper);
    for (const timer of this.timers) clearTimeout(timer);
    this.timers.clear();
    // An orderly stop hands this instance's members over at once.
    for (const [connectionId, topics] of [...this.joined]) {
      for (const topic of [...topics.keys()]) await this.leave(connectionId, topic, false);
    }
    await this.redis?.close();
  }

  /** Observe leader changes. */
  on(listener: (change: LeaderChange) => void): () => void {
    this.listeners.add(listener);
    return () => { this.listeners.delete(listener); };
  }

  /** Who leads `topic`, as the store says (memory, Redis) or as this instance works it out (transport). */
  async leader(topic: string): Promise<TopicLeader | null> {
    if (this.mode === 'redis') {
      const read = await this.redis!.step(topic, 'read', Date.now(), []);
      if (read) return read.leader ? { ...read.leader, term: read.term } : null;
    }
    const known = this.mode === 'memory' ? boardRead(this.boards.get(topic) ?? emptyBoard()) : this.known.get(topic);
    return known?.leader ? { ...known.leader, term: known.term } : null;
  }

  /** A connection subscribed to a led topic: its place, and who leads (for the reply). */
  async join(entry: ConnectionEntry, topic: string, eligible: boolean): Promise<WireLeader | null> {
    const now = Date.now();
    const principal = entry.principal?.id;
    let topics = this.joined.get(entry.connectionId);
    if (!topics) { topics = new Map(); this.joined.set(entry.connectionId, topics); }
    topics.set(topic, principal);
    const joiner = { connectionId: entry.connectionId, ...(principal !== undefined ? { principal } : {}), eligible, instance: this.options.tag };
    if (this.mode === 'redis') {
      const outcome = await this.redis!.step(topic, 'join', now, [entry.connectionId, principal ?? '', eligible ? '1' : '0', this.options.tag]);
      if (outcome) this.settled(topic, outcome, entry.connectionId);
    } else if (this.mode === 'memory') {
      const outcome = boardJoin(this.board(topic), joiner, now);
      this.accept(topic, outcome.term, outcome.leader, entry.connectionId);
    } else {
      boardJoin(this.board(topic), joiner, now, now);
      this.recompute(topic, entry.connectionId);
      this.broadcast([topic], false);
    }
    const known = this.known.get(topic);
    return wireLeader(known?.leader, known?.term ?? 0, entry.connectionId);
  }

  /**
   * A connection leaves a led topic: unsubscribed or revoked (`disconnected`
   * false), or gone (true: a leader with `graceMs` keeps its place).
   */
  async leave(connectionId: string, topic: string, disconnected: boolean): Promise<void> {
    const topics = this.joined.get(connectionId);
    if (!topics?.has(topic)) return;
    const principal = topics.get(topic);
    topics.delete(topic);
    if (topics.size === 0) this.joined.delete(connectionId);
    const now = Date.now();
    const rule = this.ruleFor(topic);
    const leads = this.known.get(topic)?.leader?.connectionId === connectionId;
    const hold = disconnected && rule ? graceHold(leads, principal, rule.graceMs, now) : undefined;
    if (hold !== undefined) this.expireAt(topic, hold);
    if (this.mode === 'redis') {
      const outcome = await this.redis!.step(topic, 'leave', now, [connectionId, hold !== undefined ? String(hold) : '']);
      if (outcome) this.settled(topic, outcome);
    } else if (this.mode === 'memory') {
      const outcome = boardLeave(this.board(topic), connectionId, hold, now);
      this.accept(topic, outcome.term, outcome.leader);
    } else {
      const board = this.board(topic);
      const member = board.members.find((m) => m.connectionId === connectionId);
      if (member && hold !== undefined) member.heldUntil = hold;
      else if (member) board.members.splice(board.members.indexOf(member), 1);
      this.recompute(topic);
      this.broadcast([topic], false);
    }
  }

  /** Every led topic of a closed connection. */
  disconnected(entry: ConnectionEntry): void {
    for (const topic of [...(this.joined.get(entry.connectionId)?.keys() ?? [])]) {
      void this.leave(entry.connectionId, topic, true).catch((err) => logError(`${logPrefix()}: leadership leave failed:`, err));
    }
  }

  /** Revoked subscriptions leave their topics (no grace). */
  revoked(entry: ConnectionEntry, patterns: readonly string[]): void {
    for (const topic of patterns) {
      if (this.joined.get(entry.connectionId)?.has(topic)) {
        void this.leave(entry.connectionId, topic, false).catch((err) => logError(`${logPrefix()}: leadership leave failed:`, err));
      }
    }
  }

  private board(topic: string): Board {
    let board = this.boards.get(topic);
    if (!board) { board = emptyBoard(); this.boards.set(topic, board); }
    return board;
  }

  /** At `until`, a held place runs out: reap it now rather than at the next sweep. */
  private expireAt(topic: string, until: number): void {
    this.held.add(topic);
    const timer = setTimeout(() => {
      this.timers.delete(timer);
      void this.reap(topic, []).finally(() => this.held.delete(topic));
    }, Math.max(0, until - Date.now()) + 1);
    timer.unref?.();
    this.timers.add(timer);
  }

  /** A Redis step's outcome: taken here, and a change it made told to the other instances. */
  private settled(topic: string, outcome: Outcome, exclude?: string): void {
    if (outcome.changed) {
      void this.options.cluster?.send({ op: 'leader', from: this.options.tag, topic, term: outcome.term, ...(outcome.leader ? { leader: outcome.leader } : {}) });
    }
    this.accept(topic, outcome.term, outcome.leader, exclude);
  }

  /**
   * A leader as stores report it: a higher term than this instance knew is
   * told to its subscribers here and to listeners; an older one is ignored.
   */
  private accept(topic: string, term: number, leader: LeaderId | undefined, exclude?: string): void {
    const previous = this.known.get(topic);
    if (previous && term <= previous.term) return;
    this.known.set(topic, { term, ...(leader ? { leader } : {}) });
    if (!previous && !leader) return;
    debug('[leadership] topic=%s leader=%s term=%d', topic, leader?.connectionId ?? '-', term);
    // Leadership is per exact topic: only exact subscriptions are told.
    for (const subscriber of findSubscribers(topic)) {
      if (subscriber.connectionId === exclude) continue;
      if (!subscriber.subscriptions.some((s) => s.pattern === topic)) continue;
      subscriber.push(JSON.stringify({ topic, action: 'leader', leader: wireLeader(leader, term, subscriber.connectionId) }));
    }
    const change: LeaderChange = {
      topic,
      leader: leader ? { ...leader, term } : null,
      previous: previous?.leader ? { ...previous.leader, term: previous.term } : null,
    };
    for (const listener of this.listeners) {
      try {
        listener(change);
      } catch (err) {
        logError(`${logPrefix()}: leader listener failed:`, err);
      }
    }
  }

  // ── Transport-only ────────────────────────────────────────────────────

  /** Every member of `topic` this instance knows of: its own and the others'. */
  private membersOf(topic: string): Member[] {
    const all = [...(this.boards.get(topic)?.members ?? [])];
    for (const view of this.remote.values()) all.push(...(view.topics.get(topic)?.members ?? []));
    return all;
  }

  /** Work out the leader again; a change takes the highest term seen, plus one. */
  private recompute(topic: string, exclude?: string): void {
    const next = pickLeader(this.membersOf(topic), Date.now());
    const known = this.known.get(topic);
    if (next?.connectionId === known?.leader?.connectionId) return;
    let seen = known?.term ?? 0;
    for (const view of this.remote.values()) seen = Math.max(seen, view.topics.get(topic)?.term ?? 0);
    const leader = next ? (next.principal !== undefined ? { connectionId: next.connectionId, principal: next.principal } : { connectionId: next.connectionId }) : undefined;
    this.accept(topic, seen + 1, leader, exclude);
  }

  /** Tell the others this instance's members of `topics` (`full`: of every topic it has). */
  private broadcast(topics: readonly string[], full: boolean): void {
    const cluster = this.options.cluster;
    if (!cluster || this.mode !== 'transport') return;
    const out: Record<string, { members: WireMember[]; term: number }> = {};
    for (const topic of topics) {
      const members = (this.boards.get(topic)?.members ?? []).slice().sort(compareMembers).map(toWire);
      if (!full || members.length > 0) out[topic] = { members, term: this.known.get(topic)?.term ?? 0 };
    }
    void cluster.send({ op: 'members', from: this.options.tag, full, topics: out });
  }

  private receive(message: ClusterMessage): void {
    if (message.op === 'leader' && this.mode === 'redis') {
      const { topic, term, leader } = message as ClusterMessage & { topic?: unknown; term?: unknown; leader?: { connectionId?: unknown; principal?: unknown } };
      if (typeof topic !== 'string' || typeof term !== 'number') return;
      if (leader !== undefined && (typeof leader !== 'object' || leader === null || typeof leader.connectionId !== 'string')) return;
      const id = leader ? (typeof leader.principal === 'string' ? { connectionId: leader.connectionId as string, principal: leader.principal } : { connectionId: leader.connectionId as string }) : undefined;
      this.accept(topic, term, id);
      return;
    }
    if (message.op !== 'members' || this.mode !== 'transport') return;
    const { topics, full } = message as ClusterMessage & { topics?: unknown; full?: unknown };
    if (!topics || typeof topics !== 'object' || Array.isArray(topics)) return;
    let view = this.remote.get(message.from);
    if (!view) { view = { heard: 0, topics: new Map() }; this.remote.set(message.from, view); }
    view.heard = Date.now();
    const affected = new Set<string>(full === true ? view.topics.keys() : []);
    if (full === true) view.topics.clear();
    for (const [topic, value] of Object.entries(topics as Record<string, unknown>)) {
      const entry = value as { members?: unknown; term?: unknown };
      if (!entry || !Array.isArray(entry.members)) continue;
      const members = entry.members.map((m) => fromWire(m, message.from)).filter((m): m is Member => m !== undefined);
      if (members.length > 0) view.topics.set(topic, { members, term: typeof entry.term === 'number' ? entry.term : 0 });
      else view.topics.delete(topic);
      affected.add(topic);
    }
    for (const topic of affected) this.recompute(topic);
  }

  // ── The sweep ─────────────────────────────────────────────────────────

  private async reap(topic: string, gone: readonly string[]): Promise<void> {
    const now = Date.now();
    if (this.mode === 'redis') {
      const outcome = await this.redis!.step(topic, 'reap', now, [...gone]);
      if (outcome) this.settled(topic, outcome);
    } else if (this.mode === 'memory') {
      const outcome = boardReap(this.board(topic), gone, now);
      this.accept(topic, outcome.term, outcome.leader);
    } else {
      const board = this.boards.get(topic);
      if (board) board.members = board.members.filter((m) => memberLive(m, now));
      this.recompute(topic);
      this.broadcast([topic], false);
    }
  }

  /** Every interval: transport, forget silent instances and tell the others; Redis, reap gone instances. */
  private async sweep(): Promise<void> {
    try {
      if (this.mode === 'transport') {
        const now = Date.now();
        for (const [tag, view] of [...this.remote]) {
          if (now - view.heard < this.options.leaseMs) continue;
          this.remote.delete(tag);
          for (const topic of view.topics.keys()) this.recompute(topic);
        }
        for (const [topic, board] of this.boards) {
          const before = board.members.length;
          board.members = board.members.filter((m) => memberLive(m, now));
          if (board.members.length !== before) this.recompute(topic);
          if (board.members.length === 0) this.boards.delete(topic);
        }
        this.broadcast([...this.boards.keys()], true);
        return;
      }
      if (this.mode === 'redis') {
        const topics = new Set<string>(this.held);
        for (const joined of this.joined.values()) for (const topic of joined.keys()) topics.add(topic);
        for (const topic of topics) {
          const reply = await this.redis!.run(topic, ['instances', String(Date.now()), String(LEADERSHIP_KEY_TTL_MS)]);
          if (reply === undefined) continue;
          const instances = JSON.parse(reply) as string[];
          const gone = (await this.options.cluster?.goneByLease(instances)) ?? [];
          await this.reap(topic, gone);
        }
      }
    } catch (err) {
      logError(`${logPrefix()}: leadership sweep failed:`, err);
    }
  }
}

// ── The process's leadership ─────────────────────────────────────────────

let current: Leadership | undefined;

export function setLeadership(leadership: Leadership | undefined): void {
  current = leadership;
}

export function getLeadership(): Leadership | undefined {
  return current;
}
