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
import { randomBytes } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { logError, logPrefix } from './log.js';
import { debug } from './debug.js';
import { findSubscribers } from './topics.js';
import type { ConnectionEntry } from './connections.js';
import type { Cluster } from './cluster.js';
import type { ClusterMessage } from './cluster-route.js';
import {
  boardGetState, boardJoin, boardLeave, boardReap, boardRead, boardSetState, compareMembers, emptyBoard, graceHold, leadershipKeys,
  leaderFrame, LEADERSHIP_KEY_TTL_MS, memberLive, membersMessages, mergeMemberParts, pickLeader, replyUrlAllowed, ruleFor, stateFrame, stateWantedFrame,
  TRANSFER_REQUEST_HEADER, TRANSFER_WAIT_MS, TransferBook, transferWanted, wireLeader,
  type Board, type LeaderId, type LeadershipRule, type Member, type Outcome, type StateAnswer, type TopicState, type WireLeader,
  type WireMember,
} from './leadership-rules.js';
import { getConnection } from './connections.js';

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

/** `gateway.topicState(topic)`: a topic's state as the server sees it. */
export interface TopicStateValue {
  bytes: Buffer;
  /** The replay id the state covers. */
  covers: string;
  /** The term of the leader that set it. */
  term: number;
}

/** What setting the state answers: as the store says, or refused before it was asked. */
export type SetStateResult =
  | StateAnswer
  | { ok: false; error: 'too_large' | 'invalid' };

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

/** The Lua `state` reply as an answer. */
function stateAnswerOf(reply: string): StateAnswer {
  const parsed = JSON.parse(reply) as { ok: boolean; term: number; leader?: { c: string; p?: string } };
  if (parsed.ok) return { ok: true, term: parsed.term };
  return {
    ok: false,
    term: parsed.term,
    ...(parsed.leader ? { leader: parsed.leader.p !== undefined ? { connectionId: parsed.leader.c, principal: parsed.leader.p } : { connectionId: parsed.leader.c } } : {}),
  };
}

/** The Lua `getstate` reply as a state. */
function topicStateOf(reply: string): TopicState | null {
  const parsed = JSON.parse(reply) as { data?: unknown; covers?: unknown; term?: unknown } | null;
  if (!parsed || typeof parsed.data !== 'string' || typeof parsed.covers !== 'string' || typeof parsed.term !== 'number') return null;
  return { data: parsed.data, covers: parsed.covers, term: parsed.term };
}

// ── Transport-only: what the others said ─────────────────────────────────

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
  /** How many of this instance's connections are members of each topic. */
  private readonly localCount = new Map<string, number>();
  /**
   * This instance's copy of each topic's state (redis, transport): the copy
   * its own leader set. Kept while the topic has members (transport: anywhere;
   * redis: here), then for `keepMs` (transport), or dropped (redis: Redis keeps it).
   */
  private readonly copies = new Map<string, { state: TopicState; keepMs: number; timer?: NodeJS.Timeout }>();
  /** Subscribers waiting for the next state: told `state: null`, or a state followed by a gap (`joinWaits`). */
  private readonly waiting = new Map<string, Set<string>>();
  /** Transport: this instance's `state.request`s, and what waits on each. */
  private readonly transfers = new TransferBook();
  private readonly fetches = new Map<string, { promise: Promise<TopicState | null>; resolve: (state: TopicState | null) => void; timer: NodeJS.Timeout }>();
  /** The term a `stateWanted` was last asked (or sent) for, per topic: once per term until a state is set. */
  private readonly wanted = new Map<string, number>();
  /** Multi-part `members` messages being put back together, per sender. */
  private readonly parts = new Map<string, { round: number; parts: number; got: Map<number, Record<string, unknown>> }>();
  private round = 0;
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

  /** Whether any rule keeps a topic state (the `state` messaging module is compiled in only then). ⇄ Rust `Leadership::has_state`. */
  hasState(): boolean {
    return this.options.rules.some((rule) => rule.state !== undefined);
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
    for (const [id, fetch] of this.fetches) {
      clearTimeout(fetch.timer);
      this.transfers.timeout(id);
      fetch.resolve(null);
    }
    this.fetches.clear();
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
    if (!topics.has(topic)) this.localCount.set(topic, (this.localCount.get(topic) ?? 0) + 1);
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
    const left = (this.localCount.get(topic) ?? 1) - 1;
    if (left > 0) this.localCount.set(topic, left); else this.localCount.delete(topic);
    this.waiting.get(topic)?.delete(connectionId);
    if (this.waiting.get(topic)?.size === 0) this.waiting.delete(topic);
    const now = Date.now();
    const rule = this.ruleFor(topic);
    const leads = this.known.get(topic)?.leader?.connectionId === connectionId;
    const hold = disconnected && rule ? graceHold(leads, principal, rule.graceMs, now) : undefined;
    if (hold !== undefined) this.expireAt(topic, hold);
    if (this.mode === 'redis') {
      const outcome = await this.redis!.step(topic, 'leave', now, [connectionId, hold !== undefined ? String(hold) : '']);
      if (outcome) this.settled(topic, outcome);
      // Redis keeps the state for whoever joins next; this instance's copy goes with its last member.
      if (!this.localCount.has(topic) && !this.held.has(topic)) this.copies.delete(topic);
    } else if (this.mode === 'memory') {
      const outcome = boardLeave(this.board(topic), connectionId, hold, now);
      this.accept(topic, outcome.term, outcome.leader);
      this.dropKeptStateAt(topic);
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
      void this.options.cluster?.send({ op: 'leader', from: this.options.tag, subject: topic, term: outcome.term, ...(outcome.leader ? { leader: outcome.leader } : {}) });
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
      subscriber.push(leaderFrame(topic, wireLeader(leader, term, subscriber.connectionId)));
    }
    // A new leader is asked for the state subscribers here still wait for.
    if (leader && this.waiting.has(topic)) this.askLeader(topic);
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
    this.keepCopy(topic);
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
    const out: [string, { members: WireMember[]; term: number }][] = [];
    for (const topic of topics) {
      const members = (this.boards.get(topic)?.members ?? []).slice().sort(compareMembers).map(toWire);
      if (!full || members.length > 0) out.push([topic, { members, term: this.known.get(topic)?.term ?? 0 }]);
    }
    // In parts small enough for any transport (Postgres NOTIFY stops at 8000 bytes).
    this.round += 1;
    for (const message of membersMessages(this.options.tag, full, out, this.round)) {
      void cluster.send(message as ClusterMessage);
    }
  }

  private receive(message: ClusterMessage): void {
    if (message.op === 'state.changed') {
      this.stateChanged(message);
      return;
    }
    if (message.op === 'state.request') {
      if (this.mode === 'transport') this.answerRequest(message);
      return;
    }
    if (message.op === 'state.wanted') {
      const { subject: topic, leader } = message as ClusterMessage & { subject?: unknown; leader?: unknown };
      if (typeof topic === 'string' && typeof leader === 'string') this.pushStateWanted(topic, leader);
      return;
    }
    if (message.op === 'leader' && this.mode === 'redis') {
      const { subject: topic, term, leader } = message as ClusterMessage & { subject?: unknown; term?: unknown; leader?: { connectionId?: unknown; principal?: unknown } };
      if (typeof topic !== 'string' || typeof term !== 'number') return;
      if (leader !== undefined && (typeof leader !== 'object' || leader === null || typeof leader.connectionId !== 'string')) return;
      const id = leader ? (typeof leader.principal === 'string' ? { connectionId: leader.connectionId as string, principal: leader.principal } : { connectionId: leader.connectionId as string }) : undefined;
      this.accept(topic, term, id);
      return;
    }
    if (message.op !== 'members' || this.mode !== 'transport') return;
    const { full, round, part, parts } = message as ClusterMessage & { full?: unknown; round?: unknown; part?: unknown; parts?: unknown };
    let topics = (message as { topics?: unknown }).topics;
    if (!topics || typeof topics !== 'object' || Array.isArray(topics)) return;
    let view = this.remote.get(message.from);
    if (!view) { view = { heard: 0, topics: new Map() }; this.remote.set(message.from, view); }
    view.heard = Date.now();
    // One of several parts: applied once every part of its round is here.
    if (parts !== undefined) {
      if (typeof round !== 'number' || typeof part !== 'number' || typeof parts !== 'number') return;
      if (!Number.isInteger(part) || !Number.isInteger(parts) || part < 0 || part >= parts || parts > 10_000) return;
      let pending = this.parts.get(message.from);
      if (!pending || pending.round !== round || pending.parts !== parts) {
        pending = { round, parts, got: new Map() };
        this.parts.set(message.from, pending);
      }
      pending.got.set(part, topics as Record<string, unknown>);
      if (pending.got.size < parts) return;
      this.parts.delete(message.from);
      topics = mergeMemberParts([...pending.got.entries()].sort(([a], [b]) => a - b).map(([, t]) => t));
    }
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

  // ── The topic state ───────────────────────────────────────────────────

  /**
   * A topic's state as joiners are served it: memory, the board; Redis, Redis
   * (this instance's copy when Redis fails); transport, this instance's copy —
   * or, without one, the copy of the instance holding it, moved here
   * (`state.request`; null when none answers within `TRANSFER_WAIT_MS`).
   * `joiner`: the member asking, not counted as one that could hold it.
   */
  async stateFor(topic: string, joiner?: string): Promise<TopicState | null> {
    const rule = this.ruleFor(topic)?.state;
    if (!rule) return null;
    if (this.mode === 'memory') {
      const board = this.boards.get(topic);
      return board ? boardGetState(board, Date.now()) : null;
    }
    if (this.mode === 'redis') {
      const reply = await this.redis!.run(topic, ['getstate', String(Date.now()), String(LEADERSHIP_KEY_TTL_MS)]);
      if (reply !== undefined) return topicStateOf(reply);
    }
    const copy = this.copies.get(topic)?.state;
    if (copy || this.mode !== 'transport') return copy ?? null;
    const others = this.membersOf(topic).filter((m) => m.connectionId !== joiner).length;
    if (!transferWanted(others, rule.keepMs)) return null;
    return this.fetchState(topic, false);
  }

  // ── Moving the state between instances (transport only) ───────────────

  /**
   * Ask the instance holding `topic`'s state for it: one `state.request` per
   * topic at a time (joiners share it; `fresh`, a new one — the state changed
   * since). Resolves with the state, or null after `TRANSFER_WAIT_MS`.
   */
  private fetchState(topic: string, fresh: boolean): Promise<TopicState | null> {
    const replyUrl = this.options.cluster?.replyUrl;
    if (!replyUrl) return Promise.resolve(null);
    const { id, shared } = this.transfers.request(topic, randomBytes(16).toString('base64url'), Date.now(), fresh);
    const pending = this.fetches.get(id);
    if (shared && pending) return pending.promise;
    let resolve!: (state: TopicState | null) => void;
    const promise = new Promise<TopicState | null>((r) => { resolve = r; });
    const timer = setTimeout(() => {
      this.timers.delete(timer);
      this.fetches.delete(id);
      if (this.transfers.timeout(id)) debug('[leadership] topic=%s state.request %s: no answer', topic, id);
      resolve(null);
    }, TRANSFER_WAIT_MS);
    timer.unref?.();
    this.timers.add(timer);
    this.fetches.set(id, { promise, resolve, timer });
    debug('[leadership] topic=%s state.request %s', topic, id);
    void this.options.cluster?.send({ op: 'state.request', from: this.options.tag, subject: topic, requestId: id, replyUrl });
    return promise;
  }

  /** Another instance asks for a topic's state: answered only by one holding a copy, to the asker's own address. */
  private answerRequest(message: ClusterMessage): void {
    const { subject: topic, requestId, replyUrl } = message as ClusterMessage & { subject?: unknown; requestId?: unknown; replyUrl?: unknown };
    if (typeof topic !== 'string' || typeof requestId !== 'string' || typeof replyUrl !== 'string') return;
    const copy = this.copies.get(topic);
    if (!copy) {
      debug('[leadership] topic=%s state.request %s from %s: no copy here', topic, requestId, message.from);
      return;
    }
    if (!replyUrlAllowed(replyUrl, this.options.cluster?.registry.baseOf(message.from, Date.now()))) {
      debug('[leadership] topic=%s state.request from %s: reply URL not under its base, ignored', topic, message.from);
      return;
    }
    const { state } = copy;
    debug('[leadership] topic=%s answering state.request %s from %s', topic, requestId, message.from);
    void fetch(replyUrl, {
      method: 'POST',
      headers: {
        'content-type': 'application/octet-stream',
        'gatecast-covers': state.covers,
        'gatecast-term': String(state.term),
        [TRANSFER_REQUEST_HEADER]: requestId,
      },
      body: Buffer.from(state.data, 'base64'),
      signal: AbortSignal.timeout(TRANSFER_WAIT_MS),
    }).then(async (answer) => {
      await answer.arrayBuffer().catch(() => undefined);
      debug('[leadership] topic=%s state.request %s answered: %d', topic, requestId, answer.status);
    }, (err: Error) => debug('[leadership] topic=%s state.request %s: answer failed: %s', topic, requestId, err.message));
  }

  /** The largest answer `requestId` may carry (its topic's `maxBytes`), or undefined when it is not pending. */
  transferLimit(requestId: string): number | undefined {
    const topic = this.transfers.topicOf(requestId, Date.now());
    return topic === undefined ? undefined : this.ruleFor(topic)?.state?.maxBytes;
  }

  /**
   * An answer to this instance's `state.request`: accepted once, while its
   * joiners wait. The state is kept here (unless a newer copy arrived) and
   * handed to them. False: unknown, already answered or too late.
   */
  acceptTransfer(requestId: string, covers: string, term: number, bytes: Buffer): boolean {
    const topic = this.transfers.answer(requestId, Date.now());
    const fetch = this.fetches.get(requestId);
    if (topic === undefined || !fetch) return false;
    clearTimeout(fetch.timer);
    this.timers.delete(fetch.timer);
    this.fetches.delete(requestId);
    const rule = this.ruleFor(topic)?.state;
    const state: TopicState = { data: bytes.toString('base64'), covers, term };
    const previous = this.copies.get(topic);
    if (rule && (!previous || previous.state.term < term)) {
      if (previous?.timer) clearTimeout(previous.timer);
      this.copies.set(topic, { state, keepMs: rule.keepMs });
      this.keepCopy(topic);
    }
    debug('[leadership] topic=%s state.request %s: got %d bytes', topic, requestId, bytes.length);
    fetch.resolve(state);
    return true;
  }

  /** `gateway.topicState(topic)`: the state's bytes, what they cover and the setter's term, or null. */
  async topicState(topic: string): Promise<TopicStateValue | null> {
    const state = await this.stateFor(topic);
    return state ? { bytes: Buffer.from(state.data, 'base64'), covers: state.covers, term: state.term } : null;
  }

  /**
   * The leader sets the topic's state (`data` base64; `bytes` its decoded
   * size). Refused when larger than the topic's `maxBytes`, or by the store's
   * fence: only the current leader, naming its current term. On success, this
   * instance keeps a copy, the others are told, and waiting subscribers get it.
   */
  async setState(connectionId: string, topic: string, term: number, covers: string, data: string, bytes: number): Promise<SetStateResult> {
    const rule = this.ruleFor(topic)?.state;
    if (!rule) return { ok: false, error: 'invalid' };
    if (bytes > rule.maxBytes) return { ok: false, error: 'too_large' };
    const now = Date.now();
    let answer: StateAnswer | undefined;
    if (this.mode === 'memory') {
      answer = boardSetState(this.board(topic), connectionId, term, covers, data, rule.keepMs, now);
    } else {
      if (this.mode === 'redis') {
        const reply = await this.redis!.run(topic, ['state', String(now), String(LEADERSHIP_KEY_TTL_MS), connectionId, String(term), covers, data, String(rule.keepMs)]);
        if (reply !== undefined) answer = stateAnswerOf(reply);
      }
      // Transport only (or Redis down): fenced by what this instance knows.
      if (!answer) {
        const known = this.known.get(topic);
        answer = known?.leader?.connectionId === connectionId && known.term === term
          ? { ok: true, term }
          : { ok: false, term: known?.term ?? 0, ...(known?.leader ? { leader: { ...known.leader } } : {}) };
      }
      if (answer.ok) {
        const previous = this.copies.get(topic);
        if (previous?.timer) clearTimeout(previous.timer);
        this.copies.set(topic, { state: { data, covers, term }, keepMs: rule.keepMs });
        void this.options.cluster?.send({ op: 'state.changed', from: this.options.tag, subject: topic, term, covers });
      }
    }
    if (answer.ok) {
      this.wanted.delete(topic);
      this.deliverWaiting(topic, { data, covers, term });
    }
    return answer;
  }

  /**
   * A joiner was told `state: null`, or a state followed by a gap
   * (`joinWaits`): it waits for the next state the leader sets; and the
   * leader — unless it is the joiner — is asked for one (`stateWanted`, once
   * per term until a state is set).
   */
  awaitState(connectionId: string, topic: string): void {
    let set = this.waiting.get(topic);
    if (!set) { set = new Set(); this.waiting.set(topic, set); }
    set.add(connectionId);
    this.askLeader(topic);
  }

  /** Ask the topic's leader for its state, when a subscriber other than the leader is waiting. */
  private askLeader(topic: string): void {
    const known = this.known.get(topic);
    const leader = known?.leader?.connectionId;
    if (!known || !leader) return;
    const waiting = this.waiting.get(topic);
    if (!waiting || [...waiting].every((id) => id === leader)) return;
    if (this.joined.get(leader)?.has(topic)) {
      this.pushStateWanted(topic, leader);
      return;
    }
    if (this.wanted.get(topic) === known.term) return;
    this.wanted.set(topic, known.term);
    void this.options.cluster?.send({ op: 'state.wanted', from: this.options.tag, subject: topic, leader });
  }

  /**
   * Tell the leader's connection, when it is here, that its state is wanted:
   * once per term until a state is set. Asked even when a copy is kept: a
   * subscriber whose state was followed by a gap needs a newer one.
   */
  private pushStateWanted(topic: string, leader: string): void {
    if (!this.joined.get(leader)?.has(topic)) return;
    const known = this.known.get(topic);
    if (!known || known.leader?.connectionId !== leader) return;
    if (this.wanted.get(topic) === known.term) return;
    this.wanted.set(topic, known.term);
    debug('[leadership] topic=%s stateWanted leader=%s', topic, leader);
    getConnection(leader)?.push(stateWantedFrame(topic));
  }

  /** Waiting subscribers here receive `state`, and wait no more. */
  private deliverWaiting(topic: string, state: TopicState): void {
    const waiting = this.waiting.get(topic);
    if (!waiting) return;
    this.waiting.delete(topic);
    const frame = stateFrame(topic, state);
    for (const id of waiting) getConnection(id)?.push(frame);
  }

  /** Another instance's leader set the state: an older copy here is dropped; with Redis, waiting subscribers here get it. */
  private stateChanged(message: ClusterMessage): void {
    const { subject: topic, term } = message as ClusterMessage & { subject?: unknown; term?: unknown };
    if (typeof topic !== 'string' || typeof term !== 'number') return;
    const copy = this.copies.get(topic);
    if (copy && copy.state.term <= term) {
      if (copy.timer) clearTimeout(copy.timer);
      this.copies.delete(topic);
    }
    this.wanted.delete(topic);
    if (this.mode === 'redis' && this.waiting.has(topic)) {
      void this.stateFor(topic).then((state) => { if (state) this.deliverWaiting(topic, state); });
    }
    // Transport: subscribers waiting here get it from the instance holding it.
    if (this.mode === 'transport' && this.waiting.has(topic)) {
      void this.fetchState(topic, true).then((state) => { if (state) this.deliverWaiting(topic, state); });
    }
  }

  /**
   * Transport mode: this instance's copy stays while the topic has members
   * anywhere; once it has none, it is kept for `keepMs`, then dropped.
   */
  private keepCopy(topic: string): void {
    const copy = this.copies.get(topic);
    if (!copy) return;
    if (this.membersOf(topic).length > 0) {
      if (copy.timer) { clearTimeout(copy.timer); delete copy.timer; }
      return;
    }
    if (copy.keepMs <= 0) { this.copies.delete(topic); return; }
    if (copy.timer) return;
    copy.timer = setTimeout(() => {
      this.timers.delete(copy.timer!);
      if (this.copies.get(topic) === copy) this.copies.delete(topic);
    }, copy.keepMs);
    copy.timer.unref?.();
    this.timers.add(copy.timer);
  }

  /** Memory mode: a state kept after the last member left is dropped when its keep runs out. */
  private dropKeptStateAt(topic: string): void {
    const until = this.boards.get(topic)?.state?.until;
    if (until === undefined) return;
    const timer = setTimeout(() => {
      this.timers.delete(timer);
      const board = this.boards.get(topic);
      if (board) boardGetState(board, Date.now());
    }, Math.max(0, until - Date.now()) + 1);
    timer.unref?.();
    this.timers.add(timer);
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
      this.dropKeptStateAt(topic);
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
