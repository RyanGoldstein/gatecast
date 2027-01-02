/**
 * Replay: recorded messages per topic, so a client that reconnects receives
 * what it missed — or is told plainly that it missed too much. See
 * `docs/REPLAY.md`; the Rust twin is `gatecast_proxy::replay`.
 *
 * - The routes' `replay` settings form ONE gateway-wide policy (first matching
 *   topic pattern wins, in the router's precedence; `false` stops).
 * - A recorded message gets an `id` (appended last), before it is delivered or
 *   sent to the transport; one that arrives with an id (from another instance)
 *   keeps it, and goes to memory only — the instance that gave the id wrote it
 *   to Redis. Recording is idempotent by id.
 * - Memory, always. Redis too when the app has one configured — written in the
 *   background, read first; any Redis failure falls back to memory, and a
 *   resume memory cannot answer exactly is a GAP, never an incomplete replay.
 */
import { topicMatch } from './topics.js';
import { contentMessage } from './frames.js';

export interface ReplayLimits {
  /** Messages kept per topic. Default 1000. */
  maxMessages?: number;
  /** How long a message is kept, in ms. Default 300000 (5 minutes). */
  maxAgeMs?: number;
}

/** A route's `replay`: on for every topic, or narrowed by topic pattern (first match wins). */
export type ReplayOption = boolean | (ReplayLimits & { topics?: Record<string, boolean | ReplayLimits> });

export const DEFAULT_REPLAY_LIMITS: Required<ReplayLimits> = { maxMessages: 1000, maxAgeMs: 300_000 };

/** One entry of the policy: a topic pattern and how it is kept (`false`: never). */
export interface ReplayRule {
  pattern: string;
  limits: Required<ReplayLimits> | false;
}

/** A route's option as rules, in order. */
export function replayRules(option: ReplayOption | undefined): ReplayRule[] {
  if (!option) return [];
  const base: Required<ReplayLimits> = option === true
    ? { ...DEFAULT_REPLAY_LIMITS }
    : {
      maxMessages: option.maxMessages ?? DEFAULT_REPLAY_LIMITS.maxMessages,
      maxAgeMs: option.maxAgeMs ?? DEFAULT_REPLAY_LIMITS.maxAgeMs,
    };
  if (option === true || !option.topics) return [{ pattern: '**', limits: base }];
  return Object.entries(option.topics).map(([pattern, value]) => ({
    pattern,
    limits: value === false ? false : value === true ? base : {
      maxMessages: value.maxMessages ?? base.maxMessages,
      maxAgeMs: value.maxAgeMs ?? base.maxAgeMs,
    },
  }));
}

/** A topic that is a pattern (`chat.*`): resumed per topic it matched (`replayPatternSince`). */
export function isTopicPattern(topic: string): boolean {
  return topic.includes('*');
}

/**
 * How far before a pattern subscription's `at` a new topic is replayed from:
 * `at` is one instance's clock, a message's time another's. ⇄ Rust
 * `PATTERN_CLOCK_MARGIN_MS`.
 */
export const PATTERN_CLOCK_MARGIN_MS = 2_000;
/** The most topics a pattern resume names; more is a gap. ⇄ Rust `MAX_PATTERN_TOPICS`. */
export const MAX_PATTERN_TOPICS = 256;

// ── Storage ──────────────────────────────────────────────────────────────

interface Entry { id: string; at: number; frame: string }

/** One recorded message as a store holds it: its replay id, when it was recorded, the frame. */
export type HeldEntry = Entry;

/**
 * What a joiner of a topic with state is sent after the state
 * (docs/LEADERSHIP.md, docs/REPLAY.md), from what a store holds for the
 * topic (oldest first): the frames after `covers`; or, when `covers` is empty
 * (the state was set before any message: it holds nothing yet), every frame
 * still held. Undefined — a gap — when `covers` is not held, or, when it is
 * empty, when an older message was already trimmed (`trimmed`, or a held
 * entry past `maxAgeMs`). Entries past `maxAgeMs` are never sent. ⇄ Rust
 * `gatecast_core::replay::replay_after_covers`; held to
 * `fixtures/leadership.json` (`afterCovers`).
 */
export function replayAfterCovers(entries: readonly HeldEntry[], covers: string, trimmed: boolean, now: number, maxAgeMs: number): string[] | undefined {
  const live = (entry: HeldEntry) => now - entry.at <= maxAgeMs;
  if (covers === '') {
    if (trimmed || !entries.every(live)) return undefined;
    return entries.map((entry) => entry.frame);
  }
  const at = entries.findIndex((entry) => entry.id === covers);
  if (at < 0) return undefined;
  return entries.slice(at + 1).filter(live).map((entry) => entry.frame);
}

interface RedisLike {
  connect(): Promise<unknown>;
  rPush(key: string, value: string): Promise<unknown>;
  lTrim(key: string, start: number, stop: number): Promise<unknown>;
  pExpire(key: string, ms: number): Promise<unknown>;
  lRange(key: string, start: number, stop: number): Promise<string[]>;
  quit?(): Promise<unknown>;
  on?(event: string, listener: (...args: unknown[]) => void): unknown;
}

/** How long Redis is left alone after a failure before it is tried again. */
const REDIS_RETRY_MS = 30_000;
/** The longest any Redis step may take before memory answers instead. */
const REDIS_TIMEOUT_MS = 1_000;

/** `promise`, or a rejection after `ms`: Redis must never hold up a publish or a resume. */
function bounded<T>(promise: Promise<T>, ms = REDIS_TIMEOUT_MS): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  return Promise.race([
    promise,
    new Promise<T>((_, reject) => { timer = setTimeout(() => reject(new Error('redis: timed out')), ms); }),
  ]).finally(() => clearTimeout(timer));
}

class ReplayStore {
  private readonly memory = new Map<string, Entry[]>();
  private readonly ids = new Map<string, Set<string>>();
  private redis: RedisLike | undefined;
  private connecting: Promise<RedisLike | undefined> | undefined;
  /** Writes, one after another: the list must keep the order of publishing. */
  private writes: Promise<void> = Promise.resolve();
  private redisDownUntil = 0;
  private seq = 0;
  /**
   * Since when memory has seen every message recorded anywhere: this store's
   * start, or the last time messages from another instance may have been
   * missed (`noteHole`). ⇄ Rust `whole_from`.
   */
  wholeFrom = Date.now();
  /** When this store started: `wholeFrom` later than it means a hole was noted. ⇄ Rust `started_at`. */
  private readonly startedAt = this.wholeFrom;
  /**
   * Topics memory has trimmed a message of (by count or by age): a joiner of a
   * state with an empty `covers` is then a gap (`replayAfterCovers`). ⇄ Rust `trimmed`.
   */
  private readonly trimmedTopics = new Set<string>();
  /** Per topic, the time of the newest message trimmed by count — a resume from before it is a gap. */
  private readonly droppedAt = new Map<string, number>();
  /**
   * A directed transport (one with `onSubscribe`) delivers to an instance only
   * what its own clients subscribed to, so memory cannot vouch for a topic it
   * never heard of: a pattern resume's new topics are a gap.
   */
  directed = false;

  constructor(
    private readonly rules: readonly ReplayRule[],
    private readonly tag: string,
    private readonly redisSettings?: { url: string; keyBase: string },
  ) {}

  /**
   * Connect to Redis now (start-up), so the first messages' writes do not wait
   * for a connection — the window in which another instance's resume can miss
   * them is one write, not a connect.
   */
  async warm(): Promise<void> {
    await this.client();
  }

  /** The limits `topic` is recorded with, or undefined when it is not. */
  limitsFor(topic: string): Required<ReplayLimits> | undefined {
    if (isTopicPattern(topic)) return undefined;
    for (const rule of this.rules) {
      if (topicMatch(rule.pattern, topic)) return rule.limits === false ? undefined : rule.limits;
    }
    return undefined;
  }

  /** Whether the app's Redis backs this store (then no instance asks the others). */
  get hasRedis(): boolean {
    return this.redisSettings !== undefined;
  }

  /**
   * Memory may have missed messages recorded elsewhere from now on back — a
   * peer connection lost without `bye`, or a peer's queue overflowed — so it
   * answers no resume from before now. ⇄ Rust `note_hole`.
   */
  noteHole(): void {
    this.wholeFrom = Date.now();
  }

  /**
   * The frames after `since` from memory alone: only when memory holds
   * `since` and has missed nothing since it was recorded (`wholeFrom`). What
   * a holder answers another instance's `replay.request` with. ⇄ Rust `memory_since`.
   */
  memorySince(topic: string, since: string, limits: Required<ReplayLimits>): string[] | undefined {
    const now = Date.now();
    const list = this.memory.get(topic) ?? [];
    this.trim(topic, list, limits, now);
    const at = list.findIndex((entry) => entry.id === since);
    if (at < 0 || list[at].at < this.wholeFrom) return undefined;
    return list.slice(at + 1).filter((entry) => now - entry.at <= limits.maxAgeMs).map((entry) => entry.frame);
  }

  /** A fresh id: time, then a sequence, then this instance. Opaque to clients. */
  nextId(): string {
    this.seq = (this.seq + 1) % 1_679_616; // 36^4: four base-36 digits
    return `${Date.now().toString(36)}-${this.seq.toString(36)}-${this.tag}`;
  }

  /** `share`: also write it to Redis — only the instance that gave the id does. */
  record(topic: string, id: string, frame: string, limits: Required<ReplayLimits>, share: boolean): void {
    let seen = this.ids.get(topic);
    if (!seen) { seen = new Set(); this.ids.set(topic, seen); }
    if (seen.has(id)) return;
    seen.add(id);
    const now = Date.now();
    const list = this.memory.get(topic) ?? [];
    list.push({ id, at: now, frame });
    this.trim(topic, list, limits, now);
    this.memory.set(topic, list);
    if (share) this.writes = this.writes.then(() => this.redisRecord(topic, { id, at: now, frame }, limits));
  }

  private trim(topic: string, list: Entry[], limits: Required<ReplayLimits>, now: number): void {
    const seen = this.ids.get(topic);
    const byCount = Math.max(0, list.length - limits.maxMessages);
    if (byCount > 0) this.droppedAt.set(topic, list[byCount - 1].at);
    let drop = byCount;
    while (drop < list.length && now - list[drop].at > limits.maxAgeMs) drop += 1;
    if (drop > 0) this.trimmedTopics.add(topic);
    for (const gone of list.splice(0, drop)) seen?.delete(gone.id);
  }

  /** The frames after `since`, oldest first; undefined when that cannot be answered exactly. */
  async since(topic: string, since: string, limits: Required<ReplayLimits>): Promise<string[] | undefined> {
    const now = Date.now();
    const after = (entries: Entry[]): string[] | undefined => {
      const at = entries.findIndex((entry) => entry.id === since);
      if (at < 0) return undefined;
      return entries.slice(at + 1).filter((entry) => now - entry.at <= limits.maxAgeMs).map((entry) => entry.frame);
    };
    const fromRedis = await this.redisRead(topic);
    const answer = fromRedis ? after(fromRedis) : undefined;
    if (answer) return answer;
    // A directed transport delivers to this instance only while one of its own
    // clients is subscribed: memory may hold `since` and still miss what came
    // after. Only Redis — written by whichever instance gave the id — is whole.
    if (this.directed) return undefined;
    return this.memorySince(topic, since, limits);
  }

  /**
   * Every frame still held for `topic`, oldest first — for a joiner of a
   * state whose `covers` is empty (`replayAfterCovers`); undefined (a gap)
   * when an older message was trimmed. Redis first: there, a list at
   * `maxMessages` may have been trimmed, and so may one this instance's
   * memory trimmed. Memory answers only when it can vouch for the whole
   * topic: not through a directed transport, and not after a hole was noted.
   * ⇄ Rust `Replay::held`.
   */
  async held(topic: string, limits: Required<ReplayLimits>): Promise<string[] | undefined> {
    const now = Date.now();
    const fromRedis = await this.redisRead(topic);
    if (fromRedis) {
      const trimmed = fromRedis.length >= limits.maxMessages || this.trimmedTopics.has(topic);
      return replayAfterCovers(fromRedis, '', trimmed, now, limits.maxAgeMs);
    }
    if (this.directed) return undefined;
    const list = this.memory.get(topic) ?? [];
    this.trim(topic, list, limits, now);
    return replayAfterCovers(list, '', this.trimmedTopics.has(topic) || this.wholeFrom > this.startedAt, now, limits.maxAgeMs);
  }

  /**
   * The frames of topics matching `pattern` that are not in `known`, recorded
   * at or after `cutoff`, oldest first per topic; undefined when memory cannot
   * vouch for that (see `replayPatternSince`).
   */
  newTopicsSince(pattern: string, known: ReadonlySet<string>, cutoff: number): string[] | undefined {
    const now = Date.now();
    if (this.directed || cutoff < this.wholeFrom) return undefined;
    // Aged out under the shortest retention: a topic may be gone from memory entirely.
    const shortest = Math.min(...this.rules.flatMap((rule) => (rule.limits ? [rule.limits.maxAgeMs] : [])));
    if (now - cutoff > shortest) return undefined;
    const frames: string[] = [];
    for (const [topic, list] of this.memory) {
      if (known.has(topic) || !topicMatch(pattern, topic)) continue;
      const limits = this.limitsFor(topic);
      if (!limits) continue;
      this.trim(topic, list, limits, now);
      if ((this.droppedAt.get(topic) ?? -Infinity) >= cutoff) return undefined;
      for (const entry of list) if (entry.at >= cutoff) frames.push(entry.frame);
    }
    return frames;
  }

  // Redis: best effort. Every failure leaves memory answering.
  private async client(): Promise<RedisLike | undefined> {
    if (!this.redisSettings || Date.now() < this.redisDownUntil) return undefined;
    if (this.redis) return this.redis;
    // One connection, however many callers arrive while it is being made.
    this.connecting ??= this.connect().finally(() => { this.connecting = undefined; });
    return this.connecting;
  }

  private async connect(): Promise<RedisLike | undefined> {
    try {
      const { createClient } = (await import('redis')) as unknown as {
        createClient(o: { url: string; socket?: { reconnectStrategy?: false; connectTimeout?: number } }): RedisLike;
      };
      // No reconnect loop of its own: this store retries on its own schedule,
      // and answers from memory meanwhile.
      const client = createClient({ url: this.redisSettings!.url, socket: { reconnectStrategy: false, connectTimeout: REDIS_TIMEOUT_MS } });
      client.on?.('error', () => this.down());
      await bounded(client.connect());
      this.redis = client;
      return client;
    } catch {
      this.down();
      return undefined;
    }
  }

  /** Redis failed: leave it alone for a while, and reconnect when it is tried again. */
  private down(): void {
    this.redisDownUntil = Date.now() + REDIS_RETRY_MS;
    const client = this.redis;
    this.redis = undefined;
    void client?.quit?.().catch(() => {});
  }

  private key(topic: string): string {
    return `${this.redisSettings!.keyBase}:replay:${topic}`;
  }

  private async redisRecord(topic: string, entry: Entry, limits: Required<ReplayLimits>): Promise<void> {
    const client = await this.client();
    if (!client) return;
    try {
      const key = this.key(topic);
      await bounded(client.rPush(key, JSON.stringify(entry)));
      await bounded(client.lTrim(key, -limits.maxMessages, -1));
      await bounded(client.pExpire(key, limits.maxAgeMs));
    } catch {
      this.down();
    }
  }

  private async redisRead(topic: string): Promise<Entry[] | undefined> {
    const client = await this.client();
    if (!client) return undefined;
    try {
      return (await bounded(client.lRange(this.key(topic), 0, -1))).map((raw) => JSON.parse(raw) as Entry);
    } catch {
      this.down();
      return undefined;
    }
  }

  /** Finish the queued writes (each bounded), then disconnect. */
  async close(): Promise<void> {
    await this.writes;
    await this.redis?.quit?.().catch(() => {});
    this.redis = undefined;
  }
}

// ── The active policy ────────────────────────────────────────────────────

let store: ReplayStore | undefined;

/**
 * Set the policy (startup). `rules` come from the routes in the router's
 * precedence; none turns replay off. `redis`: the app's Redis, if configured.
 */
export function configureReplay(settings: {
  rules: readonly ReplayRule[];
  instanceId: string;
  redis?: { url: string; keyBase: string };
} | undefined): void {
  void store?.close();
  store = settings && settings.rules.length > 0
    ? new ReplayStore(settings.rules, settings.instanceId.replace(/[^a-z0-9]/gi, '').slice(0, 6).toLowerCase() || 'gc', settings.redis)
    : undefined;
  void store?.warm();
}

/**
 * Whether `message` is ephemeral (`ephemeral: true`, exactly): delivered to
 * subscribers but never recorded, and so never given an id. ⇄ Rust
 * `gatecast_core::replay::is_ephemeral`; held to `fixtures/ephemeral.json`.
 */
export function isEphemeral(message: Record<string, unknown>): boolean {
  return message.ephemeral === true;
}

/**
 * Record `message` (already carrying its `topic`) when the policy says so:
 * returns it with an `id` appended — or as it was. A message that already has
 * a string id keeps it (it came from another instance). An ephemeral message
 * is never recorded and is returned without an id.
 */
export function recordForReplay(topic: string, published: Record<string, unknown>): Record<string, unknown> {
  // Every topic message passes here: nothing published may carry gatecast's own field.
  const message = contentMessage(published);
  if (isEphemeral(message)) {
    if (!('id' in message)) return message;
    const { id: _id, ...rest } = message;
    return rest;
  }
  const limits = store?.limitsFor(topic);
  if (!store || !limits) return message;
  // An id means another instance recorded it, and wrote it to the shared store.
  const fresh = typeof message.id !== 'string';
  const withId = fresh ? { ...message, id: store.nextId() } : message;
  store.record(topic, withId.id as string, JSON.stringify(withId), limits, fresh);
  return withId;
}

/** How many messages replay keeps for `topic`, or undefined when it does not record it. */
export function replayMaxMessages(topic: string): number | undefined {
  return store?.limitsFor(topic)?.maxMessages;
}

/** What a resume answers: the frames to send, or a gap. */
export type ReplayAnswer = { frames: string[] } | { gap: true };

/** The recorded frames after `since` on `topic`, or a gap. */
export async function replaySince(topic: string, since: string): Promise<ReplayAnswer> {
  const limits = store?.limitsFor(topic);
  if (!store || !limits) return { gap: true };
  const frames = await store.since(topic, since, limits);
  return frames ? { frames } : { gap: true };
}

/**
 * The recorded frames after a topic state's `covers`, or a gap: as
 * `replaySince`, except that an empty `covers` (the state was set before any
 * message) is answered with everything still held for the topic, a gap only
 * when an older message was already trimmed (docs/LEADERSHIP.md). ⇄ Rust
 * `Replay::after_covers`.
 */
export async function replayAfterCoversOf(topic: string, covers: string): Promise<ReplayAnswer> {
  if (covers !== '') return replaySince(topic, covers);
  const limits = store?.limitsFor(topic);
  if (!store || !limits) return { gap: true };
  const frames = await store.held(topic, limits);
  return frames ? { frames } : { gap: true };
}

/**
 * Asks the other instances for what followed `since` on `topic`
 * (`replay.request`, docs/REPLAY.md): the frames, or undefined — a gap. Set
 * by the server when the cluster is on (`replay-remote.ts`).
 */
export type ReplayAsk = (topic: string, since: string) => Promise<string[] | undefined>;

let remote: ReplayAsk | undefined;

/** Set (or clear) who is asked when this instance cannot answer a resume. */
export function setReplayRemote(ask: ReplayAsk | undefined): void {
  remote = ask;
}

/**
 * A client's resume of one topic from `since`: this instance's replay, then —
 * with no Redis behind it, a transport that is not directed, and the topic
 * recorded — the other instances' memory (`replay.request`). A gap when none
 * can answer. ⇄ Rust `ControlPlane::replay_since`.
 */
export async function replayResume(topic: string, since: string): Promise<ReplayAnswer> {
  const local = await replaySince(topic, since);
  if ('frames' in local) return local;
  const limits = store?.limitsFor(topic);
  if (!store || !limits || store.directed || store.hasRedis || !remote) return local;
  const frames = await remote(topic, since);
  return frames ? { frames } : local;
}

/** Memory may have missed messages from another instance: see `ReplayStore.noteHole`. */
export function noteReplayHole(): void {
  store?.noteHole();
}

/**
 * The frames after `since` on `topic` from this instance's memory, only when
 * memory holds it whole (another instance's `replay.request`). Undefined:
 * this instance cannot answer. Never through a directed transport.
 */
export function replayMemorySince(topic: string, since: string): string[] | undefined {
  const limits = store?.limitsFor(topic);
  if (!store || !limits || store.directed) return undefined;
  return store.memorySince(topic, since, limits);
}

/** Whether the app's Redis backs replay. */
export function replayHasRedis(): boolean {
  return store?.hasRedis ?? false;
}

/** Whether the active transport is directed (`docs/REPLAY.md`): set once it is known. */
export function setReplayDirected(directed: boolean): void {
  if (store) store.directed = directed;
}

/** A pattern resume's `since`: the last id per topic the client received, and its subscription's `at`. */
export interface PatternSince { topics: Record<string, string>; at: number }

/** `since` as a pattern resume, or undefined when it is not one. */
export function patternSince(since: unknown): PatternSince | undefined {
  if (!since || typeof since !== 'object' || Array.isArray(since)) return undefined;
  const { topics, at } = since as { topics?: unknown; at?: unknown };
  if (!topics || typeof topics !== 'object' || Array.isArray(topics)) return undefined;
  if (typeof at !== 'number' || !Number.isFinite(at)) return undefined;
  const out: Record<string, string> = {};
  for (const [topic, id] of Object.entries(topics)) {
    if (typeof id !== 'string' || id === '') return undefined;
    out[topic] = id;
  }
  return { topics: out, at };
}

/**
 * Resume a pattern subscription (`docs/REPLAY.md`): each topic the client
 * names from its id, as `replaySince`; and every other matching topic from
 * the subscription's `at` (less `PATTERN_CLOCK_MARGIN_MS`), from memory. A gap
 * when any part cannot be answered exactly: a known id gone, a topic that does
 * not match, more than `MAX_PATTERN_TOPICS`, a directed transport, or memory
 * younger than `at`. ⇄ Rust `Replay::pattern_since`.
 */
export async function replayPatternSince(pattern: string, since: PatternSince): Promise<ReplayAnswer> {
  if (!store) return { gap: true };
  const known = Object.entries(since.topics);
  if (known.length > MAX_PATTERN_TOPICS) return { gap: true };
  const frames: string[] = [];
  for (const [topic, id] of known) {
    const limits = store.limitsFor(topic);
    if (!limits || !topicMatch(pattern, topic)) return { gap: true };
    const after = await store.since(topic, id, limits);
    if (!after) return { gap: true };
    frames.push(...after);
  }
  const fresh = store.newTopicsSince(pattern, new Set(known.map(([topic]) => topic)), since.at - PATTERN_CLOCK_MARGIN_MS);
  if (!fresh) return { gap: true };
  frames.push(...fresh);
  return { frames };
}
