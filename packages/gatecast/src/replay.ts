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

/** A topic that is a pattern cannot be resumed (v1). */
export function isTopicPattern(topic: string): boolean {
  return topic.includes('*');
}

// ── Storage ──────────────────────────────────────────────────────────────

interface Entry { id: string; at: number; frame: string }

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
    let drop = Math.max(0, list.length - limits.maxMessages);
    while (drop < list.length && now - list[drop].at > limits.maxAgeMs) drop += 1;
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
    const list = this.memory.get(topic) ?? [];
    this.trim(topic, list, limits, now);
    return after(list);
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
 * Record `message` (already carrying its `topic`) when the policy says so:
 * returns it with an `id` appended — or as it was. A message that already has
 * a string id keeps it (it came from another instance).
 */
export function recordForReplay(topic: string, message: Record<string, unknown>): Record<string, unknown> {
  const limits = store?.limitsFor(topic);
  if (!store || !limits) return message;
  // An id means another instance recorded it, and wrote it to the shared store.
  const fresh = typeof message.id !== 'string';
  const withId = fresh ? { ...message, id: store.nextId() } : message;
  store.record(topic, withId.id as string, JSON.stringify(withId), limits, fresh);
  return withId;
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
