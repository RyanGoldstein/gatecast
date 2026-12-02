/**
 * Rate limits (`docs/LIMITS.md` §2): the pure part. Parsing a limit, deriving
 * its key, and the GCRA decision (a token bucket kept as one timestamp per
 * key). The store is the caller's (`LocalStore` here; a fleet store later).
 *
 * ⚠ The SAME functions as Rust's `gatecast_core::rate_limit`, held to the
 * shared corpus `test/fixtures/rate-limit.json`. Times are integer
 * MICROseconds, so both runtimes compute identical bucket states.
 */

/** What a limit counts. */
export type Counted = 'requests' | 'connections' | 'messages' | 'publishes' | 'subscribes';
export const COUNTED: readonly Counted[] = ['requests', 'connections', 'messages', 'publishes', 'subscribes'];

/** What a limit is keyed by: `ip`, `user`, `user-or-ip`, `header:<name>`, `route`, `global`. */
export type KeyKind = { kind: 'ip' | 'user' | 'user-or-ip' | 'route' | 'global' } | { kind: 'header'; name: string };

export function parseKeyKind(value: string): KeyKind | undefined {
  if (value === 'ip' || value === 'user' || value === 'user-or-ip' || value === 'route' || value === 'global') return { kind: value };
  if (!value.startsWith('header:')) return undefined;
  const name = value.slice('header:'.length).trim().toLowerCase();
  return name === '' ? undefined : { kind: 'header', name };
}

const PERIODS_US: Record<string, number> = {
  s: 1_000_000, sec: 1_000_000, second: 1_000_000,
  m: 60_000_000, min: 60_000_000, minute: 60_000_000,
  h: 3_600_000_000, hour: 3_600_000_000,
};

/**
 * `"10/s"`, `"600/min"`, `"5000/h"` → the emission interval in microseconds
 * (the time one unit of the rate takes). Refuses zero and anything else.
 */
export function parseRate(value: string): number {
  const bad = () => new Error(`rate ${JSON.stringify(value)}: expected <count>/s, /min or /h`);
  const slash = value.trim().indexOf('/');
  if (slash < 0) throw bad();
  const countText = value.trim().slice(0, slash).trim();
  const period = PERIODS_US[value.trim().slice(slash + 1).trim()];
  if (!/^\d+$/.test(countText) || period === undefined) throw bad();
  const count = Number(countText);
  if (count === 0 || count > period) throw new Error(`rate ${JSON.stringify(value)}: the count must be between 1 and one per microsecond`);
  return Math.floor(period / count);
}

/** The caller as a limit's key sees it. */
export interface Caller {
  /** `clientAddress`'s answer. */
  address?: string;
  /** The authenticated principal; undefined when anonymous. */
  user?: string;
  route: string;
  /** The request's header value for `header:<name>`, lowercase name. */
  header: (name: string) => string | undefined;
}

/** A limit's key for this caller; undefined: this limit does not apply to them. */
export function keyFor(kind: KeyKind, caller: Caller): string | undefined {
  switch (kind.kind) {
    case 'ip': return caller.address === undefined ? undefined : `ip:${caller.address}`;
    case 'user': return caller.user === undefined ? undefined : `u:${caller.user}`;
    case 'user-or-ip':
      if (caller.user !== undefined) return `u:${caller.user}`;
      return caller.address === undefined ? undefined : `ip:${caller.address}`;
    case 'header': {
      const value = caller.header(kind.name);
      return value === undefined || value === '' ? undefined : `h:${value}`;
    }
    case 'route': return `r:${caller.route}`;
    case 'global': return '*';
  }
}

/** One GCRA decision: allowed (store `tat`), or refused (retry in `retryAfterUs`). */
export type Decision = { allow: true; tat: number } | { allow: false; retryAfterUs: number };

/**
 * GCRA: `tat` is the key's stored theoretical arrival time (undefined:
 * unseen), `intervalUs` the rate's emission interval, `burst` how many may
 * arrive at once (at least 1).
 */
export function decide(tat: number | undefined, nowUs: number, intervalUs: number, burst: number): Decision {
  const start = tat === undefined ? nowUs : Math.max(tat, nowUs);
  const next = start + intervalUs;
  const allowAt = Math.max(0, next - Math.max(1, burst) * intervalUs);
  return nowUs < allowAt ? { allow: false, retryAfterUs: allowAt - nowUs } : { allow: true, tat: next };
}

/** `Retry-After`, in whole seconds (at least 1). */
export function retryAfterSecs(retryAfterUs: number): number {
  return Math.max(1, Math.ceil(retryAfterUs / 1_000_000));
}

const SWEEP_AT = 10_000;

/**
 * Per-process bucket state: `limit name + key → tat`. Expired entries (a `tat`
 * in the past is a full bucket) are swept as the map grows.
 */
export class LocalStore {
  private readonly tats = new Map<string, number>();
  private nextSweep = 0;

  check(bucket: string, nowUs: number, intervalUs: number, burst: number): Decision {
    const decision = decide(this.tats.get(bucket), nowUs, intervalUs, burst);
    if (decision.allow) {
      this.tats.set(bucket, decision.tat);
      if (this.tats.size >= Math.max(this.nextSweep, SWEEP_AT)) {
        for (const [key, tat] of this.tats) if (tat <= nowUs) this.tats.delete(key);
        this.nextSweep = this.tats.size * 2;
      }
    }
    return decision;
  }

  get size(): number {
    return this.tats.size;
  }
}

/** One limit as configured (`docs/LIMITS.md` §2). */
export interface RateLimitOption {
  name: string;
  count: Counted;
  /** `ip`, `user`, `user-or-ip`, `header:<name>`, `route` or `global`. */
  key: string;
  /** `<count>/s`, `/min` or `/h`. */
  rate: string;
  /** How many may arrive at once. Default 1. */
  burst?: number;
  /** Route names it applies to; omitted: every route. */
  routes?: readonly string[];
  /** Path globs it applies to; omitted: every path. */
  paths?: readonly string[];
}

export interface RateLimit {
  name: string;
  counted: Counted;
  key: KeyKind;
  intervalUs: number;
  burst: number;
  routes: readonly string[];
  paths: readonly string[];
}

const LIMIT_FIELDS = new Set(['name', 'count', 'key', 'rate', 'burst', 'routes', 'paths']);

/** Checked, as Rust's `RateLimit::from_json`. */
export function resolveRateLimit(option: RateLimitOption): RateLimit {
  for (const field of Object.keys(option)) if (!LIMIT_FIELDS.has(field)) throw new Error(`rate limit: unknown field ${JSON.stringify(field)}`);
  const name = option.name;
  if (typeof name !== 'string' || name === '' || name.includes('|')) throw new Error('rate limit: name must be non-empty, without `|`');
  if (!COUNTED.includes(option.count)) throw new Error(`rate limit ${JSON.stringify(name)}: count ${JSON.stringify(option.count)} is not requests, connections, messages, publishes or subscribes`);
  const key = typeof option.key === 'string' ? parseKeyKind(option.key) : undefined;
  if (!key) throw new Error(`rate limit ${JSON.stringify(name)}: key ${JSON.stringify(option.key)} is not ip, user, user-or-ip, header:<name>, route or global`);
  let intervalUs: number;
  try {
    intervalUs = parseRate(option.rate);
  } catch (err) {
    throw new Error(`rate limit ${JSON.stringify(name)}: ${(err as Error).message}`);
  }
  const whole = (field: 'burst', fallback: number): number => {
    const v = option[field];
    if (v === undefined) return fallback;
    if (!Number.isInteger(v) || v < 1 || v > 0xffff_ffff) throw new Error(`rate limit ${JSON.stringify(name)}: ${field} must be a whole number of at least 1`);
    return v;
  };
  const list = (field: 'routes' | 'paths'): readonly string[] => {
    const v = option[field];
    if (v === undefined) return [];
    if (!Array.isArray(v) || !v.every((s) => typeof s === 'string')) throw new Error(`rate limit ${JSON.stringify(name)}: ${field} must be a list of strings`);
    return [...v];
  };
  return { name, counted: option.count, key, intervalUs, burst: whole('burst', 1), routes: list('routes'), paths: list('paths') };
}

/** A refusal: which limit, and when to try again. */
export interface Limited { name: string; retryAfterSecs: number }

/** Every limit, with per-process buckets (`store: 'local'`). */
export class Limiter {
  private readonly store = new LocalStore();

  /**
   * `fleet`: a shared store (`rate-store.ts`), asked first; when it cannot
   * answer, this process's bucket does.
   */
  constructor(
    private readonly limits: readonly RateLimit[],
    private readonly matchPath: (pattern: string, path: string) => boolean,
    private readonly fleet?: { check(bucket: string, intervalUs: number, burst: number): Promise<Decision | undefined> },
  ) {
    const names = new Set<string>();
    for (const limit of limits) {
      if (names.has(limit.name)) throw new Error(`rate limit ${JSON.stringify(limit.name)}: two limits share the name`);
      names.add(limit.name);
    }
  }

  get isEmpty(): boolean {
    return this.limits.length === 0;
  }

  /** Whether any limit counts `counted` at all (to skip the work when none do). */
  counts(counted: Counted): boolean {
    return this.limits.some((l) => l.counted === counted);
  }

  /** Check every limit that applies; the first refusal wins. */
  async check(counted: Counted, path: string, caller: Caller): Promise<Limited | undefined> {
    const bare = path.split('?')[0];
    for (const limit of this.limits) {
      if (limit.counted !== counted) continue;
      if (limit.routes.length > 0 && !limit.routes.includes(caller.route)) continue;
      if (limit.paths.length > 0 && !limit.paths.some((p) => this.matchPath(p, bare))) continue;
      const key = keyFor(limit.key, caller);
      if (key === undefined) continue;
      const bucket = `${limit.name}|${key}`;
      const decision = (this.fleet && await this.fleet.check(bucket, limit.intervalUs, limit.burst))
        ?? this.store.check(bucket, nowUs(), limit.intervalUs, limit.burst);
      if (!decision.allow) return { name: limit.name, retryAfterSecs: retryAfterSecs(decision.retryAfterUs) };
    }
    return undefined;
  }
}

/** Microseconds since the Unix epoch. */
export function nowUs(): number {
  return Date.now() * 1000;
}

/** `limits.connections` as configured. */
export interface ConnectionCapsOption {
  /** Connections open on this process. At it: 503. */
  total?: number;
  /** Connections open per key. At it: 429. Needs `key`. */
  perKey?: number;
  key?: string;
}

/** Why a connection was not opened: `total` (503) or `perKey` (429). */
export type CapRefusal = 'total' | 'perKey';

/** Per-process connection caps (`docs/LIMITS.md` §3). ⇄ Rust `ConnectionCaps`. */
export class ConnectionCaps {
  readonly total?: number;
  readonly perKey?: number;
  readonly key?: KeyKind;
  readonly subscriptionsPerConnection?: number;
  private openCount = 0;
  private readonly byKey = new Map<string, number>();

  constructor(connections?: ConnectionCapsOption, subscriptionsPerConnection?: number) {
    const positive = (v: unknown, what: string): number => {
      if (!Number.isInteger(v) || (v as number) < 1 || (v as number) > 0xffff_ffff) throw new Error(`${what} must be a whole number of at least 1`);
      return v as number;
    };
    if (connections !== undefined) {
      for (const field of Object.keys(connections)) if (!['total', 'perKey', 'key'].includes(field)) throw new Error(`limits.connections: unknown field ${JSON.stringify(field)}`);
      if (connections.total !== undefined) this.total = positive(connections.total, 'limits.connections.total');
      if (connections.perKey !== undefined) this.perKey = positive(connections.perKey, 'limits.connections.perKey');
      if (connections.key !== undefined) {
        const key = typeof connections.key === 'string' ? parseKeyKind(connections.key) : undefined;
        if (!key) throw new Error('limits.connections.key is not ip, user, user-or-ip, header:<name>, route or global');
        this.key = key;
      }
      if (this.perKey !== undefined && this.key === undefined) throw new Error('limits.connections.perKey needs a key');
    }
    if (subscriptionsPerConnection !== undefined) this.subscriptionsPerConnection = positive(subscriptionsPerConnection, 'limits.subscriptionsPerConnection');
  }

  /** Take a slot for a new connection; the result names what to give back on close (`release`). */
  open(caller: Caller): { ok: true; key?: string } | { ok: false; refusal: CapRefusal } {
    if (this.total !== undefined && this.openCount >= this.total) return { ok: false, refusal: 'total' };
    let key: string | undefined;
    if (this.key !== undefined && this.perKey !== undefined) {
      key = keyFor(this.key, caller);
      if (key !== undefined && (this.byKey.get(key) ?? 0) >= this.perKey) return { ok: false, refusal: 'perKey' };
    }
    this.openCount += 1;
    if (key !== undefined) this.byKey.set(key, (this.byKey.get(key) ?? 0) + 1);
    return { ok: true, key };
  }

  /** Give back the slot `open` took. */
  release(key: string | undefined): void {
    this.openCount = Math.max(0, this.openCount - 1);
    if (key === undefined) return;
    const n = (this.byKey.get(key) ?? 0) - 1;
    if (n <= 0) this.byKey.delete(key);
    else this.byKey.set(key, n);
  }

  get openNow(): number {
    return this.openCount;
  }
}
