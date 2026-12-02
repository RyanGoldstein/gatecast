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
