/**
 * Admitting a connection (`docs/LIMITS.md` §2, §3): the `connections` rate
 * limits, then the connection caps. ⇄ Rust `admit_connection`.
 */
import type { IncomingMessage } from 'node:http';
import type { ProxyConfig } from './config.js';
import type { ResolvedRoute } from './proxy.js';
import { getPrincipal } from './auth/principal.js';
import type { Caller, ConnectionCaps, Counted, Limiter } from './rate-limit-core.js';
import type { ConnectionEntry } from './connections.js';
import { recordRefusal } from './telemetry.js';

/** The caller as the limits see them. */
export function callerOf(req: IncomingMessage, route: ResolvedRoute, config: ProxyConfig): Caller {
  return {
    address: config.clientAddressOf?.(req) ?? req.socket?.remoteAddress,
    user: getPrincipal(req)?.id,
    route: route.name ?? 'route',
    header: (name) => {
      const value = req.headers[name];
      return Array.isArray(value) ? value[0] : value;
    },
  };
}

export type Admission =
  | { ok: true; release: () => void }
  | { ok: false; status: 429 | 503; retryAfter?: number; reason: 'rate_limited' | 'connection_cap' };

/**
 * Whether a new WebSocket or SSE connection may open. On `ok`, call `release`
 * when it closes (once; later calls do nothing).
 */
export async function admitConnection(req: IncomingMessage, route: ResolvedRoute, config: ProxyConfig): Promise<Admission> {
  const caller = callerOf(req, route, config);
  const limited = await config.limiter?.check('connections', req.url ?? '/', caller);
  if (limited) {
    recordRefusal('rate_limited');
    return { ok: false, status: 429, retryAfter: limited.retryAfterSecs, reason: 'rate_limited' };
  }
  // The server's caps, then the route's own: a slot in each, given back together.
  const held: { caps: ConnectionCaps; key?: string }[] = [];
  const giveBack = () => { for (const { caps, key } of held.splice(0)) caps.release(key); };
  for (const caps of [config.connectionCaps, route.connectionCaps]) {
    if (!caps) continue;
    const slot = caps.open(caller);
    if (!slot.ok) {
      giveBack();
      recordRefusal('connection_cap');
      return { ok: false, status: slot.refusal === 'total' ? 503 : 429, reason: 'connection_cap' };
    }
    held.push({ caps, key: slot.key });
  }
  return { ok: true, release: giveBack };
}

/** What limits what a connection sends, fixed when it opens. */
export interface ConnectionLimits {
  clientAddress?: string;
  /** The path it opened on, which a limit's `paths` match. */
  requestPath?: string;
  limiter?: Limiter;
  subscriptionsPerConnection?: number;
}

export function connectionLimits(req: IncomingMessage, route: ResolvedRoute, config: ProxyConfig): ConnectionLimits {
  return {
    clientAddress: config.clientAddressOf?.(req) ?? req.socket?.remoteAddress,
    requestPath: req.url ?? '/',
    limiter: config.limiter,
    // The route's own cap, where it sets one, instead of the server's.
    subscriptionsPerConnection: route.connectionCaps?.subscriptionsPerConnection ?? config.connectionCaps?.subscriptionsPerConnection,
  };
}

/**
 * A rate limit on what connection `entry` sends (`messages`, `publishes`,
 * `subscribes`): the refusal reply, or undefined. ⇄ Rust `ControlPlane::limited`.
 * Header keys do not apply: a frame has no headers.
 */
export async function limitedAction(
  entry: ConnectionEntry | undefined,
  counted: Counted,
  topic: string,
  _ref: string | undefined,
): Promise<{ topic: string; action: 'error'; _ref?: string; data: 'RateLimited'; retryAfterMs: number } | undefined> {
  const limits = entry?.limits;
  if (!entry || !limits?.limiter?.counts(counted)) return undefined;
  const limited = await limits.limiter.check(counted, limits.requestPath ?? '/', {
    address: limits.clientAddress,
    user: entry.principal?.id,
    route: entry.route.name ?? 'route',
    header: () => undefined,
  });
  if (!limited) return undefined;
  recordRefusal('rate_limited');
  return { topic, action: 'error', ...(_ref === undefined ? {} : { _ref }), data: 'RateLimited', retryAfterMs: limited.retryAfterSecs * 1000 };
}
