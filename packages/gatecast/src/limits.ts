/**
 * Admitting a connection (`docs/LIMITS.md` §2, §3): the `connections` rate
 * limits, then the connection caps. ⇄ Rust `admit_connection`.
 */
import type { IncomingMessage } from 'node:http';
import type { ProxyConfig } from './config.js';
import type { ResolvedRoute } from './proxy.js';
import { getPrincipal } from './auth/principal.js';
import { nowUs, type Caller } from './rate-limit-core.js';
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
  | { ok: false; status: 429 | 503; retryAfter?: number };

/**
 * Whether a new WebSocket or SSE connection may open. On `ok`, call `release`
 * when it closes (once; later calls do nothing).
 */
export function admitConnection(req: IncomingMessage, route: ResolvedRoute, config: ProxyConfig): Admission {
  const caller = callerOf(req, route, config);
  const limited = config.limiter?.check('connections', req.url ?? '/', caller, nowUs());
  if (limited) {
    recordRefusal('rate_limited');
    return { ok: false, status: 429, retryAfter: limited.retryAfterSecs };
  }
  const caps = config.connectionCaps;
  if (!caps) return { ok: true, release: () => undefined };
  const slot = caps.open(caller);
  if (!slot.ok) {
    recordRefusal('connection_cap');
    return { ok: false, status: slot.refusal === 'total' ? 503 : 429 };
  }
  let released = false;
  return {
    ok: true,
    release: () => {
      if (released) return;
      released = true;
      caps.release(slot.key);
    },
  };
}
