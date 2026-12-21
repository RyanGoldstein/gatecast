import type { IncomingMessage } from 'node:http';
import type { RequestAuthorizer } from './auth/gate.js';
import type { RequestKind } from './auth/types.js';
import { globMatch } from './router.js';
import { getAuthRefusal } from './auth/principal.js';
import type { Refusal } from './rejection-log.js';

/**
 * Origin validation for credential-bearing browser entry points.
 *
 * This exists for one attack. A WebSocket handshake is **not subject to CORS** —
 * any page on any site can open a socket to this proxy, and the browser will
 * attach whatever cookies the target host is scoped for. If cookies authenticate
 * connections, that is cross-site WebSocket hijacking: evil.example opens a
 * socket as your logged-in user and reads their messages.
 *
 * `SameSite=Strict` on the session cookie already blocks it, and is the primary
 * defence. This is the second one, for when that assumption stops holding —
 * a cookie relaxed to `SameSite=None` for an unrelated reason, or a browser
 * quirk. The two failure modes are independent, which is the point.
 *
 * Applied only where a browser can arrive carrying ambient credentials: the SSE
 * connection, the WebSocket upgrade, and the client message endpoint. Proxied
 * traffic is left alone — an upstream that serves browsers does its own CORS,
 * and gating it here would break the APM and metrics routes that deliberately
 * answer cross-origin requests.
 */

export interface OriginPolicyOptions {
  /**
   * Permitted origins. Exact (`https://app.example.com`) or glob
   * (`https://*.example.com`). `null` matches the literal `null` origin that
   * sandboxed iframes and some embedded browsers send. `*` permits any, which
   * disables the check while keeping it visible in the startup summary.
   */
  allow?: string | readonly string[];
  /**
   * Reject a request that carries no `Origin` header at all. Default: false.
   *
   * Off by default deliberately. Browsers always send `Origin` on a WebSocket
   * handshake and on cross-origin requests, so an absent one means a non-browser
   * client — curl, a native app, a server. Those are exactly the callers this
   * check cannot help against anyway, since anything not a browser can put any
   * value it likes in the header. Requiring it therefore buys no security and
   * breaks legitimate non-browser clients.
   */
  required?: boolean;
}

export interface OriginPolicy {
  /** True when an allowlist is configured. */
  readonly active: boolean;
  /** Whether a request carrying this `Origin` may proceed. */
  allows(origin: string | undefined): boolean;
  describe(): string;
  readonly rules: readonly string[];
  readonly required: boolean;
}

function toList(value: string | readonly string[] | undefined): string[] {
  if (value === undefined) return [];
  const list = Array.isArray(value) ? value : String(value).split(',');
  return list.map((entry) => String(entry).trim()).filter((entry) => entry.length > 0);
}

/**
 * Compare one origin against one rule.
 *
 * Scheme and host are case-insensitive per RFC 6454, so both sides are
 * lowercased. The port is part of the origin and is compared as written — an
 * allowlist entry without a port does not match a request carrying one.
 */
export function matchesOrigin(rule: string, origin: string): boolean {
  if (rule === '*') return true;
  const a = rule.toLowerCase();
  const b = origin.toLowerCase();
  if (a === b) return true;
  return a.includes('*') && globMatch(a, b);
}

export function createOriginPolicy(options: OriginPolicyOptions = {}): OriginPolicy {
  const rules = toList(options.allow);
  const required = options.required === true;
  const active = rules.length > 0;

  return {
    active,
    rules,
    required,

    allows(origin: string | undefined): boolean {
      if (!active) return true;
      if (origin === undefined || origin === '') return !required;
      return rules.some((rule) => matchesOrigin(rule, origin));
    },

    describe(): string {
      if (!active) return 'none — any origin may connect';
      return `allow=[${rules.join(', ')}]${required ? ' (Origin required)' : ''}`;
    },
  };
}


/**
 * Is `origin` the origin of the request itself — the host it was sent to,
 * over the scheme it arrived on? Such a request is same-origin: a page served
 * by this gateway (the shared connection's frame and worker,
 * docs/SHARED-CONNECTION.md) connecting back to it. A cross-site page cannot
 * pass: a browser sets `Origin` to the page and `Host` to the target, and
 * neither can be forged from script. Non-browser callers could always send
 * any header, so this admits nothing they couldn't reach anyway.
 *
 * Hosts compare case-insensitively with default ports dropped (`:443` for
 * https, `:80` for http). `scheme` is `https` when the gateway terminated TLS,
 * else the first `X-Forwarded-Proto`, else `http`. ⇄ Rust
 * `gatecast_core::origins::same_origin`; held to `test/fixtures/same-origin.json`.
 */
export function sameOrigin(origin: string | undefined, host: string | undefined, scheme: string): boolean {
  if (!origin || !host) return false;
  // Exactly scheme://host[:port]: no path, query, fragment or credentials.
  const m = /^([a-z][a-z0-9+.-]*):\/\/([^/?#@\s]+)$/i.exec(origin.trim());
  if (!m) return false;
  const want = scheme.toLowerCase();
  if (m[1].toLowerCase() !== want) return false;
  const defaultPort = want === 'https' ? '443' : want === 'http' ? '80' : '';
  const bare = (h: string) => {
    const lower = h.trim().toLowerCase();
    const parts = /^(\[[^\]]*\]|[^:]*)(?::(\d+))?$/.exec(lower);
    if (!parts) return lower;
    return parts[2] === undefined || parts[2] === defaultPort ? parts[1] : `${parts[1]}:${parts[2]}`;
  };
  return bare(m[2]) === bare(host);
}

/** The scheme a request arrived on, for `sameOrigin`. */
export function requestScheme(req: IncomingMessage): string {
  if ((req.socket as { encrypted?: boolean } | undefined)?.encrypted) return 'https';
  const forwarded = req.headers['x-forwarded-proto'];
  const first = (Array.isArray(forwarded) ? forwarded[0] : forwarded)?.split(',')[0]?.trim();
  return first ? first.toLowerCase() : 'http';
}

/** The `Origin` header, normalised to `string | undefined`. */
export function originOf(headers: Record<string, string | string[] | undefined>): string | undefined {
  const raw = headers['origin'];
  const value = Array.isArray(raw) ? raw[0] : raw;
  return typeof value === 'string' && value.length > 0 ? value : undefined;
}

/**
 * Compose an origin check onto the authorization gate.
 *
 * Wrapping rather than checking at each entry point is deliberate: there are four
 * call sites today and a fifth will be added eventually, and a security check
 * that has to be remembered at each one is a check that will be missed at one.
 *
 * The `kind` discriminator is what keeps this off proxied traffic. `'http'` is a
 * request being forwarded upstream, where the origin is the upstream's business
 * and gating it here would break routes that intentionally answer cross-origin
 * callers. `'sse'`, `'ws'` and `'message'` are this proxy's own credential-bearing
 * endpoints, and those are the ones a hostile page can reach with the user's
 * cookies attached.
 *
 * Rejection is indistinguishable from an auth failure by design — a caller that
 * can tell the two apart learns whether its origin is on the list.
 */
/**
 * Requests the origin check refused. They reach the caller as "not
 * authorized", by design; this is how they are counted as `origin_denied`
 * rather than `unauthorized` (`refusalOf`).
 */
const refusedByOrigin = new WeakSet<IncomingMessage>();

/** Why an authorizer said no to `req`: its origin, or its credential. */
export function refusalOf(req: IncomingMessage): 'origin_denied' | 'unauthorized' {
  return refusedByOrigin.has(req) ? 'origin_denied' : 'unauthorized';
}

/**
 * Why an authorizer said no to `req`, as the rejection line names it
 * (`docs/REJECTIONS.md`): its origin, the method's reason, or — when no auth
 * layer recorded one — the route's own `onAuthorize`.
 */
export function rejectionOf(req: IncomingMessage): Refusal {
  if (refusedByOrigin.has(req)) return { reason: 'origin_denied' };
  return getAuthRefusal(req) ?? { reason: 'authorize_denied' };
}

export function withOriginCheck(
  authorize: RequestAuthorizer,
  policy: OriginPolicy,
  onReject?: (origin: string | undefined, kind: RequestKind) => void,
): RequestAuthorizer {
  if (!policy.active) return authorize;
  return async (req, route, kind = 'http', surface = 'main', trusted = false) => {
    if (kind !== 'http') {
      const origin = originOf(req.headers);
      // A page served by this gateway connecting back to it is same-origin
      // (the shared connection's frame and worker): never refused.
      const host = Array.isArray(req.headers.host) ? req.headers.host[0] : req.headers.host;
      if (!policy.allows(origin) && !sameOrigin(origin, host, requestScheme(req))) {
        refusedByOrigin.add(req);
        onReject?.(origin, kind);
        return false;
      }
    }
    return authorize(req, route, kind, surface, trusted);
  };
}
