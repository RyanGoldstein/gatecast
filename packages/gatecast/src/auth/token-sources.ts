import type { IncomingMessage } from 'node:http';

/**
 * Credential extraction.
 *
 * A browser cannot set headers on `EventSource` or `WebSocket`, so a bearer token
 * in an `Authorization` header — the only transport the proxy used to accept —
 * reaches exactly the callers that need it least. These are the five ways a
 * credential can actually arrive, and which of them a deployment is willing to
 * accept is a security decision, so it is configuration rather than a default.
 */

export type TokenSourceName = 'bearer' | 'cookie' | 'query' | 'subprotocol' | 'header';

/** Every transport, in the order they are tried when all are permitted. */
export const ALL_TOKEN_SOURCES: readonly TokenSourceName[] = [
  'bearer',
  'cookie',
  'subprotocol',
  'header',
  'query',
];

/**
 * Permitted by default: everything except `query`.
 *
 * A token in a query string is written to the proxy's own access log, to every
 * load balancer and CDN log in front of it, to browser history, and to the
 * `Referer` header of anything the page subsequently loads. It is the one
 * transport that leaks a live credential into systems that were never meant to
 * hold one, so it stays opt-in even though it is the easiest to make work.
 */
export const DEFAULT_TOKEN_SOURCES: readonly TokenSourceName[] = [
  'bearer',
  'cookie',
  'subprotocol',
  'header',
];

export const DEFAULT_COOKIE_NAME = 'access_token';
export const DEFAULT_QUERY_PARAM = 'access_token';
export const DEFAULT_HEADER_NAME = 'x-access-token';

/**
 * Default prefix for the credential-bearing WebSocket subprotocol.
 *
 * `Sec-WebSocket-Protocol` is a comma-separated list of protocol tokens, so the
 * credential travels as one entry with a recognisable prefix — `bearer.<jwt>`.
 * The prefix is what lets the server pick the credential entry out of the list
 * and echo it back; see `selectSubprotocol`.
 */
export const DEFAULT_SUBPROTOCOL_PREFIX = 'bearer.';

export interface TokenSourceOptions {
  /** Permitted transports, tried in this order. Default: everything but `query`. */
  allow?: readonly TokenSourceName[];
  /** Cookie to read for the `cookie` source. Default: `access_token`. */
  cookieName?: string;
  /** Query parameter to read for the `query` source. Default: `access_token`. */
  queryParam?: string;
  /** Header to read for the `header` source. Default: `x-access-token`. */
  headerName?: string;
  /** Subprotocol prefix for the `subprotocol` source. Default: `bearer.`. */
  subprotocolPrefix?: string;
}

/** A credential and the transport it arrived on. */
export interface ExtractedToken {
  token: string;
  source: TokenSourceName;
}

/**
 * Narrow a configured transport list to the ones that exist.
 *
 * Unknown names are dropped rather than throwing — a typo must not silently
 * widen what is accepted, and the caller reports the surviving list at startup.
 * Returns `undefined` for an absent value so the default applies.
 *
 * Still accepts a comma-separated string as well as an array: the host
 * application may be reading this straight out of a single config value.
 */
export function parseTokenSources(
  raw: string | readonly string[] | undefined,
): TokenSourceName[] | undefined {
  if (raw === undefined) return undefined;
  const names = (Array.isArray(raw) ? raw : String(raw).split(','))
    .map((part) => String(part).trim().toLowerCase())
    .filter((part) => part.length > 0);
  if (names.length === 0) return [];
  const valid = new Set<string>(ALL_TOKEN_SOURCES);
  // Preserve ALL_TOKEN_SOURCES ordering rather than the order written in config,
  // so `bearer,query` and `query,bearer` cannot mean different things.
  return ALL_TOKEN_SOURCES.filter((name) => names.includes(name) && valid.has(name));
}

/** Names present in `raw` that are not real transports — reported at startup. */
export function unknownTokenSources(raw: string | readonly string[] | undefined): string[] {
  if (raw === undefined) return [];
  const valid = new Set<string>(ALL_TOKEN_SOURCES);
  return (Array.isArray(raw) ? raw : String(raw).split(','))
    .map((part) => String(part).trim().toLowerCase())
    .filter((part) => part.length > 0 && !valid.has(part));
}

/** Read a bearer token from the `Authorization` header. */
function fromBearer(req: IncomingMessage): string | null {
  const auth = req.headers['authorization'];
  if (typeof auth !== 'string') return null;
  const match = auth.match(/^Bearer\s+(.+)$/i);
  return match ? match[1].trim() : null;
}

/** Read a token from a named cookie. */
function fromCookie(req: IncomingMessage, name: string): string | null {
  const header = req.headers['cookie'];
  if (typeof header !== 'string') return null;

  for (const part of header.split(';')) {
    const eq = part.indexOf('=');
    if (eq === -1) continue;
    if (part.slice(0, eq).trim() !== name) continue;
    const value = part.slice(eq + 1).trim();
    return value.length > 0 ? decodeURIComponent(value) : null;
  }
  return null;
}

/** Read a token from a query parameter. */
function fromQuery(req: IncomingMessage, param: string): string | null {
  const url = req.url ?? '';
  const q = url.indexOf('?');
  if (q === -1) return null;
  const value = new URLSearchParams(url.slice(q + 1)).get(param);
  return value && value.length > 0 ? value : null;
}

/** Read a token from a custom header. */
function fromHeader(req: IncomingMessage, name: string): string | null {
  const value = req.headers[name.toLowerCase()];
  const single = Array.isArray(value) ? value[0] : value;
  return typeof single === 'string' && single.length > 0 ? single.trim() : null;
}

/** Offered WebSocket subprotocols, in the order the client listed them. */
export function offeredSubprotocols(req: IncomingMessage): string[] {
  const header = req.headers['sec-websocket-protocol'];
  const raw = Array.isArray(header) ? header.join(',') : header;
  if (typeof raw !== 'string') return [];
  return raw.split(',').map((part) => part.trim()).filter((part) => part.length > 0);
}

/** Read a token from the credential-bearing WebSocket subprotocol. */
function fromSubprotocol(req: IncomingMessage, prefix: string): string | null {
  for (const protocol of offeredSubprotocols(req)) {
    if (protocol.startsWith(prefix)) {
      const token = protocol.slice(prefix.length);
      if (token.length > 0) return token;
    }
  }
  return null;
}

/**
 * Extract a credential from the first permitted transport that carries one.
 *
 * Order comes from `ALL_TOKEN_SOURCES`, not from the caller's list, so the same
 * request always resolves the same way regardless of how the allowlist was
 * written. A transport that is not permitted is never even read.
 */
export function extractToken(
  req: IncomingMessage,
  options: TokenSourceOptions = {},
): ExtractedToken | null {
  const allow = options.allow ?? defaultAllow;
  const permitted = new Set(allow);

  for (const source of ALL_TOKEN_SOURCES) {
    if (!permitted.has(source)) continue;

    let token: string | null = null;
    switch (source) {
      case 'bearer':
        token = fromBearer(req);
        break;
      case 'cookie':
        token = fromCookie(req, options.cookieName ?? DEFAULT_COOKIE_NAME);
        break;
      case 'query':
        token = fromQuery(req, options.queryParam ?? DEFAULT_QUERY_PARAM);
        break;
      case 'header':
        token = fromHeader(req, options.headerName ?? DEFAULT_HEADER_NAME);
        break;
      case 'subprotocol':
        token = fromSubprotocol(req, options.subprotocolPrefix ?? DEFAULT_SUBPROTOCOL_PREFIX);
        break;
    }

    if (token) return { token, source };
  }

  return null;
}

/**
 * The server-wide allowlist, used when a caller passes no explicit `allow`.
 *
 * Set once at startup from `ServerOptions.tokenSources`, so a deployment can
 * widen or narrow every plugin's accepted transports in one place. A plugin that
 * reads its own configuration (as `oidc` does via `JWT_TOKEN_SOURCES`) still
 * overrides this for itself.
 */
let defaultAllow: readonly TokenSourceName[] = DEFAULT_TOKEN_SOURCES;

export function setDefaultTokenSources(allow: readonly TokenSourceName[]): void {
  defaultAllow = allow;
}

export function getDefaultTokenSources(): readonly TokenSourceName[] {
  return defaultAllow;
}

// ── WebSocket subprotocol negotiation ────────────────────────────────

/**
 * The subprotocol prefix the WebSocket handshake echoes back.
 *
 * Module-level because subprotocol selection happens inside `ws`'s handshake
 * callback, which has no access to per-request plugin configuration. Set once at
 * startup, exactly like the log prefix.
 */
let subprotocolPrefix = DEFAULT_SUBPROTOCOL_PREFIX;

export function setSubprotocolPrefix(prefix: string): void {
  subprotocolPrefix = prefix;
}

export function getSubprotocolPrefix(): string {
  return subprotocolPrefix;
}

/**
 * Choose the subprotocol to confirm in the handshake response.
 *
 * A browser that offers `Sec-WebSocket-Protocol` and gets no protocol back
 * **closes the connection immediately** — so sending the credential this way only
 * works if the server echoes it. The credential entry is preferred; anything else
 * offered falls through to the first entry so a genuine application subprotocol
 * still negotiates normally. `false` when nothing was offered, which tells `ws` to
 * omit the response header entirely.
 */
export function selectSubprotocol(protocols: Set<string> | string[]): string | false {
  const offered = Array.from(protocols);
  if (offered.length === 0) return false;
  return offered.find((p) => p.startsWith(subprotocolPrefix)) ?? offered[0];
}
