/**
 * The site — the web origins a deployment's browsers load from — and the
 * route presets built on it (`docs/SESSION.md`, "One session for many
 * routes"):
 *
 * - `browser`: a browser-facing route. A credential REQUIRED by every method
 *   configured (the session cookie, `oidc` when there is one), CORS for the
 *   site's origins with credentials, and the shared session accepted.
 * - `sessionMint`: the route that mints on the site's hosts — only
 *   `<prefix>/session`, everything else 404 and never forwarded, a per-IP rate
 *   limit, the shared session's `mint`.
 * - `mount`: also reach the route under a path on the site's hosts, the
 *   prefix stripped.
 * - `session: 'accept' | 'mint' | 'both'`: the server's `session`, shared.
 *
 * The decisions are Rust's `gatecast_core::site` too (held to
 * `test/fixtures/site.json`); `gatecast-server` expands the same presets
 * from its JSON (`gatecast_proxy::site`).
 */
import type { AuthSelector } from './auth/registry.js';
import type { RouteHandler, RouteMatch, ShouldHandle } from './hooks.js';
import type { SessionOptions } from './session.js';

/** The site's origins, checked, and their hostnames. ⇄ Rust `gatecast_core::site::Site`. */
export interface Site {
  readonly origins: readonly string[];
  readonly hostnames: readonly string[];
}

/** `site` on `startServer`: the origins browsers load the deployment's pages from. */
export interface SiteOptions {
  /** `https://host[:port]` origins, exactly as a browser sends `Origin`. */
  origins: readonly string[];
}

const LABEL = /^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?$/;

function dnsHost(host: string): boolean {
  return host !== '' && host.length <= 253 && host.split('.').every((label) => label.length <= 63 && LABEL.test(label));
}

/**
 * Check an origin list strictly: each an `https://` origin exactly as a
 * browser sends it — a lowercase DNS name or IPv4 address, an optional port
 * (no leading zero, 1–65535, never the default 443), nothing else (no path,
 * no trailing `/`, no user, no query). `what` names the list in the error.
 * ⇄ Rust `site_origins`.
 */
export function siteOrigins(origins: readonly string[], what = 'site.origins'): Site {
  if (!Array.isArray(origins) || origins.length === 0) throw new Error(`${what}: no origins`);
  const hostnames: string[] = [];
  for (const origin of origins) {
    const bad = () => new Error(`${what}: ${JSON.stringify(origin)} is not an https origin`);
    if (typeof origin !== 'string' || !origin.startsWith('https://')) throw bad();
    const rest = origin.slice('https://'.length);
    const colon = rest.lastIndexOf(':');
    const host = colon < 0 ? rest : rest.slice(0, colon);
    const port = colon < 0 ? undefined : rest.slice(colon + 1);
    if (!dnsHost(host)) throw bad();
    if (port !== undefined) {
      const n = Number(port);
      if (!/^[1-9]\d*$/.test(port) || n > 65_535 || n === 443) throw bad();
    }
    if (!hostnames.includes(host)) hostnames.push(host);
  }
  return { origins: [...origins], hostnames };
}

/** Matches exactly these hosts (a port allowed), case-insensitive. */
export function hostPattern(hostnames: readonly string[]): RegExp {
  const escaped = hostnames.map((h) => h.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'));
  return new RegExp(`^(?:${escaped.join('|')})(?::\\d+)?$`, 'i');
}

/**
 * A browser-facing route's authentication: a credential REQUIRED by every
 * method configured — `signed` (the session cookie) when sessions are
 * accepted, `oidc` when it is configured — or `fallback` when neither is
 * (an error without one). ⇄ Rust `browser_auth`.
 */
export function browserAuth(signed: boolean, oidc: boolean, fallback?: AuthSelector): AuthSelector {
  const methods = [...(signed ? ['signed'] : []), ...(oidc ? ['oidc'] : [])];
  if (methods.length > 0) return { methods, required: true };
  if (fallback === undefined) throw new Error('browser: no credential method is configured (session.accept or oidc), and no fallbackAuth');
  return fallback;
}

/** The site's hostnames, then any `extra` not already there. ⇄ Rust `browser_cors_origins`. */
export function browserCorsOrigins(site: Site, extra: readonly string[] = []): string[] {
  const out = [...site.hostnames];
  for (const host of extra) if (!out.includes(host)) out.push(host);
  return out;
}

/** A `mount` path: one or more segments, no trailing `/`, no glob. ⇄ Rust `check_mount`. */
export function checkMount(mount: string): void {
  const ok = typeof mount === 'string' && mount.length > 1 && mount.startsWith('/') && !mount.endsWith('/') && !/[*?# ]/.test(mount) && !mount.includes('//');
  if (!ok) throw new Error(`mount: ${JSON.stringify(mount)} must be a path like /_/apm (no trailing /, no glob)`);
}

/** The per-IP rate limit of `sessionMint`. ⇄ Rust `MINT_RATE` / `MINT_BURST`. */
export const MINT_RATE = '30/min';
export const MINT_BURST = 10;

/** `browser` on a route. */
export type BrowserOption = true | {
  /** More hostnames whose `https://` origins may call it (CORS only: they do not hand sessions over). */
  origins?: readonly string[];
  /** The route's `auth` when no credential method is configured. Without it, that is a start-up error. */
  fallbackAuth?: AuthSelector;
};

/** `sessionMint` on a route. */
export type SessionMintPreset = true | { rate?: string; burst?: number };

/** What the presets are expanded against. */
export interface PresetContext {
  site?: Site;
  session?: SessionOptions;
  /** The `signed` method is configured (given, or derived from `session.accept`). */
  signed: boolean;
  /** The `oidc` method is configured (`authConfig.oidc.jwksUri`). */
  oidc: boolean;
}

/** A route's `shouldHandle` as list entries, for `mount`. */
function asEntries(should: ShouldHandle, name: string): RouteMatch[] {
  if (Array.isArray(should)) return [...(should as readonly RouteMatch[])];
  if (typeof should === 'string' || should instanceof RegExp) return [{ path: should }];
  if (typeof should === 'function') throw new Error(`route ${JSON.stringify(name)}: mount cannot extend a function shouldHandle`);
  const matcher = should as Record<string, unknown>;
  const keys = Object.keys(matcher);
  if (keys.length === 1 && keys[0].toLowerCase() === 'host') return [{ host: matcher[keys[0]] as RouteMatch['host'] }];
  return [{ headers: matcher as RouteMatch['headers'] }];
}

/** The server's shared session, as a route's (no host lists). */
function sharedSession(which: 'accept' | 'mint' | 'both', session: SessionOptions | undefined, name: string): NonNullable<RouteHandler['session']> {
  const want = (side: 'accept' | 'mint') => which === side || which === 'both';
  const out: { accept?: unknown; mint?: unknown } = {};
  for (const side of ['accept', 'mint'] as const) {
    if (!want(side)) continue;
    const shared = session?.[side];
    if (!shared) throw new Error(`route ${JSON.stringify(name)}: session ${JSON.stringify(which)} needs the server's session.${side}`);
    const { hosts: _hosts, ...rest } = shared as unknown as { hosts?: unknown } & Record<string, unknown>;
    out[side] = rest;
  }
  return out as NonNullable<RouteHandler['session']>;
}

/**
 * A route with its presets (`browser`, `sessionMint`, `mount`, a shared
 * `session`) expanded into the plain options they stand for. A route with
 * none is returned as it is. Throws, naming the route, on a preset its
 * context cannot serve (no `site`, no shared session) or one combined with
 * the options it sets.
 */
export function expandRoutePresets<T extends RouteHandler>(handler: T, context: PresetContext, fallbackName = 'route'): T {
  const name = handler.name ?? fallbackName;
  const where = (why: string) => new Error(`route ${JSON.stringify(name)}: ${why}`);
  const { browser, sessionMint, mount } = handler;
  const sessionRef = typeof handler.session === 'string' ? handler.session : undefined;
  if (browser === undefined && sessionMint === undefined && mount === undefined && sessionRef === undefined) return handler;
  const out: RouteHandler = { ...handler };
  delete out.browser;
  delete out.sessionMint;
  delete out.mount;
  const site = context.site;
  if (sessionRef !== undefined) {
    if (!['accept', 'mint', 'both'].includes(sessionRef)) throw where(`session ${JSON.stringify(sessionRef)}: 'accept', 'mint', 'both' or an object`);
    out.session = sharedSession(sessionRef as 'accept' | 'mint' | 'both', context.session, name);
  }
  if (browser !== undefined) {
    if (!site) throw where('browser needs the server\'s site (its origins)');
    if (handler.auth !== undefined || handler.cors !== undefined || handler.session !== undefined) throw where('browser sets auth, cors and session; set none of them beside it');
    const opts = browser === true ? {} : browser;
    try {
      out.auth = browserAuth(context.signed, context.oidc, opts.fallbackAuth);
    } catch (err) {
      throw where((err as Error).message);
    }
    out.cors = { origins: browserCorsOrigins(site, opts.origins ?? []), credentials: true, maxAge: 600 };
    if (context.session?.accept) out.session = sharedSession('accept', context.session, name);
  }
  if (sessionMint !== undefined) {
    if (!site) throw where('sessionMint needs the server\'s site (its origins)');
    if (!context.session?.mint) throw where('sessionMint needs the server\'s session.mint');
    for (const field of ['auth', 'session', 'allowPaths', 'backend'] as const) {
      if (handler[field] !== undefined) throw where(`sessionMint sets ${field}; do not set it beside it`);
    }
    const opts = sessionMint === true ? {} : sessionMint;
    out.shouldHandle = handler.shouldHandle ?? { host: site.hostnames };
    out.auth = false;
    out.messaging = false;
    out.session = sharedSession('mint', context.session, name);
    out.allowPaths = [];
    out.limits = {
      ...handler.limits,
      rate: [...(handler.limits?.rate ?? []), { name: 'mint', count: 'requests', key: 'ip', rate: opts.rate ?? MINT_RATE, burst: opts.burst ?? MINT_BURST }],
    };
  }
  if (mount !== undefined) {
    if (!site) throw where('mount needs the server\'s site (its origins)');
    try {
      checkMount(mount);
    } catch (err) {
      throw where((err as Error).message);
    }
    out.shouldHandle = [...asEntries(out.shouldHandle, name), { host: site.hostnames, path: mount, stripPrefix: mount }];
  }
  return out as T;
}
