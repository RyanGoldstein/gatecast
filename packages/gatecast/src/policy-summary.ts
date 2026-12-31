import type { HeaderMatcher, RouteHandler, RouteMatch, ShouldHandle } from './hooks.js';
import { describeEngine } from './engine.js';
import { describeTls } from './tls.js';
import { describeTelemetry } from './telemetry.js';
import type { TlsOptions } from './tls.js';
import { methodsOf, type AuthSelector } from './auth/registry.js';
import { describeNative } from './native.js';
import type { EngineResolution } from './engine.js';
import type { LoadedHandler } from './router.js';
import type { AuthPathPolicy, PathFilter } from './paths.js';
import type { OriginPolicy } from './origins.js';
import type { ResolvedSurface } from './surfaces.js';
import { logPrefix, logInfo } from './log.js';
import { messagingEnabled } from './by-reference-rules.js';

/**
 * A one-shot report, at startup, of what the proxy will and will not serve.
 *
 * The problem it solves is that the answer is assembled from three places — the
 * server-wide `auth` option, each handler's own `auth`, and path rules that arrive
 * as environment variables — and no one of them tells you the outcome. "Why is
 * this route open?" or "why is this 403?" otherwise means cross-referencing a
 * config Secret against a source file against a startup option, usually during an
 * incident.
 *
 * The summary is deliberately honest about its own limits. Path rules are matched
 * per request URL, and a route may match many URLs, so the per-route column states
 * what the *route* declares and the path rules are reported separately as
 * overrides. Pretending to a single fully-resolved answer per route would be
 * neater and wrong.
 */

export interface PolicySummaryInput {
  /** Loaded route handlers, with filenames. Empty for programmatic hooks. */
  routes: readonly LoadedHandler[];
  /** True when hooks were supplied in code rather than loaded from a directory. */
  programmaticHooks: boolean;
  /** The programmatic route's own settings, when `programmaticHooks`. */
  hooks?: { auth?: AuthSelector | false; messaging?: boolean };
  /**
   * Where a shared surface is served, when not `:proxyPort` — an attached
   * gateway is served on the app's server (its port, once it listens).
   */
  sharedOn?: string;
  /** Server-wide auth plugin name, if any. */
  defaultAuth?: string;
  /** Auth plugin names that were discovered. */
  availableAuth: readonly string[];
  authPaths: AuthPathPolicy;
  pathFilter: PathFilter;
  /** Origin allowlist for the credential-bearing control endpoints. */
  originPolicy?: OriginPolicy;
  /**
   * Which of the two transport-wrapping hooks the consumer supplied.
   *
   * Reported because they change what the active transport does while being
   * invisible everywhere else: they live in the consumer's `startServer` call,
   * not in config, and before 3.0.0 they displaced the transport silently.
   */
  transportHooks?: { onPublish?: boolean; decodePublishMessage?: boolean };
  /**
   * Whether a pub-sub transport is in use. `false`: nothing crosses instances,
   * so no surface hosting "publish" is expected and not warned about.
   * Omitted: unknown, and the warning stays.
   */
  pubsub?: boolean;
  /** Which implementation each pipeline stage resolved to. */
  engine?: EngineResolution;
  /** TLS termination, when the proxy does it rather than the load balancer. */
  tls?: TlsOptions;
  /** Resolved surfaces. */
  surfaces: readonly ResolvedSurface[];
  /** The port serving proxied traffic. */
  proxyPort: number;
}

/** Render a `shouldHandle` predicate compactly enough for one log line. */
export function describeShouldHandle(shouldHandle: ShouldHandle): string {
  if (typeof shouldHandle === 'function') return '<predicate>';
  if (shouldHandle instanceof RegExp) return `path ${String(shouldHandle)}`;
  if (typeof shouldHandle === 'string') return `path ${shouldHandle}`;
  if (Array.isArray(shouldHandle)) {
    return (shouldHandle as readonly RouteMatch[]).map((entry) => {
      const parts: string[] = [];
      if (entry.host !== undefined) parts.push(`host=${entry.host instanceof RegExp ? String(entry.host) : entry.host}`);
      if (entry.path !== undefined) parts.push(`path ${String(entry.path)}`);
      if (entry.headers) parts.push(describeShouldHandle(entry.headers));
      if (entry.stripPrefix) parts.push(`(strips ${entry.stripPrefix})`);
      return parts.join(' ');
    }).join(' | ');
  }
  const parts = Object.entries(shouldHandle as HeaderMatcher).map(
    ([name, value]) => `${name}=${value instanceof RegExp ? String(value) : value}`,
  );
  return parts.join(' ');
}

/** What a route declares about authentication, before any path override. */
export function describeRouteAuth(handler: RouteHandler, defaultAuth?: string): string {
  if (handler.auth === false) return 'NONE (route sets auth: false)';
  if (typeof handler.auth === 'string') return handler.auth;
  if (Array.isArray(handler.auth)) return `${handler.auth.join(' or ')} (first match wins)`;
  if (handler.auth && typeof handler.auth === 'object' && 'methods' in handler.auth) {
    const spec = handler.auth as { methods: readonly string[]; required?: boolean };
    const how = spec.methods.join(' or ') || 'none';
    // Spelled out, because "optional" is the setting most likely to be
    // misread as a boundary when it is only attribution.
    return spec.required === false
      ? `${how} — OPTIONAL (anonymous callers are admitted)`
      : `${how} (first match wins)`;
  }
  if (defaultAuth) return `${defaultAuth} (server default)`;
  return 'NONE (no default configured)';
}

/** Pad without letting an over-long value break the column. */
function pad(value: string, width: number): string {
  return value.length >= width ? value : value + ' '.repeat(width - value.length);
}

/**
 * Everything the summary says, as plain data: no handlers, no predicates, no
 * runtime probes. Both runtimes render it with the same function —
 * `describePolicyData` here, `gatecast_core::policy_summary::describe_policy` in
 * Rust — held to `test/fixtures/policy-summary.json`. What differs per runtime
 * is only how the data is gathered (`summaryData` here; `gatecast-server` in
 * Rust).
 */
export interface PolicySummaryData {
  /** Loaded routes, in match order. Empty for programmatic hooks. */
  routes: Array<{
    /** Where the route is declared: its file (TypeScript), its name (Rust). */
    file: string;
    /** What it matches, as `describeShouldHandle` renders it. */
    matches: string;
    /** What it declares about authentication, as `describeRouteAuth` renders it. */
    auth: string;
    /** Brokers WebSocket and SSE. */
    messaging: boolean;
    /** Reachable only by callers its `matchPrincipal` admits. */
    matchedOnCaller: boolean;
  }>;
  /** Present when hooks were supplied in code: the route's auth (rendered) and messaging. */
  programmatic?: { auth: string; messaging: boolean };
  /** Server-wide auth plugin name, if any. */
  defaultAuth?: string;
  /** Auth plugin names that were discovered. */
  availableAuth: string[];
  /** Whether anything at all authenticates (the headline warning when not). */
  anyAuth: boolean;
  /** Path-based auth rules, when any are configured. */
  authPaths?: { describe: string; hasRequire: boolean };
  /** The path filter, when any rule is configured. */
  pathFilter?: { describe: string; status: number; scoped: boolean };
  /** The origin allowlist, when active. `star`: it lists `*`. */
  origin?: { describe: string; star: boolean };
  /** Lines describing the runtime (engine, TLS, telemetry, native addon), printed as given. */
  runtimeLines: string[];
  surfaces: Array<{
    name: string;
    /** `:<port>`, or `<where> (shared)`. */
    where: string;
    prefix: string;
    /** Sorted. */
    endpoints: string[];
    proxy: boolean;
    trusted: boolean;
    /** The surface's auth, rendered; absent when it has none. */
    auth?: string;
  }>;
  /** Supplied transport-wrapping hooks, as `publish → onPublish` etc. */
  transportHooks: string[];
  /**
   * The first surface hosting "publish", or null when none does. `open`: it
   * neither authenticates nor is trusted; `refusedByFilter`: the path filter
   * refuses `<prefix>/publish`.
   */
  publish: null | { surface: string; prefix: string; open: boolean; refusedByFilter: boolean; filterStatus: number };
  /** Whether a pub-sub transport is in use; omitted when unknown. */
  /**
   * Replaces the "messaging: none" line's explanation, for a runtime where no
   * messaging means something else (Rust `gatecast-server` with no routes
   * decides nothing). TypeScript never sets it.
   */
  messagingNone?: string;
  pubsub?: boolean;
}

/**
 * Gather the summary's data from the running server's objects — everything
 * runtime-specific happens here, so `describePolicyData` is a pure function both
 * runtimes share.
 */
export function summaryData(input: PolicySummaryInput): PolicySummaryData {
  const own = input.hooks?.auth;
  const runtimeLines: string[] = [];
  if (input.engine) runtimeLines.push(...describeEngine(input.engine));
  // Always printed, both ways round: "who holds the certificate" is the first
  // question asked when a scheme or a client certificate misbehaves.
  runtimeLines.push(describeTls(input.tls));
  // Printed unconditionally, like the TLS line and for the same reason: whether
  // telemetry is reaching anywhere is invisible from inside the process, and
  // "the dashboard is empty" is the moment someone reads this summary.
  runtimeLines.push(...describeTelemetry());
  const nativeLine = describeNative();
  if (nativeLine) runtimeLines.push(nativeLine);

  const publishSurface = input.surfaces.find((s) => s.endpoints.has('publish'));

  const data: PolicySummaryData = {
    routes: input.routes.map(({ file, handler }) => ({
      file,
      matches: describeShouldHandle(handler.shouldHandle),
      auth: describeRouteAuth(handler, input.defaultAuth),
      messaging: messagingEnabled(handler.messaging),
      matchedOnCaller: handler.matchPrincipal !== undefined,
    })),
    availableAuth: [...input.availableAuth],
    anyAuth:
      Boolean(input.defaultAuth) ||
      input.authPaths.requireRules.length > 0 ||
      input.routes.some((entry) => methodsOf(entry.handler.auth as AuthSelector).length > 0) ||
      (input.programmaticHooks && own !== undefined && own !== false && methodsOf(own).length > 0),
    runtimeLines,
    surfaces: input.surfaces.map((surface) => ({
      name: surface.name,
      where: surface.dedicated ? `:${surface.port}` : `${input.sharedOn ?? `:${surface.port}`} (shared)`,
      prefix: surface.prefix,
      endpoints: [...surface.endpoints].sort(),
      proxy: Boolean(surface.proxy),
      trusted: Boolean(surface.trusted),
      ...(surface.auth === undefined || surface.auth === false ? {} : { auth: `${surface.auth as string}` }),
    })),
    transportHooks: [
      input.transportHooks?.onPublish ? 'publish → onPublish' : '',
      input.transportHooks?.decodePublishMessage ? 'decode → decodePublishMessage' : '',
    ].filter(Boolean),
    publish: publishSurface
      ? {
          surface: publishSurface.name,
          prefix: publishSurface.prefix,
          open: !publishSurface.auth && !publishSurface.trusted,
          // A deny covering the endpoint is the guard a deployment chose (fd-proxy
          // denies it on its public surface).
          refusedByFilter: !input.pathFilter.allows(`${publishSurface.prefix}/publish/probe`),
          filterStatus: input.pathFilter.status,
        }
      : null,
  };
  if (input.programmaticHooks) {
    data.programmatic = {
      auth: own === false ? 'NONE (the route sets auth: false)'
        : own !== undefined && methodsOf(own).length > 0 ? methodsOf(own).join(' | ')
          : input.defaultAuth ?? 'NONE (no default configured)',
      messaging: input.hooks?.messaging === true,
    };
  }
  if (input.defaultAuth !== undefined) data.defaultAuth = input.defaultAuth;
  if (input.authPaths.active) {
    data.authPaths = { describe: input.authPaths.describe(), hasRequire: input.authPaths.requireRules.length > 0 };
  }
  if (input.pathFilter.active) {
    data.pathFilter = {
      describe: input.pathFilter.describe(),
      status: input.pathFilter.status,
      scoped: input.pathFilter.hasScopedRules,
    };
  }
  if (input.originPolicy?.active) {
    data.origin = { describe: input.originPolicy.describe(), star: input.originPolicy.rules.includes('*') };
  }
  if (input.pubsub !== undefined) data.pubsub = input.pubsub;
  return data;
}

/**
 * Build the summary as lines, so it can be asserted in tests rather than only
 * eyeballed in a terminal.
 */
export function describePolicy(input: PolicySummaryInput): string[] {
  return describePolicyData(summaryData(input));
}

/**
 * Render the summary's data as lines. Pure: the Rust twin
 * (`gatecast_core::policy_summary::describe_policy`) is held to the same
 * fixture, `test/fixtures/policy-summary.json`.
 */
export function describePolicyData(data: PolicySummaryData): string[] {
  const lines: string[] = ['effective policy:'];
  const fallback = data.defaultAuth ?? 'NONE (no default configured)';

  // ── Authentication per route ──────────────────────────────────────
  if (data.programmatic) {
    lines.push(`  routes: programmatic hooks — auth: ${data.programmatic.auth}`);
  } else if (data.routes.length === 0) {
    lines.push(
      '  routes: none loaded — every request falls through to the default route, ' +
        `auth: ${fallback}`,
    );
  } else {
    lines.push(`  routes (${data.routes.length}), in match order:`);
    const fileWidth = Math.max(...data.routes.map((entry) => entry.file.length));
    const matchWidth = Math.max(...data.routes.map((entry) => entry.matches.length));
    for (const entry of data.routes) {
      lines.push(
        `    ${pad(entry.file, fileWidth)}  ${pad(entry.matches, Math.min(matchWidth, 60))}  auth: ${entry.auth}`,
      );
    }
    // An unmatched request does not reach any of the rows above.
    lines.push(
      `    ${pad('(unmatched)', fileWidth)}  ${pad('anything else', Math.min(matchWidth, 60))}  auth: ${fallback}`,
    );
  }

  // ── Path-level overrides ──────────────────────────────────────────
  if (data.authPaths) {
    lines.push(`  path auth: ${data.authPaths.describe}`);
    if (data.authPaths.hasRequire) {
      lines.push('    (require overrides the auth column above, including auth: false)');
    }
    // Naming the reach is the point: the split is otherwise easy to misread as
    // covering every control endpoint, when publish/callback/client/worker are
    // governed by their surface's own `auth`.
    lines.push('    (applies to proxied traffic, SSE, WebSocket and /message;');
    lines.push('     other control endpoints use their surface\'s auth)');
  }

  // ── Path filter ───────────────────────────────────────────────────
  if (data.pathFilter) {
    lines.push(`  path filter: ${data.pathFilter.describe} → ${data.pathFilter.status}`);
    lines.push('    (applies to every surface and every endpoint)');
    if (data.pathFilter.scoped) {
      lines.push('    (backend-scoped rules apply after routing, so proxied traffic only)');
    }
  } else {
    lines.push('  path filter: none — every path is served');
  }

  // ── Origin allowlist ──────────────────────────────────────────────
  // Reported even when inactive. Its absence is the interesting state: it means
  // the only thing standing between a hostile page and a cookie-authenticated
  // WebSocket is the cookie's own SameSite attribute, which is set somewhere
  // else entirely and cannot be seen from here.
  if (data.origin) {
    lines.push(`  origin allowlist: ${data.origin.describe}`);
    lines.push('    (applies to SSE, WebSocket and /message; not to proxied traffic)');
    if (data.origin.star) {
      lines.push('    WARNING: "*" permits any origin — the allowlist enforces nothing');
    }
  } else {
    lines.push(
      '  origin allowlist: none — any origin may open SSE/WebSocket ' +
        '(cross-site protection rests on the session cookie\'s SameSite)',
    );
  }

  // ── Engine, TLS, telemetry, native addon ──────────────────────────
  lines.push(...data.runtimeLines);

  // Routes whose reachability depends on the caller: worth naming, because the
  // table above otherwise reads as though a URL picks a route on its own.
  const conditioned = data.routes.filter((entry) => entry.matchedOnCaller);
  if (conditioned.length > 0) {
    lines.push(`  matched on the caller: ${conditioned.map((e) => e.file).join(', ')}`);
    lines.push('    (these routes are reachable only by callers their condition admits,');
    lines.push('     so the route a URL reaches is not the same for everyone)');
  }

  // ── WebSocket eligibility ─────────────────────────────────────────
  // A separate question from the auth column, and worth its own line: a route
  // can be authenticated and still not broker, and a route can be public over
  // HTTP and must not therefore broker.
  const messaging = [
    ...data.routes.filter((entry) => entry.messaging).map((entry) => entry.file),
    ...(data.programmatic?.messaging ? ['programmatic hooks'] : []),
  ];
  lines.push(
    messaging.length > 0
      ? `  messaging (WebSocket + SSE): ${messaging.join(', ')}`
      : `  messaging (WebSocket + SSE): none — ${data.messagingNone ?? 'every connection attempt is refused with 404'}`,
  );

  // ── Surfaces ──────────────────────────────────────────────────────
  lines.push(`  surfaces (${data.surfaces.length}):`);
  const nameWidth = Math.max(...data.surfaces.map((s) => s.name.length), 4);
  for (const surface of data.surfaces) {
    const bits = [
      `${pad(surface.name, nameWidth)}  ${pad(surface.where, 16)}  ${pad(surface.prefix, 10)}`,
      surface.endpoints.length > 0 ? `endpoints: ${surface.endpoints.join(', ')}` : 'endpoints: none',
    ];
    if (surface.proxy) bits.push('proxy');
    if (surface.trusted) bits.push('TRUSTED');
    // The consequence, not the setting name — this is the line that matters when
    // someone is working out how exposed an endpoint is.
    bits.push(
      surface.auth === undefined
        ? surface.endpoints.length > 0
          ? 'auth: NONE'
          : ''
        : `auth: ${surface.auth}`,
    );
    lines.push(`    ${bits.filter(Boolean).join('  ')}`);
  }

  if (data.transportHooks.length > 0) {
    lines.push(`  transport hooks: ${data.transportHooks.join(', ')}`);
    lines.push(
      '    (each is handed the transport\'s own implementation as next(); not calling it',
    );
    lines.push('     replaces that operation entirely)');
  }

  const publish = data.publish;
  if (!publish) {
    // Without a transport there is no cross-instance delivery to arrive.
    if (data.pubsub !== false) lines.push('    WARNING: no surface hosts "publish" — cross-instance delivery cannot arrive');
  } else if (publish.open) {
    // A deny covering the endpoint is the guard a deployment chose (fd-proxy
    // denies it on its public surface): say that, not that anyone may publish.
    if (publish.refusedByFilter) {
      lines.push(
        `    note: "publish" is on surface "${publish.surface}", which is neither ` +
          `authenticated nor trusted, but the path filter refuses ${publish.prefix}/publish ` +
          `(${publish.filterStatus}) — nothing can publish there`,
      );
    } else {
      lines.push(
        `    WARNING: "publish" is on surface "${publish.surface}", which is neither ` +
          'authenticated nor trusted — any caller that can reach it may publish to any topic',
      );
    }
  }

  // ── The headline, when there is no authentication at all ──────────
  if (!data.anyAuth) {
    lines.push(
      `  WARNING: nothing is authenticated${
        data.availableAuth.length > 0
          ? ` (plugins available: ${data.availableAuth.join(', ')})`
          : ' and no auth plugins were discovered'
      }`,
    );
  }

  return lines;
}

/** Print the summary, one console line per entry so it survives log collection. */
export function logPolicy(input: PolicySummaryInput): void {
  const pfx = logPrefix();
  for (const line of describePolicy(input)) logInfo(`${pfx}: ${line}`);
}
