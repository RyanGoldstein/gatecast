import { globMatch } from './router.js';
import { logPrefix, logWarn } from './log.js';

/**
 * Path allow/deny filtering — a kill switch for parts of the proxy's surface.
 *
 * The point is to be able to take a path out of service by configuration alone,
 * without a code change or a redeploy of the thing behind it. That matters when a
 * route is known-broken or known-risky and the fix is not ready: turning it off is
 * a config edit, not a release.
 *
 * Patterns accept three shapes:
 *   - `/api`        — prefix. Matches `/api`, `/api/v1`, but not `/apiary`.
 *   - `/api/*.json` — glob. `*` matches within a segment, `**` across segments.
 *   - `/_/**`  — glob covering everything beneath a prefix.
 *
 * Any rule may be scoped to one route with `<route>:<pattern>`, naming the
 * handler that serves it:
 *
 *   - `/v1/metrics`         — every route
 *   - `metrics:/v1/metrics` — only requests the `metrics` handler serves
 *
 * Scoping matters because a path is not unique across backends. Where routing is
 * by host — three hostnames sharing one proxy, each with its own upstream — the
 * same path exists on all of them, and an unscoped rule hits all three.
 *
 * The prefix form is boundary-aware on purpose. A plain `startsWith` would make
 * `/api` also disable `/apiary`, which is the kind of surprise that gets noticed
 * only in production. A boundary is `/` or `.`, so `/_/client` covers
 * `/_/client.js` — the same endpoint under two spellings — while `/events`
 * still leaves `/eventsourcing` alone.
 */

export interface PathFilterOptions {
  /**
   * Paths the proxy will serve. When present, anything not matching is refused —
   * so this is a complete inventory of what the proxy answers, not an addition to
   * a default. Absent means "everything is allowed", which is the default.
   */
  allow?: string | readonly string[];
  /** Paths the proxy refuses. Evaluated after `allow`, and wins over it. */
  deny?: string | readonly string[];
  /** Status returned for a refused path. Default: 404. */
  status?: number;
}

export interface PathFilter {
  /**
   * Whether the proxy should serve this URL, considering unscoped rules only.
   *
   * Runs at the front door, before routing — which is the point, since a
   * disabled path should never be routed or authenticated. A route-scoped rule
   * cannot be evaluated here because the route is not known yet; see
   * `allowsForRoute`.
   */
  allows(url: string): boolean;
  /**
   * Whether a request already routed to `route` should be served.
   *
   * Evaluated after route resolution, so it sees only proxied traffic — which is
   * correct: a control endpoint has no route, so no route-scoped rule should
   * ever apply to one.
   */
  allowsForRoute(url: string, route: string | undefined): boolean;
  /** True when any route-scoped deny rule exists, so callers can skip the check. */
  readonly hasScopedRules: boolean;
  /** Status to answer a refused request with. */
  readonly status: number;
  /** True when any rule is configured — lets callers skip the check entirely. */
  readonly active: boolean;
  /** Human-readable summary for the startup log. */
  describe(): string;
  readonly allowRules: readonly string[];
  readonly denyRules: readonly string[];
}

/** Normalise a `string | string[] | undefined` option into a clean array. */
function toRules(value: string | readonly string[] | undefined): string[] {
  if (value === undefined) return [];
  const list = Array.isArray(value) ? value : String(value).split(',');
  return list.map((rule) => String(rule).trim()).filter((rule) => rule.length > 0);
}

/** A rule, with the route it is scoped to when it carries one. */
export interface PathRule {
  /** Route name, or undefined for every route. */
  route?: string;
  /** The path pattern. */
  pattern: string;
  /** The rule as written, for messages. */
  source: string;
}

/**
 * Split `<route>:<pattern>` into its parts.
 *
 * Each entry carries its own scope rather than a scope applying to everything
 * after it. That costs a little repetition — `apm:/a,apm:/b` — and buys rules
 * that mean the same thing read in isolation, in any order, with no positional
 * state to track while scanning a list. It also leaves no question about how to
 * write an unscoped rule after a scoped one.
 *
 * A route name cannot contain `/`, which is what disambiguates a scope from a
 * path that merely contains a colon: `/a:b` is the path `/a:b`, while `apm:/a` is
 * the path `/a` on the `apm` route.
 */
export function parsePathRule(rule: string): PathRule {
  const colon = rule.indexOf(':');
  if (colon <= 0) return { pattern: rule, source: rule };

  const candidate = rule.slice(0, colon);
  if (candidate.includes('/') || candidate.includes('*')) return { pattern: rule, source: rule };

  const pattern = rule.slice(colon + 1);
  if (pattern.length === 0) return { pattern: rule, source: rule };
  return { route: candidate, pattern, source: rule };
}

/** Parse a whole option into rules. */
export function parsePathRules(value: string | readonly string[] | undefined): PathRule[] {
  return toRules(value).map(parsePathRule);
}

/** Does this rule apply to a request for `route`? */
export function ruleAppliesTo(rule: PathRule, route: string | undefined): boolean {
  return rule.route === undefined || rule.route === route;
}

/**
 * Combine rule lists from several sources into one, in order, without duplicates.
 *
 * This is what lets code and configuration both contribute. A rule set is never
 * replaced by a later source — `startServer({ denyPaths })` states a permanent,
 * reviewed baseline, and `DENY_PATHS` adds to it at runtime, so neither silently
 * cancels the other.
 *
 * Worth being precise about what that guarantees, because the two kinds of list
 * compose in opposite directions:
 *
 *   - `deny` and `authPaths` are restrictions, so a union is *more* restrictive.
 *     A baseline set in code cannot be loosened from configuration. That is the
 *     property you want for anything security-shaped.
 *   - `allow` and `publicPaths` are permissions, so a union is *more* permissive.
 *     Configuration can widen an allow list a deployment set in code.
 *
 * If a rule must be impossible to relax at runtime, express it as a `deny` or an
 * `authPaths` entry rather than by narrowing `allow`.
 */
export function mergeRules(
  ...sources: Array<string | readonly string[] | undefined>
): string[] {
  const seen = new Set<string>();
  const merged: string[] = [];
  for (const source of sources) {
    for (const rule of toRules(source)) {
      if (seen.has(rule)) continue;
      seen.add(rule);
      merged.push(rule);
    }
  }
  return merged;
}

/** Strip the query string and fragment — rules match the path, not its arguments. */
/**
 * A request target with `prefix` removed, for the backend (`stripPrefix`).
 *
 * Boundary-aware, as every other path rule here: `/api` strips `/api`,
 * `/api/…` and `/api?…`, never `/apiary`. The result is always a path (`/`
 * when nothing is left). A trailing `/` on the prefix is ignored, so `/api/`
 * and `/api` mean the same; an empty prefix (or `/`) strips nothing.
 * ⇄ Rust `gatecast_core::paths::strip_path_prefix`.
 */
export function stripPathPrefix(target: string, prefix: string): string {
  const base = prefix.endsWith('/') ? prefix.slice(0, -1) : prefix;
  if (!base || !target.startsWith(base)) return target;
  const rest = target.slice(base.length);
  if (rest === '') return '/';
  if (rest.startsWith('/')) return rest;
  if (rest.startsWith('?')) return `/${rest}`;
  return target;
}

export function pathOf(url: string): string {
  const cut = url.search(/[?#]/);
  return cut === -1 ? url : url.slice(0, cut);
}

/**
 * Test one rule against a path.
 *
 * A rule containing `*` is a glob; anything else is a segment-aware prefix.
 */
export function matchesPathRule(rule: string, path: string): boolean {
  if (rule === '*' || rule === '/**') return true;
  if (rule.includes('*')) return globMatch(rule, path);
  if (path === rule) return true;

  // A rule written with a trailing slash only ever means "beneath this".
  if (rule.endsWith('/')) return path.startsWith(rule);

  if (!path.startsWith(rule)) return false;

  // The character that follows decides whether this is the same resource or a
  // different one that merely shares a spelling. `/` is the obvious boundary;
  // `.` matters because the proxy serves `/_/client` and
  // `/_/client.js` as one endpoint, and a kill switch that blocked only
  // one of them would look like it worked while leaving the path reachable.
  const next = path[rule.length];
  return next === '/' || next === '.';
}

/**
 * Build a path filter.
 *
 * Deny beats allow. That ordering is deliberate: a deny rule is the thing someone
 * reaches for in a hurry to take a path out of service, and it must not be
 * silently overridden by a broader allow rule written weeks earlier.
 */
export function createPathFilter(options: PathFilterOptions = {}): PathFilter {
  const allowParsed = parsePathRules(options.allow);
  const denyParsed = parsePathRules(options.deny);
  const status = options.status ?? 404;

  // An allow list is a complete inventory evaluated at the front door, before any
  // route is known — so a route-scoped entry could never take effect. Failing
  // is better than accepting a rule that silently does nothing.
  const scopedAllow = allowParsed.filter((rule) => rule.route !== undefined);
  if (scopedAllow.length > 0) {
    throw new Error(
      `ALLOW_PATHS cannot be scoped to a route (${scopedAllow.map((r) => `"${r.source}"`).join(', ')}). ` +
        `The allow list is evaluated before routing, so the route is not yet known. ` +
        `Use an unscoped allow rule, and a route-scoped DENY_PATHS entry to narrow it.`,
    );
  }

  const allowRules = allowParsed.map((rule) => rule.pattern);
  const unscopedDeny = denyParsed.filter((rule) => rule.route === undefined);
  const scopedDeny = denyParsed.filter((rule) => rule.route !== undefined);
  const denyRules = denyParsed.map((rule) => rule.source);
  const active = allowRules.length > 0 || denyParsed.length > 0;

  return {
    status,
    active,
    allowRules,
    denyRules,
    hasScopedRules: scopedDeny.length > 0,

    allows(url: string): boolean {
      if (!active) return true;
      const path = pathOf(url);

      if (unscopedDeny.some((rule) => matchesPathRule(rule.pattern, path))) return false;
      if (allowRules.length === 0) return true;
      return allowRules.some((rule) => matchesPathRule(rule, path));
    },

    allowsForRoute(url: string, route: string | undefined): boolean {
      if (scopedDeny.length === 0) return true;
      const path = pathOf(url);
      return !scopedDeny.some(
        (rule) => ruleAppliesTo(rule, route) && matchesPathRule(rule.pattern, path),
      );
    },

    describe(): string {
      const parts: string[] = [];
      if (allowRules.length > 0) parts.push(`allow=[${allowRules.join(', ')}]`);
      if (denyRules.length > 0) parts.push(`deny=[${denyRules.join(', ')}]`);
      return parts.length > 0 ? parts.join(' ') : 'no path restrictions';
    },
  };
}


/**
 * Warn when an allow list would lock out the proxy's own control endpoints.
 *
 * `allow` is a complete inventory, so forgetting the control prefix silently
 * breaks callbacks, publishes and the browser client — and the symptom (404 on
 * `/_/...`) looks nothing like the cause.
 */
export function warnIfControlPathsExcluded(
  filter: PathFilter,
  controlPrefixes: readonly string[],
): void {
  if (filter.allowRules.length === 0) return;

  const locked = controlPrefixes.filter((prefix) => !filter.allows(`${prefix}/callback/x/y`));
  if (locked.length === 0) return;

  logWarn(
    `${logPrefix()}: ALLOW_PATHS does not cover the control endpoints ${locked.join(', ')} — ` +
      `callbacks, publishes and the browser client will return ${filter.status}. ` +
      `Add "${locked[0]}/**" if that is not intended.`,
  );
}


// ── Authentication by path ───────────────────────────────────────────

/**
 * Which paths must authenticate, decided by configuration rather than by code.
 *
 * A route already declares its own `auth`, which is the right place for a rule
 * that is a property of the route. This is for the other case: a rule that is a
 * property of the *deployment* — "everything under /admin needs a login here,
 * whatever the handlers say" — and one you may need to change without a release.
 */
export interface AuthPathOptions {
  /** Paths that must authenticate. Overrides a route's own `auth: false`. */
  require?: string | readonly string[];
  /** Paths exempt from the server-wide default. Does not override `require`. */
  public?: string | readonly string[];
}

/** What the path policy says about one request. `undefined` = no opinion. */
export type AuthPathVerdict = 'require' | 'public' | undefined;

export interface AuthPathPolicy {
  /** True when any rule is configured. */
  readonly active: boolean;
  /**
   * The policy's verdict for a URL.
   * `route` is the upstream the request resolved to; a rule scoped to a
   * different route does not apply. Control endpoints pass `undefined`, so
   * only unscoped rules reach them.
   */
  decide(url: string, route?: string): AuthPathVerdict;
  describe(): string;
  readonly requireRules: readonly string[];
  readonly publicRules: readonly string[];
}

/**
 * Build the path-based authentication policy.
 *
 * `require` beats `public`, for the same reason `deny` beats `allow`: the
 * restrictive rule is the one someone adds under pressure, and it must not be
 * quietly cancelled by a broader permissive rule written earlier.
 */
export function createAuthPathPolicy(options: AuthPathOptions = {}): AuthPathPolicy {
  const requireParsed = parsePathRules(options.require);
  const publicParsed = parsePathRules(options.public);
  const requireRules = requireParsed.map((rule) => rule.source);
  const publicRules = publicParsed.map((rule) => rule.source);
  const active = requireParsed.length > 0 || publicParsed.length > 0;

  const matches = (rules: readonly PathRule[], path: string, route: string | undefined) =>
    rules.some((rule) => ruleAppliesTo(rule, route) && matchesPathRule(rule.pattern, path));

  return {
    active,
    requireRules,
    publicRules,

    decide(url: string, route?: string): AuthPathVerdict {
      if (!active) return undefined;
      const path = pathOf(url);
      if (matches(requireParsed, path, route)) return 'require';
      if (matches(publicParsed, path, route)) return 'public';
      return undefined;
    },

    describe(): string {
      const parts: string[] = [];
      if (requireRules.length > 0) parts.push(`require=[${requireRules.join(', ')}]`);
      if (publicRules.length > 0) parts.push(`public=[${publicRules.join(', ')}]`);
      return parts.length > 0 ? parts.join(' ') : 'no path-based auth rules';
    },
  };
}

