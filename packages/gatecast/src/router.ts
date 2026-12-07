import { IncomingMessage } from 'node:http';
import { readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { defaultHooks, hookMaskOf, RouteHandler, ShouldHandle, HeaderMatcher } from './hooks.js';
import { createPrincipalLookup, type PrincipalResolver } from './match-context.js';
import { activeEngine } from './engine.js';
import { hostMatchesAny } from './host.js';
import { globMatch } from './glob.js';
import { timeStageAsync } from './telemetry.js';
import { nativeBindings } from './native.js';
import { ResolvedRoute } from './proxy.js';
import { logPrefix, logInfo, logWarn } from './log.js';
import { routeTranscode } from './route-transcode.js';
import { routeGraphql } from './graphql/stage.js';
import { compileRouteOptions, routeOptions } from './route-options.js';


/**
 * Glob matching for the `router` stage, dispatched on the active engine.
 *
 * Internal on purpose. The exported `globMatch` below stays the JavaScript
 * implementation whatever the engine is, because it is public API and because
 * `paths.ts` and `origins.ts` call it — and those are NOT declared stages.
 * Silently swapping the implementation behind the deny-path and origin-allowlist
 * checks, on a flag named `router`, would be a surprise in exactly the two places
 * where surprises are least welcome. The two implementations are proven
 * equivalent across 45,000 differential cases, so this is about predictability,
 * not correctness.
 */
function routerGlob(pattern: string, value: string): boolean {
  if (activeEngine().router === 'native') {
    const native = nativeBindings();
    if (native) return native.globMatch(pattern, value);
  }
  return globMatch(pattern, value);
}

// Re-exported so existing importers (`paths.ts`, `origins.ts`, the package
// entry point) keep working unchanged.
export { globToRegex, globMatch, clearGlobCache } from './glob.js';


/**
 * Evaluate a `ShouldHandle` predicate against an incoming request.
 */
export async function matchRequest(
  shouldHandle: ShouldHandle,
  req: IncomingMessage,
): Promise<boolean> {
  const path = req.url ?? '/';

  // Function — delegate entirely
  if (typeof shouldHandle === 'function') {
    return shouldHandle(req);
  }

  // RegExp — test against path
  if (shouldHandle instanceof RegExp) {
    return shouldHandle.test(path);
  }

  // String — path prefix or glob
  if (typeof shouldHandle === 'string') {
    if (shouldHandle.includes('*')) {
      return routerGlob(shouldHandle, path);
    }
    return path.startsWith(shouldHandle);
  }

  // Object — header matcher (all entries must match)
  return matchHeaders(shouldHandle, req);
}

function matchHeaders(matcher: HeaderMatcher, req: IncomingMessage): boolean {
  for (const [name, expected] of Object.entries(matcher)) {
    const lower = name.toLowerCase();
    const actual = req.headers[lower];
    if (actual === undefined) return false;

    // Headers can be string or string[] — normalise to string
    const headerValue = Array.isArray(actual) ? actual.join(', ') : actual;

    // ⚠ `host` gets HOST semantics: anchored, label-aware, port-tolerant and
    // case-insensitive, matching `gatecast_core::host::HostPattern` exactly. Matching
    // it as an ordinary glob would make `apm.cloud.example.com:443` miss a
    // pattern that Rust matches — a request routing differently depending on
    // which engine is running, which is a routing bypass wearing a performance
    // knob's clothing. `test/conformance/host.conformance.test.ts` compares the
    // two over a corpus.
    if (lower === 'host') {
      const patterns = Array.isArray(expected)
        ? (expected as readonly string[])
        : typeof expected === 'string'
          ? [expected]
          : undefined;
      if (patterns) {
        if (!hostMatchesAny(patterns, headerValue)) return false;
        continue;
      }
      // A RegExp host still works, and still carries the anchoring hazard it
      // always did — see `host.ts`. Kept so existing routes keep matching.
      if (!(expected as RegExp).test(headerValue)) return false;
      continue;
    }

    if (expected instanceof RegExp) {
      if (!expected.test(headerValue)) return false;
    } else if (Array.isArray(expected)) {
      // Any-of, for consistency with `host`.
      const patterns = expected as readonly string[];
      if (!patterns.some((pattern) => routerGlob(pattern, headerValue))) return false;
    } else {
      // Glob string match
      if (!routerGlob(expected as string, headerValue)) return false;
    }
  }
  return true;
}

/**
 * Resolve a `RouteHandler` to a `ResolvedRoute`,
 * falling back to defaults for any omitted hooks and carrying the backend name.
 */
export function resolveRoute(handler: RouteHandler): ResolvedRoute {
  return {
    onAuthorize: handler.onAuthorize ?? defaultHooks.onAuthorize,
    onRequest: handler.onRequest ?? defaultHooks.onRequest,
    onResponse: handler.onResponse ?? defaultHooks.onResponse,
    onMessage: handler.onMessage,
    onConnected: handler.onConnected,
    onDisconnected: handler.onDisconnected,
    // ⚠ Was missing: a route loaded from a handler file had its topic
    // authorization DROPPED, so every subscribe and publish on it was allowed
    // (programmatic `hooks` routes, which skip this function, were unaffected).
    onTopicAuth: handler.onTopicAuth,
    backend: handler.backend,
    disconnectDelay: handler.disconnectDelay,
    auth: handler.auth,
    messaging: handler.messaging,
    name: handler.name,
    authConfig: handler.authConfig,
    engine: handler.engine,
    pubsub: handler.pubsub,
    rpc: handler.rpc,
    transcode: routeTranscode(handler),
    graphql: handler.graphql,
    graphqlGuard: routeGraphql(handler),
    protocols: handler.protocols,
    // ⚠ Carried here or dropped: a route resolved without it is open to every
    // address it was meant to refuse (this is where onTopicAuth was lost).
    // Compiled once per handler (counters persist); here only if start-up did not.
    ...compiledOptions(handler),
    replay: handler.replay,
    // Computed HERE, from the raw handler — the fields above have already had
    // defaultHooks substituted in, so declared-vs-default is not recoverable
    // downstream.
    hookMask: hookMaskOf(handler),
  };
}

/**
 * Create a route resolver from a list of route handlers.
 * Returns a function that, given a request, returns the `ResolvedRoute`
 * for the first matching handler — or `defaultHooks` if none match.
 */
export function createRouter(
  handlers: RouteHandler[],
  /** Route for a request nothing matched. Omit to fall through to `defaultHooks`. */
  fallback?: RouteHandler,
  /** Authenticates a candidate's caller, for routes that condition on claims. */
  resolvePrincipal?: PrincipalResolver,
): (req: IncomingMessage) => Promise<ResolvedRoute> {
  // Whether ANY route conditions on identity decides whether phase 2 exists at
  // all. Known once, at construction, so the common deployment pays nothing.
  const anyClaims = handlers.some((handler) => handler.matchPrincipal !== undefined);

  return async (req: IncomingMessage): Promise<ResolvedRoute> =>
    // Timed HERE, at the whole-stage boundary, and deliberately NOT around
    // `routerGlob`. A single glob match is ~19ns; a `performance.now()` pair
    // costs more than the work it would measure, so timing the inner call would
    // report mostly its own overhead and slow the hot path to do it. This runs
    // once per request and covers every pattern the request had to be tried
    // against — which is the number that grows as routes are added.
    timeStageAsync('router', activeEngine().router, async () => {
      // ── Phase 1: what the request carries in itself ──────────────────
      // No identity, so no cost and no cycle. May admit several candidates.
      if (!anyClaims) {
        // Fast path, byte-for-byte the pre-3.0 behaviour.
        for (const handler of handlers) {
          if (await matchRequest(handler.shouldHandle, req)) return resolveRoute(handler);
        }
        return fallback ? resolveRoute(fallback) : defaultHooks;
      }

      const candidates: RouteHandler[] = [];
      for (const handler of handlers) {
        if (await matchRequest(handler.shouldHandle, req)) {
          // A candidate with no claim condition accepts anyone phase 1 admitted,
          // so nothing after it can be reached and there is no point resolving
          // identity for the rest. Stop here — this is also why a
          // claim-conditioned route must be ordered BEFORE its catch-all.
          if (handler.matchPrincipal === undefined) {
            if (candidates.length === 0) return resolveRoute(handler);
            candidates.push(handler);
            break;
          }
          candidates.push(handler);
        }
      }
      if (candidates.length === 0) return fallback ? resolveRoute(fallback) : defaultHooks;

      // ── Phase 2: who is asking ───────────────────────────────────────
      // Each candidate is authenticated with ITS OWN scheme, memoised per
      // scheme, so two routes naming `oidc` verify once between them.
      const principalFor = createPrincipalLookup(req, resolvePrincipal);
      for (const handler of candidates) {
        if (handler.matchPrincipal === undefined) return resolveRoute(handler);
        try {
          if (await handler.matchPrincipal(await principalFor(handler.auth, handler.authConfig))) {
            return resolveRoute(handler);
          }
        } catch {
          // A condition that throws is "not this route" — it must not decide the
          // request for every route behind it.
        }
      }
      return fallback ? resolveRoute(fallback) : defaultHooks;
    });
}

/** A route handler together with the file it came from. */
export interface LoadedHandler {
  /** Filename within the handlers directory, e.g. `messages.js`. */
  file: string;
  handler: RouteHandler;
}

/**
 * Load handler modules from a directory, keeping the filename with each.
 *
 * The filename is what makes a startup policy summary actionable: knowing a route
 * is unauthenticated is only half an answer if you still have to work out which
 * file declares it.
 */
export async function loadHandlerEntries(dir: string, prefix?: string): Promise<LoadedHandler[]> {
  const pfx = prefix ?? logPrefix();
  let files: string[];
  try {
    files = await readdir(dir);
  } catch {
    // Directory doesn't exist — no handlers
    return [];
  }

  const entries: LoadedHandler[] = [];
  for (const file of files.sort()) {
    if (!file.endsWith('.js')) continue;
    const modulePath = join(dir, file);
    const mod = await import(modulePath);
    const handler: RouteHandler = mod.default;
    if (!handler || handler.shouldHandle === undefined) {
      logWarn(`${pfx}: skipping ${file} — no default export with shouldHandle`);
      continue;
    }
    // Default the name from the file so `DENY_PATHS=messages:/x` works without
    // every handler declaring one.
    if (handler.name === undefined) handler.name = file.replace(/\.[^.]+$/, '');
    logInfo(`${pfx}: loaded handler ${file}`);
    entries.push({ file, handler });
  }

  // Stable sort: prioritized handlers first (ascending), then unprioritized in alphabetical order
  entries.sort((a, b) => {
    const ap = a.handler.priority;
    const bp = b.handler.priority;
    if (ap !== undefined && bp !== undefined) return ap - bp;
    if (ap !== undefined) return -1;
    if (bp !== undefined) return 1;
    return 0; // preserve alphabetical order from files.sort()
  });

  return entries;
}

/**
 * Dynamically load all handler modules from a directory.
 * Each `.js` file must default-export a `RouteHandler`.
 */
export async function loadHandlers(dir: string, prefix?: string): Promise<RouteHandler[]> {
  return (await loadHandlerEntries(dir, prefix)).map((entry) => entry.handler);
}

/** A handler's IP lists, caps and session, as the resolved route carries them. */
function compiledOptions(handler: RouteHandler): { ipList?: import('./ip-list.js').IpList; connectionCaps?: import('./rate-limit-core.js').ConnectionCaps; handoff?: import('./session.js').ResolvedSession; cors?: import('./cors-core.js').CorsPolicy } {
  const options = routeOptions(handler) ?? compileRouteOptions(handler.name ?? '?', handler);
  return { ipList: options.ipList, connectionCaps: options.caps, handoff: options.session, cors: options.cors };
}
