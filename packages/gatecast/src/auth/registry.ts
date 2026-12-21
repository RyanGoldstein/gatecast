import type { IncomingMessage } from 'node:http';
import { dirname } from 'node:path';
import { logPrefix, logError, logInfo, logWarn } from '../log.js';
import { preferRefusal, type Refusal } from '../rejection-log.js';
import { debug } from '../debug.js';
import {
  loadPluginDirs,
  resolveBuiltinPluginDir,
  type LoadedPlugin,
} from '../plugins/loader.js';
import type { PluginLogger } from '../plugins/types.js';
import type {
  AnyAuthPlugin,
  AuthPluginContext,
  ConnectionMetadata,
  Principal,
} from './types.js';
import { LIFECYCLE_CONNECTION } from './connection.js';

/** Reject anything in an auth plugin directory that cannot authenticate. */
function validateAuthPlugin(candidate: unknown): string | null {
  if (candidate === null || typeof candidate !== 'object') {
    return 'no default export object';
  }
  if (typeof (candidate as AnyAuthPlugin).authenticate !== 'function') {
    return 'does not define authenticate()';
  }
  return null;
}

function pluginLogger(name: string): PluginLogger {
  const tag = () => `${logPrefix()} [auth:${name}]:`;
  return {
    info: (message, ...args) => logInfo(tag(), message, ...args),
    warn: (message, ...args) => logWarn(tag(), message, ...args),
    error: (message, ...args) => logError(tag(), message, ...args),
  };
}

/** How a route's `auth` setting is written: a plugin name, or `false` to skip. */
/**
 * How a route authenticates.
 *
 * **Which methods** and **whether authentication is required** are separate
 * settings, because they answer different questions. A route can offer several
 * ways to prove identity — a JWT for a browser, a client certificate for a
 * service — and can want an identity *when one is available* without refusing
 * callers who have none. Collapsing the two, as `auth: 'oidc'` alone did, makes
 * "attach a principal if you can" inexpressible.
 *
 * - `'oidc'` — that one method, required (the 2.x meaning, unchanged)
 * - `['mtls', 'oidc']` — try each in order, first success wins, required
 * - `false` — no authentication at all
 * - `{ methods, required: false }` — verify if offered, admit either way
 */
export type AuthSelector = string | readonly string[] | false | undefined | AuthSpec;

export interface AuthSpec {
  /** Methods to try, in order. The first that returns a principal wins. */
  methods: readonly string[];
  /**
   * Reject when no method produced a principal. Default `true`.
   *
   * `false` is the "optional" mode: an anonymous caller is admitted, an
   * authenticated one is identified. Note this is **attribution, not a
   * boundary** — a caller can always decline to present a credential.
   */
  required?: boolean;
}

/** Normalise any selector form into methods plus a requirement. */
export function normaliseAuth(
  selector: AuthSelector,
  defaultPlugin: string | undefined,
): { methods: readonly string[]; required: boolean } {
  if (selector === false) return { methods: [], required: false };
  if (selector === undefined) {
    return defaultPlugin ? { methods: [defaultPlugin], required: true } : { methods: [], required: false };
  }
  if (typeof selector === 'string') return { methods: [selector], required: true };
  if (Array.isArray(selector)) return { methods: selector, required: true };

  const spec = selector as AuthSpec;
  return { methods: spec.methods, required: spec.required !== false };
}

/** Every plugin name a selector references, for startup validation. */
export function methodsOf(selector: AuthSelector): readonly string[] {
  if (selector === false || selector === undefined) return [];
  if (typeof selector === 'string') return [selector];
  if (Array.isArray(selector)) return selector;
  return (selector as AuthSpec).methods;
}

export interface AuthRuntimeOptions {
  /**
   * Plugin applied to routes that do not name one. `false` or omitted means
   * unauthenticated by default, which is the existing behaviour.
   */
  defaultPlugin?: string | false;

  /**
   * Plugin names referenced by loaded route handlers. Named here so unknown names
   * fail at startup rather than on the first request that hits that route, and so
   * only plugins actually in use are started.
   */
  names?: readonly AuthSelector[];

  /** Extra directories to load plugins from, in addition to the built-ins. */
  dirs?: string | string[];

  /** Skip the built-in plugin directory entirely. */
  builtins?: boolean;

  /**
   * Plugins supplied in code rather than loaded from disk. Merged after every
   * directory, so they win by name.
   *
   * This is the hook for authentication too specific to ship as a file — the
   * common case being provenance rules a deployment knows and the package cannot
   * ("this listener is behind the VPC load balancer"). Such a plugin gets the
   * same `ctx.connection` as any other, so it can decide on listener, peer
   * address and TLS without reimplementing anything.
   */
  inline?: readonly AnyAuthPlugin[];

  /**
   * Per-plugin configuration, keyed by plugin name. See
   * `PubSubRuntimeOptions.config` — this library reads no environment; the host
   * application hands each plugin an already-parsed object.
   */
  config?: Readonly<Record<string, object>>;
}

/** The outcome of authenticating one request. */
export interface AuthOutcome {
  /** False when the request must be refused. */
  ok: boolean;
  /**
   * Refused because a method could not CHECK the credential (it threw — e.g. an
   * unreachable JWKS), not because the credential was bad: 503, not 401.
   * ⇄ Rust's `Outcome::Unavailable` winning over `Rejected`.
   */
  unavailable?: boolean;
  /** The verified caller, when a plugin ran and accepted the credential. */
  principal?: Principal;
  /** Why it was refused, as the rejection line names it (`docs/REJECTIONS.md`). */
  refusal?: Refusal;
}

/** The auth plugin layer, as the server consumes it. */
export interface AuthRuntime {
  /** Every plugin discovered on disk. */
  readonly discovered: readonly LoadedPlugin<AnyAuthPlugin>[];
  /** Plugins actually referenced by the server default or a route. */
  readonly inUse: readonly LoadedPlugin<AnyAuthPlugin>[];
  /** The server-wide default plugin name, if any. */
  readonly defaultPlugin: string | undefined;
  /** Whether a plugin of this name was discovered. */
  has(name: string): boolean;
  /**
   * Whether `name` is the package's own plugin of that name — loaded from the
   * built-in directory, not replaced by one in `authPluginsDir` or `authPlugins`.
   * The native listener performs only these, so a replaced one is never
   * mistaken for the original.
   */
  isBuiltin(name: string): boolean;
  /** The configuration each plugin is given (`authConfig`). */
  readonly config: Readonly<Record<string, object>>;
  /**
   * Authenticate a request against a route's `auth` setting.
   * `connection` describes the socket it arrived on, for provenance-based plugins.
   */
  authenticate(
    req: IncomingMessage,
    routeAuth: AuthSelector,
    connection: ConnectionMetadata,
    /** Per-route overrides, merged over the global config for this request. */
    overrides?: Readonly<Record<string, object>>,
  ): Promise<AuthOutcome>;
  start(): Promise<void>;
  stop(): Promise<void>;
}

function toList(value: string | string[] | undefined): string[] {
  if (value === undefined) return [];
  return Array.isArray(value) ? value : [value];
}

/** Nothing configured: every request passes through unauthenticated. */
const PASS_THROUGH: AuthOutcome = { ok: true };

/**
 * Discover auth plugins and resolve which are in use.
 *
 * Unlike the pub-sub runtime there is no automatic selection: an authentication
 * scheme is never something to guess at from whichever environment variables
 * happen to be set. A route is authenticated because it says it is.
 */
export async function createAuthRuntime(
  options: AuthRuntimeOptions = {},
): Promise<AuthRuntime> {
  const pfx = logPrefix();
  const config = options.config ?? {};

  const dirs: string[] = [];
  let builtinDir: string | null = null;
  if (options.builtins !== false) {
    builtinDir = resolveBuiltinPluginDir(import.meta.url, 'auth');
    if (builtinDir) dirs.push(builtinDir);
  }
  dirs.push(...toList(options.dirs));

  const discovered = await loadPluginDirs<AnyAuthPlugin>(dirs, {
    kind: 'auth',
    validate: validateAuthPlugin,
  });

  for (const [index, plugin] of (options.inline ?? []).entries()) {
    const reason = validateAuthPlugin(plugin);
    if (reason !== null) throw new Error(`Inline auth plugin #${index} is invalid — ${reason}.`);
    const name = plugin.name ?? `inline-${index}`;
    const existing = discovered.findIndex((entry) => entry.name === name);
    const loaded = { name, file: '(inline)', plugin };
    if (existing >= 0) discovered[existing] = loaded;
    else discovered.push(loaded);
  }

  const byName = new Map(discovered.map((entry) => [entry.name, entry]));

  // The expensive half of the context (the scoped logger) is built once per
  // plugin; `connection` differs per request, so the object itself is not cached.
  const loggers = new Map<string, ReturnType<typeof pluginLogger>>();
  const contextFor = (
    name: string,
    connection: ConnectionMetadata,
    overrides?: Readonly<Record<string, object>>,
  ): AuthPluginContext<never> => {
    let log = loggers.get(name);
    if (!log) {
      log = pluginLogger(name);
      loggers.set(name, log);
    }
    // A shallow merge, and deliberately so: a route saying `{ audience: 'x' }`
    // means "that field, everything else as configured", not "discard the rest".
    const merged = overrides?.[name]
      ? { ...(config[name] ?? {}), ...overrides[name] }
      : config[name] ?? {};
    // Widened to the storage type; the plugin reads it back at its own type.
    return { config: merged as never, log, connection };
  };

  const defaultPlugin =
    options.defaultPlugin === false || options.defaultPlugin === undefined
      ? undefined
      : options.defaultPlugin;

  // Resolve every referenced name up front so a typo is a startup failure with a
  // list of what was available, not a 403 in production.
  const referenced = new Set<string>();
  if (defaultPlugin) referenced.add(defaultPlugin);
  for (const selector of options.names ?? []) {
    // `methodsOf` because a selector may now name SEVERAL methods; validating
    // only the string form would let an unknown name in a list reach the first
    // request that needs it instead of failing at startup.
    for (const name of methodsOf(selector)) {
      if (name.length > 0) referenced.add(name);
    }
  }

  const inUse: LoadedPlugin<AnyAuthPlugin>[] = [];
  for (const name of referenced) {
    const found = byName.get(name);
    if (!found) {
      const available = discovered.map((entry) => entry.name).join(', ') || 'none';
      throw new Error(`Unknown auth plugin "${name}". Available: ${available}.`);
    }
    inUse.push(found);
  }

  if (inUse.length > 0) {
    logInfo(
      `${pfx}: auth plugins in use: ${inUse.map((entry) => entry.name).join(', ')}` +
        (defaultPlugin ? ` (default: ${defaultPlugin})` : ''),
    );
  } else if (discovered.length > 0) {
    debug(
      '[auth] no plugin in use (%d discovered: %s)',
      discovered.length,
      discovered.map((entry) => entry.name).join(', '),
    );
  }

  return {
    discovered,
    inUse,
    defaultPlugin,

    has(name: string): boolean {
      return byName.has(name);
    },

    isBuiltin(name: string): boolean {
      const entry = byName.get(name);
      return builtinDir !== null && entry !== undefined && dirname(entry.file) === builtinDir;
    },

    config,

    async authenticate(
      req: IncomingMessage,
      routeAuth: AuthSelector,
      connection: ConnectionMetadata = LIFECYCLE_CONNECTION,
      overrides?: Readonly<Record<string, object>>,
    ): Promise<AuthOutcome> {
      const { methods, required } = normaliseAuth(routeAuth, defaultPlugin);
      if (methods.length === 0) return PASS_THROUGH;

      let unavailable = false;
      let refusal: Refusal | undefined;
      for (const name of methods) {
        const entry = byName.get(name);
        if (!entry) {
          // Unreachable via startServer, which validates names up front, but a
          // programmatic caller could still get here. Skip rather than pass —
          // a missing method must never silently become "no authentication".
          logError(`${pfx}: auth plugin "${name}" is not loaded — skipping it`);
          continue;
        }

        let noted: Refusal | undefined;
        try {
          const principal = await entry.plugin.authenticate(req, {
            ...contextFor(entry.name, connection, overrides),
            noteRefusal: (reason, detail) => {
              noted = detail?.expiredSecondsAgo === undefined ? { reason } : { reason, expiredSecondsAgo: detail.expiredSecondsAgo };
            },
          });
          if (principal) return { ok: true, principal: { via: entry.name, ...principal } };
          debug('[auth] %s did not authenticate %s', entry.name, req.url);
          refusal = preferRefusal(refusal, noted ?? { reason: 'credential_rejected' });
        } catch (err) {
          // A throw means THIS method could not decide — an unreachable JWKS, an
          // outage. (A bad credential is a null, never a throw.) With several
          // methods configured that must not block the others, so it is logged
          // and the next one is tried; if none verifies, the refusal is 503.
          unavailable = true;
          logError(`${pfx}: auth plugin "${name}" threw — trying the next method:`, err);
        }
      }

      // Nothing produced a principal.
      //
      // When authentication is OPTIONAL the request proceeds anonymously: the
      // route wanted an identity if one was available, not a closed door. When
      // it is required, the request is refused: 401, or 503 when a method could
      // not check the credential at all.
      if (!required) {
        debug('[auth] no principal for %s; admitted (auth not required)', req.url);
        return PASS_THROUGH;
      }
      if (unavailable) return { ok: false, unavailable: true, refusal: { reason: 'auth_unavailable' } };
      return { ok: false, refusal: refusal ?? { reason: 'credential_rejected' } };
    },

    async start(): Promise<void> {
      for (const entry of inUse) {
        if (!entry.plugin.start) continue;
        try {
          await entry.plugin.start(contextFor(entry.name, LIFECYCLE_CONNECTION));
        } catch (err) {
          logError(`${pfx}: auth plugin "${entry.name}" failed to start:`, err);
        }
      }
    },

    async stop(): Promise<void> {
      for (const entry of inUse) {
        if (!entry.plugin.stop) continue;
        try {
          await entry.plugin.stop(contextFor(entry.name, LIFECYCLE_CONNECTION));
        } catch (err) {
          logError(`${pfx}: auth plugin "${entry.name}" failed to stop:`, err);
        }
      }
    },
  };
}
