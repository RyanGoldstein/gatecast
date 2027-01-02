/**
 * `listener: { engine: 'native' }` — the TCP socket in Rust, in-process.
 *
 * The native listener (`gatecast-napi` `NativeListener`) owns the public port
 * and TLS. A route Rust can serve EXACTLY as this pipeline would is served
 * there and never enters the JavaScript event loop; everything else — hooks,
 * messaging, auth, a route matched by a function or a RegExp, a control
 * endpoint, a path no route matches — is handed to this pipeline as DATA
 * (`exchange.ts`), with the client's address, TLS and certificate intact.
 *
 * ⚠ "Exactly" is the rule, and it is conservative on purpose: a request Rust
 * serves must be one this pipeline would have served the same way. So:
 *
 * - **Routes keep this pipeline's precedence.** Rust is given the routes in the
 *   order this router evaluates them, a route it may not serve marked
 *   `jsOnly` (handed over when it matches). At the first route Rust cannot
 *   even MATCH (a function or RegExp `shouldHandle`, a header other than
 *   `host`), it stops: it cannot know whether that route would have claimed
 *   the request first, so every later route is left out and anything not
 *   matched earlier is handed over.
 * - **A route Rust serves** has no hooks (`onAuthorize` included), no
 *   messaging, no transcoding, no per-route auth settings or principal match,
 *   and a backend whose URL is scheme://host[:port] (Rust keeps no base path).
 * - **Its auth**, when it has any — its own methods, the server default when
 *   it names none, and the default again where `authPaths` can require one —
 *   uses only methods Rust performs exactly as this pipeline would: the
 *   package's own `oidc`, `internal`, `signed` and `mtls` (never a replacement
 *   of the same name), with settings Rust has said it reads
 *   (`nativeAuthMethods`). ⚠ Anything else is handed over, never served with
 *   less checking.
 * - **`stripPrefix` and `upstreamTls`** (the proxy's client certificate, the
 *   CAs it trusts for backends, the forwarded caller-certificate headers) are
 *   applied by Rust as by this pipeline.
 */
import type { Server } from 'node:http';
import { hookMaskOf, HookMask, type RouteHandler, type ShouldHandle } from './hooks.js';
import { methodsOf, type AuthRuntime, type AuthSelector, type AuthSpec } from './auth/registry.js';
import { serveExchange, type NativeExchange } from './exchange.js';
import { NativeTelemetrySink, traceMode, type NativeTelemetryEvent, type TraceMode } from './native-telemetry.js';
import { readPem, requestsClientCert, requiresClientCert, tlsAlpn, type TlsOptions } from './tls.js';
import type { ForwardedMode } from './forwarded.js';
import type { UpstreamTlsOptions } from './upstream-tls.js';
import { messagingEnabled } from './by-reference-rules.js';
import { nodeModulesOf } from './module-host.js';

/** What the native addon provides for this. */
export interface NativeTcpBindings {
  NativeListener: {
    start(options: Record<string, unknown>): Promise<{ readonly port: number; readonly http3Port?: number | null; stop(): void; closed(): Promise<void> }>;
  };
  /** The built-in auth methods Rust performs with these settings (`authConfig`, JSON). */
  nativeAuthMethods?(authConfig: string): string[];
  ExchangeHandler: new (onExchange: (exchange: NativeExchange) => void) => { readonly id: number; release(): void };
  /** Where the listener records what it serves itself (`native-telemetry.ts`). */
  NativeTelemetry?: new (onReady: () => void, traces: TraceMode) => { readonly id: number; take(): NativeTelemetryEvent[]; release(): void };
}

interface RouteEntry {
  file: string;
  handler: Partial<RouteHandler>;
}

/** What the routes become, and why any is not served natively. */
export interface NativeRoutePlan {
  /** Rust route JSON objects, in this router's precedence. */
  routes: Record<string, unknown>[];
  /** Routes Rust serves itself. */
  served: string[];
  /** Why native serving is off for every route, when it is. */
  disabled?: string;
  /** The `graphql` guards of the routes Rust serves, by name — run there too. */
  graphql: Record<string, unknown>;
}

/** `shouldHandle` as a Rust route matcher, or undefined when Rust cannot express it. */
function matcher(should: ShouldHandle | undefined): { path: string } | { host: string[] } | undefined {
  if (typeof should === 'string') return { path: should };
  if (!should || typeof should === 'function' || should instanceof RegExp) return undefined;
  // A list (`RouteMatch[]`, with per-entry `stripPrefix`): matched by this pipeline only.
  if (Array.isArray(should)) return undefined;
  const entries = Object.entries(should as Record<string, unknown>);
  if (entries.length !== 1 || entries[0][0].toLowerCase() !== 'host') return undefined;
  const value = entries[0][1] as unknown;
  if (typeof value === 'string') return { host: [value] };
  if (Array.isArray(value) && value.every((v) => typeof v === 'string')) return { host: value as string[] };
  return undefined;
}

/** A backend URL Rust forwards to as this pipeline would: no base path. */
function plainBackend(url: unknown): boolean {
  if (typeof url !== 'string' || !url) return false;
  try {
    const parsed = new URL(url);
    return (parsed.protocol === 'http:' || parsed.protocol === 'https:') && (parsed.pathname === '/' || parsed.pathname === '') && !parsed.search;
  } catch {
    return false;
  }
}

/** The built-in methods Rust may perform here, and the settings that decide which method a route uses. */
export interface NativeAuth {
  /** Methods Rust performs exactly as this pipeline would. */
  methods: ReadonlySet<string>;
  /** The server-wide default (`auth`), for routes naming none. */
  defaultMethod?: string;
  /** `authPaths` has rules that can require the default on any route. */
  authPathsRequire: boolean;
}

/** No auth performed natively: any route needing a method is handed over. */
const NO_NATIVE_AUTH: NativeAuth = { methods: new Set(), authPathsRequire: false };

/** Every method a route may be asked to perform. */
function methodsNeeded(selector: AuthSelector, auth: NativeAuth): string[] {
  const own = selector === undefined ? (auth.defaultMethod ? [auth.defaultMethod] : []) : [...methodsOf(selector)];
  return auth.authPathsRequire && auth.defaultMethod ? [...own, auth.defaultMethod] : own;
}

/**
 * The route's `auth` as Rust reads it (`AuthSelector::from_json`), or
 * undefined when it has a form Rust's reader does not take.
 */
function selectorJson(selector: AuthSelector): unknown {
  if (selector === false || typeof selector === 'string') return selector;
  if (Array.isArray(selector)) return selector.every((m) => typeof m === 'string') ? [...selector] : undefined;
  const spec = selector as AuthSpec | undefined;
  if (spec && typeof spec === 'object' && Array.isArray(spec.methods)) {
    const extra = Object.keys(spec).filter((key) => key !== 'methods' && key !== 'required');
    if (extra.length > 0 || !spec.methods.every((m: unknown) => typeof m === 'string')) return undefined;
    return { methods: [...spec.methods], required: spec.required !== false };
  }
  return undefined;
}

/** Why a route must be handed over, or undefined when Rust may serve it. */
function handOverReason(handler: Partial<RouteHandler>, backends: Readonly<Record<string, unknown>>, auth: NativeAuth): string | undefined {
  if (hookMaskOf(handler as RouteHandler) !== HookMask.NONE) return 'hooks';
  if (messagingEnabled(handler.messaging) || handler.pubsub || handler.rpc || handler.onTopicAuth) return 'messaging';
  if (handler.transcode) return 'transcoding';
  // The addon carries no WebAssembly host (gatecast-server does).
  if (handler.plugins !== undefined && handler.plugins.length > 0) return 'plugins';
  // The credentials are this process's (`awsCredentials`), and the registry's
  // Redis calls ride the JavaScript connection hooks.
  if (handler.signAws) return 'signAws';
  if (handler.connectionRegistry) return 'connectionRegistry';
  if (handler.matchPrincipal || handler.authConfig) return 'per-route auth settings';
  // Hostname lists are Rust's too; a RegExp or a custom check is not.
  if (handler.cors && (typeof handler.cors.origins === 'function' || handler.cors.origins.some((o) => typeof o !== 'string'))) return 'cors origins Rust does not read';
  if (handler.auth !== undefined && selectorJson(handler.auth) === undefined) return 'an auth setting Rust does not read';
  const unserved = methodsNeeded(handler.auth, auth).find((method) => !auth.methods.has(method));
  if (unserved !== undefined) return `auth method "${unserved}" is not performed natively`;
  const backend = handler.backend ?? 'default';
  if (typeof backend !== 'string') return 'an inline backend';
  if (!plainBackend(backends[backend])) return `backend "${backend}" has a base path or is unknown`;
  return undefined;
}

/**
 * Plan which routes Rust serves. `serverWide` is why native serving is off
 * altogether (a setting Rust does not apply), if it is.
 */
export function planNativeRoutes(
  entries: readonly RouteEntry[],
  backends: Readonly<Record<string, unknown>>,
  serverWide?: string,
  auth: NativeAuth = NO_NATIVE_AUTH,
): NativeRoutePlan {
  const routes: Record<string, unknown>[] = [];
  const served: string[] = [];
  const graphql: Record<string, unknown> = {};
  for (const [index, entry] of entries.entries()) {
    const name = entry.handler.name ?? entry.file;
    const match = matcher(entry.handler.shouldHandle);
    // Rust cannot tell whether this route would have claimed the request, so
    // nothing after it may be decided there.
    if (!match) break;
    const reason = serverWide ?? handOverReason(entry.handler, backends, auth);
    // Which of its modules need Node (module-host.ts) — carried to Rust so
    // both runtimes name the same modules, and a configuration copied to
    // gatecast-server is refused naming them.
    const nodeModules = nodeModulesOf(entry.handler, {
      isBuiltinAuth: (method) => (NATIVE_AUTH_METHODS as readonly string[]).includes(method),
      defaultAuth: auth.defaultMethod,
    });
    routes.push({
      name,
      ...match,
      // Distinct and descending: Rust sorts by priority, highest first; this
      // reproduces this router's order exactly.
      priority: entries.length - index,
      ...(nodeModules.length > 0 ? { modules: nodeModules.map(({ module, host, why }) => ({ module, host, why })) } : {}),
      ...(reason ? { jsOnly: true } : {
        backend: (entry.handler.backend as string | undefined) ?? 'default',
        ...(entry.handler.auth !== undefined ? { auth: selectorJson(entry.handler.auth) } : {}),
        // ⚠ Served in Rust only WITH its IP lists: Rust checks the same ones.
        ...(entry.handler.allowCidrs !== undefined ? { allowCidrs: [...entry.handler.allowCidrs] } : {}),
        ...(entry.handler.denyCidrs !== undefined ? { denyCidrs: [...entry.handler.denyCidrs] } : {}),
        // ⚠ Served in Rust only WITH its CORS policy: Rust answers its preflights.
        ...(entry.handler.cors !== undefined ? { cors: { ...entry.handler.cors, origins: [...(entry.handler.cors.origins as readonly string[])] } } : {}),
        // ⚠ Served in Rust only WITH its allow lists: Rust checks the same ones.
        ...(entry.handler.allowPaths !== undefined ? { allowPaths: [...entry.handler.allowPaths] } : {}),
        ...(entry.handler.allowMethods !== undefined ? { allowMethods: [...entry.handler.allowMethods] } : {}),
        // Logged in Rust too: it reads the same option (gatecast_core::upstream_log).
        ...(entry.handler.logUpstream !== undefined ? { logUpstream: entry.handler.logUpstream } : {}),
      }),
    });
    if (!reason) {
      served.push(name);
      // ⚠ Served in Rust only WITH its guard: Rust runs the same one.
      if (entry.handler.graphql !== undefined) graphql[name] = entry.handler.graphql;
    }
  }
  return { routes, served, graphql, ...(serverWide ? { disabled: serverWide } : {}) };
}

/** The auth methods Rust performs natively. */
export const NATIVE_AUTH_METHODS = ['oidc', 'internal', 'signed', 'mtls'] as const;

/** Only what JSON carries unchanged: anything else Rust would read differently. */
function plainJson(value: unknown): boolean {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return true;
  if (typeof value === 'number') return Number.isFinite(value);
  if (Array.isArray(value)) return value.every(plainJson);
  if (typeof value === 'object' && Object.getPrototypeOf(value) === Object.prototype) {
    return Object.values(value as Record<string, unknown>).every(plainJson);
  }
  return false;
}

/**
 * Which auth methods the native listener may perform, and the settings it is
 * given for them: the package's own plugins only, each with settings JSON
 * carries unchanged, and each one Rust says it reads exactly.
 */
export function nativeAuthFor(bindings: NativeTcpBindings, auth: AuthRuntime, authPathsRequire: boolean): { auth: NativeAuth; config: Record<string, unknown> } {
  const config: Record<string, unknown> = {};
  for (const name of NATIVE_AUTH_METHODS) {
    const settings = auth.config[name];
    if (auth.isBuiltin(name) && (settings === undefined || plainJson(settings))) config[name] = settings ?? {};
  }
  const servable = new Set(bindings.nativeAuthMethods?.(JSON.stringify(config)) ?? []);
  const methods = new Set(Object.keys(config).filter((name) => servable.has(name)));
  return { auth: { methods, defaultMethod: auth.defaultPlugin, authPathsRequire }, config: Object.fromEntries([...methods].map((m) => [m, config[m]])) };
}

const list = (value: string | readonly string[] | undefined): string | undefined =>
  value === undefined ? undefined : typeof value === 'string' ? value : value.join(',');

/** `upstreamTls` as the listener takes it: PEM text, and the forward header names. */
function upstreamTlsOptions(upstream: UpstreamTlsOptions | undefined): Record<string, string | undefined> {
  const clientCert = upstream?.clientCert;
  const ca = clientCert?.ca;
  return {
    upstreamClientCertPem: clientCert && readPem(clientCert.cert),
    upstreamClientKeyPem: clientCert && readPem(clientCert.key),
    upstreamCaPem: ca === undefined ? undefined : (Array.isArray(ca) ? ca : [ca]).map(readPem).join('\n'),
    forwardSubjectHeader: upstream?.forward?.subjectHeader,
    forwardIssuerHeader: upstream?.forward?.issuerHeader,
    forwardFingerprintHeader: upstream?.forward?.fingerprintHeader,
  };
}

export interface NativeTcp {
  readonly port: number;
  /** The bound UDP port, when HTTP/3 is served. */
  readonly http3Port?: number;
  /** How requests served in Rust are traced (`native-telemetry.ts`). */
  readonly traces: TraceMode;
  /** Stop accepting, drain, and release; resolves once drained. */
  stop(): Promise<void>;
}

/** Start the native listener in front of `server` (which does not listen). */
export async function startNativeTcp(bindings: NativeTcpBindings, server: Server, settings: {
  port: number;
  plan: NativeRoutePlan;
  backends: Readonly<Record<string, unknown>>;
  tls?: TlsOptions;
  allowPaths?: string | readonly string[];
  denyPaths?: string | readonly string[];
  publicPaths?: string | readonly string[];
  authPaths?: string | readonly string[];
  defaultAuth?: string;
  /** Settings for the methods Rust performs (`nativeAuthFor`). */
  authConfig?: Record<string, unknown>;
  principalHeader?: { name?: string; claimsName?: string };
  stripPrefix?: string;
  /** The session handoff path (handed over: the signer is a JavaScript callback). */
  sessionPath?: string;
  /** The session cookie, stripped from what Rust forwards. */
  sessionCookie?: string;
  /** `clientAddress`: checked rules (unexpanded) and the header. */
  clientTrustedProxies?: readonly string[];
  clientHeader?: string;
  headerTimeoutMs?: number;
  backendTimeoutMs?: number;
  maxHeaderBytes?: number;
  /** `h2c`: HTTP/2 with prior knowledge on a plaintext listener. */
  h2c?: boolean;
  wsMaxMessageBytes?: number;
  /** `limits`, as JSON. */
  limits?: string;
  /** Server-wide `allowCidrs` / `denyCidrs`, as JSON. */
  ipLists?: string;
  /** The pub-sub Redis, for `limits.store: 'redis'`. */
  limitsRedisUrl?: string;
  limitsRedisKeyPrefix?: string;
  upstreamTls?: UpstreamTlsOptions;
  disabledPathStatus?: number;
  controlPrefix: string;
  controlEndpoints: readonly string[];
  responseHeaders?: Readonly<Record<string, string>>;
  forwarded?: ForwardedMode;
  altSvc?: { port: number; maxAge: number };
  /** Serve HTTP/3 on this UDP port too, through the same pipeline (needs `tls`). */
  http3Port?: number;
  /** Behind an AWS NLB: the QUIC server ID every connection ID carries (`ListenerConfig.quicServerId`). */
  quicServerId?: string;
  quicConfigRotation?: number;
  preStopMs: number;
  drainTimeoutMs: number;
}): Promise<NativeTcp> {
  const handler = new bindings.ExchangeHandler((exchange) => serveExchange(server, exchange));
  // What Rust serves itself is recorded with this process's SDK.
  const mode = traceMode();
  const sink = new NativeTelemetrySink(mode);
  const telemetry = bindings.NativeTelemetry
    ? new bindings.NativeTelemetry(() => sink.apply(telemetry!.take()), mode)
    : undefined;
  const tls = settings.tls;
  let listener;
  try {
    listener = await bindings.NativeListener.start({
      port: settings.port,
      // Required by the binding; unused once exchanges are handed over.
      delegate: '127.0.0.1:9',
      exchangeHandler: handler.id,
      telemetry: telemetry?.id,
      routes: JSON.stringify(settings.plan.routes),
      graphql: JSON.stringify(settings.plan.graphql),
      // Plain URLs only; a route using any other backend is handed over.
      backends: JSON.stringify(Object.fromEntries(Object.entries(settings.backends).filter(([, url]) => plainBackend(url)))),
      allowPaths: list(settings.allowPaths),
      denyPaths: list(settings.denyPaths),
      publicPaths: list(settings.publicPaths),
      authPaths: list(settings.authPaths),
      defaultAuth: settings.defaultAuth,
      authConfig: JSON.stringify(settings.authConfig ?? {}),
      principalHeader: settings.principalHeader?.name,
      claimsHeader: settings.principalHeader?.claimsName,
      stripPrefix: settings.stripPrefix || undefined,
      sessionPath: settings.sessionPath,
      sessionCookie: settings.sessionCookie,
      clientTrustedProxies: settings.clientTrustedProxies?.length ? settings.clientTrustedProxies.join(',') : undefined,
      clientHeader: settings.clientHeader,
      headerTimeoutMs: settings.headerTimeoutMs,
      backendTimeoutMs: settings.backendTimeoutMs,
      maxHeaderBytes: settings.maxHeaderBytes,
      h2c: settings.h2c,
      wsMaxMessageBytes: settings.wsMaxMessageBytes,
      limits: settings.limits,
      ipLists: settings.ipLists,
      limitsRedisUrl: settings.limitsRedisUrl,
      limitsRedisKeyPrefix: settings.limitsRedisKeyPrefix,
      ...upstreamTlsOptions(settings.upstreamTls),
      disabledPathStatus: settings.disabledPathStatus,
      controlPrefix: settings.controlPrefix,
      controlEndpoints: settings.controlEndpoints.join(','),
      responseHeaders: Object.entries(settings.responseHeaders ?? {}).map(([name, value]) => ({ name, value })),
      forwarded: settings.forwarded,
      altSvcPort: settings.altSvc?.port,
      http3Port: settings.http3Port,
      quicServerId: settings.quicServerId,
      quicConfigRotation: settings.quicConfigRotation,
      altSvcMaxAge: settings.altSvc?.maxAge,
      ...(tls ? {
        tlsCert: readPem(tls.cert),
        tlsKey: readPem(tls.key),
        tlsClientCa: tls.clientCa ? (Array.isArray(tls.clientCa) ? tls.clientCa : [tls.clientCa]).map(readPem) : undefined,
        tlsClientCert: requiresClientCert(tls) ? 'required' : requestsClientCert(tls) ? 'optional' : 'none',
        tlsAlpn: tlsAlpn(tls),
      } : {}),
      preStopMs: settings.preStopMs,
      drainTimeoutMs: settings.drainTimeoutMs,
    });
  } catch (err) {
    handler.release();
    telemetry?.release();
    throw err;
  }
  const port = listener.port;
  // `server` stands for the listener: its address is the native one.
  server.address = () => ({ address: '::', family: 'IPv6', port });
  let stopping: Promise<void> | undefined;
  return {
    port,
    http3Port: listener.http3Port ?? undefined,
    traces: telemetry ? mode : 'off',
    stop() {
      stopping ??= (async () => {
        listener.stop();
        await listener.closed();
        handler.release();
        // The last requests' events, then stop.
        if (telemetry) {
          sink.apply(telemetry.take());
          telemetry.release();
        }
      })();
      return stopping;
    },
  };
}
