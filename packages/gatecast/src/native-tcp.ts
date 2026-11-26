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
 * - **A route Rust serves** has no hooks, no messaging, no transcoding, no
 *   per-route auth settings or principal match, no auth at all, and a backend
 *   whose URL is scheme://host[:port] (Rust keeps no base path).
 * - **Server-wide settings Rust does not apply** (`stripPrefix`,
 *   `upstreamTls`, any default auth or `authPaths`) turn native serving off
 *   for every route — everything is handed over, still correct, and the reason
 *   is logged.
 */
import type { Server } from 'node:http';
import { hookMaskOf, HookMask, type RouteHandler, type ShouldHandle } from './hooks.js';
import { serveExchange, type NativeExchange } from './exchange.js';
import { getInstruments } from './telemetry.js';
import { readPem, requestsClientCert, requiresClientCert, tlsAlpn, type TlsOptions } from './tls.js';
import type { ForwardedMode } from './forwarded.js';

/** What the native addon provides for this. */
export interface NativeTcpBindings {
  NativeListener: {
    start(options: Record<string, unknown>): Promise<{ readonly port: number; stop(): void; closed(): Promise<void> }>;
  };
  ExchangeHandler: new (
    onExchange: (exchange: NativeExchange) => void,
    onRequestDone?: (done: RequestDone) => void,
  ) => { readonly id: number; release(): void };
}

/** A request the native listener served itself. */
export interface RequestDone {
  routeType: string;
  method: string;
  status: number;
  protocol: string;
  durationMs: number;
  bytesOut?: number | null;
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
}

/** `shouldHandle` as a Rust route matcher, or undefined when Rust cannot express it. */
function matcher(should: ShouldHandle | undefined): { path: string } | { host: string[] } | undefined {
  if (typeof should === 'string') return { path: should };
  if (!should || typeof should === 'function' || should instanceof RegExp) return undefined;
  const entries = Object.entries(should);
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

/** Why a route must be handed over, or undefined when Rust may serve it. */
function handOverReason(handler: Partial<RouteHandler>, backends: Readonly<Record<string, unknown>>): string | undefined {
  if (hookMaskOf(handler as RouteHandler) !== HookMask.NONE) return 'hooks';
  if (handler.messaging === true || handler.pubsub || handler.rpc || handler.onTopicAuth) return 'messaging';
  if (handler.transcode) return 'transcoding';
  if (handler.matchPrincipal || handler.authConfig) return 'per-route auth settings';
  if (handler.auth !== false) return 'auth';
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
): NativeRoutePlan {
  const routes: Record<string, unknown>[] = [];
  const served: string[] = [];
  for (const [index, entry] of entries.entries()) {
    const name = entry.handler.name ?? entry.file;
    const match = matcher(entry.handler.shouldHandle);
    // Rust cannot tell whether this route would have claimed the request, so
    // nothing after it may be decided there.
    if (!match) break;
    const reason = serverWide ?? handOverReason(entry.handler, backends);
    routes.push({
      name,
      ...match,
      // Distinct and descending: Rust sorts by priority, highest first; this
      // reproduces this router's order exactly.
      priority: entries.length - index,
      ...(reason ? { jsOnly: true } : { backend: (entry.handler.backend as string | undefined) ?? 'default' }),
    });
    if (!reason) served.push(name);
  }
  return { routes, served, ...(serverWide ? { disabled: serverWide } : {}) };
}

/** Server-wide settings that turn native serving off, if any are in use. */
export function nativeServingBlocker(options: {
  stripPrefix?: string;
  upstreamTls?: unknown;
  auth?: string | false;
  authPaths?: string | readonly string[];
}): string | undefined {
  if (options.stripPrefix) return 'stripPrefix is set (not applied by the native listener)';
  if (options.upstreamTls) return 'upstreamTls is set (not applied by the native listener)';
  if (options.auth) return `a default auth method ("${options.auth}") is set`;
  const authPaths = options.authPaths;
  if (authPaths && (typeof authPaths === 'string' ? authPaths.trim() !== '' : authPaths.length > 0)) return 'authPaths is set';
  return undefined;
}

const list = (value: string | readonly string[] | undefined): string | undefined =>
  value === undefined ? undefined : typeof value === 'string' ? value : value.join(',');

/** Record a natively served request with this process's instruments. */
function record(done: RequestDone): void {
  const instruments = getInstruments();
  const attributes = { route_type: done.routeType, method: done.method, 'network.protocol.version': done.protocol };
  instruments.httpRequests.add(1, { ...attributes, status_code: done.status });
  instruments.httpRequestDuration.record(done.durationMs, attributes);
  if (typeof done.bytesOut === 'number') instruments.bytes.add(done.bytesOut, { direction: 'out', transport: 'http' });
}

export interface NativeTcp {
  readonly port: number;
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
  disabledPathStatus?: number;
  controlPrefix: string;
  controlEndpoints: readonly string[];
  responseHeaders?: Readonly<Record<string, string>>;
  forwarded?: ForwardedMode;
  altSvc?: { port: number; maxAge: number };
  preStopMs: number;
  drainTimeoutMs: number;
}): Promise<NativeTcp> {
  const handler = new bindings.ExchangeHandler((exchange) => serveExchange(server, exchange), record);
  const tls = settings.tls;
  let listener;
  try {
    listener = await bindings.NativeListener.start({
      port: settings.port,
      // Required by the binding; unused once exchanges are handed over.
      delegate: '127.0.0.1:9',
      exchangeHandler: handler.id,
      routes: JSON.stringify(settings.plan.routes),
      // Plain URLs only; a route using any other backend is handed over.
      backends: JSON.stringify(Object.fromEntries(Object.entries(settings.backends).filter(([, url]) => plainBackend(url)))),
      allowPaths: list(settings.allowPaths),
      denyPaths: list(settings.denyPaths),
      publicPaths: list(settings.publicPaths),
      disabledPathStatus: settings.disabledPathStatus,
      controlPrefix: settings.controlPrefix,
      controlEndpoints: settings.controlEndpoints.join(','),
      responseHeaders: Object.entries(settings.responseHeaders ?? {}).map(([name, value]) => ({ name, value })),
      forwarded: settings.forwarded,
      altSvcPort: settings.altSvc?.port,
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
    throw err;
  }
  const port = listener.port;
  // `server` stands for the listener: its address is the native one.
  server.address = () => ({ address: '::', family: 'IPv6', port });
  let stopping: Promise<void> | undefined;
  return {
    port,
    stop() {
      stopping ??= (async () => {
        listener.stop();
        await listener.closed();
        handler.release();
      })();
      return stopping;
    },
  };
}
