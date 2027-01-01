import { IncomingMessage, ServerResponse } from 'node:http';
import { pipeline } from 'node:stream/promises';
import { BackendEntry, ProxyConfig } from './config.js';
import { ProxyHooks, Context } from './hooks.js';
import { lazyBody, Pipeline } from './module.js';
import { applyForwardedHeaders, forwardedFacts } from './forwarded.js';
import { applyForwardedClientCert } from './upstream-tls.js';
import { debug } from './debug.js';
import { defaultAuthorizer, type RequestAuthorizer } from './auth/gate.js';
import { stripPathPrefix, type PathFilter } from './paths.js';
import { stripCookie } from './session-core.js';
import { collectBody, failureResponse, parseBackendUrls, resolveBackend, verifiedClientCert } from './upstream.js';
import { authorizeStage, corsStage, forwardStage, hookStage, ipListStage, pathFilterStage, rateLimitStage, respondStage } from './stages.js';
import type { NativeForwarder } from './native.js';
import { transcodeStage } from './route-transcode.js';
import { graphqlStage } from './graphql/stage.js';


// The backend-facing half lives in `upstream.ts`; re-exported here because
// this is where consumers have always imported it from.
export {
  BackendTimeoutError,
  classifyUpstreamError,
  collectBody,
  createLazyBody,
  forwardRequest,
  parseBackendUrls,
  resolveBackend,
  type ClassifiedUpstreamError,
  type UpstreamErrorClass,
} from './upstream.js';

/**
 * Resolved hooks with an optional backend name.
 * When the router selects a RouteHandler, the handler's `backend` property
 * is carried alongside the hooks so the proxy knows which backend to target.
 */
export interface ResolvedRoute extends ProxyHooks {
  backend?: string | BackendEntry;
  /** Whether this route may hold a realtime connection — see `RouteHandler.messaging`. */
  messaging?: boolean;
  /** `messaging.byReference`, checked: frames larger than `minBytes` go by reference (docs/BY-REFERENCE.md). */
  byReference?: import('./by-reference-rules.js').ByReferenceRule;
  /** Stable route identifier — see `RouteHandler.name`. */
  name?: string;
  /** The compiled `transcode` option, when the route has one. */
  transcode?: import('./route-transcode.js').RouteTranscode;
  /** The `graphql` guard option, as given. */
  graphql?: import('./graphql/guard.js').GraphqlGuardOption;
  /** The same, checked and compiled — what the stage runs. */
  graphqlGuard?: import('./graphql/guard.js').GraphqlGuardPolicy;
  /** The WebSocket protocols the route serves (`RouteHandler.protocols`). */
  protocols?: readonly ('json' | 'binary')[];
  /** `allowCidrs` / `denyCidrs`, checked and expanded. */
  ipList?: import('./ip-list.js').IpList;
  /** `limits.connections` / `subscriptionsPerConnection`, with this route's open counts. */
  connectionCaps?: import('./rate-limit-core.js').ConnectionCaps;
  /** `cors`, checked. */
  cors?: import('./cors-core.js').CorsPolicy;
  /** `logUpstream`, checked (`RouteHandler.logUpstream`). */
  upstreamLog?: import('./upstream-log.js').UpstreamLog;
  /** The route's `session` option, checked (a different shape, so a different name). */
  handoff?: import('./session.js').ResolvedSession;
  /** `replay` as configured: its connections may resume (see replay.ts). */
  replay?: import('./replay.js').ReplayOption;
  /** `leadership` as configured (docs/LEADERSHIP.md); the rules are gateway-wide. */
  leadership?: import('./leadership-rules.js').LeadershipOption;
  /** `presence` as configured (docs/PRESENCE.md); the rules are gateway-wide. */
  presence?: import('./presence-rules.js').PresenceOption;
  /** Per-route auth settings, merged over the global — see `RouteHandler.authConfig`. */
  authConfig?: Readonly<Record<string, object>>;
  /** Which engine runs this route's stages — see `RouteHandler.engine`. */
  engine?: import('./pipeline-plan.js').EngineConfig;
  /** Pub-sub transport for this route — see `RouteHandler.pubsub`. */
  pubsub?: string | false;
  /** Per-connection RPC limits — see `RouteHandler.rpc`. */
  rpc?: import('./rpc.js').RpcLimits;
  /** Milliseconds to wait before firing onDisconnected. Default: 0. */
  disconnectDelay?: number;
  /** How this route authenticates — see `AuthSelector`. Methods and requirement
   *  are separate settings, so a route can offer several ways to prove identity
   *  and can want one without demanding it. */
  auth?: string | readonly string[] | false | { methods: readonly string[]; required?: boolean };
  /**
   * Bitfield of the hooks the originating handler DECLARED — see `HookMask`.
   *
   * Absent means "nothing declared" (the pass-through fall-through route). It
   * cannot be derived from this object: the fields above are already populated
   * with `defaultHooks` for anything the handler omitted.
   */
  hookMask?: number;
}

export type HooksInput = ResolvedRoute | ((req: IncomingMessage) => ResolvedRoute | Promise<ResolvedRoute>);

/**
 * Write a response to the socket — the ONE place that does.
 *
 * ⚠ Handed to the pipeline as `ctx.deliver`, so the `respond` stage can send
 * without ever holding `res`. Buffer or stream, never both (see
 * `Context.response`); neither means an empty body.
 */
function deliverTo(res: ServerResponse): NonNullable<Context['deliver']> {
  return async (response) => {
    res.writeHead(response.status, response.headers);
    if (response.trailers !== undefined) {
      if (response.body !== undefined) res.write(response.body);
      res.addTrailers(response.trailers);
      res.end();
    } else if (response.body !== undefined) {
      res.end(response.body);
    } else if (response.bodyStream !== undefined) {
      await pipeline(response.bodyStream, res);
    } else {
      res.end();
    }
  };
}

/**
 * The HTTP request handler: resolve the route, build the context, run the
 * pipeline. The stages themselves are in `stages.ts`.
 */
export function createProxyHandler(
  config: ProxyConfig,
  hooks: HooksInput,
  authorize: RequestAuthorizer = defaultAuthorizer,
  pathFilter?: PathFilter,
  /**
   * Which forwarder a route uses: the native one, or `undefined` for
   * JavaScript. ⚠ Answered from the route's PLAN — see `forwarderFor` in
   * `pipeline-plan.ts` — so the startup summary and the request agree by
   * construction. Absent, every route forwards from JavaScript.
   */
  forwarderFor: (route: ResolvedRoute) => NativeForwarder | undefined = () => undefined,
) {
  const parsedBackends = parseBackendUrls(config);

  return async (req: IncomingMessage, res: ServerResponse): Promise<void> => {
    try {
      // ⚠ Advertise HTTP/3 ONCE, here, rather than at delivery.
      //
      // A client discovers HTTP/3 only from `Alt-Svc` on an HTTP/1.1 or /2
      // response, so this has to be on EVERY response — including the ones the
      // last-resort catch below writes, which never reach `respond`. `setHeader`
      // before any `writeHead` is merged into all of them, and `writeHead`'s
      // own headers still win if they collide.
      if (config.altSvc !== undefined) res.setHeader('Alt-Svc', config.altSvc);

      // Resolve hooks — either static object or per-request resolver
      const route = typeof hooks === 'function' ? await hooks(req) : hooks;

      // Build path
      const path = stripPathPrefix(req.url ?? '/', config.stripPrefix);

      const { host: _host, connection: _connection, ...forwardHeaders } = req.headers;

      // ⚠ What the LISTENER knows, applied while the context is built — before
      // any module runs, and before the Host header is rewritten for the
      // backend (the value of `host=` is that it records what the CLIENT asked
      // for). These are socket facts: the peer address and protocol, and what
      // the TLS layer VERIFIED about the caller's certificate — never the
      // certificate itself, which cannot be replayed upstream because the
      // proxy does not hold the caller's private key. Inbound values are
      // stripped first, for the same reason the forwarder strips the principal.
      // Identity itself (the principal) is NOT applied here: it is established
      // by `authorize` and asserted by `forward`.
      applyForwardedHeaders(forwardHeaders, forwardedFacts(req), config.forwarded);
      applyForwardedClientCert(forwardHeaders, verifiedClientCert(req), config.upstreamTls?.forward);
      // The session handoff's cookie is a credential for THIS gateway: the
      // backend never sees it (docs/SESSION.md).
      if (config.sessionCookie && typeof forwardHeaders.cookie === 'string') {
        const kept = stripCookie(forwardHeaders.cookie, config.sessionCookie);
        if (kept === undefined) delete forwardHeaders.cookie;
        else forwardHeaders.cookie = kept;
      }

      // Determine initial backend from route handler. Resolved, but NOT yet
      // fatal if it fails — `forward` decides that, after the hook has had its
      // chance to answer without one.
      const initialSpec = route.backend ?? 'default';
      const initialResolved = await resolveBackend(initialSpec, parsedBackends);

      const ctx: Context = {
        method: req.method ?? 'GET',
        path,
        headers: { ...forwardHeaders, host: initialResolved?.url.host ?? req.headers.host ?? '' },
        backend: initialSpec,
        // `principal` is set by `authorize`, which is what establishes it.
        ...lazyBody(() => collectBody(req)),
        deliver: deliverTo(res),
      };

      // ⚠ `respond` FIRST, so its response phase runs LAST — see `stages.ts`.
      // Scoped path rules only exist on some deployments; the stage is absent,
      // not a no-op, when there are none.
      const stages = [
        respondStage,
        // IP lists before anything else on the route, authentication included.
        ...(route.ipList ? [ipListStage(req, route, config)] : []),
        // CORS before authentication: a preflight never carries credentials.
        ...(route.cors ? [corsStage(req, route.cors)] : []),
        authorizeStage(req, route, authorize),
        ...(pathFilter?.hasScopedRules ? [pathFilterStage(req, route, pathFilter)] : []),
        // Rate limits after authentication (a `user` key needs the caller),
        // before anything that costs work.
        ...(config.limiter?.counts('requests') ? [rateLimitStage(req, route, config)] : []),
        // What the CLIENT sent is judged, after authentication and before
        // hooks: a caller refused there costs no parse, and a hook's own
        // rewrite is the application's decision.
        ...(route.graphqlGuard ? [graphqlStage(req, route.graphqlGuard)] : []),
        hookStage(route),
        // gRPC-Web ⇄ REST, last before the wire: hooks see what the client sent.
        ...(route.transcode ? [transcodeStage(req, route.transcode)] : []),
        forwardStage(req, route, config, { initialSpec, initialResolved, parsedBackends }, forwarderFor(route)),
      ];
      await new Pipeline(route.name ?? 'route', stages).run(ctx);
    } catch (err) {
      // Last resort: something threw where no stage could answer for it — a
      // hook, a broken pipeline, the socket during delivery. Same classified
      // response the forwarder gives, so a caller cannot tell the exits apart.
      const failure = failureResponse(err);
      if (res.headersSent) return;
      debug('[proxy] unhandled failure -> %d', failure.status);
      res.writeHead(failure.status, failure.headers);
      res.end(failure.body);
    }
  };
}
