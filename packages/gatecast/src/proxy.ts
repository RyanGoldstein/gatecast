import { IncomingMessage, ServerResponse } from 'node:http';
import { pipeline } from 'node:stream/promises';
import { BackendEntry, ProxyConfig } from './config.js';
import { defaultHooks, HookMask, ProxyHooks, Context } from './hooks.js';
import { Pipeline, type Module, type RequestHandle, type ResponseParts } from './module.js';
import type { Principal } from './auth/types.js';
import type { HttpHeaders } from './http.js';
import { declaredHost, type NodeModule } from './module-host.js';
import { getInstruments, pipelineMetricsEnabled } from './telemetry.js';
import { routePlugins, type HostedPlugin, type PluginSet } from './plugins/index.js';
import { pluginAuthStage, pluginHookStage } from './plugins/stage.js';
import { applyForwardedHeaders, forwardedFacts } from './forwarded.js';
import { applyForwardedClientCert } from './upstream-tls.js';
import { debug } from './debug.js';
import { defaultAuthorizer, type RequestAuthorizer } from './auth/gate.js';
import { stripPathPrefix, type PathFilter } from './paths.js';
import { stripCookie } from './session-core.js';
import { collectBody, failureResponse, parseBackendUrls, resolveBackend, verifiedClientCert } from './upstream.js';
import { allowStage, authorizeStage, corsStage, forwardStage, hookStage, ipListStage, pathFilterStage, rateLimitStage, respondStage, type ResolvedBackend } from './stages.js';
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
  /** The plugins the route runs, by name — see `RouteHandler.plugins`. */
  plugins?: readonly string[];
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
  /** `allowPaths` / `allowMethods`, checked (`RouteHandler.allowPaths`). */
  allow?: import('./paths.js').RouteAllow;
  /** `signAws`, checked (`RouteHandler.signAws`). */
  signAws?: import('./route-options.js').SignAwsRule;
  /** `connectionRegistry`, checked (`RouteHandler.connectionRegistry`). */
  registry?: import('./registry.js').RegistryRule;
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
 * The Node listener's handle to one request — `RequestHandle` over an
 * `IncomingMessage` and its `ServerResponse`.
 *
 * ⚠ The one per-request object the pipeline's modules reach the request
 * through. It replaced the closures each stage used to build over `req`: a
 * module is now compiled once and CALLS this instead. Everything here is
 * engine-local — a Rust or WASM host supplies its own — which is what keeps
 * the rest of the Context marshallable.
 */
class NodeRequest implements RequestHandle {
  /** The body, once something asked for or replaced it — the lazy body. */
  private buffered: Promise<Buffer> | undefined;

  constructor(
    readonly incoming: IncomingMessage,
    private readonly res: ServerResponse,
    private readonly config: ProxyConfig,
    /** What routing chose, resolved before any module ran (`forward` starts from it). */
    readonly backend: ResolvedBackend,
  ) {}

  get url(): string {
    return this.incoming.url ?? '/';
  }

  header(name: string): string | undefined {
    const value = this.incoming.headers[name];
    return Array.isArray(value) ? value[0] : value;
  }

  clientAddress(): string | undefined {
    return this.config.clientAddressOf?.(this.incoming) ?? this.incoming.socket?.remoteAddress;
  }

  readBody(): Promise<Buffer> {
    // Cache the PROMISE, not the resolved value: two modules calling body()
    // concurrently must not start two reads of a stream that can only be
    // consumed once. (`createLazyBody` / `lazyBody`'s contract.)
    this.buffered ??= collectBody(this.incoming);
    return this.buffered;
  }

  bodyWasRead(): boolean {
    return this.buffered !== undefined;
  }

  setBody(body: Buffer): void {
    this.buffered = Promise.resolve(body);
  }

  /**
   * Write a response to the socket — the ONE place that does. Buffer or
   * stream, never both (see `Context.response`); neither means an empty body.
   */
  async deliver(response: ResponseParts): Promise<void> {
    const res = this.res;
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
  }
}

/**
 * The Context the Node listener builds: the data fields, and host calls that
 * go through the request's handle.
 *
 * ⚠ The host calls are METHODS of this class, not closures made per request —
 * a context is data plus one handle. (A hook that copies the context with a
 * spread gets the data only; the host calls live on the class.)
 */
class RequestContext implements Context {
  principal?: Principal;
  response?: ResponseParts;
  respondedBy?: string;
  locals?: (string | undefined)[];

  constructor(
    public method: string,
    public path: string,
    public headers: HttpHeaders,
    public backend: Context['backend'],
    readonly request: NodeRequest,
  ) {}

  body(): Promise<Buffer> {
    return this.request.readBody();
  }

  bodyWasRead(): boolean {
    return this.request.bodyWasRead();
  }

  setBody(body: Buffer): void {
    this.request.setBody(body);
  }

  deliver(response: ResponseParts): Promise<void> {
    return this.request.deliver(response);
  }
}

/** What compiling a route's pipeline needs besides the route. */
export interface PipelineDeps {
  config: ProxyConfig;
  authorize: RequestAuthorizer;
  pathFilter?: PathFilter;
  forwarderFor: (route: ResolvedRoute) => NativeForwarder | undefined;
  parsedBackends: Map<string, URL>;
  /**
   * Which of the route's modules need Node — `nodeModulesOf` over the raw
   * handler, which the server has and a `ResolvedRoute` partly does not.
   * Absent: read from the resolved route (its declared hooks and CORS check).
   */
  nodeModules?: (route: ResolvedRoute) => readonly NodeModule[];
  /**
   * The plugins folder's plugins now (`pluginsDir`, docs/PLUGINS.md) — read
   * at each compile, so a reconfigure that reloaded the folder compiles
   * against the new set. Absent: no folder, and a route naming a plugin is
   * refused.
   */
  plugins?: () => PluginSet | undefined;
}

/**
 * The route's modules that need Node, read from a resolved route: its
 * DECLARED hooks (the mask, when the router computed one) and a CORS check
 * function. The server passes the full classification (`nodeModulesOf`,
 * which also sees the router and auth plugins) through `PipelineDeps`.
 */
function nodeModulesOfRoute(route: ResolvedRoute): NodeModule[] {
  const declared = (name: 'onAuthorize' | 'onRequest' | 'onResponse', bit: number) => route.hookMask !== undefined
    ? (route.hookMask & bit) !== 0
    : route[name] !== defaultHooks[name];
  const found: NodeModule[] = [];
  if (route.cors?.check !== undefined) found.push({ module: 'cors', host: 'node', why: 'origins' });
  if (declared('onAuthorize', HookMask.AUTHORIZE)) found.push({ module: 'authorize', host: 'node', why: 'onAuthorize' });
  const hooks = (['onRequest', 'onResponse'] as const).filter((hook) => declared(hook, hook === 'onRequest' ? HookMask.REQUEST : HookMask.RESPONSE)
    && declaredHost(route[hook]) !== 'portable');
  if (hooks.length > 0) found.push({ module: 'hooks', host: 'node', why: hooks.join(', ') });
  return found;
}

/**
 * Compile one route's module array. ⚠ The order is the contract — see
 * `stages.ts` and `module.ts` — and `respond` is FIRST so its response phase
 * runs LAST.
 */
export function compileRoutePipeline(route: ResolvedRoute, deps: PipelineDeps): Pipeline {
  const { config, pathFilter } = deps;
  const node = new Set((deps.nodeModules ?? nodeModulesOfRoute)(route).map((m) => m.module));
  const host = (module: string) => (node.has(module) ? 'node' : 'portable');
  // `ctx.locals` slots, one per module that keeps a value for a request.
  let locals = 0;
  // The route's plugins (docs/PLUGINS.md): a name the folder does not have
  // refuses the compile — never a route served without it.
  const routeName = route.name ?? 'route';
  let plugins: HostedPlugin[] = [];
  if (route.plugins !== undefined && route.plugins.length > 0) {
    const set = deps.plugins?.();
    if (set === undefined) throw new Error(`gatecast: route "${routeName}" names plugins, but no plugins folder is configured (pluginsDir)`);
    plugins = routePlugins(set, routeName, route.plugins);
  }
  const timed = pipelineMetricsEnabled();
  const pluginAuth = plugins.flatMap((plugin) => pluginAuthStage(plugin, routeName, timed) ?? []);
  const pluginHooks = plugins.flatMap((plugin) => (plugin.phases.some((phase) => phase !== 'authenticate')
    ? pluginHookStage(plugin, routeName, locals++, timed) ?? [] : []));
  const modules: Module[] = [
    respondStage,
    // IP lists before anything else on the route, authentication included.
    ...(route.ipList ? [ipListStage(route)] : []),
    // CORS before authentication: a preflight never carries credentials.
    ...(route.cors ? [corsStage(route.cors, locals++)] : []),
    authorizeStage(route, deps.authorize, host('authorize')),
    // A plugin's `authenticate`, after the route's own authentication.
    ...pluginAuth,
    // The route's own allow lists: after authentication, so an unauthenticated
    // caller learns nothing about which paths exist.
    ...(route.allow ? [allowStage(route, route.allow)] : []),
    // Scoped path rules only exist on some deployments; the stage is absent,
    // not a no-op, when there are none.
    ...(pathFilter?.hasScopedRules ? [pathFilterStage(route, pathFilter)] : []),
    // Rate limits after authentication (a `user` key needs the caller),
    // before anything that costs work.
    ...(config.limiter?.counts('requests') ? [rateLimitStage(route, config)] : []),
    // What the CLIENT sent is judged, after authentication and before
    // hooks: a caller refused there costs no parse, and a hook's own
    // rewrite is the application's decision.
    ...(route.graphqlGuard ? [graphqlStage(route.graphqlGuard)] : []),
    // A plugin's request and response phases, where the route's hooks run.
    ...pluginHooks,
    hookStage(route, host('hooks')),
    // gRPC-Web ⇄ REST, last before the wire: hooks see what the client sent.
    ...(route.transcode ? [transcodeStage(route.transcode, locals++)] : []),
    forwardStage(route, config, deps.parsedBackends, deps.forwarderFor(route)),
  ];
  return new Pipeline(routeName, modules);
}

const COMPILE_REASON = {
  startup: Object.freeze({ reason: 'startup' }),
  reconfigure: Object.freeze({ reason: 'reconfigure' }),
} as const;
const HOST_PORTABLE = Object.freeze({ host: 'portable', engine: 'js' });
const HOST_NODE = Object.freeze({ host: 'node', engine: 'js' });

/**
 * Every route's compiled pipeline, looked up per request.
 *
 * ⚠ Keyed by the RESOLVED ROUTE object, which the router hands out once per
 * handler (`resolveRoute` memoizes), so the lookup is one WeakMap read. A
 * route this table has not seen — a `hooks` function returning a fresh object
 * per request — is compiled on first sight and kept while that object lives.
 *
 * ⚠ {@link compile} builds a whole new table and swaps it in ONE assignment:
 * a request in flight keeps the pipeline it started with, and the next one
 * sees only the new table — never half of each.
 */
export class PipelineTable {
  private compiled = new WeakMap<ResolvedRoute, Pipeline>();
  /** What `proxy.pipeline.modules` holds now, by host — so a swap adjusts it by the difference. */
  private counted = { portable: 0, node: 0 };

  constructor(private readonly deps: PipelineDeps) {}

  /** The compiled pipeline for a route: the table's, or compiled now. */
  for(route: ResolvedRoute): Pipeline {
    let pipeline = this.compiled.get(route);
    if (pipeline === undefined) {
      pipeline = compileRoutePipeline(route, this.deps);
      this.compiled.set(route, pipeline);
    }
    return pipeline;
  }

  /**
   * Compile every route given, now, and swap the table in one assignment.
   * Records `proxy.pipeline.compile.duration` and adjusts
   * `proxy.pipeline.modules`. Returns the pipelines, in the routes' order.
   */
  compile(routes: readonly ResolvedRoute[], reason: 'startup' | 'reconfigure'): Pipeline[] {
    const started = performance.now();
    const table = new WeakMap<ResolvedRoute, Pipeline>();
    const pipelines = routes.map((route) => {
      const pipeline = table.get(route) ?? compileRoutePipeline(route, this.deps);
      table.set(route, pipeline);
      return pipeline;
    });
    this.compiled = table;
    const instruments = getInstruments();
    instruments.pipelineCompileDuration.record(performance.now() - started, COMPILE_REASON[reason]);
    const counts = { portable: 0, node: 0 };
    for (const pipeline of new Set(pipelines)) {
      for (const module of pipeline.modules) counts[module.host === 'node' ? 'node' : 'portable'] += 1;
    }
    instruments.pipelineModules.add(counts.portable - this.counted.portable, HOST_PORTABLE);
    instruments.pipelineModules.add(counts.node - this.counted.node, HOST_NODE);
    this.counted = counts;
    return pipelines;
  }
}

/** The request handler, with the compiled table it serves from. */
export type ProxyHandler = ((req: IncomingMessage, res: ServerResponse) => Promise<void>) & {
  readonly pipelines: PipelineTable;
};

/**
 * The HTTP request handler: resolve the route, build the context, run the
 * route's COMPILED pipeline. The stages themselves are in `stages.ts`; the
 * compiling is {@link compileRoutePipeline}.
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
  /** The server's classification of each route's modules — see `PipelineDeps.nodeModules`. */
  nodeModules?: (route: ResolvedRoute) => readonly NodeModule[],
  /** The plugins folder's plugins now — see `PipelineDeps.plugins`. */
  plugins?: () => PluginSet | undefined,
): ProxyHandler {
  const parsedBackends = parseBackendUrls(config);
  const pipelines = new PipelineTable({ config, authorize, pathFilter, forwarderFor, parsedBackends, nodeModules, plugins });

  const handler = async (req: IncomingMessage, res: ServerResponse): Promise<void> => {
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

      // `principal` is set by `authorize`, which is what establishes it.
      const ctx = new RequestContext(
        req.method ?? 'GET',
        path,
        { ...forwardHeaders, host: initialResolved?.url.host ?? req.headers.host ?? '' },
        initialSpec,
        new NodeRequest(req, res, config, { spec: initialSpec, resolved: initialResolved }),
      );
      await pipelines.for(route).run(ctx);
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
  return Object.assign(handler, { pipelines });
}
