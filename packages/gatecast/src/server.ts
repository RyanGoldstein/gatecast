import type { BackendFunction } from './functions.js';
import { IncomingMessage, ServerResponse, Server } from 'node:http';
import type { Duplex } from 'node:stream';
import { closeGrpcSessions } from './grpc-upstream.js';
import { compileTranscode, routeTranscode, setRouteTranscode, withCodecEngine } from './route-transcode.js';
import { compileRouteGraphql, routeGraphql } from './graphql/stage.js';
import { handleSession, resolveSession, type ResolvedSession, type SessionOptions } from './session.js';
import { expandRoutePresets, siteOrigins, type PresetContext } from './site.js';
import { ConnectionRegistry, withRegistry } from './registry.js';
import { sessionPublicKey } from './session.js';
import { DEFAULT_SESSION_COOKIE, DEFAULT_SESSION_TTL_SECONDS } from './session-core.js';
import { readBounded } from './route-transcode.js';
import { checkTrustedProxies, clientAddress, type ClientHeader } from './client-address.js';
import { ConnectionCaps, Limiter, resolveRateLimit } from './rate-limit-core.js';
import { compileRouteOptions, type CompiledRouteOptions } from './route-options.js';
import { BY_REFERENCE_CONTENT_TYPE, messagingEnabled, refQuery } from './by-reference-rules.js';
import { takeRef } from './by-reference.js';
import { FleetStore } from './rate-store.js';
import { globMatch } from './glob.js';
import { admitConnection, callerOf, connectionLimits, limitedAction } from './limits.js';
import { ipPermits, resolveIpList } from './ip-list.js';
import { corsAllows, corsResponseHeaders } from './cors-core.js';
import { expandRules, parseRules } from './auth/net.js';
import { configurePeerMesh, deliverSignal, isSignal, signalEligible, type PeerMeshOptions } from './peer-mesh.js';
import { startStunServer, type StunOptions, type StunServer } from './stun.js';
import { createListener, resolveTls, describeTls, watchTlsMaterial, watchTlsFiles, readPem, tlsForHttp2 } from './tls.js';
import { compileResponseHeaders, stampResponseHeaders } from './response-headers.js';
import type { TlsOptions } from './tls.js';
import { HttpHeaders } from './http.js';
import { existsSync } from 'node:fs';
import { readdir, stat } from 'node:fs/promises';
import { join } from 'node:path';
import { loadConfig, ConfigOverrides } from './config.js';
import type { BackendEntry } from './config.js';
import { createProxyHandler, HooksInput, ResolvedRoute, parseBackendUrls } from './proxy.js';
import { loadPlugins, routePlugins, type PluginLimits, type PluginObserver, type PluginSet } from './plugins/index.js';
import { createNodeModuleWarner, NATIVE_PUBSUB_TRANSPORTS, nodeModulesOf, type ModuleHostOptions, type NodeModule } from './module-host.js';
import { defaultHooks, ProxyHooks, type RouteHandler, Context, ProxyResponseContext, ConnectionInfo } from './hooks.js';
import { lazyBody, assertFlow } from './module.js';
import type { ClientMessageContext } from './hooks.js';
import { hookMaskOf, HookMask } from './hooks.js';
import { loadHandlerEntries, createRouter, resolveRoute } from './router.js';
import { resolveFallback, notFoundRoute } from './fallback.js';
import type { PrincipalResolver } from './match-context.js';
import { authKey, rememberAuth } from './auth/memo.js';
import type { LoadedHandler } from './router.js';
import { logPolicy } from './policy-summary.js';
import { resolveEngine, setActiveEngine, warnAboutEngineCost } from './engine.js';
import { resolveRpcLimits } from './rpc.js';
import { nativeBindings } from './native.js';
import type { PrincipalHeaderOptions } from './principal-header.js';
import { forwarderFor, planPipeline, planRoutePipelines, stageEngineOf } from './pipeline-plan.js';
import { onSubscriptionsRevoked, revokeSubscriptions, type RevokeOptions } from './topics.js';
import { configureConnectionInfo, forgetTopicDecisions } from './pubsub-handler.js';
import { UpstreamAltSvc } from './alt-svc.js';
import type { NativeForwarder } from './native.js';
import { Overrides, reconfigure } from './reconfigure.js';
import type { UpstreamTlsOptions } from './upstream-tls.js';
import type { ForwardedMode } from './forwarded.js';
import type { RoutePlan } from './pipeline-plan.js';
import { drainServer, DEFAULT_PRE_STOP_DELAY_MS, DEFAULT_DRAIN_TIMEOUT_MS } from './drain.js';
import type { DrainOptions } from './drain.js';
import { readIntEnv } from './env.js';
import { nativeAvailable } from './native.js';
import type { RpcLimits } from './rpc.js';
import type { EngineResolution } from './engine.js';
import {
  assertStagesImplemented,
  describeRoutePipelines,
  EngineConfigError,
  modulesForcedJs,
  toRuntimeEngine,
  STAGE_IMPLEMENTED,
} from './pipeline-plan.js';
import type {
  ListenerConfig,
  ServerEngineConfig,
  EngineName as PipelineEngineName,
} from './pipeline-plan.js';
import { parseProxyPath, parsePublishPath, getConnection, verifySignature, formatResponseForPush, onConnectionClosed } from './connections.js';
import type { ControlUrlOptions } from './connections.js';
import { signalFrame } from './frames.js';
import { findSubscribers } from './topics.js';
import type { TopicMessage } from './topics.js';
import { addTopicHandler, removeTopicHandler, dispatchToTopicHandlers } from './topic-handlers.js';
import type { TopicHandler } from './topic-handlers.js';
import { isSSERequest, establishSSE } from './sse.js';
import {
  createOriginPolicy,
  refusalOf,
  rejectionOf,
  withOriginCheck,
  type OriginPolicy,
} from './origins.js';
import { handleUpgrade, rejectUpgrade } from './ws.js';
import { handleClientMessage } from './message-handler.js';
import { setStateReply, tryHandlePubSub, type PubSubResponse } from './pubsub-handler.js';
import { pushLive } from './join-hold.js';
import type { PubSubServerHooks, PubSubCaller } from './pubsub-handler.js';
import type { PubSubMessage } from './pubsub-message.js';
import { buildBrowserBundles, BUNDLE_IMMUTABLE_CACHE, BUNDLE_REDIRECT_CACHE, BUNDLE_SHORT_CACHE, type BrowserBundles } from './browser-bundle.js';
import { setLogPrefix, logPrefix, logError, logInfo, logWarn, setLogger, setLogTimestamps } from './log.js';
import { logRejection } from './rejection-log.js';
import { upstreamOf } from './upstream.js';
import { debug } from './debug.js';
import { randomUUID } from 'node:crypto';
import { createReadyCheck, type ReadyCheck } from './ready.js';
import { serveHttp3Pipe, protocolVersion, type Http3Pipe } from './h3-socket.js';
import { nativeAuthFor, planNativeRoutes, startNativeTcp, type NativeTcp, type NativeTcpBindings } from './native-tcp.js';
import { configureReplay, recordForReplay, replayRules, setReplayDirected, setReplayRemote } from './replay.js';
import { publishToSubscribers } from './publish.js';
import { CLUSTER_TOPIC, HOP_HEADER, clusterEnabled, instanceTag, isReservedTopic, parseRoutedPath, routeDecision, type ClusterSetting } from './cluster-route.js';
import { Cluster, forwardRouted, getCluster, receiveClusterMessage, setCluster } from './cluster.js';
import { Leadership, setLeadership, getLeadership, type LeaderChange, type TopicLeader, type TopicStateValue } from './leadership.js';
import { Presence, setPresence, getPresence } from './presence.js';
import { messagingPipelines } from './messaging-pipeline.js';
import { presenceRules, type PresenceMember, type PresenceRule } from './presence-rules.js';
import { leadershipRules, TRANSFER_REQUEST_HEADER, type LeadershipRule } from './leadership-rules.js';
import { PEER_PATH, REPLAY_ANSWER_MAX_BYTES, REPLAY_REQUEST_HEADER, decodeReplayAnswer, type PeerConfig } from './peer-rules.js';
import { PeerTransport } from './peer.js';
import { resolveGossip, type GossipConfig } from './gossip-rules.js';
import { ReplayRemote, getReplayRemote, setReplayRemoteInstance } from './replay-remote.js';
import { serveWebhook, webhookIntake, webhookPath, type Webhook, type WebhookOptions } from './webhooks.js';
import { redisKeyBase } from './pubsub/plugins/redis.js';
import { createPubSubRuntime, type PubSubRuntime } from './pubsub/registry.js';
import type { DecodedPublish, SubscriberRef } from './pubsub/types.js';
import { createAuthRuntime, type AuthRuntime, type AuthSelector } from './auth/registry.js';
import {
  assertAuthPathsResolvable,
  createAuthorizer,
  defaultAuthorizer,
  type RequestAuthorizer,
} from './auth/gate.js';
import { getPrincipal, setPrincipal } from './auth/principal.js';
import { connectionMetadata } from './auth/connection.js';
import type { RequestKind, SurfaceName } from './auth/types.js';
import {
  dedicatedPorts,
  resolveSurfaces,
  surfaceFor,
  surfacesOn,
  isControlPathElsewhere,
  bundlePath,
  frameCsp,
  frameHtml,
  warnAboutSurfaces,
  DEFAULT_PREFIX,
  type ControlEndpoint,
  type ResolvedSurface,
  type SurfaceConfig,
} from './surfaces.js';
import { setDefaultTokenSources, setSubprotocolPrefix } from './auth/token-sources.js';
import {
  createAuthPathPolicy,
  createPathFilter,
  mergeRules,
  pathOf,
  stripPathPrefix,
  warnIfControlPathsExcluded,
  type AuthPathPolicy,
  type PathFilter,
} from './paths.js';
import {
  initTelemetry,
  getInstruments,
  getTracer,
  extractTraceContext,
  SpanStatusCode,
  type TelemetryOptions,
  type TelemetryClient,
  recordBytes,
  recordRefusal,
} from './telemetry.js';
import { SpanKind } from '@opentelemetry/api';

/**
 * Default `Alt-Svc` cache lifetime, in seconds (24h).
 *
 * ⚠ Matches the Rust listener's default deliberately: the two implementations
 * advertise the same thing, so a client's behaviour does not depend on which
 * engine happened to serve the response that carried the header.
 */

const DEFAULT_ALT_SVC_MAX_AGE = 86_400;

/**
 * The port an HTTPS client reaches a public service on, and therefore the
 * default advertised for HTTP/3.
 *
 * ⚠ Not `config.port`. See where this is used: the two are different numbers
 * whenever anything sits in front, which here is always.
 */
const DEFAULT_HTTPS_PORT = 443;

/**
 * Why every route is handed to JavaScript under `engine.modules: "js"` — the
 * native listener's `disabled` reason, and the startup line that says so.
 */
export const MODULES_JS_HANDOVER = 'engine.modules is "js": every module runs in JavaScript';


// ── Options ──────────────────────────────────────────────────────────

export interface ServerOptions {
  /**
   * Backends needing resolution — see `ConfigOverrides.rawBackends`. Whatever
   * the host application read from its own configuration (historically the
   * `BACKENDS` variable) goes here; `backends` takes already-resolved URLs.
   */
  rawBackends?: string | Record<string, string | import('./config.js').BackendEntry>;

  /**
   * Per-plugin pub-sub configuration, keyed by plugin name — e.g.
   * `{ elasticsearch: { url, index, apiKey } }`. Import the config interface a
   * plugin exports to have the compiler check the literal.
   *
   * This library reads no environment; a plugin with no entry gets `{}` and, if
   * it needs configuration to run, is simply never activated.
   */
  pubsubConfig?: Readonly<Record<string, object>>;

  /** Per-plugin auth configuration, keyed by plugin name. */
  authConfig?: Readonly<Record<string, object>>;

  /** Port to listen on. Overrides the PORT env var. Default: 3000. */
  port?: number;

  /**
   * Path to the directory containing route handler .js modules.
   * If not specified, auto-discovers by checking (relative to process.cwd()):
   *   1. ./handlers
   *   2. ./src/handlers
   *   3. ./lib/handlers
   * Set to `false` to disable handler loading entirely.
   */
  handlersDir?: string | false;

  /**
   * Programmatic hooks — when provided, handler directory loading is skipped.
   * These hooks are merged with defaultHooks.
   */
  hooks?: Partial<ResolvedRoute>;

  /**
   * The plugins folder (docs/PLUGINS.md): WebAssembly components (`.wasm`),
   * and under Node JavaScript plugins (`.js`, `.mjs`, `.cjs`), each exporting
   * its name. A route runs the ones its `plugins` names. The same setting as
   * gatecast-server's `pluginsDir` (env `PLUGINS_DIR`). Read at startup, and
   * again on a reconfigure when its files changed. A file that is not a
   * plugin, or a component built against another version of the module
   * world, refuses the start.
   */
  pluginsDir?: string;

  /**
   * The sandbox's limits for every WebAssembly plugin — the same names as
   * gatecast-server's `pluginLimits` (env `PLUGIN_MEMORY_BYTES`,
   * `PLUGIN_TIMEOUT_MS`, `PLUGIN_INSTANCES`, `PLUGIN_ALLOW_HTTP`).
   * JavaScript plugins run in-process and have none.
   */
  pluginLimits?: PluginLimits;


  /**
   * Route for a request no handler matched. Default: a built-in that answers
   * **404**.
   *
   * Before 3.0.0 there was none, so an unmatched request inherited no `backend`
   * and the proxy resolved the one literally named `default` — silently
   * forwarding everything unmatched to it, or answering 502 "Unknown backend:
   * default" when no such backend existed. Set `false` to restore that, which is
   * what a deployment using this as a catch-all in front of a single upstream
   * wants; pass a handler to answer unmatched traffic some other way.
   */
  fallback?: RouteHandler | false;

  /**
   * Override backend configuration. When provided, skips BACKENDS env var parsing.
   * Keys are backend names, values are URL strings.
   */
  backends?: Record<string, string>;

  /**
   * Backends that are functions in this process, by name (`docs/FUNCTIONS.md`):
   * a socket RPC, a bare client message or an SSE client's message naming one
   * (`request.backend`, or the route's `backend`) calls the function instead of
   * making an HTTP request. `appBackend(app)` serves an Express or Nest app
   * this way; `grpcBackend({ spec, methods })` binds functions to the rpcs of
   * an OpenAPI spec. A name may not also be in `backends`. They serve
   * messages, not proxied HTTP.
   */
  functions?: Record<string, BackendFunction>;

  /**
   * Path prefix to strip before forwarding. Overrides STRIP_PREFIX env var.
   */
  stripPrefix?: string;

  /**
   * Log prefix used in console.log/console.error messages.
   * Default: "gatecast"
   */
  logPrefix?: string;

  /**
   * Where gatecast's own lines go — the startup summary, drains, errors: an
   * application logging JSON (Powertools, pino, …) passes its logger
   * (`{ info, warn, error }`) and they join its stream. Default: the console.
   * Process-wide, as `logPrefix` is.
   */
  logger?: import('./log.js').GatecastLogger;

  /**
   * Start each line gatecast prints (and each `NODE_DEBUG=gatecast` line) with
   * the time, ISO 8601 in UTC. Default off. Lines handed to `logger` are not
   * stamped. Process-wide, as `logger` is.
   */
  logTimestamps?: boolean;

  /**
   * OpenTelemetry configuration.
   * When provided, initializes meter, tracer, and metric instruments.
   * The consuming application should set up the OTel SDK before calling startServer().
   */
  telemetry?: TelemetryOptions;

  /**
   * Called once the server is listening, with the publish endpoint path
   * (e.g. `/_/publish`). Topics append as path segments.
   *
   * An **observer** — it runs alongside the active transport's `start()`, it
   * does not replace it. Renamed from `onSubscribe` in 3.0.0, which collided
   * confusingly with `PubSubPlugin.onSubscribe(topic, subscriber, ctx)` and
   * described subscribing to a topic, which is not what it does.
   */
  onListening?: (publishPath: string) => void | Promise<void>;

  /**
   * Called when the server is shutting down (`server.close()`).
   *
   * An **observer** — it runs alongside the active transport's `stop()`.
   */
  onShutdown?: () => void | Promise<void>;

  /**
   * Custom decoder for publish endpoint POST bodies — typically unwrapping a
   * broker envelope. Receives the raw body, the request headers, the topic from
   * the URL, and `next`: the active transport's own decoder.
   *
   * Return `{ topic, message }` to fan out, `null` to acknowledge without fanning
   * out, or `undefined` to fall through to plain JSON parsing. When this option
   * is not set the transport's decoder runs directly.
   *
   * **Call `next()` unless you mean to replace the transport's decoding.**
   * Before 3.0.0 this option displaced it silently, which meant setting it on an
   * `sns` deployment quietly disabled SNS signature verification.
   *
   * @example
   *   async decodePublishMessage(body, headers, urlTopic, next) {
   *     const decoded = await next();            // transport unwraps + verifies
   *     if (!decoded) return decoded;
   *     return { ...decoded, topic: rewrite(decoded.topic) };
   *   }
   */
  decodePublishMessage?: (
    body: Buffer,
    headers: HttpHeaders,
    urlTopic: string,
    next: () => Promise<DecodedPublish | null | undefined>,
  ) => Promise<DecodedPublish | null | undefined> | DecodedPublish | null | undefined;

  /**
   * Limits for request/response messages (`{ _ref, request }`) over a persistent
   * connection — see `rpc.ts`. Falls back to `RPC_MAX_IN_FLIGHT` /
   * `RPC_TIMEOUT_MS`, then to 32 in flight and a 30s timeout.
   */
  rpc?: Partial<RpcLimits>;

  /**
   * Terminate TLS in the proxy rather than upstream — see `tls.ts`.
   *
   * Omitted (the default) keeps today's behaviour exactly: the load balancer
   * holds the certificate and the pod serves plaintext. Setting it buys the two
   * things an NLB cannot do — **mTLS**, and **HTTP/3 sharing port 443 with
   * HTTPS** — at the cost of owning a certificate lifecycle.
   *
   * Falls back to `TLS_CERT` / `TLS_KEY` / `TLS_CLIENT_CA` from the environment.
   */
  tls?: TlsOptions;

  /**
   * HTTP/2 beside HTTP/1.1 on TLS listeners, by ALPN (default `true`).
   * WebSockets stay on HTTP/1.1. `false` serves HTTP/1.1 only. See `http2.ts`.
   */
  http2?: boolean;

  /**
   * HTTP/2 with prior knowledge on PLAINTEXT listeners too (default `false`):
   * each new connection's first bytes are read to tell the HTTP/2 preface
   * (what a gRPC client sends without TLS) from HTTP/1.1. Off by default: the
   * load balancer in front of a plaintext gateway speaks HTTP/1.1, and reading
   * ahead on every connection is work most deployments never need. Needs
   * `http2` (not `false`).
   */
  h2c?: boolean;

  /**
   * Serve the browser files (`<prefix>/client.js`, its types and worker) even
   * when no route has messaging — for `gatecast.session()` and
   * `gatecast.diagnose()`. Implied by any session (`session`, or a route's).
   * Default: false.
   */
  browserTools?: boolean;

  /**
   * Which implementation runs each pipeline stage — see `engine.ts`.
   *
   * Every stage defaults to `js`, so supplying nothing changes nothing. A stage
   * set to `rust` on a host without `@gatecast/native` degrades
   * to `js` with one startup warning rather than failing to boot.
   *
   * `modules: 'js'` runs every module in JavaScript while the listeners stay
   * as configured — the native TCP listener hands every route over, and the
   * QUIC listener still serves HTTP/3. A stage set to anything but `js` beside
   * it is refused; so is `http3Upstream`, whose QUIC client is native.
   *
   * @example
   *   engine: { topics: 'native', codec: 'native' }
   *   engine: { modules: 'js' }  // listener: { engine: 'native', http3: true } stays native
   */
  engine?: ServerEngineConfig;

  /**
   * What owns the socket, and what matches routes.
   *
   * ⚠ Separate from `engine` because neither can be overridden per route: the
   * listener owns the socket before anything is matched, and the router *is*
   * the matching. Requesting a capability here selects the engine that provides
   * it — `{ http3: true }` implies a native listener without being told twice.
   *
   * Additive: omitting it leaves `engine` behaving exactly as before.
   */
  listener?: ListenerConfig;

  /**
   * Named ways into the proxy — see `surfaces.ts`.
   *
   * Each surface groups control endpoints on an address, with its own trust
   * level and authentication. Requests are tagged with the surface they arrived
   * through, which is what lets a plugin authenticate by provenance.
   *
   * Replaces the 2.x `controlPath`, which could only express a fixed
   * backend/frontend pair and welded `publish` to `callback` — so SNS could not
   * reach `publish` publicly while `callback` stayed internal.
   *
   * @example
   *   surfaces: {
   *     public:   { endpoints: ['client', 'worker', 'message'], proxy: true },
   *     internal: { port: 3001, endpoints: ['publish', 'callback'],
   *                 auth: 'internal', trusted: true },
   *   }
   */
  surfaces?: Record<string, SurfaceConfig>;

  /**
   * Base URL for callback URLs (e.g. "http://10.0.1.42:3000").
   * When set, callback URLs use this instead of the request's Host header.
   * On EKS, set this to `http://${POD_IP}:${PORT}` so callbacks route directly
   * to the pod that owns the connection, bypassing the load balancer.
   */
  callbackBaseUrl?: string;

  /**
   * Minify the browser client and worker bundles.
   * Reduces whitespace and syntax but never mangles identifiers.
   * Default: false.
   */
  minifyBrowser?: boolean;

  /**
   * Headers set on EVERY response, replacing any same-named header a backend
   * or route sends — e.g. `{ 'build-version': '1.4.2' }`. Validated at
   * start: an invalid name or value fails `startServer`. Mirrors
   * gatecast-native's `ServerOptions::response_headers`; see
   * `response-headers.ts`. Default: none.
   */
  responseHeaders?: Readonly<Record<string, string>>;

  /**
   * This deployment's version (`'1.4.2'`, a build id): the OpenTelemetry
   * `service.version` unless `telemetry.serviceVersion` is given, the start-up
   * log, and — with `versionHeader` — a header on every response. gatecast
   * does not look for one itself: how a build learns its version is the
   * deployment's business.
   */
  version?: string;

  /** The response header carrying `version` (e.g. `'x-build-version'`). Default: none. */
  versionHeader?: string;

  /**
   * The web origins the deployment's browsers load from (`docs/SESSION.md`,
   * "Presets"): `{ origins: ['https://app.example.com'] }`, checked strictly.
   * What a route's `browser`, `sessionMint` and `mount` build on.
   */
  site?: import('./site.js').SiteOptions;

  /**
   * AWS credentials for routes with `signAws` (`docs/AWS.md`): a credential
   * set, or a provider such as `awsCredentials({ env: process.env })` from
   * `gatecast/aws`.
   */
  awsCredentials?: import('./aws/sigv4.js').AwsCredentialSource;

  /** Default connection path baked into the browser client bundle (e.g. '/events'). Default: '/'. */
  connectionPath?: string;

  /**
   * Webhook intake (`webhooks.ts`): third-party POSTs under `webhooks.path`,
   * answered 202, handed to `onWebhook` and — with `topic` — published, raw
   * body intact. Off unless set.
   */
  webhooks?: WebhookOptions;

  /**
   * Session handoff (`docs/SESSION.md`): `<prefix>/session` mints a short-lived
   * token on `mint.hosts` and, on `accept.hosts`, keeps it as a host-only
   * cookie the `signed` method reads (`cookieName`). Off unless set. ⚠ Refused
   * on a trusted surface.
   */
  session?: import('./session.js').SessionOptions;
  /**
   * Who the client is behind trusted proxies (`docs/LIMITS.md` §1): for
   * limits, IP lists and logs (`client.address` on the request span), ⚠ never
   * for auth, which reads the socket's peer only. Default: the socket peer.
   */
  clientAddress?: import('./client-address.js').ClientAddressOptions;
  /**
   * Timeouts (`docs/LIMITS.md` §4), in milliseconds; 0 turns one off.
   * - `headersMs`: longest wait for a request's headers (slowloris). Default
   *   10 000. HTTP/1.1. Off: Node's own default (60 s) still applies.
   * - `backendHeadersMs`: longest wait for a backend's response headers, from
   *   when the request starts. Past it: 504, not retried. Default 60 000.
   */
  timeouts?: { headersMs?: number; backendHeadersMs?: number; sseKeepAliveMs?: number };
  /** Largest request head (request line and headers). Default 16 KiB; larger is 431. HTTP/1.1. */
  maxHeaderBytes?: number;
  /**
   * Server-wide IP lists (`docs/LIMITS.md` §6), against the client address
   * (`clientAddress`), for every request after the path filter: an address on
   * `denyCidrs` is refused (403); with `allowCidrs`, only addresses on it are
   * served. Routes may set their own as well.
   */
  allowCidrs?: readonly string[];
  denyCidrs?: readonly string[];
  /**
   * WebSocket limits. `maxMessageBytes`: the largest message a client may
   * send; past it the connection closes with 1009. Default 8 MiB, Rust's.
   */
  websocket?: { maxMessageBytes?: number };
  /**
   * Rate limits and connection caps (`docs/LIMITS.md` §2, §3), per process.
   * - `rate`: GCRA limits on `requests`, `connections`, `messages`,
   *   `publishes` or `subscribes`, keyed by `ip` (the client address, see
   *   `clientAddress`), `user`, `user-or-ip`, `header:<name>`, `route` or
   *   `global`. Over a limit: 429 with `Retry-After`.
   * - `connections`: `total` open (503 past it) and `perKey` open per `key`
   *   (429).
   * - `subscriptionsPerConnection`: past it a subscribe is refused.
   */
  limits?: {
    rate?: readonly import('./rate-limit-core.js').RateLimitOption[];
    connections?: import('./rate-limit-core.js').ConnectionCapsOption;
    subscriptionsPerConnection?: number;
    /**
     * Where the rate-limit buckets live: `'local'` (default, per process) or
     * `'redis'` (the whole fleet, in the pub-sub transport's Redis —
     * `pubsubConfig.redis`). When Redis cannot answer within 50 ms, this
     * process's bucket answers (`proxy.limits.store_errors`).
     */
    store?: 'local' | 'redis';
  };

  /** Each webhook received under `webhooks.path`, body byte for byte. Fire-and-forget; an error is logged. */
  onWebhook?: (webhook: Webhook) => void | Promise<void>;

  /**
   * Called when a realtime connection (WebSocket or SSE) opens, on every route —
   * after the route's own `onConnected`. Fire-and-forget; an error is logged.
   */
  onClientConnect?: (info: ConnectionInfo) => void | Promise<void>;

  /**
   * Called when a realtime connection closes, on every route — after the
   * route's own `onDisconnected` (so after its `disconnectDelay`).
   */
  onClientDisconnect?: (info: ConnectionInfo) => void | Promise<void>;

  /** Called after a client successfully subscribes to a topic via pub-sub message. */
  onClientSubscribe?: (topic: string, info: ConnectionInfo) => void | Promise<void>;

  /** Called after a client successfully unsubscribes from a topic via pub-sub message. */
  onClientUnsubscribe?: (topic: string, info: ConnectionInfo) => void | Promise<void>;

  /**
   * Called when a client publishes a message via pub-sub.
   * Use this to forward the message to an external pub-sub system.
   */
  onClientPublish?: (message: PubSubMessage, info: ConnectionInfo) => void | Promise<void>;

  /**
   * Called when a message is published locally, to carry it to other instances.
   * Local fan-out has already happened. `next` is the active transport's own
   * `publish`.
   *
   * **Call `next()` unless you mean to replace cross-instance delivery.**
   * Before 3.0.0 this option displaced the transport silently — the configured
   * broker simply stopped being written to, with no error and no log line.
   *
   * @example
   *   async onPublish(topic, message, next) {
   *     metrics.published.add(1, { topic });
   *     await next();                            // transport still delivers
   *   }
   */
  onPublish?: (
    topic: string,
    message: Record<string, unknown>,
    next: () => Promise<void>,
  ) => void | Promise<void>;

  // ── Plugins ────────────────────────────────────────────────────────
  // The callbacks above are per-server hooks: five observers
  // (`onListening`, `onShutdown`, `onClientSubscribe`, `onClientUnsubscribe`,
  // `onClientPublish`) and two that wrap the active transport (`onPublish`,
  // `decodePublishMessage`). For anything that amounts to "talk to a broker" or
  // "verify a credential", prefer a plugin: it is the same contract, named,
  // discoverable and testable on its own.

  /**
   * Cross-instance pub-sub transport.
   * - a plugin name (e.g. `'sns'`) or list of names: activate exactly those
   * - `false`: no external transport; the proxy fans out locally only
   * - omitted: activate the first plugin, in priority order, whose configuration
   *   is present — `sns` (priority 10) ahead of `redis` (20)
   * - `'peer'`: instances connect to each other, no broker
   *   (docs/PEER-TRANSPORT.md; `pubsubConfig.peer`). Only ever by name.
   *
   * `onPublish` and `decodePublishMessage` wrap the selected plugin's `publish`
   * and `decode` rather than replacing them — each receives the plugin's own
   * implementation as `next`.
   */
  pubsub?: string | string[] | false;

  /**
   * Extra directories to load pub-sub plugins from, in addition to the built-ins.
   * Later directories win by name, so a consumer can override a built-in.
   */
  pubsubPluginsDir?: string | string[];

  /**
   * Authentication plugin applied to routes that do not name one themselves.
   * Omit (or `false`) to leave routes unauthenticated by default. A route opts out
   * of this default with `auth: false`.
   */
  auth?: string | false;

  /** Extra directories to load auth plugins from, in addition to the built-ins. */
  authPluginsDir?: string | string[];

  /**
   * Auth plugins supplied in code. Merged after the directories, so they win by
   * name. Use this for authentication the package cannot ship — provenance rules
   * that depend on how a deployment is wired, most often. The plugin receives the
   * same `ctx.connection` (listener, peer address, TLS) as any other.
   */
  authPlugins?: readonly import('./auth/types.js').AuthPlugin[];

  /** Pub-sub plugins supplied in code. Merged after the directories. */
  pubsubPlugins?: readonly import('./pubsub/types.js').PubSubPlugin[];

  /**
   * Auth plugin gating the backend publish endpoint (`{prefix}/publish/{topic}`).
   *
   * That endpoint publishes to any topic without holding a connection, which is
   * correct for an in-cluster backend and unacceptable from the internet. Name a
   * plugin (`'internal'` gates it by listener and peer network) to require one.
   * `false` or omitted leaves it open, which is the existing behaviour — note
   * that AWS SNS delivers from public addresses, so a deployment using the `sns`
   * transport cannot simply close it.
   */
  publishAuth?: string | false;

  /**
   * Server-wide default for `RouteHandler.onTopicAuth` — applied to routes that
   * define none. Returning `false` rejects the pub-sub action.
   */
  onTopicAuth?: ProxyHooks['onTopicAuth'];

  /**
   * Permitted credential transports, e.g. `['bearer', 'cookie']`. Overrides the
   * `JWT_TOKEN_SOURCES` env var. Default: everything except `query`.
   */
  tokenSources?: readonly import('./auth/token-sources.js').TokenSourceName[];

  /** Prefix identifying the credential-bearing WebSocket subprotocol. Default: `bearer.`. */
  subprotocolPrefix?: string;

  /**
   * Paths the proxy will serve, as prefixes or globs. When set this is a complete
   * inventory — anything not matching is refused, **including the proxy's own
   * control endpoints**, so include the surface prefix (`/_/**` by default,
   * or whatever `surfaces[].prefix` sets) if you use them.
   *
   * ⚠ This said `${controlPath}/**`, naming an option REMOVED in 3.0.0 — an
   * instruction that could not be followed, in the one setting where getting it
   * wrong refuses the proxy's own endpoints.
   *
   * Overrides the `ALLOW_PATHS` env var.
   */
  /**
   * How the verified principal is reported to backends.
   *
   * Absent means `proxy-principal-id` with claims omitted. The header is
   * stripped from inbound requests and set from the verified principal either
   * way — this only chooses the names.
   */
  principalHeader?: PrincipalHeaderOptions;

  /** How the proxy presents itself to backends over TLS — see `upstream-tls.ts`. */
  upstreamTls?: UpstreamTlsOptions;

  /**
   * Which forwarding headers to emit.
   *
   * - `both` (default) — `Forwarded` AND the `X-Forwarded-*` trio
   * - `standard` — RFC 7239 `Forwarded` only
   * - `legacy` — `X-Forwarded-*` only
   * - `none` — neither
   *
   * ⚠ Narrow it only when you know what every backend behind this proxy reads.
   * `standard` is the correct answer and the one most likely to break something.
   */
  forwarded?: ForwardedMode;

  /**
   * Backends that must never be upgraded to HTTP/3, whatever they advertise.
   *
   * ⚠ A starting point, not the final word: `runtime()` reports the live list
   * and an operator can add to it without a restart. A deployment-time list
   * that could not be changed would be useless in the situation it exists for.
   */
  http3UpstreamOptOut?: readonly string[];

  /**
   * What a persistent connection remembers from its handshake.
   *
   * `headers`: an ALLOWLIST of request headers copied onto `ConnectionInfo`,
   * for backends that authorize on more than the bearer token. Nothing is
   * kept unless named here.
   */
  connectionMetadata?: { readonly headers?: readonly string[] };

  /**
   * Upgrade backends that ADVERTISE HTTP/3 (via `Alt-Svc` on their responses)
   * to QUIC upstream. `ca` is the PEM bundle (or a path to one) that signs
   * their certificates — required, because QUIC is TLS and the public PKI does
   * not sign in-cluster names.
   *
   * ⚠ Needs the native addon: the QUIC client is Rust. Absent the addon, this
   * is logged and ignored; discovery still records what backends advertise.
   */
  http3Upstream?: { readonly ca: string };

  /**
   * Let browsers on the same topic talk DIRECTLY (WebRTC data channels), with
   * this proxy as signaling channel and fallback relay — see peer-mesh.ts and
   * the browser client's `mesh(topic)`. Off unless given.
   *
   * ⚠ With `candidates: 'all'` members learn each other's public IP address
   * (that is what STUN discovers). `'lan'` keeps connections inside a network,
   * `'private'` inside private address space, `'none'` makes every member go
   * through the relay (docs/PEER-MESH.md).
   */
  peerMesh?: PeerMeshOptions;

  /**
   * Serve STUN (RFC 5389 Binding) on a UDP port, so `peerMesh.iceServers` can
   * point at this deployment rather than a third party. Needs the load balancer
   * to forward UDP with the client's source address intact.
   */
  stun?: StunOptions;

  allowPaths?: string | readonly string[];

  /**
   * Paths the proxy refuses, as prefixes or globs. Evaluated after `allowPaths`
   * and wins over it, so this is the reliable way to take a path out of service.
   * Combined with the `DENY_PATHS` env var, so a baseline set here cannot be
   * loosened at runtime — configuration can only add to it.
   */
  denyPaths?: string | readonly string[];

  /**
   * Status returned for a refused path. Default: 404 — a disabled path should
   * look absent rather than advertise that it exists and is being withheld.
   * A single value, so this takes precedence over `DISABLED_PATH_STATUS`.
   */
  disabledPathStatus?: number;

  /**
   * Paths that must authenticate, as prefixes or globs.
   *
   * Overrides a route's own `auth: false`, and applies the server-wide `auth`
   * plugin to routes that name none. Use it for a rule that belongs to the
   * deployment rather than to the handler — and that you may need to change
   * without a release. Combined with the `AUTH_PATHS` env var, so a baseline set
   * here cannot be loosened at runtime.
   *
   * Startup fails if this is set with no auth plugin available to satisfy it.
   */
  authPaths?: string | readonly string[];

  /**
   * Paths exempt from the server-wide `auth` default, as prefixes or globs.
   * Does **not** override `authPaths`. Combined with the `PUBLIC_PATHS` env var.
   */
  publicPaths?: string | readonly string[];


  /**
   * Origins permitted to open this proxy's own credential-bearing endpoints —
   * the SSE stream, the WebSocket upgrade and `/message`. Exact
   * (`https://app.example.com`) or glob (`https://*.example.com`); `*` permits
   * any. Combined with the `ALLOWED_ORIGINS` env var.
   *
   * Unset by default, which disables the check. Proxied traffic is never
   * affected — an upstream's CORS is the upstream's to enforce.
   *
   * This backstops `SameSite` on the session cookie. A WebSocket handshake is not
   * subject to CORS, so if cookies ever authenticate connections cross-site, any
   * page can open a socket as the logged-in user. Set this and that stops being
   * true regardless of what the cookie says.
   */
  allowedOrigins?: string | readonly string[];

  /**
   * Reject requests to those endpoints that carry no `Origin` header at all.
   * Default: false. Combined with the `ORIGIN_REQUIRED` env var.
   *
   * Leave it off unless every client is a browser. An absent `Origin` means a
   * non-browser caller, and a non-browser caller can send any origin it likes —
   * so requiring the header turns away honest clients without stopping anyone.
   */
  originRequired?: boolean;

  /**
   * Print a summary of the effective auth and path policy at startup.
   * Default: true. The answer is otherwise assembled from the server option, each
   * handler's own `auth`, and environment variables, with no single place showing
   * the outcome.
   */
  logPolicySummary?: boolean;

  /**
   * Skip the built-in plugin directories, loading only from the `*PluginsDir`
   * options. Default: false.
   */
  builtinPlugins?: boolean;

  /**
   * Identifier for this proxy process, used by transports to recognise the echo of
   * their own publishes. Defaults to a per-process UUID; set it only when a stable
   * identity across restarts is required.
   */
  instanceId?: string;

  /**
   * The cluster (docs/CLUSTER.md): instances announce themselves over the
   * pub-sub transport every 5 s and forward each other's pod-addressed
   * callback URLs. `'auto'` (default) runs it only when a route uses a
   * feature that needs it (a route's `leadership`, docs/LEADERSHIP.md, or
   * `messaging.byReference`, docs/BY-REFERENCE.md); `false` with
   * `leadership` refuses to start.
   * Off, nothing is published on `$gatecast.cluster` and callback URLs keep
   * their plain form.
   */
  cluster?: ClusterSetting;

  /**
   * The cluster's timing: how often an instance announces itself (and renews
   * its lease, and broadcasts its topic members), and how long one lasts
   * unheard. Defaults 5000 and 15000 ms; shorter in tests.
   */
  clusterTiming?: { intervalMs?: number; leaseMs?: number };

  /**
   * Gossip (docs/GOSSIP.md): the cluster's membership and failure detection
   * by SWIM over unicast UDP — instead of the transport's `hello`, so
   * traffic grows with the fleet, not its square, and one seed is enough to
   * join. Off unless set. It needs the cluster: under `'auto'` setting it
   * turns the cluster on; with `cluster: false` startServer throws. Open the
   * UDP `port` between instances (multicast is not needed).
   */
  gossip?: GossipConfig;
}

// ── Result ───────────────────────────────────────────────────────────

export interface StartServerResult {
  server: Server;
  /** The resolved surfaces, with every default filled in. */
  surfaces: readonly ResolvedSurface[];
  /** Servers created for surfaces bound to their own ports, keyed by port. */
  surfaceServers: ReadonlyMap<number, Server>;
  /** Which implementation each pipeline stage resolved to. */
  engine: EngineResolution;
  telemetry: TelemetryClient;
  /** The pub-sub plugin layer — which transports were discovered and activated. */
  pubsub: PubSubRuntime;
  /** The auth plugin layer — which schemes were discovered and are in use. */
  auth: AuthRuntime;
  on(event: 'topic', handler: TopicHandler): () => void;
  on(event: 'topic', pattern: string | RegExp, handler: TopicHandler): () => void;
  /** A topic's leader changed (docs/LEADERSHIP.md), on this instance's view. */
  on(event: 'leader', listener: (change: LeaderChange) => void): () => void;
  off(event: 'topic', handler: TopicHandler): void;
  /** Who leads `topic` (docs/LEADERSHIP.md), or null: none, or no rule leads it. */
  leader(topic: string): Promise<TopicLeader | null>;
  /**
   * The leader-held state of `topic` (docs/LEADERSHIP.md): its bytes, the
   * replay id it covers and the term of the leader that set it; null when
   * none is available here, or the topic has no state.
   */
  topicState(topic: string): Promise<TopicStateValue | null>;
  /**
   * Who is present on `topic` (docs/PRESENCE.md), cluster-wide as this
   * instance knows it, in order of joining; empty when no rule gives the
   * topic presence.
   */
  presence(topic: string): Promise<PresenceMember[]>;
  /**
   * Remove live subscriptions NOW — a revocation event's hook. Matching
   * clients are told (`{ action: 'revoked', topic }`), and the principal's
   * cached authorization decisions are dropped so the next subscribe re-asks.
   * Returns how many subscriptions were removed.
   */
  revoke(options: RevokeOptions): number;
  /** Drop cached `onTopicAuth` decisions — all, or one principal's. */
  forgetTopicDecisions(principalId?: string): number;
  /**
   * The callback URLs of a principal's live connections, from the
   * connection registry (`connectionRegistry` on a route, `docs/REGISTRY.md`)
   * — the named route's, or that of the first by name that keeps one. Empty
   * when no route keeps one; an error for a named route that keeps none.
   */
  connectionsOf(principalId: string, route?: string): Promise<string[]>;
  /**
   * Shut down without severing anything, then flush this server's telemetry.
   *
   * ⚠ Here rather than in the consumer because everything it needs to know is
   * OURS: which listeners exist (the main server plus one per surface bound to
   * its own port), that draining must precede the telemetry flush, and the
   * default timings. A consumer reimplementing this has to reach into
   * `surfaceServers` and get an ordering right whose failure mode is silent —
   * a rollout that looks clean while cutting every in-flight request.
   *
   * Idempotent, so a second signal during a drain does not start a second one.
   * Callers own anything THEY created (the host application flushes its own telemetry
   * after this resolves).
   */
  stop(options?: Partial<DrainOptions>): Promise<void>;
  /**
   * The QUIC listener, when HTTP/3 is on and could start.
   *
   * `port` is the UDP port actually BOUND — useful when `0` was requested, and
   * not necessarily the port advertised in `Alt-Svc`.
   */
  http3?: { readonly port: number };
  /** The STUN listener, when `stun` was given: the UDP port actually bound. */
  stun?: { readonly port: number };
  /**
   * Each route's resolved pipeline, as data.
   *
   * ⚠ Exposed so a host application can EMIT it. The library records what
   * happened; only the host knows where metrics go, so the question "which
   * routes pay a crossing, on which pods" was previously answerable by reading
   * one startup log by eye. `the host application` turns this into a gauge.
   */
  routePlans: readonly RoutePlan[];
  /**
   * Live runtime state the startup summary cannot know, because it changes.
   *
   * ⚠ A FUNCTION, not a snapshot. A value captured at startup would be a
   * confident lie the moment a backend advertised HTTP/3 or an operator opted
   * one out — and the whole point of these numbers is that they move.
   */
  runtime(): RuntimeState;
}

/** What the proxy has learned or been told since it started. */
export interface RuntimeState {
  /** Backends currently known to speak HTTP/3. */
  http3Backends: readonly string[];
  /** Backends explicitly excluded from the HTTP/3 upgrade. */
  http3OptedOut: readonly string[];
}

// ── Helpers ──────────────────────────────────────────────────────────

/**
 * The UDP port the QUIC listener binds: `http3BindPort`, else `http3Port`
 * (the port advertised — binding the number advertised is the normal
 * arrangement), else the TCP port's number. ⇄ Rust `Http3Settings::bind_port`.
 */
function http3BindPort(listener: Pick<ListenerConfig, 'http3Port' | 'http3BindPort'>, tcpPort: number): number {
  return listener.http3BindPort ?? listener.http3Port ?? tcpPort;
}

/**
 * Resolve hooks for an incoming request.
 * Returns the ResolvedRoute for use in SSE/WS connection establishment.
 */
async function resolveHooks(
  hooksInput: HooksInput,
  req: IncomingMessage,
): Promise<ResolvedRoute> {
  return typeof hooksInput === 'function' ? hooksInput(req) : hooksInput;
}

/**
 * The options as the rest of start-up reads them: `versionHeader` as a
 * response header; the `signed` method derived from `session.accept` when
 * not given (its keys, audience, cookie and lifetime: one session, accepted
 * everywhere it is named); `session.accept.origins` defaulting to the
 * `site`'s.
 */
function withDerivedOptions(options: ServerOptions): ServerOptions {
  let out = options;
  if (options.versionHeader !== undefined) {
    if (typeof options.version !== 'string' || options.version === '') throw new Error('versionHeader: needs version');
    out = { ...out, responseHeaders: { ...options.responseHeaders, [options.versionHeader]: options.version } };
  }
  const site = options.site === undefined ? undefined : siteOrigins(options.site.origins);
  let accept = options.session?.accept;
  if (accept && site && accept.origins === undefined) {
    accept = { ...accept, origins: site.origins };
    out = { ...out, session: { ...out.session, accept } };
  }
  const authConfig = options.authConfig ?? {};
  if (accept && authConfig.signed === undefined && accept.keys?.length && accept.audience) {
    const signed: import('./auth/plugins/signed.js').SignedConfig = {
      keys: accept.keys.map(sessionPublicKey),
      audience: accept.audience,
      userClaim: 'uid',
      cookieName: accept.cookieName ?? DEFAULT_SESSION_COOKIE,
      maxLifetimeSec: accept.maxLifetimeSec ?? DEFAULT_SESSION_TTL_SECONDS,
      ...(accept.leewaySec !== undefined ? { leewaySec: accept.leewaySec } : {}),
    };
    out = { ...out, authConfig: { ...authConfig, signed } };
  }
  return out;
}

/** What route presets expand against (`site.ts`). */
function presetContext(options: ServerOptions): PresetContext {
  const oidc = options.authConfig?.oidc as { jwksUri?: string } | undefined;
  return {
    site: options.site === undefined ? undefined : siteOrigins(options.site.origins),
    session: options.session,
    signed: options.authConfig?.signed !== undefined && (options.authConfig.signed as { keys?: unknown[] }).keys !== undefined,
    oidc: typeof oidc?.jwksUri === 'string' && oidc.jwksUri !== '',
  };
}

/**
 * The server-wide session endpoint: the sides with `hosts`. A side without
 * is shared only — routes name it (`session: 'accept'`, `browser`,
 * `sessionMint`) — and is still checked here.
 */
function serverSession(options: SessionOptions | undefined): ResolvedSession | undefined {
  if (!options) return undefined;
  resolveSession(options, true);
  const hosted: SessionOptions = {
    ...(options.mint?.hosts?.length ? { mint: options.mint } : {}),
    ...(options.accept?.hosts?.length ? { accept: options.accept } : {}),
  };
  return hosted.mint || hosted.accept ? resolveSession(hosted) : undefined;
}

/** The routes' connection registries, one per Redis, key prefix and TTL. */
class Registries {
  private readonly made = new Map<string, ConnectionRegistry>();
  private readonly byRoute = new Map<string, ConnectionRegistry>();

  constructor(routes: readonly { name: string; rule: import('./registry.js').RegistryRule }[], private readonly redis: { url?: string; keyPrefix?: string } | undefined) {
    for (const { name, rule } of routes) this.byRoute.set(name, this.make(rule, name));
  }

  private make(rule: import('./registry.js').RegistryRule, name: string): ConnectionRegistry {
    const url = rule.url ?? this.redis?.url;
    if (!url) throw new Error(`route ${JSON.stringify(name)}: connectionRegistry needs a Redis: its url, or pubsubConfig.redis.url`);
    const full = { ...rule, url, keyPrefix: rule.keyPrefix ?? this.redis?.keyPrefix };
    const key = JSON.stringify([full.url, full.keyPrefix ?? null, full.ttlSeconds]);
    let registry = this.made.get(key);
    if (!registry) {
      registry = new ConnectionRegistry(full);
      this.made.set(key, registry);
    }
    return registry;
  }

  of(route: ResolvedRoute): ConnectionRegistry | undefined {
    if (!route.registry) return undefined;
    return (route.name !== undefined ? this.byRoute.get(route.name) : undefined) ?? this.make(route.registry, route.name ?? 'route');
  }

  async lookup(principalId: string, route?: string): Promise<string[]> {
    // No route named: the first by name, as Rust picks it. ⇄ Rust `connections_of`.
    const first = [...this.byRoute.keys()].sort()[0];
    const registry = route === undefined ? (first !== undefined ? this.byRoute.get(first) : undefined) : this.byRoute.get(route);
    if (route !== undefined && !registry) throw new Error(`connectionsOf: route ${JSON.stringify(route)} keeps no connection registry`);
    return registry ? registry.lookup(principalId) : [];
  }

  async close(): Promise<void> {
    await Promise.all([...this.made.values()].map((r) => r.close()));
  }
}

/**
 * A connection's route, with the server-wide `onClientConnect` /
 * `onClientDisconnect` run after the route's own lifecycle hooks — so they
 * hold for every route, loaded or programmatic, on both transports.
 */
function withClientLifecycle(route: ResolvedRoute, options: Pick<ServerOptions, 'onClientConnect' | 'onClientDisconnect'>, registries?: Registries): ResolvedRoute {
  const registry = route.registry ? registries?.of(route) : undefined;
  if (registry) route = withRegistry(route as never, registry, route.name ?? 'route') as ResolvedRoute;
  const { onClientConnect, onClientDisconnect } = options;
  if (!onClientConnect && !onClientDisconnect) return route;
  const after = (own: ((info: ConnectionInfo, ctx: Context) => void | Promise<void>) | undefined, server: ((info: ConnectionInfo) => void | Promise<void>) | undefined) =>
    own || server
      ? async (info: ConnectionInfo, ctx: Context) => {
        try {
          await own?.(info, ctx);
        } finally {
          await server?.(info);
        }
      }
      : undefined;
  return { ...route, onConnected: after(route.onConnected, onClientConnect), onDisconnected: after(route.onDisconnected, onClientDisconnect) };
}

/**
 * Build a Context from an incoming request (for SSE/WS connection establishment).
 */
function buildRequestContext(
  req: IncomingMessage,
  backend: string | BackendEntry,
  stripPrefix: string,
): Context {
  const path = stripPathPrefix(req.url ?? '/', stripPrefix);

  return {
    method: req.method ?? 'GET',
    path,
    headers: { ...req.headers },
    backend,
    principal: getPrincipal(req),
    // An upgrade carries no body. Empty rather than absent, so a hook that
    // defensively reads one gets bytes instead of a surprise.
    ...lazyBody(async () => Buffer.alloc(0)),
  };
}

/**
 * Auto-discover a handlers directory relative to process.cwd().
 * Returns the first existing directory, or null if none found.
 */
function resolveHandlersDir(explicit: string | false | undefined): string | null {
  if (explicit === false) return null;
  if (typeof explicit === 'string') return explicit;

  const candidates = [
    join(process.cwd(), 'handlers'),
    join(process.cwd(), 'src', 'handlers'),
    join(process.cwd(), 'lib', 'handlers'),
  ];

  for (const dir of candidates) {
    if (existsSync(dir)) return dir;
  }

  return null;
}

/**
 * Derive ControlUrlOptions for callback and message URLs from a request's headers.
 * When control endpoints live on separate ports, the base URL is rewritten to point there.
 */
function deriveControlUrls(
  headers: HttpHeaders,
  surfaces: readonly ResolvedSurface[],
  callbackBaseUrl?: string,
  routedTag?: string,
): { callback: ControlUrlOptions; message: ControlUrlOptions } {
  const callbackSurface = surfaceFor(surfaces, 'callback');
  const messageSurface = surfaceFor(surfaces, 'message');

  const host = (headers.host ?? 'localhost').replace(/:\d+$/, '');
  const scheme = (headers['x-forwarded-proto'] as string) ?? 'http';

  /**
   * Build the base URL for a surface.
   *
   * An explicit override is used verbatim — that is the point of it, and a
   * deployment may legitimately front the proxy on a different port than it
   * binds. The one exception is a surface with its own port: the override cannot
   * possibly name it, because the two are configured independently, so taking
   * the override's port would hand out a URL nothing answers on. There the host
   * comes from the override and the port from the surface.
   */
  const baseFor = (surface: ResolvedSurface | undefined, override?: string): string | undefined => {
    if (!surface) return undefined;
    if (override) {
      const trimmed = override.replace(/\/$/, '');
      if (!surface.dedicated) return trimmed;
      const parsed = new URL(trimmed);
      parsed.port = String(surface.port);
      return parsed.origin;
    }
    return surface.dedicated ? `${scheme}://${host}:${surface.port}` : undefined;
  };

  const callback: ControlUrlOptions = { controlPrefix: callbackSurface?.prefix ?? DEFAULT_PREFIX };
  const message: ControlUrlOptions = { controlPrefix: messageSurface?.prefix ?? DEFAULT_PREFIX };

  const callbackBase = baseFor(callbackSurface, callbackBaseUrl);
  if (callbackBase) callback.baseUrl = callbackBase;
  if (routedTag) callback.instanceTag = routedTag;
  const messageBase = baseFor(messageSurface);
  if (messageBase) message.baseUrl = messageBase;
  if (routedTag) message.instanceTag = routedTag;

  return { callback, message };
}

/**
 * Classify the route type for metrics attributes.
 */
export function classifyRoute(
  url: string,
  isSSE: boolean,
  surfaces: readonly ResolvedSurface[],
): string {
  for (const surface of surfaces) {
    const { prefix } = surface;
    const bundle = bundlePath(url, prefix);
    if (bundle && !bundle.types && surface.endpoints.has(bundle.endpoint)) return bundle.endpoint;
    if (surface.endpoints.has('message') && url.startsWith(prefix + '/message/')) return 'message';
    if (surface.endpoints.has('publish') && url.startsWith(prefix + '/publish/')) return 'publish';
    if (surface.endpoints.has('callback') && url.startsWith(prefix + '/callback/')) return 'callback';
  }
  if (isSSE) return 'sse';
  return 'proxy';
}

// ── Main entry point ─────────────────────────────────────────────────

/**
 * Internal: serve on another server's requests instead of a port of our own
 * (`attachGateway`, attach.ts). Absent — always, for `startServer` callers —
 * nothing changes.
 */
export const ATTACH_TARGET = Symbol('gatecast.attachTarget');

/** `timeouts.headersMs`'s default (docs/LIMITS.md §4). ⇄ Rust `DEFAULT_HEADER_TIMEOUT`. */
export const DEFAULT_HEADERS_TIMEOUT_MS = 10_000;
/** `timeouts.backendHeadersMs`'s default. ⇄ Rust `DEFAULT_BACKEND_TIMEOUT`. */
export const DEFAULT_BACKEND_HEADERS_TIMEOUT_MS = 60_000;
/** `timeouts.sseKeepAliveMs`' default. ⇄ Rust `DEFAULT_SSE_KEEPALIVE`. */
export const DEFAULT_SSE_KEEPALIVE_MS = 25_000;
/** `maxHeaderBytes`' default: Node's. ⇄ Rust `DEFAULT_MAX_HEADER_BYTES`. */
export const DEFAULT_MAX_HEADER_BYTES = 16 * 1024;

export async function startServer(options: ServerOptions = {}): Promise<StartServerResult> {
  const attachTarget = (options as { [ATTACH_TARGET]?: Server })[ATTACH_TARGET];
  const pfx = options.logPrefix ?? 'gatecast';
  setLogPrefix(pfx);
  setLogger(options.logger);
  setLogTimestamps(options.logTimestamps === true);
  options = withDerivedOptions(options);
  const responseHeaders = compileResponseHeaders(options.responseHeaders);
  if (options.version !== undefined) logInfo(`${pfx}: version ${options.version}`);

  // Initialize telemetry
  const telemetryOptions: TelemetryOptions = {
    serviceName: pfx,
    ...(options.version !== undefined ? { serviceVersion: options.version } : {}),
    ...options.telemetry,
  };
  const { client: telemetryClient } = initTelemetry(telemetryOptions);

  // Request/response limits for messages carrying an RPC envelope.
  const rpcLimits = resolveRpcLimits(options.rpc);

  // Resolve the engine selection before anything is built. Throws only on a
  // combination that cannot work; an unavailable native addon degrades to "js".
  // Resolved before anything binds: a missing half of a certificate pair should
  // fail at startup, not at the first connection.
  const http2 = options.http2 !== false;
  const tls = tlsForHttp2(resolveTls(options.tls), http2);
  // `listener: { engine: 'native' }`: the TCP socket (and TLS) in Rust, this
  // server serving only what it hands over — see native-tcp.ts.
  const nativeTcpBindings = ((): NativeTcpBindings | undefined => {
    if (options.listener?.engine !== 'native') return undefined;
    const bindings = nativeBindings() as unknown as Partial<NativeTcpBindings> | null;
    return bindings?.NativeListener && bindings.ExchangeHandler ? bindings as NativeTcpBindings : undefined;
  })();
  let nativeTcp: NativeTcp | undefined;

  // ⚠ Derived from the two current configs rather than taken directly: the
  // legacy shape's `default` filled every unset stage, which under the current
  // model would turn every boundary into a crossing. `toRuntimeEngine` applies
  // stickiness instead.
  // `engine.modules: "js"`: every module in JavaScript, the listeners as
  // configured (pipeline-plan.ts `ServerEngineConfig`).
  const modulesJs = modulesForcedJs(options.engine);
  if (modulesJs && options.http3Upstream !== undefined) {
    throw new EngineConfigError(
      'http3Upstream contradicts engine.modules: "js" — the upstream QUIC client is native and the '
        + 'forwarder is a module. Remove one of the two.',
    );
  }
  const engine = resolveEngine(toRuntimeEngine(options.listener, options.engine), {
    nativeAvailable: nativeAvailable(),
  });
  // Publish it process-wide so the stages that dispatch on it — router matching
  // and topic matching — can see it without every caller threading it through.
  setActiveEngine(engine);

  const declaredSurfaces: Record<string, SurfaceConfig> | undefined = options.surfaces;
  const callbackBaseUrl = options.callbackBaseUrl;

  // The browser bundles, for the prefix of the surface serving them (cached
  // per prefix by `buildBrowserBundles`): the script reads its prefix from them.
  const bundlesFor = (prefix: string): BrowserBundles =>
    buildBrowserBundles({ minify: options.minifyBrowser, controlPrefix: prefix.replace(/^\//, ''), connectionPath: options.connectionPath });

  const configOverrides: ConfigOverrides = {};
  if (options.port !== undefined) configOverrides.port = options.port;
  if (options.backends !== undefined) configOverrides.backends = options.backends;
  if (options.stripPrefix !== undefined) configOverrides.stripPrefix = options.stripPrefix;
  if (options.rawBackends !== undefined) configOverrides.rawBackends = options.rawBackends;

  const config = await loadConfig(configOverrides);
  if (options.functions !== undefined) {
    const clash = Object.keys(options.functions).filter((name) => name in config.backends);
    if (clash.length > 0) throw new Error(`functions: ${clash.join(', ')} also named in backends — a name is one or the other`);
    const bad = Object.entries(options.functions).filter(([, fn]) => typeof fn !== 'function').map(([name]) => name);
    if (bad.length > 0) throw new Error(`functions: ${bad.join(', ')} is not a function`);
    config.functions = new Map(Object.entries(options.functions));
  }
  if (options.principalHeader !== undefined) config.principalHeader = options.principalHeader;
  if (options.awsCredentials !== undefined) config.awsCredentials = options.awsCredentials;
  configureConnectionInfo({ headers: options.connectionMetadata?.headers });
  if (options.upstreamTls !== undefined) config.upstreamTls = options.upstreamTls;
  if (options.forwarded !== undefined) config.forwarded = options.forwarded;

  // ⚠ Discovery is ON, and was previously unreachable: `proxy.ts` consulted
  // `config.upstreamAltSvc` and nothing ever set it, so the whole learning path
  // was inert. Recording costs one header read per response and makes "which
  // backends WOULD upgrade" answerable before anything acts on the answer.
  //
  // The UPGRADE still needs `http3Client` as well, so recording alone changes
  // no traffic.
  const upstreamAltSvc = new UpstreamAltSvc(options.http3UpstreamOptOut ?? []);
  config.upstreamAltSvc = upstreamAltSvc;

  // ── The HTTP/3 upstream client, for the JavaScript forwarder ──────
  //
  // ⚠ This was never wired: `proxy.ts` consulted `config.http3Client` and only
  // tests ever set it, so `http3UpstreamOptOut` governed an upgrade that could
  // not happen. The native forwarder builds its own from the same option.
  if (options.http3Upstream !== undefined) {
    const bindings = nativeBindings();
    if (bindings?.Http3Client === undefined) {
      logWarn(`${logPrefix()}: http3Upstream configured but the native addon provides no QUIC client — staying on HTTP/1.1 upstream`);
    } else {
      config.http3Client = bindings.Http3Client.create({ caPem: readPem(options.http3Upstream.ca) });
    }
  }

  // ⚠ Advertised ONLY when HTTP/3 is on AND the native QUIC listener can
  // actually run. `engine.usesNative` is false when the addon is missing, and
  // there is no JavaScript QUIC — so advertising on that host would send every
  // client to a socket nothing is listening on, costing them a failed
  // connection attempt per request until the `ma` window expires.
  // ── The QUIC listener ─────────────────────────────────────────────
  //
  // ⚠ A SEPARATE socket, started beside the TCP server rather than instead of
  // it. HTTP/3 is discovered, not negotiated: a client arrives over TCP, reads
  // `Alt-Svc`, and only then tries UDP — so both listeners serve for as long as
  // HTTP/3 is on, and the TCP one is never optional.
  let http3Listener: { readonly port: number; stop(): void; setCertificate?(cert: string, key: string): void } | undefined;
  // The server HTTP/3 connections are served by (assigned once created, below).
  let mainServer: Server | undefined;
  // With the native listener, QUIC is served by it instead (`startNativeTcp`):
  // the same pipeline as its TCP, Rust serving what it can and handing the
  // rest over as data — not every request as HTTP/1.1 over a pipe.
  // An addon that predates QUIC-LB ignores quicServerId, on either listener:
  // its connection IDs would be unroutable behind an NLB with nothing saying so.
  if (options.listener?.http3 === true && options.listener.quicServerId !== undefined) {
    const quic = nativeBindings()?.Http3Listener as unknown as { prototype?: { setCertificate?: unknown } } | undefined;
    if (quic !== undefined && typeof quic.prototype?.setCertificate !== 'function') {
      throw new Error('listener.quicServerId needs the native addon from the same gatecast release (this one ignores it)');
    }
  }
  if (options.listener?.http3 === true && nativeTcpBindings && tls === undefined) {
    throw new Error(
      'listener.http3 requires TLS material (cert and key): HTTP/3 mandates TLS and '
        + 'there is no plaintext QUIC to fall back to.',
    );
  }
  if (options.listener?.http3 === true && !nativeTcpBindings) {
    const bindings = nativeBindings();
    const tlsMaterial = tls;
    if (bindings?.Http3Listener === undefined) {
      // Already warned about by the planner; not repeated as an error, because
      // the TCP listener is unaffected and the server is still correct.
      debug('[server] http3 requested but the native QUIC listener is unavailable');
    } else if (tlsMaterial === undefined) {
      // ⚠ Fatal, unlike a missing addon. H3 MANDATES TLS — there is no
      // plaintext QUIC — so this is a configuration that cannot be satisfied,
      // and starting without saying so would leave HTTP/3 advertised and dead.
      throw new Error(
        'listener.http3 requires TLS material (cert and key): HTTP/3 mandates TLS and '
          + 'there is no plaintext QUIC to fall back to.',
      );
    } else {
      // ⚠ Every HTTP/3 request runs THIS pipeline. The QUIC listener is Rust
      // and knows none of this server's routes, path policy, auth or hooks, so
      // each request (and each RFC 9220 WebSocket) arrives here as a private
      // in-memory connection carrying the QUIC client's address, and Node's own
      // HTTP stack serves it — see h3-socket.ts. It used to forward everything
      // straight to the first backend, bypassing all of them.
      http3Listener = bindings.Http3Listener.start(
        {
          // The BIND port: `http3BindPort` when a load balancer maps ports,
          // else the advertised `http3Port` (the same number is the normal
          // arrangement), else the TCP port's number. ⚠ It used to skip
          // `http3Port`, so `http3Port` alone advertised a port nothing bound.
          port: http3BindPort(options.listener, config.port),
          cert: readPem(tlsMaterial.cert),
          key: readPem(tlsMaterial.key),
          // Same schedule as the TCP drain: a grace period sized for the pod
          // has to cover every listener in it.
          preStopMs: readIntEnv('DRAIN_PRE_STOP_MS', DEFAULT_PRE_STOP_DELAY_MS),
          drainTimeoutMs: readIntEnv('DRAIN_TIMEOUT_MS', DEFAULT_DRAIN_TIMEOUT_MS),
          ...(options.listener.quicServerId !== undefined ? { quicServerId: options.listener.quicServerId } : {}),
          ...(options.listener.quicConfigRotation !== undefined ? { quicConfigRotation: options.listener.quicConfigRotation } : {}),
        },
        (pipe: Http3Pipe, remoteAddress: string, remotePort: number) => {
          if (mainServer) serveHttp3Pipe(mainServer, pipe, remoteAddress, remotePort);
          else void pipe.end();
        },
      );
      const quic = http3Listener;
      if (typeof quic.setCertificate === 'function') {
        // A renewal reaches QUIC as it reaches TCP: the same files, polled.
        watchTlsFiles(tlsMaterial, () => quic.setCertificate!(readPem(tlsMaterial.cert), readPem(tlsMaterial.key)), {
          label: 'HTTP/3',
          log: (message) => logInfo(`${logPrefix()}: ${message}`),
        });
      }
      logInfo(`${logPrefix()}: HTTP/3 listening on udp/${quic.port}, advertised in Alt-Svc as :${options.listener.http3Port ?? DEFAULT_HTTPS_PORT}${options.listener.quicServerId !== undefined ? ' (QUIC-LB connection IDs)' : ''}`);
    }
  }

  if (options.listener?.http3 === true && nativeAvailable()) {
    // ⚠ The ADVERTISED port, which is NOT the port this process binds.
    //
    // `Alt-Svc` tells a CLIENT where to connect, so it must carry the port the
    // client can reach — the load balancer's, not the container's. This
    // defaulted to `config.port` and was wrong for every real deployment here:
    // the pod binds 3000 and the Service publishes 443, so clients were about
    // to be told `h3=":3000"` and sent to a socket nothing serves.
    //
    // RFC 7838 makes the port mandatory in an alt-authority, so there is no
    // "same port" shorthand to fall back on — something must be chosen, and 443
    // is what an HTTPS client already reached us on.
    const h3Port = options.listener.http3Port ?? DEFAULT_HTTPS_PORT;
    const maxAge = options.listener.altSvcMaxAge ?? DEFAULT_ALT_SVC_MAX_AGE;
    config.altSvc = `h3=":${h3Port}"; ma=${maxAge}`;

    // ⚠ Warn when the default was GUESSED and the evidence says it may be wrong.
    // A bound port other than 443 means something in front is remapping, which
    // is exactly the case where 443 may not be what the client sees.
    if (options.listener.http3Port === undefined && config.port !== DEFAULT_HTTPS_PORT) {
      logWarn(
        `${logPrefix()}: advertising HTTP/3 on :${DEFAULT_HTTPS_PORT} (the default) while `
          + `listening on :${config.port}. Alt-Svc carries the port CLIENTS connect to, not the `
          + 'one this process binds, so this is right behind a load balancer publishing 443 and '
          + 'WRONG otherwise — set listener.http3Port (PROXY_HTTP3_PORT) to silence this.',
      );
    }
  }

  const backends = parseBackendUrls(config);

  /**
   * Authenticates a candidate route's caller, for routes that condition on
   * claims. Side-effect free: the principal is NOT recorded here, so a
   * speculative attempt against a candidate that loses leaves nothing behind
   * for the winner to inherit — the normal auth gate runs later for whichever
   * route is actually chosen.
   *
   * Late-bound through a mutable reference because the two ends genuinely form a
   * cycle: the auth runtime is built from the `auth` names the loaded routes
   * declare, so routes must load first — but the router those routes go into
   * needs a resolver only the auth runtime can provide. Harmless in practice,
   * since nothing is routed until the server is listening.
   */
  let authRuntime: AuthRuntime | undefined;
  const resolvePrincipal: PrincipalResolver = async (req, selector, authConfig) => {
    // The SAME connection metadata the gate will build for proxied traffic, so
    // the memo key matches and the gate reuses this answer instead of asking
    // again. A different surface or request kind produces a different key, and
    // then both authenticate — correct, because a provenance plugin would give
    // a different answer.
    const connection = connectionMetadata(req, 'main', 'http');
    if (!authRuntime || selector === false) return { principal: undefined, connection };
    const outcome = await rememberAuth(
      req,
      authKey(selector, authConfig, connection),
      () => authRuntime!.authenticate(req, selector, connection, authConfig),
    );
    return { principal: outcome.ok ? outcome.principal : undefined, connection };
  };

  let hooksInput: HooksInput;
  /** `auth` selectors declared by loaded route handlers, for eager validation. */
  let routeAuthNames: AuthSelector[] = [];
  /** Transports named by loaded route handlers — the union is what gets started. */
  let routePubSub: string[] = [];
  /** Loaded handlers with their filenames, for the startup policy summary. */
  let routeEntries: LoadedHandler[] = [];
  const routeCompiled: CompiledRouteOptions[] = [];
  let routePlans: readonly RoutePlan[] = [];
  /** The route for a request nothing matched, when one is configured — compiled with the rest. */
  let fallbackHandler: RouteHandler | undefined;

  if (options.hooks) {
    // Programmatic usage — caller provides hooks directly
    hooksInput = { ...defaultHooks, ...options.hooks };
    // The `graphql` option, checked now as a loaded route's is.
    if (typeof options.hooks === 'object' && options.hooks.graphql !== undefined) {
      compileRouteGraphql(options.hooks.name ?? 'hooks', options.hooks);
      hooksInput = { ...hooksInput, graphqlGuard: routeGraphql(options.hooks) };
    }
    // ⚠ Its `auth` names plugins exactly as a loaded route's does: they must be
    // validated, started and gated. Left out, the gate below was skipped and the
    // route was served with NO authentication (SSE admitted, upgrades proxied).
    if (typeof options.hooks === 'object' && options.hooks.auth !== undefined) routeAuthNames = [options.hooks.auth];
    if (typeof options.hooks === 'object') {
      const compiled = compileRouteOptions(options.hooks.name ?? 'hooks', options.hooks as import('./route-options.js').RouteOptionFields);
      routeCompiled.push(compiled);
      if (compiled.session?.mint) routeAuthNames = [...routeAuthNames, compiled.session.mint.auth];
      hooksInput = {
        ...hooksInput, ipList: compiled.ipList, connectionCaps: compiled.caps, handoff: compiled.session, upstreamLog: compiled.upstreamLog,
        messaging: messagingEnabled(options.hooks.messaging), byReference: compiled.byReference,
      };
    }
  } else {
    // Standalone usage — load route handlers from directory
    const fallbackRoute = resolveFallback(options.fallback);
    fallbackHandler = fallbackRoute;
    const handlersDir = resolveHandlersDir(options.handlersDir);
    routeEntries = handlersDir ? await loadHandlerEntries(handlersDir, pfx) : [];
    // Presets (`browser`, `sessionMint`, `mount`, a shared `session`) become
    // the plain options they stand for, before anything compiles.
    {
      const context = presetContext(options);
      routeEntries = routeEntries.map((entry) => ({ ...entry, handler: expandRoutePresets(entry.handler, context, entry.file) }));
    }
    // `transcode` specs compile HERE, before anything listens: a spec that does
    // not compile fails startServer, naming the route.
    for (const entry of routeEntries) {
      if (entry.handler.transcode) {
        setRouteTranscode(entry.handler, compileTranscode(entry.handler.name ?? entry.file, entry.handler.transcode));
      }
      compileRouteGraphql(entry.handler.name ?? entry.file, entry.handler);
    }
    routeAuthNames = routeEntries.map((entry) => entry.handler.auth);
    // A route's own options (IP lists, limits, session) compile now, naming
    // the route if one is wrong — and its session's mint method is started.
    for (const entry of routeEntries) {
      const compiled = compileRouteOptions(entry.handler.name ?? entry.file, entry.handler);
      routeCompiled.push(compiled);
      if (compiled.session?.mint) routeAuthNames.push(compiled.session.mint.auth);
    }
    routePubSub = routeEntries
      .map((entry) => entry.handler.pubsub)
      .filter((name): name is string => typeof name === 'string');

    if (routeEntries.length > 0) {
      logInfo(`${pfx}: ${routeEntries.length} handler(s) loaded`);
      hooksInput = createRouter(routeEntries.map((entry) => entry.handler), fallbackRoute, resolvePrincipal);
    } else {
      hooksInput = fallbackRoute ? resolveRoute(fallbackRoute) : defaultHooks;
    }
  }

  // What the loaded routes can do decides which control endpoints exist at all.
  // An endpoint nothing needs is not served — the smallest attack surface the
  // configuration actually justifies.
  const capabilities = {
    messaging: routeEntries.some((entry) => messagingEnabled(entry.handler.messaging))
      || messagingEnabled(options.hooks?.messaging),
    pubsub: routePubSub.length > 0
      || Boolean(options.pubsub)
      || (typeof options.hooks?.pubsub === 'string' && options.hooks.pubsub.length > 0),
    // The served script is also the session and diagnose tools.
    browserTools: options.browserTools === true
      || options.session !== undefined
      || routeEntries.some((entry) => entry.handler.session !== undefined),
  };

  const surfacesFor = (caps: typeof capabilities) => {
    const resolved = resolveSurfaces({
      capabilities: caps,
      surfaces: declaredSurfaces
        ? Object.fromEntries(
            Object.entries(declaredSurfaces).map(([name, surface]) => [
              name,
              // A legacy `controlPath` was desugared before the port was known.
              surface.port === 0 ? { ...surface, port: undefined } : surface,
            ]),
          )
        : undefined,
      proxyPort: config.port,
    });
    // `publishAuth` was a special case for one endpoint; a surface says how it
    // authenticates. Applied to whichever surface hosts `publish` so existing
    // configuration keeps working while the option is deprecated.
    if (options.publishAuth) {
      const publishSurface = surfaceFor(resolved, 'publish');
      if (publishSurface && publishSurface.auth === undefined) {
        publishSurface.auth = options.publishAuth;
      }
    }
    return resolved;
  };
  // ⚠ Provisional until the transport is selected (below): a route that names
  // none, and no server-wide name, means AUTOMATIC selection, which may start
  // one — and then `publish` must exist, as in Rust, where it follows from the
  // transport itself.
  let surfaces = surfacesFor(capabilities);


  // ── Path filtering ──────────────────────────────────────────────────
  // Built before anything is served so a disabled path is refused at the very
  // front of the pipeline — ahead of control endpoints, ahead of auth, ahead of
  // any handler. A path that is off is off for every entry point.
  // Options only. Combining a code baseline with an environment variable used to
  // happen here; the host application now does that merge (it is the one reading
  // the environment) and passes the result, so `mergeRules` is exported for it.
  const pathFilter: PathFilter = createPathFilter({
    allow: options.allowPaths,
    deny: options.denyPaths,
    status: options.disabledPathStatus,
  });
  const originPolicy: OriginPolicy = createOriginPolicy({
    allow: options.allowedOrigins,
    required: options.originRequired,
  });

  const authPaths: AuthPathPolicy = createAuthPathPolicy({
    require: options.authPaths,
    public: options.publicPaths,
  });


  // ── Plugin layers ───────────────────────────────────────────────────
  const instanceId = options.instanceId ?? randomUUID();

  // Replay: the routes' settings, in the router's precedence (the fall-through
  // route last), as one policy; the app's Redis when it has one.
  {
    const redisConfig = options.pubsubConfig?.redis as { url?: string; keyPrefix?: string } | undefined;
    configureReplay({
      rules: [...routeEntries.flatMap((entry) => replayRules(entry.handler.replay)), ...replayRules(options.hooks?.replay)],
      instanceId,
      redis: redisConfig?.url ? { url: redisConfig.url, keyBase: redisKeyBase(redisConfig.keyPrefix) } : undefined,
    });
  }

  // Connection registries: checked now (a route keeping one needs a Redis).
  const registries = new Registries(
    [
      ...routeEntries.flatMap((entry, i) => {
        const rule = routeCompiled[i]?.registry;
        return rule ? [{ name: entry.handler.name ?? entry.file, rule }] : [];
      }),
    ],
    options.pubsubConfig?.redis as { url?: string; keyPrefix?: string } | undefined,
  );

  // Set before the server accepts an upgrade: the WebSocket handshake reads this
  // to decide which offered subprotocol to echo, and getting no echo makes a
  // browser drop the connection.
  if (options.subprotocolPrefix) setSubprotocolPrefix(options.subprotocolPrefix);
  if (options.tokenSources) setDefaultTokenSources(options.tokenSources);

  // The publish path is fixed by the control configuration, so it is known before
  // the server listens and a transport can be selected (and mis-selection can
  // fail) at startup rather than on the first message.
  // Where `publish` is, or would be once a transport is selected.
  const publishPath = `${surfaceFor(surfacesFor({ ...capabilities, pubsub: true }), 'publish')?.prefix ?? DEFAULT_PREFIX}/publish`;

  // The peer transport (docs/PEER-TRANSPORT.md): only when named. Its
  // configuration and where it listens are checked now — a peer transport that
  // cannot authenticate or be reached fails startServer, never the first message.
  const pubsubSelect = routePubSub.length > 0
    ? [...new Set([...routePubSub, ...(typeof options.pubsub === 'string' && options.pubsub ? [options.pubsub] : [])])]
    : options.pubsub;
  // Gossip (docs/GOSSIP.md): checked now, with the peer transport's secret and
  // the internal networks as its defaults. It needs the cluster.
  if (options.gossip !== undefined && options.cluster === false) {
    throw new Error('gossip needs the cluster (docs/GOSSIP.md): remove `cluster: false`');
  }
  const peerConfig = (options.pubsubConfig?.peer ?? {}) as PeerConfig;
  const gossipSettings = options.gossip !== undefined
    ? resolveGossip(options.gossip, {
        secret: peerConfig.secret,
        cidrs: expandRules(parseRules((options.authConfig?.internal as { cidrs?: string } | undefined)?.cidrs)),
      })
    : undefined;
  const peer = (Array.isArray(pubsubSelect) ? pubsubSelect : typeof pubsubSelect === 'string' ? [pubsubSelect] : []).includes('peer')
    ? new PeerTransport(peerConfig, { gossip: gossipSettings !== undefined })
    : undefined;
  if (peer) {
    const callbackSurface = surfaces.find((surface) => surface.endpoints.has('callback'));
    const internal = (options.authConfig?.internal as { cidrs?: string } | undefined)?.cidrs;
    peer.listenOn({
      hosted: callbackSurface !== undefined,
      trusted: callbackSurface?.trusted ?? false,
      prefix: callbackSurface?.prefix ?? DEFAULT_PREFIX,
      internalCidrs: expandRules(parseRules(internal)),
    });
    const why = peer.listenError();
    if (why) throw new Error(why);
  }
  peerListener = peer;

  const pubsub = await createPubSubRuntime({
    config: options.pubsubConfig,
    // One transport per process, in the server-wide engine (`planPipeline`).
    engine: engine.engine.pubsub === 'native' ? 'native' : 'js',
    // `createPubSubRuntime` normalises an empty string to "not configured".
    // Routes name the transport they publish through; the server-wide `pubsub`
    // is the default for routes that name none. The union is started, so one
    // instance exists per named transport however many routes reference it.
    select: pubsubSelect,
    dirs: options.pubsubPluginsDir,
    // The peer transport first, so an app's own inline `peer` still wins by name.
    inline: peer ? [peer.plugin(), ...(options.pubsubPlugins ?? [])] : options.pubsubPlugins,
    builtins: options.builtinPlugins,
    instanceId,
    publishPath,
    publishUrl: callbackBaseUrl ? `${callbackBaseUrl.replace(/\/$/, '')}${publishPath}` : undefined,
  });
  // Replay's pattern resumes: a directed transport's memory cannot vouch for new topics.
  setReplayDirected(pubsub.directed);
  // A transport is running, whoever chose it (a route, the server, automatic
  // selection): `publish` exists. It used to follow only from a transport
  // NAMED somewhere, so a deployment whose route left it to automatic
  // selection ran a transport with no `publish` endpoint — a backend's publish
  // answered 404, where Rust served it.
  if (!capabilities.pubsub && pubsub.active.length > 0) {
    capabilities.pubsub = true;
    surfaces = surfacesFor(capabilities);
  }

  // The cluster (docs/CLUSTER.md): instances announce where they are reached,
  // and forward each other's pod-addressed URLs. Only when something needs it
  // (`cluster`): otherwise a transport carries no hellos. Routable only with
  // `callbackBaseUrl`: without it no other instance can reach this one.
  const clusterRoutes: object[] = [
    ...routeEntries.map((entry) => entry.handler),
    ...(options.hooks && typeof options.hooks === 'object' ? [options.hooks] : []),
  ];
  // Topic leadership (docs/LEADERSHIP.md): every route's rules, in the
  // router's precedence, checked now — a malformed one fails startServer.
  const leadRules: LeadershipRule[] = [];
  for (const entry of routeEntries) {
    try {
      leadRules.push(...leadershipRules(entry.handler.leadership));
    } catch (err) {
      throw new Error(`route "${entry.handler.name ?? entry.file}": ${(err as Error).message}`);
    }
  }
  if (options.hooks && typeof options.hooks === 'object') {
    try {
      leadRules.push(...leadershipRules(options.hooks.leadership));
    } catch (err) {
      throw new Error(`route "${options.hooks.name ?? 'hooks'}": ${(err as Error).message}`);
    }
  }
  // Presence (docs/PRESENCE.md): the same, checked now.
  const presenceRuleList: PresenceRule[] = [];
  for (const handler of [...routeEntries.map((entry) => ({ handler: entry.handler, name: entry.handler.name ?? entry.file })),
    ...(options.hooks && typeof options.hooks === 'object' ? [{ handler: options.hooks, name: options.hooks.name ?? 'hooks' }] : [])]) {
    try {
      presenceRuleList.push(...presenceRules((handler.handler as { presence?: unknown }).presence));
    } catch (err) {
      throw new Error(`route "${handler.name}": ${(err as Error).message}`);
    }
  }
  const clusterRedis = options.pubsubConfig?.redis as { url?: string; keyPrefix?: string } | undefined;
  const sharedRedis = clusterRedis?.url ? { url: clusterRedis.url, keyBase: redisKeyBase(clusterRedis.keyPrefix) } : undefined;
  // ⚠ The peer transport turns the cluster on under 'auto' (docs/CLUSTER.md); `cluster: false` still wins.
  // Gossip turns it on under 'auto' too (and refused `cluster: false` above).
  const clusterOn = clusterEnabled(options.cluster, clusterRoutes, peer ? ['peer'] : []) || gossipSettings !== undefined;
  if (leadRules.length > 0 && !clusterOn) {
    throw new Error('leadership needs the cluster (docs/LEADERSHIP.md): remove `cluster: false`');
  }
  if (presenceRuleList.length > 0 && !clusterOn) {
    throw new Error('presence needs the cluster (docs/PRESENCE.md): remove `cluster: false`');
  }
  const cluster = clusterOn
    ? new Cluster({
        instanceId,
        base: callbackBaseUrl ? deriveControlUrls({}, surfaces, callbackBaseUrl).callback.baseUrl : undefined,
        callbackPrefix: surfaceFor(surfaces, 'callback')?.prefix ?? DEFAULT_PREFIX,
        pubsub,
        redis: sharedRedis,
        intervalMs: options.clusterTiming?.intervalMs,
        leaseMs: options.clusterTiming?.leaseMs,
        gossip: gossipSettings,
        peer,
      })
    : undefined;
  // A port in use fails startServer, never the first datagram.
  await cluster?.bindGossip();
  if (cluster) {
    setCluster(cluster);
    peer?.setTiming(cluster.intervalMs, cluster.leaseMs);
    logInfo(`${logPrefix()}: cluster: on (instance ${cluster.tag}, ${cluster.base ? `reached at ${cluster.base}` : 'no callbackBaseUrl: known, not routable'})`);
  }
  // Callback URLs name their instance once another can forward to it.
  // With gossip, others know it even with no transport.
  const routedTag = cluster?.announced && cluster.base ? cluster.tag : undefined;

  // Replay across instances without Redis (docs/REPLAY.md): a resume this
  // instance cannot answer asks the others.
  const replayRemote = cluster ? new ReplayRemote(cluster, () => pubsub.directed) : undefined;
  setReplayRemoteInstance(replayRemote);
  setReplayRemote(replayRemote ? (topic, since) => replayRemote.ask(topic, since) : undefined);

  const leadership = cluster && leadRules.length > 0
    ? new Leadership({ rules: leadRules, tag: cluster.tag, cluster, redis: sharedRedis, intervalMs: cluster.intervalMs, leaseMs: cluster.leaseMs })
    : undefined;
  setLeadership(leadership);
  const presence = cluster && presenceRuleList.length > 0
    ? new Presence({ rules: presenceRuleList, tag: cluster.tag, cluster, intervalMs: cluster.intervalMs, leaseMs: cluster.leaseMs })
    : undefined;
  setPresence(presence);
  if (presence) {
    logInfo(`${logPrefix()}: presence: ${presenceRuleList.length} topic rule${presenceRuleList.length === 1 ? '' : 's'}, ${presence.mode === 'transport' ? 'shared by the transport' : 'in memory (one instance)'}`);
  }
  if (leadership) {
    logInfo(`${logPrefix()}: leadership: ${leadRules.length} topic rule${leadRules.length === 1 ? '' : 's'}, kept ${leadership.mode === 'redis' ? 'in Redis' : leadership.mode === 'transport' ? 'by the transport (eventually agreed: docs/LEADERSHIP.md)' : 'in memory (one instance)'}`);
  }

  // Signals cross pods through the transport directly — not through a
  // consumer's `onPublish`, which is for content, and may store or index it.
  configurePeerMesh(options.peerMesh, (topic, message) => {
    void Promise.resolve(pubsub.publish(topic, { ...message })).catch((err) => {
      logError(`${logPrefix()}: peer signal forward error:`, err);
    });
  });
  if (options.peerMesh) {
    const ice = options.peerMesh.iceServers?.length ?? 0;
    logInfo(`${logPrefix()}: peer mesh: on (candidates=${options.peerMesh.candidates ?? 'all'}, ${ice} ICE server${ice === 1 ? '' : 's'})`);
  }

  let stunServer: StunServer | undefined;
  if (options.stun) {
    stunServer = await startStunServer(options.stun);
    logInfo(`${logPrefix()}: STUN listening on udp/${stunServer.port}`);
  }

  const publishAuth = options.publishAuth === false || options.publishAuth === '' ? undefined : options.publishAuth;

  const auth: AuthRuntime = await createAuthRuntime({
    config: options.authConfig,
    defaultPlugin: options.auth,
    names: [...routeAuthNames, publishAuth, ...(options.session?.mint ? [options.session.mint.auth] : [])],
    dirs: options.authPluginsDir,
    inline: options.authPlugins,
    builtins: options.builtinPlugins,
  });

  authRuntime = auth;

  // Fail at startup rather than at the first matching request: an AUTH_PATHS rule
  // with nothing to satisfy it is a configuration error, and the alternatives are
  // silently ignoring it or 403-ing production.
  if (authPaths.active) assertAuthPathsResolvable(auth, authPaths);

  // Skip the plugin gate entirely when nothing is configured, so an unauthenticated
  // deployment keeps exactly its previous call path.
  // Origin is checked independently of the auth layer. A deployment with no auth
  // plugin still proxies to an upstream that authenticates by cookie, so it has
  // exactly the same cross-site exposure and needs the same guard.
  const authorize: RequestAuthorizer = withOriginCheck(
    auth.inUse.length > 0 || authPaths.active
      ? createAuthorizer(auth, authPaths)
      : defaultAuthorizer,
    originPolicy,
    (origin, kind) => debug('[server] origin rejected kind=%s origin=%s', kind, origin ?? '(none)'),
  );

  /** Describe a subscriber for the transports that keep a registry. */
  const subscriberRef = (info: ConnectionInfo): SubscriberRef => ({
    connectionId: info.connectionId,
    callbackUrl: info.callbackUrl,
    principalId: info.principal?.id,
    instanceId,
  });

  const pubsubHooks: PubSubServerHooks = {
    // A live connection re-presenting a token: the same plugins that judged
    // the handshake judge it again, from a request that carries only that
    // token. The route's own selector applies, so a route that authenticates
    // by mTLS is not suddenly re-authenticable by bearer.
    reauthenticate: async (token, entry) => {
      if (!authRuntime) return null;
      const selector = entry.route.auth;
      if (selector === false || selector === undefined) return null;
      const synthetic = { headers: { authorization: `Bearer ${token}` }, socket: {} } as unknown as IncomingMessage;
      const outcome = await authRuntime.authenticate(synthetic, selector, connectionMetadata(synthetic, 'main', entry.type), entry.route.authConfig);
      return outcome.ok && outcome.principal ? outcome.principal : null;
    },
    // The consumer's callback and the transport both run: one is a notification,
    // the other is registry bookkeeping a directed transport cannot skip.
    onClientSubscribe: (topic, info) => {
      options.onClientSubscribe?.(topic, info);
      return pubsub.subscribed(topic, subscriberRef(info));
    },
    onClientUnsubscribe: (topic, info) => {
      options.onClientUnsubscribe?.(topic, info);
      return pubsub.unsubscribed(topic, subscriberRef(info));
    },
    onClientPublish: options.onClientPublish,
    // An explicit callback wins; otherwise the active transport carries it.
    // `onPublish` WRAPS the transport: it is handed the plugin's publish as
    // `next` and decides whether to call it. Unset, the transport runs directly.
    onPublish: options.onPublish
      ? (topic, message) =>
          options.onPublish!(topic, message, () => pubsub.publish(topic, message))
      : (topic, message) => pubsub.publish(topic, message),
  };

  // ⚠ A revoked subscription must leave the transport's registry too. A
  // directed transport (elasticsearch) otherwise keeps it, and publishes on
  // OTHER pods keep reaching the connection through its callback — the
  // revocation would hold on this pod only.
  const stopWatchingRevocations = onSubscriptionsRevoked((entry, patterns) => {
    leadership?.revoked(entry, patterns);
    presence?.revoked(entry, patterns);
    for (const pattern of patterns) {
      void pubsub.unsubscribed(pattern, {
        connectionId: entry.connectionId,
        callbackUrl: entry.callbackUrl,
        principalId: entry.principal?.id,
        instanceId,
      });
    }
  });

  // A directed transport must forget a connection when it closes, or it keeps
  // delivering to a dead pod address.
  const stopWatchingConnections = onConnectionClosed((entry) => {
    leadership?.disconnected(entry);
    presence?.disconnected(entry);
    void pubsub.connectionClosed({
      connectionId: entry.connectionId,
      callbackUrl: entry.callbackUrl,
      principalId: entry.principal?.id,
      instanceId,
    });
  });

  /**
   * Decode an inbound publish body. `undefined` means nothing claimed it and the
   * caller should fall back to parsing plain JSON.
   */
  const decodePublish = async (
    body: Buffer,
    headers: HttpHeaders,
    urlTopic: string,
  ): Promise<DecodedPublish | null | undefined> =>
    options.decodePublishMessage
      ? options.decodePublishMessage(body, headers, urlTopic, () =>
          Promise.resolve(pubsub.decode(body, headers, urlTopic)),
        )
      : pubsub.decode(body, headers, urlTopic);

  // A server-wide onTopicAuth has to cover the fall-through route too, so it is
  // applied at resolution time rather than copied onto each handler.
  if (options.onTopicAuth) {
    const fallback = options.onTopicAuth;
    const inner = hooksInput;
    const withTopicAuth = (route: ResolvedRoute): ResolvedRoute =>
      route.onTopicAuth ? route : { ...route, onTopicAuth: fallback };
    hooksInput =
      typeof inner === 'function'
        ? async (req: IncomingMessage) => withTopicAuth(await inner(req))
        : withTopicAuth(inner);
  }

  // ── The native forwarder ──────────────────────────────────────────
  //
  // Built when the server-wide `forwarder` stage is native OR any route asks
  // for it, and handed to the handler, which selects it PER ROUTE. One
  // instance: it owns a connection pool and its own HTTP/3 discovery state,
  // and both are things one wants exactly one of.
  // ⚠ Never under `engine.modules: "js"`: the forwarder is a module.
  const wantsNativeForwarder = !modulesJs && (options.engine?.forwarder === 'native'
    || routeEntries.some((entry) => entry.handler.engine?.forwarder === 'native')
    // Under a native listener an unset forwarder INHERITS native (the plan's
    // stickiness), and a delegated route may then forward natively from here.
    || engine.engine.listener === 'native');
  let nativeForwarder: NativeForwarder | undefined;
  if (wantsNativeForwarder) {
    const bindings = nativeBindings();
    if (bindings?.NativeForwarder === undefined) {
      logWarn(`${logPrefix()}: forwarder: "native" requested but the addon provides no forwarder — forwarding from JavaScript`);
    } else {
      const clientCert = config.upstreamTls?.clientCert;
      const ca = clientCert?.ca;
      nativeForwarder = bindings.NativeForwarder.create({
        backends: JSON.stringify(config.backends),
        upstreamCaPem: ca === undefined ? undefined : (Array.isArray(ca) ? ca : [ca]).map(readPem).join('\n'),
        // ⚠ The SAME material the JavaScript forwarder presents
        // (`upstreamSecureContext`), so a backend requiring mTLS is reachable
        // from either engine — a certificate wired into one forwarder and not
        // the other would look like an intermittent backend fault.
        upstreamClientCertPem: clientCert === undefined ? undefined : readPem(clientCert.cert),
        upstreamClientKeyPem: clientCert === undefined ? undefined : readPem(clientCert.key),
        forwarded: config.forwarded,
        principalHeader: config.principalHeader?.name,
        claimsHeader: config.principalHeader?.claimsName,
        http3CaPem: options.http3Upstream === undefined ? undefined : readPem(options.http3Upstream.ca),
        http3OptOut: [...(options.http3UpstreamOptOut ?? [])],
        backendTimeoutMs: options.timeouts?.backendHeadersMs ?? DEFAULT_BACKEND_HEADERS_TIMEOUT_MS,
      });
    }
  }

  // ⚠ Filled in once the routes are PLANNED, below; the handler serves nothing
  // until the listener is up, which is after that. The selector is a lookup
  // into the same plans the startup summary prints.
  let selectForwarder: (route: ResolvedRoute) => NativeForwarder | undefined = () => undefined;
  // Which modules of each route need Node (module-host.ts), by route name —
  // classified from the RAW handlers once the auth plugins are known, below.
  const nodeModulesByRoute = new Map<string, readonly NodeModule[]>();
  // ── The plugins folder (docs/PLUGINS.md) ─────────────────────────
  //
  // Loaded before any route compiles: a route naming a plugin the folder
  // does not have is refused at its compile.
  let plugins: PluginSet | undefined;
  let pluginsSignature = '';
  if (options.pluginsDir !== undefined) {
    const observer = pluginObserver();
    pluginsSignature = await folderSignature(options.pluginsDir);
    plugins = await loadPlugins(options.pluginsDir, options.pluginLimits, observer);
    logInfo(`${logPrefix()}: plugins — ${plugins.size} from ${options.pluginsDir}${plugins.size > 0 ? `: ${plugins.names().join(', ')}` : ''}`);
  }
  // Every plugin a route names, checked now — the start fails, naming it,
  // rather than a route compiled (and served) without it.
  for (const handler of [...routeEntries.map((entry) => entry.handler), ...(fallbackHandler ? [fallbackHandler] : []), ...(options.hooks ? [options.hooks] : [])]) {
    const names = (handler as { plugins?: readonly string[] }).plugins;
    if (names === undefined || names.length === 0) continue;
    const route = handler.name ?? 'route';
    if (plugins === undefined) throw new Error(`gatecast: route "${route}" names plugins, but no plugins folder is configured (pluginsDir)`);
    try {
      routePlugins(plugins, route, names);
    } catch (err) {
      await plugins.close();
      throw err;
    }
  }
  /**
   * On a reconfigure: read the folder again if its files changed. A folder
   * that no longer loads keeps the set in force, and says why.
   */
  const reloadPlugins = async (): Promise<PluginSet | undefined> => {
    if (options.pluginsDir === undefined) return undefined;
    const signature = await folderSignature(options.pluginsDir);
    if (signature === pluginsSignature) return undefined;
    try {
      const fresh = await loadPlugins(options.pluginsDir, options.pluginLimits, pluginObserver());
      pluginsSignature = signature;
      logInfo(`${logPrefix()}: plugins — reloaded ${fresh.size} from ${options.pluginsDir}${fresh.size > 0 ? `: ${fresh.names().join(', ')}` : ''}`);
      return fresh;
    } catch (err) {
      logError(`${logPrefix()}: plugins — ${options.pluginsDir} did not reload, keeping the plugins in force: ${err instanceof Error ? err.message : String(err)}`);
      return undefined;
    }
  };
  const proxyHandler = createProxyHandler(
    config, hooksInput, authorize, pathFilter, (route) => selectForwarder(route),
    (route) => nodeModulesByRoute.get(route.name ?? '') ?? [],
    () => plugins,
  );
  /** Compile every route's pipeline and swap the table — set once the plans exist. */
  let compilePipelines: (reason: 'startup' | 'reconfigure') => void = () => {};

  const overrides = new Overrides();
  // Readiness (ready.ts): the echo backend starts before the listener does.
  const readyCheck = createReadyCheck();
  await readyCheck.start();
  const controlCtx: ControlContext = {
    upstreamAltSvc,
    nativeForwarder,
    overrides,
    hooksInput,
    config,
    backends,
    pubsubHooks,
    authorize,
    auth,
    decodePublish,
    bundlesFor,
    ready: readyCheck,
    originPolicy,
    ownTag: instanceTag(instanceId),
    cluster,
    recompilePipelines: async () => {
      const fresh = await reloadPlugins();
      if (fresh === undefined) {
        compilePipelines('reconfigure');
        return;
      }
      const previous = plugins;
      plugins = fresh;
      try {
        compilePipelines('reconfigure');
      } catch (err) {
        // The new folder does not fit the routes (a plugin a route names is
        // gone): keep what is in force.
        plugins = previous;
        compilePipelines('reconfigure');
        void fresh.close();
        logError(`${logPrefix()}: plugins — ${options.pluginsDir} reloaded, but ${err instanceof Error ? err.message : String(err)}; keeping the plugins in force`);
        return;
      }
      // Requests already in flight finish on the old instances; new ones are not kept.
      void previous?.close();
    },
  };

  /** Refuse a path that belongs to a surface bound to some other port. */
  const refuseRelocated = (res: ServerResponse): void => {
    res.writeHead(404, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: 'Not found' }));
  };

  const mainSurfaces = surfacesOn(surfaces, config.port);

  // Timeouts and the request-head limit (docs/LIMITS.md §4).
  const headersMs = options.timeouts?.headersMs ?? DEFAULT_HEADERS_TIMEOUT_MS;
  const backendHeadersMs = options.timeouts?.backendHeadersMs ?? DEFAULT_BACKEND_HEADERS_TIMEOUT_MS;
  const maxHeaderBytes = options.maxHeaderBytes ?? DEFAULT_MAX_HEADER_BYTES;
  config.backendTimeoutMs = backendHeadersMs > 0 ? backendHeadersMs : undefined;
  // A comment line on every SSE stream this often, so a proxy that cuts a
  // silent response (CloudFront's origin read timeout, at most 60 s) does not.
  config.sseKeepAliveMs = options.timeouts?.sseKeepAliveMs ?? DEFAULT_SSE_KEEPALIVE_MS;
  const listenerLimits = { headersMs, maxHeaderBytes };
  config.wsMaxMessageBytes = options.websocket?.maxMessageBytes;
  // Rate limits and connection caps (docs/LIMITS.md §2, §3): checked at
  // startup, so a typo refuses to start rather than limiting nothing.
  for (const field of Object.keys(options.limits ?? {})) {
    if (!['rate', 'connections', 'subscriptionsPerConnection', 'store'].includes(field)) throw new Error(`limits: unknown field ${JSON.stringify(field)}`);
  }
  const limitsStore = options.limits?.store ?? 'local';
  if (limitsStore !== 'local' && limitsStore !== 'redis') throw new Error(`limits.store ${JSON.stringify(limitsStore)} is not "local" or "redis"`);
  const limitsRedis = options.pubsubConfig?.redis as { url?: string; keyPrefix?: string } | undefined;
  const rateLimits = [...(options.limits?.rate ?? []).map(resolveRateLimit), ...routeCompiled.flatMap((c) => c.rate)];
  if (rateLimits.length > 0 && limitsStore === 'redis' && !limitsRedis?.url) {
    throw new Error('limits.store "redis" needs the pub-sub transport\'s Redis (pubsubConfig.redis.url)');
  }
  config.limiter = rateLimits.length > 0
    ? new Limiter(rateLimits, (pattern, path) => globMatch(pattern, path),
      limitsStore === 'redis' ? new FleetStore(limitsRedis!.url!, redisKeyBase(limitsRedis!.keyPrefix)) : undefined)
    : undefined;
  config.connectionCaps = new ConnectionCaps(options.limits?.connections, options.limits?.subscriptionsPerConnection);
  // Server-wide IP lists (docs/LIMITS.md §6): every request, after the path filter.
  const serverIpList = resolveIpList(options.allowCidrs, options.denyCidrs, 'server');

  // The client behind trusted proxies: checked at startup, so a `*` or a typo
  // refuses to start rather than trusting more than was meant.
  const trustedProxyRules = [options.clientAddress?.trustedProxies ?? []].flat().map((rule) => rule.trim()).filter((rule) => rule !== '');
  checkTrustedProxies(trustedProxyRules);
  const trustedProxies = expandRules(trustedProxyRules);
  const clientHeader: ClientHeader = options.clientAddress?.header ?? 'x-forwarded-for';
  if (clientHeader !== 'x-forwarded-for' && clientHeader !== 'forwarded') {
    throw new Error(`clientAddress.header: ${JSON.stringify(clientHeader)} is not x-forwarded-for or forwarded`);
  }
  const clientOf = (req: IncomingMessage): string | undefined => {
    const raw = trustedProxies.length === 0 ? undefined : req.headers[clientHeader];
    return clientAddress(req.socket?.remoteAddress, trustedProxies, clientHeader, raw === undefined ? [] : [raw].flat());
  };
  config.clientAddressOf = clientOf;
  const proxySurface = surfaces.find((surface) => surface.proxy);

  // Session handoff: one path, on the main port. ⚠ Never on a trusted surface:
  // a trusted surface takes provenance as identity, and a session endpoint
  // there would mint for whoever reached it.
  const session = serverSession(options.session);
  const routeSessions = routeCompiled.some((c) => c.session !== undefined);
  if ((session || routeSessions) && mainSurfaces.some((surface) => surface.trusted)) {
    throw new Error('session: the main port is a trusted surface; the session endpoint is refused there (docs/SESSION.md)');
  }
  const sessionPath = `${mainSurfaces[0]?.prefix ?? DEFAULT_PREFIX}/session`;
  // The backend never sees the credential. ⚠ One cookie name for every
  // session (server-wide and routes'): it is the one stripped when forwarding.
  const cookieNames = new Set([session, ...routeCompiled.map((c) => c.session)].flatMap((s) => (s?.accept ? [s.accept.cookieName] : [])));
  if (cookieNames.size > 1) throw new Error(`session: every accepting session must use one cookie name (found ${[...cookieNames].join(', ')})`);
  config.sessionCookie = [...cookieNames][0];

  // Webhooks: recorded and fanned out as a server publish is, and carried to
  // other instances by the transport.
  const webhooks = options.webhooks ? webhookIntake(options.webhooks) : undefined;
  const publishWebhook = (topic: string, message: Record<string, unknown>): Record<string, unknown> => {
    const recorded = recordForReplay(topic, { ...message, topic });
    publishToSubscribers(topic, recorded);
    if (pubsub.active.length > 0) {
      pubsub.publish(topic, recorded).catch((err) => logError(`${logPrefix()}: webhook publish to the transport failed:`, err));
    }
    return recorded;
  };
  const deliverWebhook = options.onWebhook
    ? (webhook: Webhook): void => {
      Promise.resolve(options.onWebhook!(webhook)).catch((err) => logError(`${logPrefix()}: onWebhook error (ignored):`, err));
    }
    : undefined;

  const server: Server = createListener(async (req: IncomingMessage, res: ServerResponse) => {
    stampResponseHeaders(res, responseHeaders);
    const requestStart = performance.now();
    const url = req.url ?? '/';
    const method = req.method ?? 'GET';
    const protocol = protocolVersion(req);
    const isSSE = isSSERequest(req);
    const routeType = classifyRoute(url, isSSE, mainSurfaces);
    // Saturation, not volume: this is what separates "the proxy is queueing"
    // from "the backend is slow". Raised as early as `route_type` is known and
    // released in the same `finally` that records the duration, so an early
    // return or a thrown handler cannot leak the count — a leaked gauge reads
    // as permanent load, which is worse than no gauge at all.
    getInstruments().httpInFlight.add(1, { route_type: routeType });
    recordBytes('in', 'http', Number(req.headers['content-length']) || undefined);
    let statusCode = 200;

    // Extract trace context from incoming request
    const parentCtx = extractTraceContext(req.headers as Record<string, string | string[] | undefined>);

    await getTracer().startActiveSpan(
      'proxy.http.request',
      { kind: SpanKind.SERVER },
      parentCtx,
      async (span) => {
        // The status the client was answered, as the Rust listener records it.
        const end = () => {
          span.setAttribute('http.status_code', statusCode);
          span.end();
        };
        span.setAttribute('http.method', method);
        const client = clientOf(req);
        if (client !== undefined) span.setAttribute('client.address', client);
        span.setAttribute('http.url', url);
        span.setAttribute('http.route_type', routeType);
        span.setAttribute('network.protocol.version', protocol);
        debug('[server] %s %s route_type=%s', method, url, routeType);

        try {
          // 0. Path filter — first, so a disabled path is never routed,
          //    authenticated, or forwarded.
          if (!pathFilter.allows(url)) {
            debug('[server] path disabled %s', url);
            recordRefusal('path_filtered');
            logRejection(req, pathFilter.status, 'path_denied', isSSE ? 'sse' : 'http');
            res.writeHead(pathFilter.status, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ error: 'Not found' }));
            statusCode = pathFilter.status;
            end();
            return;
          }

          // 0a. Server-wide IP lists (docs/LIMITS.md §6): before anything else.
          if (serverIpList && !ipPermits(serverIpList, clientOf(req))) {
            recordRefusal('ip_denied');
            logRejection(req, 403, 'ip_denied', isSSE ? 'sse' : 'http');
            res.writeHead(403, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ error: 'Forbidden' }));
            statusCode = 403;
            end();
            return;
          }

          // 0b. Session handoff (docs/SESSION.md): after the path filter, before
          //     the control endpoints and every route.
          if ((session || routeSessions) && pathOf(url) === sessionPath) {
            const mintAuth = async (selector: AuthSelector) => {
              const outcome = await auth.authenticate(req, selector, connectionMetadata(req, 'main', 'http'));
              if (outcome.ok) return outcome.principal ? { id: outcome.principal.id, claims: outcome.principal.claims } : undefined;
              return outcome.unavailable ? 'unavailable' as const : undefined;
            };
            // A route's session first (the request is routed like any other),
            // then the server-wide one by host.
            const matched = routeSessions ? await resolveHooks(hooksInput, req) : undefined;
            const routed = matched?.handoff;
            // The route's IP lists cover its session endpoint too. ⇄ Rust.
            if (routed && matched?.ipList && !ipPermits(matched.ipList, clientOf(req))) {
              recordRefusal('ip_denied');
              logRejection(req, 403, 'ip_denied', isSSE ? 'sse' : 'http', matched.name);
              res.writeHead(403, { 'Content-Type': 'application/json' });
              res.end(JSON.stringify({ error: 'Forbidden' }));
            } else if (routed && matched) {
              // The route's request rate limits cover its session endpoint too. ⇄ Rust.
              const limited = await config.limiter?.check('requests', req.url ?? '/', callerOf(req, matched, config));
              if (limited) {
                recordRefusal('rate_limited');
                logRejection(req, 429, 'rate_limited', isSSE ? 'sse' : 'http', matched.name);
                res.writeHead(429, { 'Content-Type': 'application/json', 'Retry-After': String(limited.retryAfterSecs) });
                res.end(JSON.stringify({ error: 'Too many requests' }));
              } else await handleSession(req, res, routed, mintAuth, true);
            }
            else if (session) await handleSession(req, res, session, mintAuth);
            else {
              res.writeHead(404, { 'Content-Type': 'application/json' });
              res.end(JSON.stringify({ error: 'Not found' }));
            }
            statusCode = res.statusCode;
            end();
            return;
          }

          // 1. Control endpoints hosted on this port.
          for (const surface of mainSurfaces) {
            if (await tryControlSurface(req, res, surface, controlCtx)) {
              statusCode = res.statusCode;
              end();
              return;
            }
          }

          // 2. A control path belonging to a surface bound elsewhere is refused
          //    rather than proxied — forwarding it would hand control-plane
          //    traffic to an upstream backend.
          if (isControlPathElsewhere(url, surfaces, config.port)) {
            debug('[server] control path bound to another surface %s', url);
            refuseRelocated(res);
            statusCode = 404;
            end();
            return;
          }

          // 3. This port may not serve proxied traffic at all.
          if (!proxySurface || proxySurface.port !== config.port) {
            refuseRelocated(res);
            statusCode = 404;
            end();
            return;
          }

          // 4. Webhooks, under their own path (`webhooks.ts`).
          const hookPath = webhooks && webhookPath(webhooks, url);
          if (webhooks && hookPath !== undefined) {
            statusCode = await serveWebhook(webhooks, hookPath, req, res, publishWebhook, deliverWebhook);
            end();
            return;
          }

          // 5. SSE
          if (isSSE) {
            const route = withClientLifecycle(await resolveHooks(hooksInput, req), options, registries);
            const surfaceName = proxySurface.name;

            // Same gate as the WebSocket upgrade, and for the same reason: SSE
            // calls the identical `createConnection` and returns the same
            // connection id and signed callback token. Checked BEFORE
            // authentication, and 404 so a route that does not offer messaging is
            // indistinguishable from one that does not exist.
            if (route.ipList && !ipPermits(route.ipList, clientOf(req))) {
              recordRefusal('ip_denied');
              logRejection(req, 403, 'ip_denied', 'sse', route.name);
              res.writeHead(403, { 'Content-Type': 'application/json' });
              res.end(JSON.stringify({ error: 'Forbidden' }));
              statusCode = 403;
              end();
              return;
            }
            if (route.messaging !== true) {
              debug('[server] messaging not enabled for this route %s', url);
              res.writeHead(404, { 'Content-Type': 'application/json' });
              res.end(JSON.stringify({ error: 'Not found' }));
              statusCode = 404;
              end();
              return;
            }

            const authorized = await authorize(req, route, 'sse', surfaceName, proxySurface.trusted);
            if (!authorized) {
              getInstruments().httpUnauthorized.add(1);
              recordRefusal(refusalOf(req));
              logRejection(req, 403, rejectionOf(req), 'sse', route.name);
              debug('[server] SSE unauthorized %s', url);
              res.writeHead(403, { 'Content-Type': 'application/json' });
              res.end(JSON.stringify({ error: 'Forbidden' }));
              statusCode = 403;
              end();
              return;
            }
            getInstruments().httpAuthorized.add(1);
            debug('[server] SSE authorized %s', url);

            // Rate limits and caps on opening a connection (docs/LIMITS.md).
            const admission = await admitConnection(req, route, config);
            if (!admission.ok) {
              logRejection(req, admission.status, admission.reason, 'sse', route.name);
              res.writeHead(admission.status, {
                'Content-Type': 'application/json',
                ...(admission.retryAfter === undefined ? {} : { 'Retry-After': String(admission.retryAfter) }),
              });
              res.end(JSON.stringify({ error: admission.status === 503 ? 'Service unavailable' : 'Too many requests' }));
              statusCode = admission.status;
              end();
              return;
            }
            res.once('close', admission.release);
            // A cross-origin EventSource (with credentials) reads the stream only
            // with the route's CORS headers on it.
            const sseOrigin = typeof req.headers.origin === 'string' ? req.headers.origin : undefined;
            if (route.cors && sseOrigin && await corsAllows(route.cors, sseOrigin, req)) {
              for (const [name, value] of corsResponseHeaders(route.cors, sseOrigin)) res.setHeader(name, value);
            }

            const reqCtx = buildRequestContext(req, route.backend ?? 'default', config.stripPrefix);
            establishSSE(req, res, route, reqCtx, deriveControlUrls(req.headers, surfaces, callbackBaseUrl, routedTag), connectionLimits(req, route, config), config.sseKeepAliveMs);
            statusCode = 200;
            end();
            return;
          }

          // 6. Normal proxy handling — under this request's span, which
          // `startActiveSpan` made active, so `proxy.forwardRequest` (and the
          // `traceparent` the backend receives) is its child. ⚠ It ran under
          // the CALLER's context, which made the server span a sibling.
          await proxyHandler(req, res);
          statusCode = res.statusCode;
          end();
        } catch (err) {
          getInstruments().errors.add(1, { source: 'server' });
          logError(`${logPrefix()}: unhandled error:`, err);
          if (!res.headersSent) {
            res.writeHead(500, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ error: 'Internal server error' }));
          }
          statusCode = 500;
          span.setStatus({ code: SpanStatusCode.ERROR, message: err instanceof Error ? err.message : 'Unknown error' });
          end();
        } finally {
          const elapsed = performance.now() - requestStart;
          getInstruments().httpInFlight.add(-1, { route_type: routeType });
          recordBytes('out', 'http', Number(res.getHeader('content-length')) || undefined);
          getInstruments().httpRequests.add(1, { route_type: routeType, method, status_code: statusCode, 'network.protocol.version': protocol });
          getInstruments().httpRequestDuration.record(elapsed, { route_type: routeType, method, 'network.protocol.version': protocol });
          const upstream = upstreamOf(req);
          debug('[server] completed %s %s status=%d elapsed=%sms%s', method, url, statusCode, elapsed.toFixed(2), upstream ? ` upstream=${upstream}` : '');
        }
      },
    );
  }, nativeTcpBindings || attachTarget ? undefined : tls, http2 && !attachTarget, listenerLimits, options.h2c === true);

  // 6. WebSocket upgrade handling
  // HTTP/3 connections are served here (see the QUIC listener above).
  mainServer = server;

  server.on('upgrade', async (req: IncomingMessage, socket, head) => {
    // ⚠ Node takes its own 'error' handler off a socket before emitting
    // 'upgrade', and this handler awaits (auth, limits) before the WebSocket
    // takes it: a reset in between would end the PROCESS. Destroying is
    // the whole answer — there is nothing to say to a peer that is gone.
    socket.on('error', () => socket.destroy());
    try {
      debug('[server] WS upgrade %s', req.url);

      // A disabled path must not accept an upgrade either — otherwise turning a
      // path off would still leave a live socket reachable on it.
      if (!pathFilter.allows(req.url ?? '/')) {
        debug('[server] WS path disabled %s', req.url);
        recordRefusal('path_filtered');
        logRejection(req, pathFilter.status, 'path_denied', 'ws');
        rejectUpgrade(socket, pathFilter.status);
        return;
      }
      if (serverIpList && !ipPermits(serverIpList, clientOf(req))) {
        recordRefusal('ip_denied');
        logRejection(req, 403, 'ip_denied', 'ws');
        rejectUpgrade(socket, 403);
        return;
      }

      // Another instance (docs/PEER-TRANSPORT.md): proven in-band by the
      // shared secret, after the network check — not a route's upgrade.
      const peerSurface = peerSurfaceAt(req.url ?? '/', mainSurfaces);
      if (peerSurface) {
        if (peer) peer.handleUpgrade(req, socket, head, peerSurface.trusted);
        else rejectUpgrade(socket, 404, undefined, { error: 'Not found' });
        return;
      }

      if (!proxySurface || proxySurface.port !== config.port) {
        rejectUpgrade(socket, 404);
        return;
      }

      const route = withClientLifecycle(await resolveHooks(hooksInput, req), options, registries);

      // Default-deny, and checked BEFORE authentication: a route that may not
      // broker has no business authenticating a would-be subscriber. 404 rather
      // than 403 so the realtime surface is indistinguishable from absent on a
      // route that does not offer it — 403 would confirm it exists.
      //
      // `=== true` rather than a truthiness test: an undefined `websocket` on a
      // route assembled from config must land on deny, never on "probably fine".
      if (route.ipList && !ipPermits(route.ipList, clientOf(req))) {
        recordRefusal('ip_denied');
        logRejection(req, 403, 'ip_denied', 'ws', route.name);
        rejectUpgrade(socket, 403);
        return;
      }
      if (route.messaging !== true) {
        debug('[server] messaging not enabled for this route %s', req.url);
        rejectUpgrade(socket, 404);
        return;
      }

      const authorized = await authorize(
        req, route, 'ws', proxySurface.name, proxySurface.trusted,
      );
      if (!authorized) {
        getInstruments().httpUnauthorized.add(1);
        recordRefusal(refusalOf(req));
        logRejection(req, 403, rejectionOf(req), 'ws', route.name);
        debug('[server] WS unauthorized %s', req.url);
        rejectUpgrade(socket);
        return;
      }
      getInstruments().httpAuthorized.add(1);

      // Rate limits and caps on opening a connection (docs/LIMITS.md).
      const admission = await admitConnection(req, route, config);
      if (!admission.ok) {
        logRejection(req, admission.status, admission.reason, 'ws', route.name);
        rejectUpgrade(socket, admission.status, admission.retryAfter);
        return;
      }
      socket.once('close', admission.release);

      const reqCtx = buildRequestContext(req, route.backend ?? 'default', config.stripPrefix);
      handleUpgrade(
        req, socket, head, route, reqCtx, config, backends, pubsubHooks,
        deriveControlUrls(req.headers, surfaces, callbackBaseUrl, routedTag),
        // A route's own limits win: they are enforced per connection, and this
        // connection belongs to this route.
        route.rpc ? resolveRpcLimits(route.rpc) : rpcLimits,
      );
    } catch (err) {
      getInstruments().errors.add(1, { source: 'server' });
      logError(`${logPrefix()}: upgrade error:`, err);
      rejectUpgrade(socket);
    }
  });

  // Certificates outlive no process by accident: cert-manager renews into the
  // mounted Secret and ops-ca republishes its trust bundle, both of which change
  // files that Node has already read. Without this the pod serves whatever it
  // started with until something restarts it.
  // Under the native listener, Rust holds the certificate and reloads it.
  if (tls && !nativeTcpBindings && !attachTarget) watchTlsMaterial(server, tls, { log: (message) => logInfo(`${logPrefix()}: ${message}`) });

  const onListening = (): void => {
    const backendNames = Object.keys(config.backends).join(', ');
    // Attached, the app's server owns the socket — and usually listens later.
    const appAddress = attachTarget?.address();
    const listeningOn = !attachTarget ? `:${config.port}`
      : appAddress && typeof appAddress === 'object' ? `:${appAddress.port}` : "the app's server";
    logInfo(`${logPrefix()} listening on ${listeningOn} -> [${backendNames}]`);

    if (options.logPolicySummary !== false) {
      logPolicy({
        routes: routeEntries,
        programmaticHooks: Boolean(options.hooks),
        hooks: options.hooks ? { auth: options.hooks.auth, messaging: messagingEnabled(options.hooks.messaging) } : undefined,
        sharedOn: attachTarget ? listeningOn : undefined,
        defaultAuth: auth.defaultPlugin,
        availableAuth: auth.discovered.map((entry) => entry.name),
        authPaths,
        originPolicy,
        pathFilter,
        transportHooks: {
          onPublish: Boolean(options.onPublish),
          decodePublishMessage: Boolean(options.decodePublishMessage),
        },
        pubsub: capabilities.pubsub,
        surfaces,
        engine,
        tls,
        proxyPort: config.port,
      });
    }

    // ⚠ The crossing count, per route. A configuration that reads as fast
    // because it says "native" everywhere can still be slower than plain
    // JavaScript if it crosses four times to get there — this is where that
    // becomes visible at startup rather than in a latency graph next week.
    const available: PipelineEngineName[] = nativeAvailable() ? ['js', 'native'] : ['js'];

    // ⚠ Refuse a per-route setting nothing has been built to honour, BEFORE
    // reporting a plan that would claim otherwise. An operator who sets an
    // unimplemented stage must find out here, not by measuring no change.
    assertStagesImplemented(options.engine);
    for (const entry of routeEntries) {
      try {
        assertStagesImplemented(entry.handler.engine);
      } catch (err) {
        throw new Error(
          `route ${entry.handler.name ?? entry.file}: ${(err as Error).message}`,
        );
      }
    }
    // ⚠ Planned ONCE and used twice — printed here, and returned on the result
    // for a host application to emit. Planning it a second time for the metric
    // would let the number a dashboard shows drift from the one in the log,
    // which is the pair somebody reaches for when they disagree.
    const planInputs = routeEntries.map((entry) => ({
      name: entry.handler.name ?? entry.file,
      hasHooks: hookMaskOf(entry.handler) !== HookMask.NONE,
      messaging: messagingEnabled(entry.handler.messaging),
      engine: entry.handler.engine,
    }));
    const planOptions = {
      listener: options.listener,
      engine: options.engine,
      available,
      // ⚠ The real table, so the summary cannot claim an engine that is not
      // built. `planPipeline` defaults to what is POSSIBLE; production needs
      // what EXISTS.
      implemented: STAGE_IMPLEMENTED,
    };
    routePlans = planRoutePipelines(planInputs, planOptions);
    selectForwarder = forwarderFor(
      routePlans,
      planPipeline({ ...planOptions, hasHooks: false, messaging: false }),
      nativeForwarder,
    );
    // The `codec` stage, per route, FROM ITS PLAN — as the forwarder: what the
    // summary prints is what the route runs.
    for (const entry of routeEntries) {
      const transcode = routeTranscode(entry.handler);
      const plan = routePlans.find((p) => p.name === (entry.handler.name ?? entry.file));
      if (transcode && plan) {
        setRouteTranscode(entry.handler, withCodecEngine(transcode, stageEngineOf(plan, 'codec') === 'native' ? 'native' : 'js'));
      }
    }
    for (const line of describeRoutePipelines(planInputs, planOptions)) {
      logInfo(line);
    }

    // ── The engine rule (module-host.ts) ─────────────────────────────
    //
    // Every module is portable or node. Under Node a node module is allowed,
    // and said so once per module per route, at the moment its pipeline is
    // compiled — so an operator knows before a migration which routes
    // gatecast-server (Rust) would refuse.
    const hostOptions: ModuleHostOptions = {
      isBuiltinAuth: (name) => auth.isBuiltin(name),
      authPlugin: (name) => auth.discovered.find((loaded) => loaded.name === name)?.plugin,
      defaultAuth: auth.defaultPlugin,
      isNativePubsub: (name) => NATIVE_PUBSUB_TRANSPORTS.includes(name),
      defaultPubsub: typeof options.pubsub === 'string' ? options.pubsub : undefined,
      plugin: (name) => plugins?.get(name),
    };
    const compileTargets: { name: string; handler: Partial<RouteHandler>; route: ResolvedRoute }[] = [
      ...routeEntries.map((entry) => ({ name: entry.handler.name ?? entry.file, handler: entry.handler, route: resolveRoute(entry.handler) })),
      ...(fallbackHandler ? [{ name: fallbackHandler.name ?? 'fallback', handler: fallbackHandler, route: resolveRoute(fallbackHandler) }] : []),
      ...(typeof hooksInput === 'object' && options.hooks ? [{ name: hooksInput.name ?? 'route', handler: options.hooks as Partial<RouteHandler>, route: hooksInput }] : []),
    ];
    for (const target of compileTargets) nodeModulesByRoute.set(target.name, nodeModulesOf(target.handler, hostOptions));
    const warnNodeModules = createNodeModuleWarner((message) => logWarn(`${logPrefix()}: ${message}`));
    compilePipelines = (reason) => {
      // No debug line: the debug lines are pinned across runtimes, and the
      // compile is measured (`proxy.pipeline.compile.duration`) instead.
      proxyHandler.pipelines.compile(compileTargets.map((target) => target.route), reason);
      // …and each messaging route's messaging modules (docs/MODULES.md "Messaging modules").
      messagingPipelines.compile(compileTargets.map((target) => target.route));
      for (const target of compileTargets) warnNodeModules(target.name, nodeModulesByRoute.get(target.name) ?? []);
    };
    compilePipelines('startup');

    for (const warning of engine.warnings) logWarn(`${logPrefix()}: ${warning}`);
    // The cost warning needs the loaded handlers, not just the config: a Rust
    // listener is only expensive in proportion to how many hooks the matched
    // routes actually declare.
    for (const warning of warnAboutEngineCost(engine, routeEntries)) {
      logWarn(`${logPrefix()}: ${warning}`);
    }
    for (const warning of warnAboutSurfaces(surfaces, pathFilter)) logWarn(warning);
    warnIfControlPathsExcluded(pathFilter, surfaces.map((surface) => surface.prefix));

    if (options.onListening) {
      Promise.resolve(options.onListening(publishPath)).catch((err) => {
        logError(`${logPrefix()}: onListening error:`, err);
      });
    }

    pubsub.start().then(() => cluster?.start()).then(() => { leadership?.start(); presence?.start(); }).catch((err) => {
      logError(`${logPrefix()}: pub-sub start error:`, err);
    });
  };

  if (nativeTcpBindings) {
    const prefixes = new Set(mainSurfaces.map((surface) => surface.prefix));
    // ⚠ `engine.modules: "js"` hands EVERY route over: the listener stays
    // native (TLS, HTTP/2, HTTP/3) and no module runs in Rust.
    const blocker = modulesJs
      ? MODULES_JS_HANDOVER
      : prefixes.size > 1 ? 'more than one control prefix on this port' : undefined;
    // The proxied path authenticates as the untrusted `main` surface
    // (stages.ts), which is what Rust's listener does by default.
    const nativeAuth = nativeAuthFor(nativeTcpBindings, auth, authPaths.requireRules.length > 0);
    const plan = planNativeRoutes(routeEntries, config.backends, blocker, nativeAuth.auth);
    nativeTcp = await startNativeTcp(nativeTcpBindings, server, {
      port: config.port,
      plan,
      backends: config.backends,
      tls,
      allowPaths: options.allowPaths,
      denyPaths: options.denyPaths,
      publicPaths: authPaths.publicRules,
      authPaths: authPaths.requireRules,
      defaultAuth: auth.defaultPlugin,
      authConfig: nativeAuth.config,
      principalHeader: config.principalHeader,
      stripPrefix: config.stripPrefix,
      ...(session || routeSessions ? { sessionPath, sessionCookie: config.sessionCookie } : {}),
      clientTrustedProxies: trustedProxyRules,
      clientHeader,
      headerTimeoutMs: headersMs,
      backendTimeoutMs: backendHeadersMs,
      maxHeaderBytes,
      h2c: options.h2c === true,
      wsMaxMessageBytes: options.websocket?.maxMessageBytes,
      // The server's limits with every route's own (scoped) — Rust compiles its own.
      limits: options.limits === undefined && rateLimits.length === 0 ? undefined
        : JSON.stringify({ ...options.limits, rate: [...(options.limits?.rate ?? []), ...routeCompiled.flatMap((c) => c.rateOptions)] }),
      limitsRedisUrl: limitsRedis?.url,
      limitsRedisKeyPrefix: limitsRedis?.keyPrefix,
      ipLists: serverIpList ? JSON.stringify({ allowCidrs: options.allowCidrs ?? [], denyCidrs: options.denyCidrs ?? [] }) : undefined,
      upstreamTls: config.upstreamTls,
      disabledPathStatus: options.disabledPathStatus,
      controlPrefix: mainSurfaces[0]?.prefix ?? DEFAULT_PREFIX,
      controlEndpoints: [...new Set(mainSurfaces.flatMap((surface) => [...surface.endpoints]))],
      responseHeaders: options.responseHeaders,
      forwarded: options.forwarded,
      http3Port: options.listener?.http3 === true ? http3BindPort(options.listener, config.port) : undefined,
      quicServerId: options.listener?.http3 === true ? options.listener.quicServerId : undefined,
      quicConfigRotation: options.listener?.http3 === true ? options.listener.quicConfigRotation : undefined,
      altSvc: options.listener?.http3 === true && nativeAvailable()
        ? { port: options.listener.http3Port ?? DEFAULT_HTTPS_PORT, maxAge: options.listener.altSvcMaxAge ?? DEFAULT_ALT_SVC_MAX_AGE }
        : undefined,
      // The pre-stop window is applied by `stop()`, which may shorten it.
      preStopMs: 0,
      drainTimeoutMs: readIntEnv('DRAIN_TIMEOUT_MS', DEFAULT_DRAIN_TIMEOUT_MS),
    });
    logInfo(`${logPrefix()}: native listener on tcp/${nativeTcp.port}${tls ? ' (TLS)' : ''} — `
      + (plan.disabled ? `every request handed to JavaScript: ${plan.disabled}`
        : `served in Rust: ${plan.served.length > 0 ? plan.served.join(', ') : 'none'}; the rest handed to JavaScript`)
      + `; spans: ${nativeTcp.traces}`);
    if (nativeTcp.http3Port !== undefined) logInfo(`${logPrefix()}: HTTP/3 listening on udp/${nativeTcp.http3Port}, advertised in Alt-Svc as :${options.listener?.http3Port ?? DEFAULT_HTTPS_PORT} (native listener: served in Rust, or handed to JavaScript as data)`);
    if (nativeTcp.traces === 'flattened') {
      logWarn(`${logPrefix()}: native listener: this OpenTelemetry SDK cannot take span ids, so a backend's spans are parented to the caller's span, not the proxy's (docs/NATIVE-LISTENER.md)`);
    }
    onListening();
  } else if (attachTarget) {
    // The host's server owns the socket; requests arrive by `emit` (attach.ts).
    onListening();
  } else {
    server.listen(config.port, onListening);
  }

  // ── Servers for surfaces bound to their own ports ───────────────────
  const extraServers = new Map<number, Server>();
  for (const port of dedicatedPorts(surfaces)) {
    const bound = surfacesOn(surfaces, port);
    // A surface may opt out — an internal, ClusterIP-only port gains little from
    // TLS and would need a certificate naming an in-cluster host.
    const surfaceTls = bound.some((surface) => surface.tls === false) ? undefined : tls;
    const extra = createListener(async (req, res) => {
      stampResponseHeaders(res, responseHeaders);
      try {
        if (!pathFilter.allows(req.url ?? '/')) {
          recordRefusal('path_filtered');
          logRejection(req, pathFilter.status, 'path_denied', 'http');
          res.writeHead(pathFilter.status, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: 'Not found' }));
          return;
        }
        for (const surface of bound) {
          if (await tryControlSurface(req, res, surface, controlCtx)) return;
        }
        refuseRelocated(res);
      } catch (err) {
        logError(`${logPrefix()}: surface server on :${port} error:`, err);
        if (!res.headersSent) {
          res.writeHead(500, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: 'Internal server error' }));
        }
      }
    }, surfaceTls, http2, listenerLimits, options.h2c === true);
    // Only the peer transport upgrades on a surface's own port (docs/PEER-TRANSPORT.md).
    extra.on('upgrade', (req: IncomingMessage, socket: Duplex, head: Buffer) => {
      socket.on('error', () => socket.destroy());
      if (!pathFilter.allows(req.url ?? '/')) {
        recordRefusal('path_filtered');
        rejectUpgrade(socket, pathFilter.status);
        return;
      }
      const peerSurface = peerSurfaceAt(req.url ?? '/', bound);
      if (peer && peerSurface) {
        peer.handleUpgrade(req, socket, head, peerSurface.trusted);
        return;
      }
      rejectUpgrade(socket, 404, undefined, { error: 'Not found' });
    });
    if (surfaceTls) {
      watchTlsMaterial(extra, surfaceTls, {
        log: (message) => logInfo(`${logPrefix()}: :${port} ${message}`),
      });
    }

    extra.listen(port, () => {
      debug('[server] surface server listening on :%d for %s', port,
        bound.map((surface) => surface.name).join(', '));
    });
    extraServers.set(port, extra);
  }

  server.on('close', () => {
    for (const extra of extraServers.values()) extra.close();
    closeGrpcSessions();
    if (options.onShutdown) {
      Promise.resolve(options.onShutdown()).catch((err) => {
        logError(`${logPrefix()}: onShutdown error:`, err);
      });
    }

    stopWatchingConnections();
    stopWatchingRevocations();
    void registries.close().catch(() => {});
    (leadership ? leadership.stop().catch(() => {}) : Promise.resolve())
      .then(() => cluster?.stop().catch(() => {}))
      .then(() => pubsub.stop()).catch((err) => {
      logError(`${logPrefix()}: pub-sub stop error:`, err);
    });
    if (cluster && getCluster() === cluster) setCluster(undefined);
    replayRemote?.stop();
    if (replayRemote && getReplayRemote() === replayRemote) {
      setReplayRemoteInstance(undefined);
      setReplayRemote(undefined);
    }
    if (peerListener === peer) peerListener = undefined;
    if (leadership && getLeadership() === leadership) setLeadership(undefined);
    presence?.stop();
    if (presence && getPresence() === presence) setPresence(undefined);
    auth.stop().catch((err) => {
      logError(`${logPrefix()}: auth stop error:`, err);
    });
  });

  await auth.start();

  let stopping: Promise<void> | undefined;

  return {
    server,
    surfaces,
    surfaceServers: extraServers,
    engine,
    telemetry: telemetryClient,
    pubsub,
    auth,
    on(event: 'topic' | 'leader', ...args: unknown[]): () => void {
      if (event === 'leader') return leadership?.on(args[0] as (change: LeaderChange) => void) ?? (() => {});
      if (event !== 'topic') return () => {};
      let handler: TopicHandler;
      let pattern: string | RegExp | undefined;
      if (args.length >= 2 && (typeof args[0] === 'string' || args[0] instanceof RegExp)) {
        pattern = args[0] as string | RegExp;
        handler = args[1] as TopicHandler;
      } else {
        handler = args[0] as TopicHandler;
      }
      return addTopicHandler(handler, pattern);
    },
    revoke(options: RevokeOptions): number {
      const removed = revokeSubscriptions(options);
      forgetTopicDecisions(options.principalId);
      return removed;
    },
    forgetTopicDecisions,
    leader: async (topic: string) => (leadership?.ruleFor(topic) ? leadership.leader(topic) : null),
    topicState: async (topic: string) => (leadership ? leadership.topicState(topic) : null),
    presence: async (topic: string) => (presence?.ruleFor(topic) ? presence.members(topic) : []),
    off(event: 'topic', handler: TopicHandler): void {
      if (event !== 'topic') return;
      removeTopicHandler(handler);
    },
    ...(http3Listener ? { http3: { port: http3Listener.port } }
      : nativeTcp?.http3Port !== undefined ? { http3: { port: nativeTcp.http3Port } } : {}),
    ...(stunServer ? { stun: { port: stunServer.port } } : {}),
    routePlans,
    runtime(): RuntimeState {
      const now = Date.now();
      return {
        http3Backends: [...new Set([...(upstreamAltSvc?.liveBackends(now) ?? []), ...(nativeForwarder?.liveBackends() ?? [])])],
        http3OptedOut: Object.keys(config.backends)
          .filter((name) => upstreamAltSvc?.isOptedOut(name) === true),
      };
    },
    connectionsOf(principalId: string, route?: string): Promise<string[]> {
      return registries.lookup(principalId, route);
    },
    stop(stopOptions: Partial<DrainOptions> = {}): Promise<void> {
      // ⚠ Latched, not re-entrant. Kubernetes can send a second SIGTERM, and
      // starting a second drain would close connections the first one is still
      // waiting on — turning a graceful shutdown into the severing it exists
      // to prevent.
      stopping ??= (async () => {
        // ⚠ FIRST of all: readiness answers 503 from this moment, while the
        // listeners keep serving through the pre-stop window — so load
        // balancers stop sending new connections before accepting stops.
        readyCheck.drain();
        // ⚠ FIRST, and not awaited: the QUIC listener drains on its own
        // schedule inside Rust, and it has to START draining at the same
        // moment the TCP one does. Stopping it after the TCP drain completes
        // would sever HTTP/3 connections at the end of a shutdown that was
        // careful about HTTP/1.1 for fifteen seconds — which is the bug this
        // whole mechanism exists to prevent, on the other socket.
        http3Listener?.stop();
        // The native TCP listener keeps accepting through the same pre-stop
        // window, then drains; the requests it handed over finish inside it.
        const preStop = stopOptions?.preStopDelayMs ?? readIntEnv('DRAIN_PRE_STOP_MS', DEFAULT_PRE_STOP_DELAY_MS);
        const nativeStopped = nativeTcp
          ? new Promise((resolve) => setTimeout(resolve, preStop)).then(() => nativeTcp!.stop())
          : undefined;
        // STUN holds no connections — there is nothing to drain.
        void stunServer?.stop();
        configurePeerMesh(undefined);

        await drainServer([server, ...extraServers.values()], {
          preStopDelayMs: readIntEnv('DRAIN_PRE_STOP_MS', DEFAULT_PRE_STOP_DELAY_MS),
          drainTimeoutMs: readIntEnv('DRAIN_TIMEOUT_MS', DEFAULT_DRAIN_TIMEOUT_MS),
          log: (message) => logInfo(`${logPrefix()}: ${message}`),
          ...stopOptions,
        });
        await nativeStopped;
        // Drained: leave gossip (docs/GOSSIP.md) before this resolves, so a
        // process exiting right after is heard as leaving, not suspected.
        await cluster?.gossip?.stop().catch(() => {});
        await readyCheck.close();
        // The plugins' instances (worker threads), once nothing can call them.
        await plugins?.close();
        // Last, deliberately: the drain is the part worth having spans for, and
        // flushing first would lose exactly the window that explains a bad
        // rollout.
        await telemetryClient.shutdown();
      })();
      return stopping;
    },
  };
}


/** The plugin hosts' measurements, recorded as `proxy.plugin.*`. */
function pluginObserver(): PluginObserver {
  return {
    compiled: (plugin, ms) => getInstruments().pluginCompileDuration.record(ms, { plugin }),
    instantiated: (plugin, ms) => getInstruments().pluginInstantiateDuration.record(ms, { plugin }),
    instances: (plugin, state, delta) => getInstruments().pluginInstances.add(delta, { plugin, state }),
  };
}

/** The plugins folder's files, sizes and times — what a reconfigure compares to decide whether to reload it. */
async function folderSignature(dir: string): Promise<string> {
  try {
    const entries = (await readdir(dir)).sort();
    const parts = await Promise.all(entries.map(async (entry) => {
      const info = await stat(join(dir, entry));
      return `${entry}\u0000${info.size}\u0000${info.mtimeMs}`;
    }));
    return parts.join('\n');
  } catch {
    return '';
  }
}

/** Largest control-endpoint body held in memory. ⇄ Rust `MAX_CONTROL_BODY_BYTES`. */
export const MAX_CONTROL_BODY_BYTES = 1024 * 1024;

/**
 * A control endpoint's body (callback, message, publish, config), refused with
 * 413 past `MAX_CONTROL_BODY_BYTES`: these are buffered whole, unlike proxied
 * traffic, so an unbounded one is an allocation any caller can force.
 * Undefined: refused, and answered.
 */
async function controlBody(req: IncomingMessage, res: ServerResponse): Promise<Buffer | undefined> {
  const body = await readBounded(req, MAX_CONTROL_BODY_BYTES);
  if (body !== 'too-large') return body;
  recordRefusal('body_too_large');
  res.writeHead(413, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify({ error: 'body exceeds the control-endpoint limit' }));
  return undefined;
}

/**
 * Handle a backend callback POST to /_/callback/{connectionId}/{signature}.
 * Pipeline: onRequest → verify signature → onMessage → getConnection → onResponse → push,
 * with the hooks of the connection's own route (whatever the Host).
 */
async function handleCallback(
  req: IncomingMessage,
  res: ServerResponse,
  connectionId: string,
  signature: string,
  stripPrefix: string,
): Promise<void> {
  // Another instance answering this one's `replay.request` (docs/REPLAY.md):
  // read only while it is waited on.
  const asked = getCluster();
  if (asked && connectionId === asked.connectionId && req.headers[REPLAY_REQUEST_HEADER] !== undefined) {
    await handleReplayAnswer(req, res, connectionId, signature);
    return;
  }

  // Another instance answering this one's `state.request` (docs/LEADERSHIP.md):
  // raw bytes, read up to the topic's `maxBytes`.
  const transfer = getCluster();
  if (transfer && connectionId === transfer.connectionId && req.headers[TRANSFER_REQUEST_HEADER] !== undefined) {
    await handleTransferAnswer(req, res, connectionId, signature);
    return;
  }

  // Collect body eagerly (needed for onRequest/onMessage)
  const rawBody = await controlBody(req, res);
  if (rawBody === undefined) return;

  // A directed transport delivering a cluster message to this instance's own
  // subscription (docs/CLUSTER.md): signed like any callback, but no route's.
  const cluster = getCluster();
  if (cluster && connectionId === cluster.connectionId) {
    if (!verifySignature(connectionId, signature)) {
      res.writeHead(403, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: 'Invalid signature' }));
      return;
    }
    let body: unknown;
    try {
      body = JSON.parse(rawBody.toString('utf8'));
    } catch {
      res.writeHead(400, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: 'Invalid JSON' }));
      return;
    }
    const { topic, ...message } = (body && typeof body === 'object' ? body : {}) as Record<string, unknown>;
    if (topic === CLUSTER_TOPIC) cluster.receive(message);
    res.writeHead(202, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true }));
    return;
  }

  // The hooks of the route the connection was opened on — never the route the
  // Host header matches. ⚠ A callback URL as handed out carries
  // `callbackBaseUrl`'s host (`<pod IP>:<port>`), which no host-matched route
  // matches: resolved by Host, it reached the fallback route and was answered
  // 404, so every cross-pod delivery of the directed transport, and every
  // backend push to a stored callback URL, was lost. No live connection: no
  // route's hooks (the signature, then 404). ⇄ Rust `serve_callback`
  // (`message_route(id)`).
  const route: ResolvedRoute = getConnection(connectionId)?.route ?? defaultHooks;

  // Build request context and call onRequest
  let path = req.url ?? '/';
  if (stripPrefix && path.startsWith(stripPrefix)) {
    path = path.slice(stripPrefix.length) || '/';
  }

  const reqCtx: Context = {
    method: req.method ?? 'POST',
    path,
    headers: { ...req.headers },
    backend: route.backend ?? 'default',
    // Already collected above — a control-surface payload arrives whole.
    ...lazyBody(async () => rawBody),
  };

  const flow = assertFlow(await route.onRequest(reqCtx), route.name ?? path);

  // Short-circuit: the hook answered instead of the backend.
  if (flow.kind === 'respond') {
    res.writeHead(flow.status, flow.headers);
    res.end(flow.body);
    return;
  }

  // A refusal. ⚠ `reason` is for the LOG, never the response — see proxy.ts.
  if (flow.kind === 'reject') {
    logWarn(`${logPrefix()}: ${route.name ?? 'route'} rejected ${req.method} ${path}: ${flow.reason}`);
    res.writeHead(flow.status, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: 'Forbidden' }));
    return;
  }

  // The hook MUTATES the context, so its edits are already here — there is no
  // diff to apply.
  let messageBody = reqCtx.bodyWasRead() ? await reqCtx.body() : rawBody;
  let messageHeaders: HttpHeaders = reqCtx.headers;

  // Verify signature on original connectionId (security gate)
  if (!verifySignature(connectionId, signature)) {
    res.writeHead(403, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: 'Invalid signature' }));
    return;
  }

  // Call onMessage if defined (can remap connectionId, modify body/headers)
  let resolvedId = connectionId;
  if (route.onMessage) {
    const msgCtx: ClientMessageContext = { id: connectionId, body: messageBody, headers: messageHeaders };
    const msgResult = await route.onMessage(msgCtx);
    if (msgResult) {
      if (msgResult.connectionId !== undefined) resolvedId = msgResult.connectionId;
      if (msgResult.body !== undefined) messageBody = msgResult.body;
      if (msgResult.headers !== undefined) messageHeaders = msgResult.headers;
      // backend/path/method overrides are ignored for callbacks (no forwarding)
    }
  }

  // Look up connection using resolved id
  const entry = getConnection(resolvedId);
  if (!entry) {
    res.writeHead(404, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: 'Connection not found' }));
    return;
  }

  debug('[server] callback received connectionId=%s resolvedId=%s', connectionId, resolvedId);

  // A directed transport POSTs a topic's messages to each subscriber's
  // callback — including peer-mesh signals, which only mesh members (and only
  // the addressee) may see.
  if (undeliverableSignal(entry, messageBody)) {
    res.writeHead(202, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, delivered: false }));
    return;
  }
  // …and one it may receive is gatecast's own frame, pushed as the transport's
  // other paths push a signal: marked, and not content for `onResponse`.
  const signal = messageBody.includes('"signal"') ? signalFrame(messageBody.toString()) : undefined;
  if (signal !== undefined) {
    entry.push(signal);
    res.writeHead(202, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true }));
    return;
  }

  // Build response context and call onResponse
  const resCtx: ProxyResponseContext = {
    statusCode: 200,
    headers: messageHeaders,
    body: async () => messageBody,
  };

  const resResult = await entry.route.onResponse(resCtx, reqCtx);

  const finalBody = resResult?.body ?? messageBody;
  const contentType = (resResult?.headers ?? resCtx.headers)['content-type'] as string | undefined;
  const formatted = formatResponseForPush(contentType, finalBody);
  entry.push(formatted);

  res.writeHead(202, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify({ ok: true }));
}

/** A callback body that is a signal this connection may not receive. Parses only bodies that could be one. */
function undeliverableSignal(entry: Parameters<typeof signalEligible>[0], body: Buffer): boolean {
  if (body.length === 0 || body[0] !== 0x7b /* { */ || !body.includes('"signal"')) return false;
  try {
    const parsed = JSON.parse(body.toString()) as Record<string, unknown>;
    return isSignal(parsed) && typeof parsed.topic === 'string' && !signalEligible(entry, parsed);
  } catch {
    return false;
  }
}

/**
 * Handle a client message POST to /_/message/{id}.
 * Pipeline: onRequest → onMessage → tryHandlePubSub → getConnection → forward → onResponse → push.
 */
async function handleMessage(
  req: IncomingMessage,
  res: ServerResponse,
  id: string,
  hooksInput: HooksInput,
  config: import('./config.js').ProxyConfig,
  backends: Map<string, URL>,
  stripPrefix: string,
  pubsubHooks: PubSubServerHooks,
  authorize: RequestAuthorizer,
  surface: ResolvedSurface,
): Promise<void> {
  // A leader's topic state as raw bytes (docs/LEADERSHIP.md): capped at the
  // topic's `maxBytes`, not the control-body limit.
  const upload = stateUpload(req);
  if (upload) {
    await handleStateUpload(req, res, id, upload, hooksInput, stripPrefix, authorize, surface);
    return;
  }

  // Collect body first
  const rawBody = await controlBody(req, res);
  if (rawBody === undefined) return;

  // Resolve route hooks
  const route = await resolveHooks(hooksInput, req);

  // Authorize BEFORE anything else. This endpoint is the client's write path —
  // subscribe, unsubscribe and publish all arrive here — and it used to run no
  // authorization at all, on the assumption that holding a connectionId was
  // proof enough. It never was for publish, which did not even check the id.
  const authorized = await authorize(req, route, 'message', surface.name, surface.trusted);
  if (!authorized) {
    getInstruments().httpUnauthorized.add(1);
    recordRefusal(refusalOf(req));
    // No route in the line: the Rust control plane does not carry its name.
    logRejection(req, 403, rejectionOf(req), 'message');
    debug('[server] message unauthorized id=%s', id);
    res.writeHead(403, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: 'Forbidden' }));
    return;
  }
  getInstruments().httpAuthorized.add(1);

  // `limits.rate` on messages, as a socket's frames are: 429, the reply as the
  // body. ⇄ Rust `serve_message`.
  const messageLimited = await limitedAction(getConnection(id), 'messages', '', undefined);
  if (messageLimited) {
    res.writeHead(429, { 'Content-Type': 'application/json', 'Retry-After': String(messageLimited.retryAfterMs / 1000) });
    res.end(JSON.stringify(messageLimited));
    return;
  }

  const caller: PubSubCaller = {
    origin: connectionMetadata(req, surface.name, 'message', surface.trusted),
    principal: getPrincipal(req),
  };

  // Build request context from the POST request and call onRequest
  let path = req.url ?? '/';
  if (stripPrefix && path.startsWith(stripPrefix)) {
    path = path.slice(stripPrefix.length) || '/';
  }

  const reqCtx: Context = {
    method: req.method ?? 'POST',
    path,
    headers: { ...req.headers },
    backend: route.backend ?? 'default',
    // Already collected above — a control-surface payload arrives whole.
    ...lazyBody(async () => rawBody),
  };

  const flow = assertFlow(await route.onRequest(reqCtx), route.name ?? path);

  // Short-circuit: the hook answered instead of the backend.
  if (flow.kind === 'respond') {
    res.writeHead(flow.status, flow.headers);
    res.end(flow.body);
    return;
  }

  // A refusal. ⚠ `reason` is for the LOG, never the response — see proxy.ts.
  if (flow.kind === 'reject') {
    logWarn(`${logPrefix()}: ${route.name ?? 'route'} rejected ${req.method} ${path}: ${flow.reason}`);
    res.writeHead(flow.status, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: 'Forbidden' }));
    return;
  }

  // The hook MUTATES the context, so its edits are already here — there is no
  // diff to apply.
  let messageBody = reqCtx.bodyWasRead() ? await reqCtx.body() : rawBody;
  let messageHeaders: HttpHeaders = reqCtx.headers;

  // Call onMessage if defined
  let resolvedId = id;
  let overrides: { backend?: BackendEntry | string; path?: string; method?: string } | undefined;
  if (route.onMessage) {
    const msgCtx: ClientMessageContext = { id, body: messageBody, headers: messageHeaders };
    const msgResult = await route.onMessage(msgCtx);
    if (msgResult) {
      if (msgResult.connectionId !== undefined) resolvedId = msgResult.connectionId;
      if (msgResult.body !== undefined) messageBody = msgResult.body;
      if (msgResult.headers !== undefined) messageHeaders = msgResult.headers;
      if (msgResult.backend !== undefined || msgResult.path !== undefined || msgResult.method !== undefined) {
        overrides = {
          backend: msgResult.backend,
          path: msgResult.path,
          method: msgResult.method,
        };
      }
    }
  }

  // Try pub-sub interception BEFORE connection lookup
  const pubsubResult = await tryHandlePubSub(route, resolvedId, messageBody, pubsubHooks, caller);
  if (pubsubResult) {
    // Push pub-sub result to sender if they have a connection
    const entry = getConnection(resolvedId);
    if (entry) {
      entry.push(JSON.stringify(pubsubResult));
    }
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(pubsubResult));
    return;
  }

  // Non-pub-sub: look up connection
  const entry = getConnection(resolvedId);
  if (!entry) {
    res.writeHead(404, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: 'Connection not found' }));
    return;
  }

  try {
    await handleClientMessage(entry, messageBody, messageHeaders, config, backends, overrides);
    res.writeHead(202, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true }));
  } catch (err) {
    const message = err instanceof Error ? err.message : 'Internal proxy error';
    entry.push(JSON.stringify({ error: message }));
    res.writeHead(502, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: message }));
  }
}

/** The `Gatecast-*` headers of a state upload, as sent (checked after authorization). */
interface StateUpload { topic: string; covers?: string; term?: string }

/**
 * A message POST that carries a topic state: `Content-Type:
 * application/octet-stream` and a `Gatecast-Topic` header. ⇄ Rust `state_upload`.
 */
function stateUpload(req: IncomingMessage): StateUpload | undefined {
  const type = String(req.headers['content-type'] ?? '').split(';')[0].trim().toLowerCase();
  const topic = req.headers['gatecast-topic'];
  if (type !== 'application/octet-stream' || typeof topic !== 'string') return undefined;
  const header = (name: string): string | undefined => {
    const value = req.headers[name];
    return typeof value === 'string' ? value : undefined;
  };
  return { topic, covers: header('gatecast-covers'), term: header('gatecast-term') };
}

/** A whole number, as a `Gatecast-Term` header writes it. */
const TERM = /^(0|[1-9][0-9]{0,14})$/;

/**
 * The leader's state POSTed as raw bytes to its message URL. Authorized as
 * every message POST is (the route's auth, `limits.rate` on messages, the
 * route's `onRequest`; not `onMessage`, which is for messages), then set as
 * `{ action: 'state' }` would be. Answers the socket action's reply as JSON:
 * 200 `ok`; 409 `not_leader` (with `leader`); 413 `too_large` (past the
 * topic's `maxBytes`, before authorization, as every oversized control body);
 * 400 `invalid` (a missing or malformed header, or a topic without state).
 * ⇄ Rust `serve_state_upload`.
 */
async function handleStateUpload(
  req: IncomingMessage,
  res: ServerResponse,
  id: string,
  upload: StateUpload,
  hooksInput: HooksInput,
  stripPrefix: string,
  authorize: RequestAuthorizer,
  surface: ResolvedSurface,
): Promise<void> {
  const reply = (status: number, body: PubSubResponse | { error: string }): void => {
    res.writeHead(status, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(body));
  };
  const { topic } = upload;
  const rule = getLeadership()?.ruleFor(topic)?.state;
  const body = await readBounded(req, rule?.maxBytes ?? MAX_CONTROL_BODY_BYTES);
  if (body === 'too-large') {
    recordRefusal('body_too_large');
    reply(413, { topic, action: 'error', error: 'too_large' });
    return;
  }
  const route = await resolveHooks(hooksInput, req);
  if (!(await authorize(req, route, 'message', surface.name, surface.trusted))) {
    getInstruments().httpUnauthorized.add(1);
    recordRefusal(refusalOf(req));
    logRejection(req, 403, rejectionOf(req), 'message');
    reply(403, { error: 'Forbidden' });
    return;
  }
  getInstruments().httpAuthorized.add(1);
  const limited = await limitedAction(getConnection(id), 'messages', '', undefined);
  if (limited) {
    res.writeHead(429, { 'Content-Type': 'application/json', 'Retry-After': String(limited.retryAfterMs / 1000) });
    res.end(JSON.stringify(limited));
    return;
  }
  let path = req.url ?? '/';
  if (stripPrefix && path.startsWith(stripPrefix)) path = path.slice(stripPrefix.length) || '/';
  const reqCtx: Context = { method: req.method ?? 'POST', path, headers: { ...req.headers }, backend: route.backend ?? 'default', ...lazyBody(async () => body) };
  const flow = assertFlow(await route.onRequest(reqCtx), route.name ?? path);
  if (flow.kind === 'respond') {
    res.writeHead(flow.status, flow.headers);
    res.end(flow.body);
    return;
  }
  if (flow.kind === 'reject') {
    logWarn(`${logPrefix()}: ${route.name ?? 'route'} rejected ${req.method} ${path}: ${flow.reason}`);
    reply(flow.status, { error: 'Forbidden' });
    return;
  }
  if (!getConnection(id)) {
    reply(404, { error: 'Connection not found' });
    return;
  }
  const { covers, term } = upload;
  if (!rule || covers === undefined || term === undefined || !TERM.test(term)) {
    reply(400, { topic, action: 'error', error: 'invalid' });
    return;
  }
  const answer = await setStateReply(id, topic, undefined, Number(term), covers, body.toString('base64'), body.length);
  reply(answer.ok ? 200 : answer.error === 'not_leader' ? 409 : answer.error === 'too_large' ? 413 : 400, answer);
}

/**
 * Another instance's answer to this one's `state.request` (docs/LEADERSHIP.md),
 * POSTed to its cluster callback URL: the signature first (403), then the
 * request id — pending, once, in time — (404 otherwise, read nothing), the
 * body up to the topic's `maxBytes` (413), `Gatecast-Covers` and
 * `Gatecast-Term` (400). ⇄ Rust `serve_transfer_answer`.
 */
async function handleTransferAnswer(req: IncomingMessage, res: ServerResponse, connectionId: string, signature: string): Promise<void> {
  const reply = (status: number, body: Record<string, unknown>): void => {
    res.writeHead(status, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(body));
  };
  if (!verifySignature(connectionId, signature)) {
    req.resume();
    reply(403, { error: 'Invalid signature' });
    return;
  }
  const header = (name: string): string | undefined => {
    const value = req.headers[name];
    return typeof value === 'string' ? value : undefined;
  };
  const type = String(req.headers['content-type'] ?? '').split(';')[0].trim().toLowerCase();
  const requestId = header(TRANSFER_REQUEST_HEADER) ?? '';
  const covers = header('gatecast-covers');
  const term = header('gatecast-term');
  if (type !== 'application/octet-stream' || covers === undefined || term === undefined || !TERM.test(term)) {
    req.resume();
    reply(400, { error: 'invalid' });
    return;
  }
  const leadership = getLeadership();
  const limit = leadership?.transferLimit(requestId);
  if (!leadership || limit === undefined) {
    req.resume();
    reply(404, { error: 'Not found' });
    return;
  }
  const body = await readBounded(req, limit);
  if (body === 'too-large') {
    recordRefusal('body_too_large');
    reply(413, { error: 'too_large' });
    return;
  }
  if (!leadership.acceptTransfer(requestId, covers, Number(term), body)) {
    reply(404, { error: 'Not found' });
    return;
  }
  reply(200, { ok: true });
}

/**
 * Another instance's answer to this one's `replay.request` (docs/REPLAY.md),
 * POSTed to its cluster callback URL: the signature (403), the request id —
 * pending and in time, else 404 with nothing read — the body up to
 * `REPLAY_ANSWER_MAX_BYTES` (413), the frames (400), accepted once (404
 * after). ⇄ Rust `serve_replay_answer`.
 */
async function handleReplayAnswer(req: IncomingMessage, res: ServerResponse, connectionId: string, signature: string): Promise<void> {
  const reply = (status: number, body: Record<string, unknown>): void => {
    res.writeHead(status, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(body));
  };
  if (!verifySignature(connectionId, signature)) {
    req.resume();
    reply(403, { error: 'Invalid signature' });
    return;
  }
  const value = req.headers[REPLAY_REQUEST_HEADER];
  const requestId = typeof value === 'string' ? value : '';
  const remote = getReplayRemote();
  if (!remote || !remote.waiting(requestId)) {
    req.resume();
    reply(404, { error: 'Not found' });
    return;
  }
  const body = await readBounded(req, REPLAY_ANSWER_MAX_BYTES);
  if (body === 'too-large') {
    recordRefusal('body_too_large');
    reply(413, { error: 'too_large' });
    return;
  }
  const frames = decodeReplayAnswer(body.toString('utf8'));
  if (!frames) {
    reply(400, { error: 'invalid' });
    return;
  }
  if (!remote.accept(requestId, frames)) {
    reply(404, { error: 'Not found' });
    return;
  }
  reply(200, { ok: true });
}

/**
 * A GET for a frame kept by reference (docs/BY-REFERENCE.md): authorized as
 * every message request (the route's auth on this request, `limits.rate` on
 * messages, `onRequest`), then the frame — once. Unknown, used, expired and
 * another connection's refs all answer the same 404. ⇄ Rust `serve_ref_get`.
 */
async function handleRefGet(
  req: IncomingMessage,
  res: ServerResponse,
  id: string,
  query: string,
  hooksInput: HooksInput,
  stripPrefix: string,
  authorize: RequestAuthorizer,
  surface: ResolvedSurface,
): Promise<void> {
  const notFound = (): void => {
    res.writeHead(404, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
    res.end(JSON.stringify({ error: 'Not found' }));
  };
  const route = await resolveHooks(hooksInput, req);
  if (!(await authorize(req, route, 'message', surface.name, surface.trusted))) {
    getInstruments().httpUnauthorized.add(1);
    recordRefusal(refusalOf(req));
    logRejection(req, 403, rejectionOf(req), 'message');
    res.writeHead(403, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: 'Forbidden' }));
    return;
  }
  getInstruments().httpAuthorized.add(1);
  const limited = await limitedAction(getConnection(id), 'messages', '', undefined);
  if (limited) {
    res.writeHead(429, { 'Content-Type': 'application/json', 'Retry-After': String(limited.retryAfterMs / 1000) });
    res.end(JSON.stringify(limited));
    return;
  }
  let path = req.url ?? '/';
  if (stripPrefix && path.startsWith(stripPrefix)) path = path.slice(stripPrefix.length) || '/';
  const reqCtx: Context = { method: req.method ?? 'GET', path, headers: { ...req.headers }, backend: route.backend ?? 'default', ...lazyBody(async () => Buffer.alloc(0)) };
  const flow = assertFlow(await route.onRequest(reqCtx), route.name ?? path);
  if (flow.kind === 'respond') {
    res.writeHead(flow.status, flow.headers);
    res.end(flow.body);
    return;
  }
  if (flow.kind === 'reject') {
    // Never the query: the ref is a single-use credential for the frame.
    logWarn(`${logPrefix()}: ${route.name ?? 'route'} rejected ${req.method} ${path.split('?')[0]}: ${flow.reason}`);
    res.writeHead(flow.status, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: 'Forbidden' }));
    return;
  }
  const refId = refQuery(query);
  const body = refId === undefined ? undefined : takeRef(id, refId);
  if (body === undefined) {
    debug('[byref] GET connectionId=%s: not found', id);
    notFound();
    return;
  }
  res.writeHead(200, { 'Content-Type': BY_REFERENCE_CONTENT_TYPE, 'Cache-Control': 'no-store' });
  res.end(body);
}

/**
 * A decoder for inbound publish bodies.
 *
 * Three outcomes: `undefined` declines (nothing claimed the body, so parse it as
 * plain JSON), `null` suppresses (acknowledge without fanning out — a broker
 * handshake), and a `DecodedPublish` replaces the topic and message. Throwing
 * rejects the request as a 400.
 */
/** Everything the surface dispatcher needs, gathered once. */
interface ControlContext {
  hooksInput: HooksInput;
  config: import('./config.js').ProxyConfig;
  backends: Map<string, URL>;
  pubsubHooks: PubSubServerHooks;
  authorize: RequestAuthorizer;
  auth: AuthRuntime;
  decodePublish: PublishDecoder;
  /** The browser bundles for a surface's prefix. */
  bundlesFor: (prefix: string) => BrowserBundles;
  /** What the proxy has learned about backends — see `alt-svc.ts`. */
  upstreamAltSvc?: UpstreamAltSvc;
  /** The native forwarder, with its own discovery state — see `native-forwarder.ts`. */
  nativeForwarder?: NativeForwarder;
  /** Runtime overrides applied since startup, for the `config` endpoint. */
  overrides: Overrides;
  /** Readiness: the loopback echo probe and the drain flag (`ready.ts`). */
  ready: ReadyCheck;
  /** The origin allowlist: who may embed the frame (`frameCsp`). */
  originPolicy: OriginPolicy;
  /** This instance's routing tag: a pod-addressed URL naming it is served here. */
  ownTag: string;
  /** The cluster, when on (`cluster`): without it any other tag is unknown. */
  cluster?: Cluster;
  /** Reload the plugins folder if it changed, compile every route's pipeline again and swap the table (reconfigure). */
  recompilePipelines?: () => Promise<void>;
}

type PublishDecoder = (
  body: Buffer,
  headers: HttpHeaders,
  urlTopic: string,
) => Promise<DecodedPublish | null | undefined> | DecodedPublish | null | undefined;

/**
 * Handle a pub-sub POST to /_/publish/{topic}.
 * Fans out the message to all connections with matching topic subscriptions.
 * The decoder — an explicit `decodePublishMessage` or the active pub-sub plugin —
 * gets first look at the body and may override the topic.
 */
async function handlePublishMessage(
  req: IncomingMessage,
  res: ServerResponse,
  topic: string,
  decodeMessage?: PublishDecoder,
): Promise<void> {
  const body = await controlBody(req, res);
  if (body === undefined) return;

  let effectiveTopic = topic;
  let parsed: Record<string, unknown> | undefined;
  /** The transport decoded it: it vouches for what it carried. */
  let decoded = false;

  if (decodeMessage) {
    try {
      const result = await decodeMessage(body, req.headers, topic);
      if (result === null) {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: true }));
        return;
      }
      if (result !== undefined) {
        effectiveTopic = result.topic;
        parsed = result.message;
        decoded = true;
      }
    } catch (err) {
      res.writeHead(400, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: err instanceof Error ? err.message : 'Decode failed' }));
      return;
    }
  }

  if (parsed === undefined) {
    try {
      parsed = JSON.parse(body.toString()) as Record<string, unknown>;
    } catch {
      res.writeHead(400, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: 'Invalid JSON' }));
      return;
    }
  }

  // gatecast's own topics (docs/CLUSTER.md). A transport that delivers through
  // this endpoint (SNS) carries cluster messages, decoded; nobody publishes
  // to a reserved topic directly.
  if (isReservedTopic(effectiveTopic)) {
    if (decoded && effectiveTopic === CLUSTER_TOPIC) {
      receiveClusterMessage(parsed);
      res.writeHead(202, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true, recipients: 0 }));
      return;
    }
    res.writeHead(403, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: 'Forbidden' }));
    return;
  }

  const message: TopicMessage = { ...parsed, topic: effectiveTopic };

  // A peer-mesh signal from another pod: members only, no topic handlers.
  if (isSignal(message)) {
    const recipients = deliverSignal(message);
    res.writeHead(202, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, recipients }));
    return;
  }

  // Recorded for replay before it is sent (an id appended, or kept).
  const recorded = recordForReplay(effectiveTopic, message);
  const messageBuffer = Buffer.from(JSON.stringify(recorded));

  const subscribers = findSubscribers(effectiveTopic);
  debug('[server] publish fan-out topic=%s recipients=%d', effectiveTopic, subscribers.length);

  getInstruments().pubsubFanout.add(subscribers.length);
  getInstruments().pubsubFanoutRecipients.record(subscribers.length);

  for (const entry of subscribers) {
    const resCtx: ProxyResponseContext = {
      statusCode: 200,
      headers: { ...req.headers },
      body: async () => messageBuffer,
    };

    const resResult = await entry.route.onResponse(resCtx, entry.requestContext);
    const finalBody = resResult?.body ?? messageBuffer;
    const contentType = (resResult?.headers ?? resCtx.headers)['content-type'] as string | undefined;
    pushLive(entry, effectiveTopic, recorded.id, formatResponseForPush(contentType, finalBody));
  }

  // Dispatch to server-side topic handlers (fire-and-forget)
  dispatchToTopicHandlers(effectiveTopic, message).catch((err) => {
    logError(`${logPrefix()}: topic handler error:`, err);
  });

  res.writeHead(202, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify({ ok: true, recipients: subscribers.length }));
}

/** The process's peer transport, when selected (docs/PEER-TRANSPORT.md). */
let peerListener: PeerTransport | undefined;

/** Of `surfaces`, the one hosting `callback` whose `{prefix}/peer` is `url` (the query aside). */
function peerSurfaceAt(url: string, surfaces: readonly ResolvedSurface[]): ResolvedSurface | undefined {
  const path = url.split('?')[0];
  return surfaces.find((surface) => surface.endpoints.has('callback') && path === `${surface.prefix}${PEER_PATH}`);
}

/**
 * Try to handle a request as a backend control endpoint (callback, publish).
 * Returns true if the request was handled.
 */
/**
 * Serve a control endpoint if this surface hosts one matching the request.
 *
 * One dispatcher for every surface, rather than one per hardcoded group: which
 * endpoints a surface answers is data, so the routing is a set membership test
 * instead of a pair of near-identical functions.
 */
async function tryControlSurface(
  req: IncomingMessage,
  res: ServerResponse,
  surface: ResolvedSurface,
  ctx: ControlContext,
): Promise<boolean> {
  let url = req.url ?? '/';
  const { prefix } = surface;

  // ── a pod-addressed URL, `{prefix}/i/{tag}/…` (docs/CLUSTER.md) ────
  if (parseRoutedPath(url, prefix)) {
    const { cluster, ownTag } = ctx;
    const hopped = req.headers[HOP_HEADER] !== undefined;
    const tag = parseRoutedPath(url, prefix)!.tag;
    const base = cluster && tag !== ownTag && !hopped ? await cluster.baseOf(tag) : undefined;
    const decision = routeDecision({ url, prefix, ownTag, hopped, hosted: [...surface.endpoints], baseOf: () => base });
    switch (decision.kind) {
      case 'none':
        break;
      case 'local':
        req.url = decision.path;
        url = decision.path;
        break;
      case 'forward':
        await forwardRouted(req, res, decision.url);
        return true;
      case 'loop':
        res.writeHead(508, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: 'Loop detected' }));
        return true;
      case 'unknown':
        res.writeHead(404, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: 'Unknown instance' }));
        return true;
    }
  }

  const methodNotAllowed = (): true => {
    res.writeHead(405, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: 'Method not allowed' }));
    return true;
  };

  /** The surface's own gate, ahead of anything the endpoint does itself. */
  const surfaceAllows = async (kind: RequestKind): Promise<boolean> => {
    if (surface.auth === undefined || surface.auth === false) return true;
    const outcome = await ctx.auth.authenticate(
      req,
      surface.auth,
      connectionMetadata(req, surface.name, kind, surface.trusted),
    );
    if (outcome.ok) {
      if (outcome.principal) setPrincipal(req, outcome.principal);
      return true;
    }
    getInstruments().httpUnauthorized.add(1);
    recordRefusal('unauthorized');
    debug('[server] surface %s rejected %s', surface.name, url);
    res.writeHead(403, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: 'Forbidden' }));
    return false;
  };

  // ── publish ───────────────────────────────────────────────────────
  if (surface.endpoints.has('publish')) {
    const topic = parsePublishPath(url, prefix);
    if (topic !== null) {
      if (req.method !== 'POST') return methodNotAllowed();
      if (!(await surfaceAllows('publish'))) return true;
      await handlePublishMessage(req, res, topic, ctx.decodePublish);
      return true;
    }
  }

  const proxyPath = parseProxyPath(url, prefix);

  // ── the peer transport's listener (docs/PEER-TRANSPORT.md) ─────────
  // Only a WebSocket upgrade is served there; a plain request is refused, never proxied.
  if (surface.endpoints.has('callback') && url.split('?')[0] === `${prefix}${PEER_PATH}`) {
    const running = peerListener?.running === true;
    res.writeHead(running ? 400 : 404, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: running ? 'Peers connect with a WebSocket offering gatecast.peer.v1' : 'Not found' }));
    return true;
  }

  // ── callback ──────────────────────────────────────────────────────
  if (surface.endpoints.has('callback') && proxyPath?.type === 'callback') {
    if (req.method !== 'POST') return methodNotAllowed();
    if (!(await surfaceAllows('callback'))) return true;
    getInstruments().callbacksReceived.add(1);
    debug('[server] callback connectionId=%s surface=%s', proxyPath.connectionId, surface.name);
    await handleCallback(req, res, proxyPath.connectionId, proxyPath.signature, ctx.config.stripPrefix);
    return true;
  }

  // ── message ───────────────────────────────────────────────────────
  if (surface.endpoints.has('message') && proxyPath?.type === 'message') {
    // A frame kept by reference, fetched once (docs/BY-REFERENCE.md).
    if (req.method === 'GET' && url.includes('?')) {
      if (!(await surfaceAllows('message'))) return true;
      await handleRefGet(req, res, proxyPath.connectionId, url.slice(url.indexOf('?')), ctx.hooksInput, ctx.config.stripPrefix, ctx.authorize, surface);
      return true;
    }
    if (req.method !== 'POST') return methodNotAllowed();
    // Both gates run: the surface says who may use it at all, the route says who
    // may act on this connection.
    if (!(await surfaceAllows('message'))) return true;
    getInstruments().messagesReceived.add(1, { transport: 'sse' });
    debug('[server] message connectionId=%s surface=%s', proxyPath.connectionId, surface.name);
    await handleMessage(
      req, res, proxyPath.connectionId, ctx.hooksInput, ctx.config, ctx.backends,
      ctx.config.stripPrefix, ctx.pubsubHooks, ctx.authorize, surface,
    );
    return true;
  }

  // ── runtime reconfiguration ───────────────────────────────────────
  //
  // ⚠ Served ONLY where a surface declares the `config` endpoint, which is in
  // no default list. Reaching this means changing how every request is served,
  // so the gate is the network, not an environment name.
  if (surface.endpoints.has('config') && url === prefix + '/config') {
    if (!(await surfaceAllows('http'))) return true;

    if (req.method === 'GET') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({
        overrides: ctx.overrides.snapshot(),
        runtime: {
          http3Backends: [...new Set([...(ctx.upstreamAltSvc?.liveBackends(Date.now()) ?? []), ...(ctx.nativeForwarder?.liveBackends() ?? [])])],
        },
      }));
      return true;
    }

    if (req.method !== 'POST') return methodNotAllowed();

    const body = await controlBody(req, res);
    if (body === undefined) return true;
    let parsed: unknown;
    try {
      parsed = JSON.parse(body.toString('utf8') || '{}');
    } catch {
      res.writeHead(400, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: 'body is not JSON' }));
      return true;
    }

    const outcome = reconfigure(
      parsed as import('./reconfigure.js').ReconfigureRequest,
      {
        upstreamAltSvc: ctx.upstreamAltSvc,
        nativeForwarder: ctx.nativeForwarder,
        knownBackends: Object.keys(ctx.config.backends),
        log: (message) => logWarn(`${logPrefix()}: ${message}`),
      },
      ctx.overrides,
    );
    if ('error' in outcome) {
      res.writeHead(400, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify(outcome));
      return true;
    }
    getInstruments().reconfigurations.add(1);
    // ⚠ Recompiled and swapped in one assignment: a request in flight keeps
    // the pipeline it started with, the next one sees only the new table.
    await ctx.recompilePipelines?.();
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(outcome));
    return true;
  }

  // ── readiness ─────────────────────────────────────────────────────
  //
  // Unauthenticated, whatever the surface's auth: a load balancer and the
  // kubelet probe it. It reveals nothing but "ready / draining / unready".
  if (surface.endpoints.has('ready') && (url === prefix + '/ready' || url.startsWith(prefix + '/ready?'))) {
    if (req.method !== 'GET' && req.method !== 'HEAD') return methodNotAllowed();
    const outcome = await ctx.ready.probe();
    const body = outcome.ok ? { status: 'ready' } : { status: outcome.reason === 'draining' ? 'draining' : 'unready', reason: outcome.reason };
    res.writeHead(outcome.ok ? 200 : 503, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
    res.end(req.method === 'HEAD' ? undefined : JSON.stringify(body));
    return true;
  }

  // ── browser bundles ───────────────────────────────────────────────
  //
  // Versioned (`client.<hash>.js`): cached a year, immutable — the hash is of
  // the bytes, so a new build is a new URL. A hash this process does not have
  // (a page from another build, mid-rollout) gets this build's bytes, never
  // cached. `client.js` redirects to the versioned URL, itself cached five
  // minutes, so a page's fixed script URL picks up a new build within five
  // minutes and costs nothing in between. `worker.js` and `client.d.ts` are
  // served as they are, cached five minutes: a SharedWorker's script is not
  // redirected, and the client loads its worker by the versioned URL anyway.
  const bundle = bundlePath(url, prefix);
  if (bundle && surface.endpoints.has(bundle.endpoint)) {
    if (!(await surfaceAllows('http'))) return true;
    const bundles = ctx.bundlesFor(prefix);
    if (bundle.frame) {
      // Only for the allowlisted origins (`frameCsp`), and only to a page
      // naming one of them: anything else is not served.
      const csp = frameCsp(ctx.originPolicy.rules);
      const origin = new URL(url, 'http://frame.invalid').searchParams.get('origin') ?? '';
      if (!csp || !ctx.originPolicy.allows(origin) || origin === '') {
        res.writeHead(404, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: 'Not found' }));
        return true;
      }
      res.writeHead(200, {
        'Content-Type': 'text/html; charset=utf-8',
        'Content-Security-Policy': csp,
        'Cache-Control': BUNDLE_SHORT_CACHE,
        'Referrer-Policy': 'no-referrer',
      });
      res.end(frameHtml(`worker.${bundles.hashes.worker}.js`));
      return true;
    }
    const current = bundle.yjs ? bundles.hashes.yjs : bundle.types ? bundles.hashes.types : bundles.hashes[bundle.endpoint];
    // `client.js` and `yjs.js` (the embedded Yjs) redirect to their versioned URLs.
    if (bundle.endpoint === 'client' && !bundle.types && bundle.hash === undefined) {
      res.writeHead(302, { Location: `${bundle.yjs ? 'yjs' : 'client'}.${current}.js`, 'Cache-Control': BUNDLE_REDIRECT_CACHE });
      res.end();
      return true;
    }
    const body = bundle.yjs ? bundles.yjsJs : bundle.types ? bundles.clientTypes : bundle.endpoint === 'client' ? bundles.clientJs : bundles.workerJs;
    const headers: Record<string, string> = {
      'Content-Type': bundle.types ? 'application/typescript; charset=utf-8' : 'application/javascript',
      'Cache-Control': bundle.hash === undefined ? BUNDLE_SHORT_CACHE : bundle.hash === current ? BUNDLE_IMMUTABLE_CACHE : 'no-cache',
      ETag: `"${current}"`,
    };
    // `X-TypeScript-Types`: where the script's types are, for tools that
    // follow it (Deno); resolved against the script's own URL.
    if (bundle.endpoint === 'client' && !bundle.types && !bundle.yjs) headers['X-TypeScript-Types'] = `./client.${bundles.hashes.types}.d.ts`;
    res.writeHead(200, headers);
    res.end(body);
    return true;
  }

  return false;
}

