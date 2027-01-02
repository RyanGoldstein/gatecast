import { IncomingMessage } from 'node:http';
import { HttpHeaders } from './http.js';
import type { EngineConfig as RouteEngineConfig } from './pipeline-plan.js';
import type { BackendEntry } from './config.js';
import type { RpcLimits } from './rpc.js';
import type { MatchPrincipal } from './match-context.js';
import type { ConnectionMetadata, Principal } from './auth/types.js';
/**
 * A hook sees exactly what a module sees, and answers the same way.
 *
 * ⚠ This file used to declare its own contract: `Context` beside
 * `module.ts`'s `Context`, and a RETURN-A-DIFF result type (`ProxyRequestResult`
 * plus `ProxyRequestResponse`, told apart by duck-typing on `statusCode`) where
 * the Rust side mutates the context and returns a decision. Two shapes for one
 * idea is how the halves drift, and this pair had already drifted in three ways
 * worth naming:
 *
 *  1. **Refusals were invisible.** There was no `Reject`. A hook denying a
 *     request returned a 403 direct response, indistinguishable in any
 *     status-code graph from a backend that returned 403 on its own.
 *  2. **The direct-response guard was a landmine.** `isDirectResponse` tested
 *     for a `statusCode` property, so the day anyone added `statusCode` to the
 *     modification type, every modification would silently become a short
 *     circuit and stop reaching the backend.
 *  3. **The diff could not express "I read the body and left it alone."**
 *     Returning `{}` and returning nothing were the same, so the forwarder had
 *     to reach back into the lazy-body handle to find out.
 *
 * `Flow` answers all three: `next` carries the mutations, `respond` short
 * circuits explicitly, `reject` is countable.
 */
import type { Context, Flow } from './module.js';

export type { Context, Flow };
import { next } from './module.js';
export { next, reject, respond, lazyBody, assertFlow } from './module.js';

/**
 * Context passed to the onResponse hook as the `res` parameter.
 * Call `res.body()` to lazily buffer the response body. If you never call it,
 * the response stream is piped directly to the client.
 */
export interface ProxyResponseContext {
  statusCode: number;
  headers: HttpHeaders;
  /** Lazily buffer and return the full response body. */
  body(): Promise<Buffer>;
}

/**
 * Modifications to apply to the outgoing response.
 * Only set the fields you want to change. Omitted fields keep their original values.
 * Set `body` to replace the response body (requires calling `res.body()` first or providing your own).
 */
export interface ProxyResponseResult {
  statusCode?: number;
  headers?: HttpHeaders;
  body?: Buffer;
}

/**
 * Information about a newly established persistent connection (SSE or WebSocket).
 */
export interface ConnectionInfo {
  /** Unique identifier for this persistent connection. */
  connectionId: string;
  /** URL the backend should POST to for server-initiated pushes. */
  callbackUrl: string;
  /** Subscribe this connection to pub-sub messages matching the given topic pattern. */
  subscribe(pattern: string | RegExp): void;
  /** Unsubscribe this connection from a previously subscribed pattern. */
  unsubscribe(pattern: string | RegExp): void;
  /**
   * The caller that opened this connection, when an auth plugin authenticated it.
   * Available in both `onConnected` and `onDisconnected`, which removes the need
   * to smuggle the identity between them through a module-level map.
   */
  principal?: Principal;
  /**
   * Handshake request headers a consumer asked to keep — `ServerOptions.
   * connectionMetadata.headers`, an ALLOWLIST. Absent when none was configured.
   *
   * ⚠ Allowlisted, not "all headers": a connection lives for hours and this is
   * copied onto every `ConnectionInfo` for its lifetime, so it holds only what
   * a backend that authorizes on more than the bearer token asked for.
   */
  headers?: HttpHeaders;
}

/**
 * Context passed to the onMessage hook when a client sends a message
 * via POST to `/_/message/{id}` or over a WebSocket connection.
 */
export interface ClientMessageContext {
  /** The identifier from the `/_/message/{id}` URL (or connectionId for WebSocket). */
  id: string;
  /** The message body. */
  body: Buffer;
  /** Request headers. */
  headers: HttpHeaders;
}

/**
 * Modifications to apply to a client message.
 * Only set the fields you want to change. Omitted fields keep their original values.
 */
export interface ClientMessageResult {
  /** Resolved connection ID — overrides the URL identifier for connection lookup. */
  connectionId?: string;
  /** Modified message body. */
  body?: Buffer;
  /** Modified headers. */
  headers?: HttpHeaders;
  /** Override the backend for forwarding. */
  backend?: string | BackendEntry;
  /** Override the path for backend forwarding. */
  path?: string;
  /** Override the HTTP method for backend forwarding. */
  method?: string;
}

/**
 * What `onTopicAuth` may answer.
 *
 * `true` / `false` still work. The object form adds two things a plain boolean
 * cannot say:
 *
 * - **`unavailable`** — the answer could not be obtained (the authorization
 *   service timed out, returned 5xx). ⚠ Distinct from `denied` on purpose: the
 *   client gets `Unavailable` plus `retryAfterMs` and can try again, instead of
 *   treating an outage as a permanent no. Never cached.
 * - **`ttlMs`** — how long the library may reuse this decision for the same
 *   (principal, action, topic). With it, caching and single-flight live HERE,
 *   once, rather than in every consumer's authorization client.
 */
export interface TopicAuthDecision {
  allowed: boolean;
  /** Why not. `denied` (the default) is definitive; `unavailable` invites a retry. */
  reason?: 'denied' | 'unavailable';
  /** With `unavailable`: when the client may retry. Sent to the client as-is. */
  retryAfterMs?: number;
  /** Reuse this decision for this long. Absent or 0: never cached. */
  ttlMs?: number;
}

export type TopicAuthOutcome = boolean | TopicAuthDecision;

/**
 * Everything an `onTopicAuth` implementation needs to rule on one pub-sub action.
 */
export interface TopicAuthContext {
  /** What the client is trying to do. */
  action: 'subscribe' | 'unsubscribe' | 'publish';
  /** The topic or pattern it is trying to do it to. */
  topic: string;
  /** The connection the request came in on. */
  connection: ConnectionInfo;
  /**
   * The verified caller, when the connection was authenticated. Undefined on an
   * unauthenticated route — treat that as reason enough to deny anything that
   * matters.
   */
  principal?: Principal;
  /** How the client is connected. */
  transport: 'sse' | 'ws';
  /** Where the request arrived — for distinguishing internal from public callers. */
  origin?: ConnectionMetadata;
  /**
   * The full message, for `publish`. Lets an implementation authorize on payload
   * as well as topic. Absent for subscribe and unsubscribe.
   */
  message?: Record<string, unknown>;
}

/**
 * Lifecycle hooks for the proxy request pipeline.
 *
 * Execution order:
 *   1. onAuthorize  — accept or reject the incoming request
 *   2. onRequest    — inspect/modify the outgoing request; call req.body() to buffer
 *   3. onResponse   — inspect/modify the backend response; call res.body() to buffer
 *
 * For persistent connections (SSE/WebSocket):
 *   4. onConnected     — fire-and-forget after the connection is established
 *   5. onDisconnected  — fire-and-forget after the connection is closed (optionally delayed)
 */
export interface ProxyHooks {
  /**
   * Called before the request is forwarded.
   * Return `true` to allow, `false` to reject with 403.
   * Throw an error to reject with a custom status/message.
   */
  onAuthorize(req: IncomingMessage): Promise<boolean> | boolean;

  /**
   * Called after authorization, before forwarding.
   *
   * MUTATE `req` to alter the outgoing request — method, path, headers,
   * backend, or `req.setBody(...)` — then return `next`. Return `respond(...)`
   * to answer without calling the backend, or `reject(...)` to refuse.
   *
   * ⚠ Returning nothing is no longer "pass through": a hook must say what it
   * decided. That is deliberate — under the old shape a hook that fell off the
   * end of a `switch` and a hook that meant "continue" were the same, so a
   * missing `return` was indistinguishable from an intentional pass.
   */
  onRequest(req: Context): Promise<Flow> | Flow;

  /**
   * Called after the backend responds, before sending the response to the client.
   * `req` contains the request context (method, path, headers, backend) for correlation.
   * Return modifications or void to pass through unchanged.
   */
  onResponse(res: ProxyResponseContext, req: Context): Promise<ProxyResponseResult | void> | ProxyResponseResult | void;

  /**
   * Called fire-and-forget after a persistent connection (SSE or WebSocket)
   * is established. Use this to notify the backend of the callback URL.
   * Throwing does NOT tear down the connection.
   */
  onConnected?(info: ConnectionInfo, req: Context): void | Promise<void>;

  /**
   * Called fire-and-forget after a persistent connection (SSE or WebSocket) is closed.
   * When `disconnectDelay` is set on the route, execution is deferred by that many
   * milliseconds to allow transparent reconnections after transient network failures.
   * Throwing does NOT affect other cleanup.
   */
  onDisconnected?(info: ConnectionInfo, req: Context): void | Promise<void>;

  /**
   * Called when a client sends a message via POST to `/_/message/{id}` or WebSocket.
   * Fires after `onRequest` and before pub-sub handling or backend forwarding.
   *
   * Use this to:
   * - Remap the `id` to a real `connectionId` (e.g. userId → connectionId lookup)
   * - Modify the message body or headers
   * - Override the backend, path, or method for forwarding
   *
   * Return modifications or void to pass through unchanged.
   */
  onMessage?(
    msg: ClientMessageContext,
  ): Promise<ClientMessageResult | void> | ClientMessageResult | void;

  /**
   * Authorize a client-initiated pub-sub action.
   *
   * Called when a connected client subscribes, unsubscribes, or publishes. Return
   * `true` to allow, `false` to reject. When not defined, all actions are allowed
   * — authentication established *who* is asking, but only the application knows
   * whether this caller may read this topic, so a deployment that cares must
   * implement this.
   *
   * This is the extension point for an authorization API call: the context
   * carries the verified principal, so an implementation can ask its own backend
   * "may user X subscribe to script.42?" without any state of its own. It is
   * awaited, so a rejection reliably prevents the subscription.
   */
  onTopicAuth?(ctx: TopicAuthContext): Promise<TopicAuthOutcome> | TopicAuthOutcome;
}

/**
 * Default (pass-through) hooks — authorize everything, modify nothing.
 */
export const defaultHooks: ProxyHooks = {
  onAuthorize: () => true,
  onRequest: () => next,
  onResponse: () => {},
};

// ── Route handler types ────────────────────────────────────────────────

/**
 * Header matching criteria.
 * Each key is a header name and the value is either:
 * - a string (glob syntax — `*` matches any characters)
 * - a RegExp to test against the header value
 *
 * All entries must match for the handler to be selected.
 */
export type HeaderMatcher = Record<string, string | RegExp | readonly string[]>;

/**
 * Determines whether a RouteHandler should process a given request.
 *
 * - **string**: Path prefix (e.g. `/api`), unless it contains `*`,
 *   in which case it is treated as a glob pattern (e.g. `/api/*.json`).
 * - **RegExp**: Tested against the request path.
 * - **HeaderMatcher**: An object whose keys are header names and whose
 *   values are glob strings or RegExps. All must match.
 * - **function**: Receives the raw `IncomingMessage` and returns a boolean
 *   (sync or async).
 *
 * Every form matches on what the request carries in itself — host, path,
 * headers — and never on who is asking. That is what makes it cheap and what
 * keeps it free of the routing/authentication cycle; see `matchPrincipal` for
 * matching on identity.
 */
export type ShouldHandle =
  | string
  | RegExp
  | HeaderMatcher
  | readonly RouteMatch[]
  | ((req: IncomingMessage) => boolean | Promise<boolean>);

/**
 * One way into a route, in a `shouldHandle` list: everything given must
 * match, and any entry of the list admits the request. A route can then be
 * reached both on its own host and under a path on another, e.g.
 *
 * ```ts
 * shouldHandle: [
 *   { host: 'messages.example.com' },
 *   { host: 'example.com', path: '/_/messages/**', stripPrefix: '/_/messages' },
 * ]
 * ```
 *
 * `stripPrefix` takes that prefix off the path when the entry is the one that
 * matched, before the route sees it — so both forms reach the route with the
 * same paths. It must be a prefix of what `path` matches.
 */
export interface RouteMatch {
  /** Host patterns, with `shouldHandle: { host }`'s semantics. */
  host?: string | RegExp | readonly string[];
  /** A path prefix, or a glob when it has `*`, or a RegExp — as the string and RegExp forms. */
  path?: string | RegExp;
  /** Other headers, as a `HeaderMatcher`: all must match. */
  headers?: HeaderMatcher;
  /** Removed from the path when this entry matched. */
  stripPrefix?: string;
}

/**
 * A route handler is a set of proxy hooks combined with a `shouldHandle`
 * predicate that determines whether this handler processes a given request.
 *
 * Hooks are optional — any omitted hook falls back to the default (pass-through).
 */
export interface RouteHandler {
  /** Determines whether this handler should process the incoming request. */
  shouldHandle: ShouldHandle;

  /**
   * Additional condition on WHO is asking, evaluated only when `shouldHandle`
   * has already matched.
   *
   * The caller is authenticated with **this route's own** `auth` scheme, so two
   * routes on one path may name different identity providers:
   *
   * ```ts
   * shouldHandle: { host: 'api.example.com' },
   * auth: 'oidc',
   * matchPrincipal: ({ claims }) => claims.tier === 'enterprise',
   * ```
   *
   * An unauthenticated caller sees `claims: {}`, so a condition on a claim
   * simply does not hold and the request falls through to the next route. A
   * rejected credential behaves the same way — it is "not this route", never an
   * error, or one bad token would take down every route behind it.
   *
   * **Ordering matters.** The first candidate that matches wins, and a route
   * with no `matchPrincipal` matches every caller `shouldHandle` admitted. So a
   * claim-conditioned route must come before the catch-all it narrows; use
   * `priority` where filename order is not enough.
   */
  matchPrincipal?: MatchPrincipal;

  /**
   * Which engine runs this route's stages, overriding the server-wide setting.
   *
   * ⚠ Only the stages decided AFTER a route is known. `listener` and `router`
   * are absent by construction, not by omission: the listener owns the socket
   * before anything is matched, and the router *is* the matching — there is no
   * route to read a setting from at the moment it runs. Those live in
   * `ListenerConfig`.
   *
   * Unset stages inherit the engine the previous stage was in, so a route
   * declaring nothing costs no boundary crossings.
   *
   * ⚠ A stage with no non-JavaScript implementation is REFUSED at startup
   * rather than ignored — see `assertStagesImplemented`.
   */
  engine?: RouteEngineConfig;

  /**
   * Stable identifier for this route, defaulting to the handler's filename
   * without its extension — so `messages.js` is `messages`.
   *
   * This is what configuration names when it scopes a rule to one route
   * (`DENY_PATHS=metrics:/v1/write`). Declare it when the filename is not the
   * name operators think in: the host application's `elastic.ts` serves the `apm` hostname,
   * and a rule reading `apm:/…` is the one somebody will write at 3am.
   */
  name?: string;

  /**
   * Plugins from the plugins folder (`pluginsDir`) this route runs, by the
   * name each exports — WebAssembly components, and under Node JavaScript
   * plugins (docs/PLUGINS.md). A plugin's `authenticate` runs after the
   * route's own authentication; its request and response phases run before
   * the route's hooks (in the order named), its response phase only over the
   * backend's response. A name the folder does not have refuses the start.
   * The same field as a `gatecast-server` route's `plugins`.
   */
  plugins?: readonly string[];



  /**
   * Whether this route may hold a realtime connection to a browser — a
   * WebSocket **or** an SSE stream. **Default: false.**
   *
   * One capability, not two, and that is deliberate. Both transports call the
   * same `createConnection` and hand the caller the same things: a connection
   * id, a callback URL and an HMAC-signed callback token. Their security
   * properties are identical, so a separate flag per transport is a flag someone
   * closes one of — which is exactly what happened when this gated only the
   * upgrade path and SSE stayed open on a public telemetry route.
   *
   * Default-deny because the failure is silent and total. A route carrying
   * `auth: false` means "unauthenticated browsers may POST to this backend"; it
   * must never also mean "unauthenticated anyone may join the message bus".
   * Production served exactly that on 2026-09-22.
   *
   * Enabling it is what makes this route need the `client`, `worker`, `message`
   * and `callback` control endpoints — see `resolveSurfaces`.
   *
   * An object turns it on too, with options: `{ byReference: { minBytes,
   * ttlMs?, maxHeldBytes? } }` sends frames larger than `minBytes` by
   * reference, fetched by GET (docs/BY-REFERENCE.md).
   */
  messaging?: boolean | import('./by-reference-rules.js').MessagingOption;

  /**
   * The WebSocket protocols this messaging route serves (`docs/TYPED-STREAMS.md`):
   * `'json'` (`gatecast.json.v1`) and `'binary'` (`gatecast.binary.v1`).
   * Default `['json']`: binary is opt-in, as everything realtime is.
   */
  protocols?: readonly ('json' | 'binary')[];

  /** Backend to forward matched requests to — a named backend string or an inline BackendEntry (default: "default"). */
  backend?: string | BackendEntry;

  /**
   * Authentication plugin for this route, by name (e.g. `'oidc'`).
   *
   * Omit to inherit the server-wide `auth` default; set `false` to opt out of that
   * default and leave the route unauthenticated. The plugin runs before
   * `onAuthorize`, which still gets the final say and can read the verified
   * principal from the request.
   */
/**
 * How this route authenticates — see `AuthSelector` in `auth/registry.ts`.
 *
 * Methods and requirement are separate settings:
 *   `'oidc'`                          one method, required
 *   `['mtls', 'oidc']`                try each, first success wins, required
 *   `false`                           no authentication
 *   `{ methods: ['oidc'], required: false }`   verify if offered, admit either way
 */
  auth?: string | readonly string[] | false | { methods: readonly string[]; required?: boolean };

  /**
   * Serve this route's REST backend to gRPC-Web clients — see
   * `route-transcode.ts`. The OpenAPI spec is compiled at start-up; a spec that
   * does not compile fails the start. Unary rpcs only.
   */
  transcode?: import('./route-transcode.js').TranscodeOption;

  /**
   * Guard a GraphQL backend: parse each GraphQL request and refuse ones over
   * the limits, introspective, or off a persisted-query list — before the
   * backend sees them (`docs/GRAPHQL.md`). Checked at start-up.
   */
  graphql?: import('./graphql/guard.js').GraphqlGuardOption;

  /**
   * IP lists (`docs/LIMITS.md` §6), against the client address (see
   * `clientAddress`), before authentication: an address on `denyCidrs` is
   * refused (403); with `allowCidrs`, only addresses on it are served. IPv4
   * addresses or CIDRs, IPv6 addresses, or `private`.
   */
  allowCidrs?: readonly string[];
  denyCidrs?: readonly string[];

  /**
   * This route's own limits (`docs/LIMITS.md` §2, §3): rate limits scoped to
   * it, caps on connections opened on it, subscriptions per connection.
   * Checked at start-up. The server's `limits` apply as well.
   */
  limits?: import('./route-options.js').RouteLimitsOption;

  /**
   * Session handoff on this route's hosts (`docs/SESSION.md`): `mint` (POST
   * `<prefix>/session`), `accept` (PUT/DELETE/OPTIONS), or both. A
   * `<prefix>/session` request is routed like any other, so the route's own
   * matching (by host, typically) decides where it applies.
   */
  session?: import('./route-options.js').RouteSessionOption | 'accept' | 'mint' | 'both';

  /**
   * Serve only these paths on this route (`docs/MODULES.md`, "allow"): the
   * path rules of `allowPaths` (globs, `=/exact` for one exact path). Any
   * other path is refused 404, after authentication, and never forwarded.
   * An empty list allows nothing. Checked against the path the backend
   * would see (after `stripPrefix`).
   */
  allowPaths?: readonly string[];

  /**
   * Serve only these methods on this route (`['POST', 'OPTIONS']`); any
   * other is refused 404 and never forwarded. With `cors`, a preflight is
   * answered before this check.
   */
  allowMethods?: readonly string[];

  /**
   * Sign what is forwarded with AWS SigV4 (`docs/AWS.md`): `{ service:
   * 'execute-api' }` for API Gateway, `'lambda'` for a function URL. The
   * region defaults from the backend's host name. The credentials are the
   * server's `awsCredentials`. The caller's `Authorization` is replaced.
   */
  signAws?: { service: string; region?: string };

  /**
   * Keep each principal's live connections in Redis (`docs/REGISTRY.md`): a
   * set of callback URLs per principal id with a TTL, looked up with
   * `connectionsOf`. `true`, or `{ keyPrefix?, ttlSeconds?, url? }`.
   */
  connectionRegistry?: boolean | import('./registry.js').ConnectionRegistryOption;

  /**
   * A browser-facing route (`docs/SESSION.md`, "Presets"): a credential
   * required by every method configured (the session cookie, OIDC), CORS for
   * the server's `site` origins with credentials, and the server's session
   * accepted. Set no `auth`, `cors` or `session` beside it.
   */
  browser?: import('./site.js').BrowserOption;

  /**
   * The route that mints sessions on the `site`'s hosts: only
   * `<prefix>/session` is served, everything else 404 and never forwarded;
   * a per-IP rate limit (30/min, burst 10) unless given.
   */
  sessionMint?: import('./site.js').SessionMintPreset;

  /**
   * Also reach this route under this path on the `site`'s hosts (`/_/apm`),
   * the path stripped before forwarding.
   */
  mount?: string;

  /**
   * Cross-origin browser calls (`docs/CORS.md`): who may call, and how.
   * gatecast answers this route's CORS preflights itself, before
   * authentication, and adds the response headers for an allowed origin.
   * Without it, requests (preflights included) are handled as any other —
   * on a route requiring auth, a preflight (which never carries credentials)
   * is refused.
   */
  cors?: import('./cors-core.js').CorsOption;

  /**
   * Record messages so a client that reconnects receives what it missed (and
   * let this route's connections resume) — `true`, limits, or narrowed by topic
   * pattern. See `docs/REPLAY.md`.
   */
  replay?: import('./replay.js').ReplayOption;

  /**
   * Topic leadership: per topic glob, the eligible member subscribed longest
   * leads, cluster-wide — `{ topics: { 'doc.*': { eligible?, graceMs?, state? } } }`.
   * Turns the cluster on. See `docs/LEADERSHIP.md`.
   */
  leadership?: import('./leadership-rules.js').LeadershipOption;

  /**
   * Presence: per topic glob, every exact subscriber is a member, sent the
   * members (cluster-wide) when it subscribes and the changes after; a member
   * may set small JSON data — `true`, or `{ topics: { 'doc.*': { maxDataBytes?, data? } } }`.
   * Turns the cluster on. See `docs/PRESENCE.md`.
   */
  presence?: import('./presence-rules.js').PresenceOption;

  /**
   * Evaluation priority — lower numbers run first.
   * Handlers without a priority are evaluated after all prioritized handlers,
   * in alphabetical filename order.
   */
  priority?: number;

  /**
   * Log each backend answer with one of these statuses: what the backend sent
   * back (headers, the first bytes of its body), for a backend that refuses
   * requests without logging why. `true` is every 5xx and its first 1024
   * bytes. Never the request body, cookies or credentials. See
   * `upstream-log.ts`.
   */
  logUpstream?: import('./upstream-log.js').UpstreamLogSetting;

  onAuthorize?: ProxyHooks['onAuthorize'];
  onRequest?: ProxyHooks['onRequest'];
  onResponse?: ProxyHooks['onResponse'];

  onMessage?: ProxyHooks['onMessage'];
  onConnected?: ProxyHooks['onConnected'];
  onDisconnected?: ProxyHooks['onDisconnected'];
  onTopicAuth?: ProxyHooks['onTopicAuth'];

  /**
   * Per-plugin auth settings for this route, merged OVER the server-wide
   * `authConfig` — `{ oidc: { audience: 'admin-api' } }` changes only the
   * audience and inherits the issuer, JWKS URI and everything else.
   *
   * Omit it and the route uses the global configuration verbatim, which is the
   * common case and costs nothing. Supplying one does not create a second
   * plugin: the same instance authenticates every route, and is handed this
   * route's settings for the request.
   */
  authConfig?: Readonly<Record<string, object>>;

  /**
   * Pub-sub transport this route publishes through, by plugin name — e.g.
   * `'elasticsearch'`. Omit to inherit the server-wide `pubsub` default; `false`
   * to opt this route out of cross-instance delivery.
   *
   * A **reference**, not configuration. The transport itself is a process-level
   * resource — one broker connection, one `start()`/`stop()`, one inbound decode
   * path — so two routes naming the same transport share one instance, and its
   * settings stay keyed by transport name in `pubsubConfig`. Putting a broker
   * URL on a route would imply a broker per route, and two routes naming the
   * same one would have to repeat config that must agree.
   */
  pubsub?: string | false;

  /**
   * Per-connection RPC limits for connections opened on this route.
   *
   * Genuinely route-scoped: the limits are enforced per connection, and a
   * connection belongs to exactly one route — so a chatty internal route and a
   * browser-facing one need not share a ceiling. Falls back to the server-wide
   * `rpc` option.
   */
  rpc?: RpcLimits;

  /**
   * Milliseconds to wait after a connection closes before firing `onDisconnected`.
   * Allows the client to reconnect transparently after transient network failures.
   * Default: 0 (fire immediately).
   */
  disconnectDelay?: number;
}

// ── Hook capability mask ───────────────────────────────────────────────

/**
 * Which hooks a route handler actually declares, as a bitfield.
 *
 * This exists for one reason: a native listener serving JavaScript hooks has to
 * cross the FFI boundary into the event loop for every hook it calls, and doing
 * that unconditionally makes a native listener *slower* than an all-JS one. The
 * mask says, per route and once at load time, which crossings are actually
 * needed — a route declaring nothing never enters JS at all, and a route
 * declaring only `onResponse` crosses once rather than four times.
 *
 * It must be computed from the `RouteHandler`, **not** from a `ResolvedRoute`.
 * `resolveRoute()` substitutes `defaultHooks` for any hook the handler omits, so
 * by the time a route is resolved every one of `onAuthorize`/`onRequest`/
 * `onResponse` is a function and "declared" is no longer recoverable.
 */
export const HookMask = {
  NONE: 0,
  AUTHORIZE: 1 << 0,
  REQUEST: 1 << 1,
  RESPONSE: 1 << 2,
  MESSAGE: 1 << 3,
  CONNECTED: 1 << 4,
  DISCONNECTED: 1 << 5,
  TOPIC_AUTH: 1 << 6,
} as const;

/** Every hook name, paired with its bit. Order is the pipeline order. */
const HOOK_BITS: readonly (readonly [keyof RouteHandler, number])[] = [
  ['onAuthorize', HookMask.AUTHORIZE],
  ['onRequest', HookMask.REQUEST],
  ['onResponse', HookMask.RESPONSE],
  ['onMessage', HookMask.MESSAGE],
  ['onConnected', HookMask.CONNECTED],
  ['onDisconnected', HookMask.DISCONNECTED],
  ['onTopicAuth', HookMask.TOPIC_AUTH],
];

/**
 * Compute the mask of hooks a handler declares.
 *
 * Call this on the raw handler, before `resolveRoute()` fills in defaults.
 */
export function hookMaskOf(handler: Partial<RouteHandler>): number {
  let mask = HookMask.NONE;
  for (const [name, bit] of HOOK_BITS) {
    if (typeof handler[name] === 'function') mask |= bit;
  }
  return mask;
}

/** True when the mask includes every bit in `bits`. */
export function hasHook(mask: number, bits: number): boolean {
  return (mask & bits) === bits;
}

/** Render a mask as hook names, for the startup policy summary. */
export function describeHookMask(mask: number): string {
  if (mask === HookMask.NONE) return 'none';
  return HOOK_BITS.filter(([, bit]) => (mask & bit) !== 0)
    .map(([name]) => name)
    .join(', ');
}
