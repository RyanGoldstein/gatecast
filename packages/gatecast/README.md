# gatecast

> Part of the gatecast monorepo: this package is the TypeScript implementation; `@gatecast/native` and the `gatecast-*` crates are the Rust one.
> Start with `CLAUDE.md` for the map; this README is the library reference.


A lightweight Node.js reverse proxy with lifecycle hooks, route handlers, persistent connections (SSE/WebSocket), and a browser client library.

> ### 3.0 — breaking changes
>
> **This library reads no environment of its own.** Plugins take typed
> configuration objects, core settings take values, and the host application is
> the one place an environment becomes configuration. **And a route must opt into
> what it can do** — WebSocket and SSE are denied unless a route says
> `messaging: true`, and the control endpoints that exist are derived from what
> the loaded routes actually need.
>
> See **[CHANGELOG.md](../../CHANGELOG.md)** before upgrading. Every `*_ENV`
> variable this README mentions is now something **your application** reads and
> passes in — the names are kept because they are what most consumers will still
> call their own settings.


## Installation

```bash
npm install gatecast
```

Or as a local dependency:

```json
{
  "dependencies": {
    "gatecast": "file:../gatecast"
  }
}
```

## Quick Start

```typescript
import { startServer } from 'gatecast';

startServer({
  port: 3000,
  logPrefix: 'my-proxy',
});
```

The server will auto-discover handler files by checking (relative to `process.cwd()`):
1. `./handlers/`
2. `./src/handlers/`
3. `./lib/handlers/`

### Inside your own Node server

```typescript
import { createServer } from 'gatecast';

const server = await createServer({ hooks: { messaging: true } }, app);   // app: Express, Next.js, (req, res) => …
server.gatecast.on('subscribe', (topic, info) => { /* … */ });
await server.gatecast.publish('news', { headline: 'hi' });
server.listen(3000);
```

A Node `http.Server` with the gateway inside: what gatecast does not own (everything outside `/_`) reaches the app through Node's own events. `attachGateway(server, options)` adds the gateway to a server you already have. See `docs/WEB-APPS.md`.

`webhooks: { path, topic }` adds webhook intake (third-party POSTs answered 202, handed to the app byte for byte and published with replay); see `docs/WEB-APPS.md`.

Every request gatecast refuses itself (a credential that did not verify, an origin, path or address not allowed, a limit) is logged as one warning naming why, with a stable reason code (`reason=token_expired`, `origin_denied`, …) and never the credential or the query; see `docs/REJECTIONS.md`.

`startServer` also takes `onClientConnect` / `onClientDisconnect` — every realtime connection opening and closing, on every route — beside `onClientSubscribe`, `onClientUnsubscribe` and `onClientPublish`.

## `startServer` Options

```typescript
interface ServerOptions {
  /** Port to listen on. Overrides the PORT env var. Default: 3000. */
  port?: number;

  /**
   * Path to the directory containing route handler .js modules.
   * Set to `false` to disable handler loading entirely.
   */
  handlersDir?: string | false;

  /** Programmatic hooks — when provided, handler directory loading is skipped. */
  hooks?: Partial<ProxyHooks>;

  /** Override backend configuration. Skips BACKENDS env var parsing. */
  backends?: Record<string, string>;

  /** Path prefix to strip before forwarding. Overrides STRIP_PREFIX env var. */
  stripPrefix?: string;

  /** Log prefix used in console messages. Default: "gatecast" */
  logPrefix?: string;

  /**
   * Receives every line gatecast logs, in place of the console — for hosts
   * that log structured (JSON) lines: `{ info, warn, error }`, e.g. a pino or
   * Nest logger. `setLogger(logger)` does the same outside `startServer`.
   */
  logger?: GatecastLogger;

  /**
   * Start each printed line, and each NODE_DEBUG=gatecast line, with the time
   * (ISO 8601, UTC), to line gatecast's lines up with a backend's. Lines handed
   * to `logger` are not stamped. Default false. `setLogTimestamps(on)` does
   * the same outside `startServer`; the Rust server's config takes
   * `"logTimestamps": true`.
   */
  logTimestamps?: boolean;

  /**
   * Called once the server is listening, with the publish endpoint path.
   * An observer — runs alongside the active transport's start(), not instead.
   * Renamed from `onSubscribe` in 3.0.0.
   */
  onListening?: (publishPath: string) => void | Promise<void>;

  /**
   * Called when the server is shutting down.
   * Use this to unsubscribe from the external pub-sub system.
   */
  onShutdown?: () => void | Promise<void>;

  /**
   * Custom decoder for publish endpoint POST bodies. Receives the raw body, the
   * headers, the URL topic, and `next` — the active transport's own decoder.
   * Return `{ topic, message }` to fan out, `null` to acknowledge without
   * fan-out, `undefined` to fall through to plain JSON parsing.
   * Call next() unless you mean to replace the transport's decoding.
   */
  decodePublishMessage?: (
    body: Buffer,
    headers: IncomingHttpHeaders,
    urlTopic: string,
  ) => Promise<{ topic: string; message: Record<string, unknown> } | null>
     | { topic: string; message: Record<string, unknown> } | null;

  /**
   * OpenTelemetry configuration.
   * When provided, initializes meter, tracer, and metric instruments.
   * The consuming application should set up the OTel SDK before calling startServer().
   */
  telemetry?: TelemetryOptions;

  /**
   * Base URL for callback URLs (e.g. "http://10.0.1.42:3000").
   * When set, callback URLs use this instead of the request's Host header.
   * On EKS, set this to `http://${POD_IP}:${PORT}` so callbacks route directly
   * to the pod that owns the connection, bypassing the load balancer.
   */
  callbackBaseUrl?: string;

  /** Minify the browser client and worker bundles. Default: false. */
  minifyBrowser?: boolean;

  /** Default connection path baked into the browser client bundle (e.g. '/events'). Default: '/'. */
  connectionPath?: string;

  /** Called after a client successfully subscribes to a topic via pub-sub. */
  onClientSubscribe?: (topic: string, info: ConnectionInfo) => void | Promise<void>;

  /** Called after a client successfully unsubscribes from a topic via pub-sub. */
  onClientUnsubscribe?: (topic: string, info: ConnectionInfo) => void | Promise<void>;

  /** Called when a client publishes a message. Use to forward to an external pub-sub system. */
  onClientPublish?: (message: PubSubMessage, info: ConnectionInfo) => void | Promise<void>;

  /**
   * Called when a message is published to a topic (from any source).
   * Use to forward to an external pub-sub system (Redis, SNS, NATS, etc.)
   * for cross-instance delivery. Local fan-out has already occurred.
   */
  onPublish?: (topic: string, message: Record<string, unknown>) => void | Promise<void>;

  // ── Plugins ────────────────────────────────────────────────────────

  /**
   * Cross-instance pub-sub transport: a plugin name (or list), `false` for none,
   * or omitted to auto-select the first plugin whose configuration is present.
   * See Pub-Sub Plugins below.
   */
  pubsub?: string | string[] | false;

  /** Extra directories to load pub-sub plugins from, alongside the built-ins. */
  pubsubPluginsDir?: string | string[];

  /**
   * Authentication plugin applied to routes that do not name one themselves.
   * See Authentication Plugins below.
   */
  auth?: string | false;

  /** Extra directories to load auth plugins from, alongside the built-ins. */
  authPluginsDir?: string | string[];

  /** Skip the built-in plugin directories entirely. Default: false. */
  builtinPlugins?: boolean;

  /**
   * Identifier for this proxy process, used by transports to recognise the echo
   * of their own publishes. Default: a per-process UUID.
   */
  instanceId?: string;

  /**
   * The cluster (docs/CLUSTER.md): instances announce themselves over the
   * transport and forward each other's pod-addressed callback and message URLs. Default
   * 'auto': on only when a route uses a feature that needs it (a route's
   * `leadership`, docs/LEADERSHIP.md, or `messaging.byReference`,
   * docs/BY-REFERENCE.md).
   */
  cluster?: boolean | 'auto';

  /**
   * The cluster's interval and lease, default 5000 and 15000 ms. For tests;
   * keep the defaults, the same on every instance, in production.
   */
  clusterTiming?: { intervalMs?: number; leaseMs?: number };
}
```

### Response Headers

`responseHeaders` sets headers on **every** response, replacing any same-named header a backend or route sends — the usual use is naming the build that answered:

```typescript
startServer({ responseHeaders: { 'build-version': process.env.BUILD_VERSION! } });
```

Names and values are validated at start; an invalid one fails `startServer` rather than being dropped silently. The Rust runtime has the same option (`ServerOptions::response_headers`).

### Control Endpoint Placement

By default every control endpoint shares the `_` prefix on the main server.
[Surfaces](#surfaces) change that — each names a group of endpoints, an address, a
trust level and an authentication scheme:

```typescript
// Custom shared prefix
startServer({
  surfaces: {
    main: { prefix: '_internal', endpoints: ['publish', 'callback', 'message', 'client', 'worker'], proxy: true },
  },
});

// Backend endpoints on a separate, cluster-only port
startServer({
  surfaces: {
    public:   { endpoints: ['client', 'worker', 'message'], proxy: true },
    internal: { port: 4000, endpoints: ['publish', 'callback'], auth: 'internal', trusted: true },
  },
});
```

### Multi-Pod Deployments (callbackBaseUrl)

When running multiple pods behind a load balancer, callback URLs must route directly to the pod that owns the connection (since HMAC secrets and connection state are in-memory). Use `callbackBaseUrl` with the Kubernetes Downward API:

```typescript
const POD_IP = process.env.POD_IP;
const PORT = process.env.PORT ?? '3000';

startServer({
  callbackBaseUrl: POD_IP ? `http://${POD_IP}:${PORT}` : undefined,
});
```

## Configuration

Configuration is passed in. The library reads no environment: the host
application maps its own settings (`BACKENDS`, `PORT`, `STRIP_PREFIX`, …) to
these options.

| Option | Required | Default | Description |
|---|---|---|---|
| `backends` | one of these | — | Map of name to **already-resolved URL** |
| `rawBackends` | one of these | — | Map of name to URL string or structured entry, or the JSON form of it — resolved (including SRV lookup) at startup |
| `port` | No | `3000` | Port the proxy listens on |
| `stripPrefix` | No | `""` | Path prefix to strip before hooks and the backend see the path (e.g. `/proxy`). Only at a path boundary: `/proxy` strips `/proxy`, `/proxy/…` and `/proxy?…`, never `/proxyx` |

```ts
startServer({
  // whatever your application read from its own configuration
  rawBackends: process.env.BACKENDS,
  port: Number(process.env.PORT ?? 3000),
});
```

### Multiple Backends

```ts
// Single backend
rawBackends: { default: 'http://api:8080' }

// Multiple named backends — URL strings
rawBackends: { default: 'http://api:8080', analytics: 'http://analytics:9090' }

// Structured entries (for Kubernetes service discovery)
rawBackends: { default: { service: 'api-svc', port: 8080 }, analytics: { service: 'stats-svc' } }

// Or the JSON your deployment already holds
rawBackends: process.env.BACKENDS
```

`rawBackends` values can be **URL strings** (used as-is) or **structured entries** with the following fields:

| Field | Required | Default | Description |
|---|---|---|---|
| `url` | — | — | Full URL — used directly, no DNS lookup |
| `service` | — | — | Kubernetes service name (resolved via DNS) |
| `port` | No | SRV or 80/443 | Explicit port — overrides SRV discovery |
| `protocol` | No | `"http"` | `"http"` or `"https"` |

Each entry must have either `url` or `service`. When `port` is omitted, the proxy attempts an SRV DNS lookup at startup (`_<protocol>._tcp.<service>`). If SRV fails, it falls back to **80** (or **443** when protocol is `"https"`).

Route handlers select a backend via the `backend` property, and hooks can dynamically override the backend per-request via `ProxyRequestResult.backend`. If no backend is specified, the `"default"` backend is used.

A request that matches **no** route does not reach a backend at all — it gets the
built-in 404 fallback. See [Unmatched Requests](#unmatched-requests).

## Disabling Paths

A kill switch for parts of the proxy's surface. The point is to take a path out of
service by configuration alone — no code change, no release of whatever sits behind
it — which is what you want when a route is known-broken or known-risky and the fix
is not ready.

```bash
DENY_PATHS=/_/message,/events        # refuse these
ALLOW_PATHS=/api/**,/_/**            # refuse everything else
DISABLED_PATH_STATUS=404                  # default
```

or in code:

```typescript
startServer({
  denyPaths: ['/_/message', '/events'],
  allowPaths: ['/api/**', '/_/**'],
});
```

**Deny wins over allow.** That ordering is deliberate: a deny rule is what someone
reaches for in a hurry, and it must not be silently overridden by a broader allow
rule written weeks earlier.

**Code and configuration compose — they are unioned, not one-or-the-other.** An
option states a permanent, reviewed baseline; the env var adds to it at runtime:

```typescript
startServer({ denyPaths: ['/_/worker'] });   // baseline: we don't use SharedWorker
```
```bash
DENY_PATHS=/_/message                        # added at runtime; the baseline stays
```

The two kinds of list compose in opposite directions, which is worth being precise
about:

| List | Union means | Consequence |
|---|---|---|
| `deny`, `authPaths` | more restrictive | a baseline set in code **cannot be loosened** from configuration |
| `allow`, `publicPaths` | more permissive | configuration **can widen** what code allowed |

So anything that must be impossible to relax at runtime belongs in `deny` or
`authPaths`, not in a narrowed `allow`. `disabledPathStatus` is a single value
rather than a list, so there the explicit option simply wins.

**Rules are prefixes or globs:**

| Rule | Matches | Does not match |
|---|---|---|
| `/api` | `/api`, `/api/v1`, `/api.json` | `/apiary`, `/api-internal` |
| `/api/` | `/api/v1` | `/api.json` |
| `/api/*` | `/api/v1` | `/api/v1/users` |
| `/api/**` | `/api/v1/users` | `/other` |
| `/api/*.json` | `/api/users.json` | `/api/users.xml` |
| `*` or `/**` | everything | — |

A prefix stops at a boundary, which is `/` **or `.`**. The dot matters: the proxy
serves `/_/client` and `/_/client.js` as one endpoint, so a rule that
blocked only one spelling would look like it worked while leaving the path
reachable. Meanwhile `/events` still leaves `/eventsourcing` alone.

**The filter runs first**, ahead of control endpoints, authentication and routing,
and it covers every entry point: proxied HTTP, SSE, the WebSocket upgrade, and
every surface's own server. A path that is off is off everywhere — gating only the
HTTP handler would leave a live socket reachable on a disabled path.

### Which mechanism owns what

Surfaces and path rules overlap only at the edges, and the division is worth
stating because it is easy to assume one covers the other:

| Mechanism | Governs | Reach |
|---|---|---|
| `ALLOW_PATHS` / `DENY_PATHS` | **reachability** — is this path served at all | every surface, every endpoint, before routing |
| `AUTH_PATHS` / `PUBLIC_PATHS` | **user identity** — does this caller need a credential | proxied traffic, SSE, WebSocket, and `/message` |
| `ALLOWED_ORIGINS` | **caller provenance** — which site the browser is on | SSE, WebSocket, and `/message` |
| Surface `auth` | who may use a surface's **control endpoints** | `publish`, `callback`, `client`, `worker` on that surface |
| Surface `endpoints` | **where** a control endpoint lives, or whether it exists | structural |

The one that surprises people: `AUTH_PATHS` reaches `/_/message` but not
`publish`, `callback`, `client` or `worker`. That is deliberate — `message` is the
client's write path and belongs to a route, so route-level identity applies to it,
while the others are surface-owned and use the surface's `auth`. If you want a
control endpoint behind a credential, put it on a surface with `auth` set rather
than reaching for `AUTH_PATHS`.

### Scoping a rule to one backend

A path is not unique. Where routing is by host — several hostnames sharing one
proxy, each with its own upstream — the same path exists on all of them, and an
unscoped rule hits all of them. Prefix a rule with `<backend>:` to narrow it:

```bash
DENY_PATHS=metrics:/v1/write        # only traffic routed to the metrics backend
AUTH_PATHS=apm:/v1/query,/admin     # apm's /v1/query, plus /admin everywhere
```

Each entry carries its own scope rather than a scope applying to everything after
it. That costs a little repetition and buys rules that mean the same thing read in
isolation, in any order, with no positional state — and it leaves no question
about how to write an unscoped rule after a scoped one.

A backend name cannot contain `/`, which is what tells a scope from a path with a
colon in it: `/a:b` is the path `/a:b`; `apm:/a` is `/a` on the `apm` backend.

Two consequences of *when* each rule can be evaluated:

- **A scoped `DENY_PATHS` rule applies after routing**, because the backend is not
  known before then. So it only ever affects proxied traffic — never a control
  endpoint, which has no backend. Unscoped rules still run at the front door.
- **`ALLOW_PATHS` cannot be scoped at all.** It is a complete inventory evaluated
  before routing, so a scoped entry could never take effect. Writing one throws at
  startup rather than being silently ignored. Use an unscoped allow list and a
  scoped deny to narrow it.

A refused request answers **404**, not 403, so a disabled path looks absent rather
than advertising that it exists and is being withheld. Override with
`disabledPathStatus` if you would rather be explicit.

**`ALLOW_PATHS` is a complete inventory**, not an addition to a default: set it and
anything unlisted is refused, *including the proxy's own control endpoints*. Include
`/_/**` whenever callbacks, publishes or the browser client are in use. The
server warns at startup if an allow list would lock the control endpoints out, since
the symptom (404 on `/_/...`) looks nothing like the cause.

## Requiring Authentication by Path

A route declares its own `auth`, which is the right home for a rule that belongs to
the route. This is for the other kind: a rule that belongs to the *deployment* —
"everything under `/admin` needs a login here" — and that you may need to change
without a release.

```bash
AUTH_PATHS=/admin,/api/private/**      # must authenticate
PUBLIC_PATHS=/health,/version          # exempt from the server-wide default
```

```typescript
startServer({
  auth: 'oidc',                        // the scheme AUTH_PATHS applies
  authPaths: ['/admin', '/api/private/**'],
  publicPaths: ['/health'],
});
```

Rules use the same prefix/glob matching as [Disabling Paths](#disabling-paths), and
compose the same way: the option and the env var are unioned, so a baseline set in
code cannot be loosened at runtime.

**Precedence, most specific first:**

1. `AUTH_PATHS` — forces authentication, **overriding a route's `auth: false`**.
2. `PUBLIC_PATHS` — exempts the path from the server-wide default.
3. The route's own `auth`.
4. The server-wide `auth` default.

`require` beats `public` for the same reason `deny` beats `allow`: the restrictive
rule is the one someone adds under pressure, and a broader permissive rule written
earlier must not quietly cancel it. A path matching neither list is left entirely
alone — the policy is silent, not permissive.

The override in (1) is the point of the feature. Locking down a subtree served by a
handler that declares itself public becomes a config change and a restart, rather
than editing, reviewing and releasing that handler.

**Startup fails if `AUTH_PATHS` cannot be satisfied** — set with no auth plugin
discovered, or with no server-wide `auth` for matching routes that name none. Both
alternatives are worse: allowing the traffic silently ignores an explicit
instruction to protect it, and refusing it turns a typo into an outage found in
production. The error names the plugins that were available.

This governs the route pipeline: proxied HTTP, SSE, the WebSocket upgrade, and the
`/_/message` endpoint. The backend `/_/publish` endpoint has its own gate,
[`publishAuth`](#who-may-publish), because what protects it is provenance rather
than a user credential.

## Origin Validation

```bash
ALLOWED_ORIGINS=https://app.example.com,https://*.example.com
ORIGIN_REQUIRED=false                  # default
```

```ts
startServer({
  allowedOrigins: ['https://app.example.com'],
});
```

Unset by default, which disables the check — existing deployments behave exactly
as before. Options and the env var are combined, so a baseline set in code cannot
be loosened at runtime.

### Why this exists

**A WebSocket handshake is not subject to CORS.** That surprises people, and it is
the whole reason for this feature. A cross-origin `fetch` is held back by the
browser; `new WebSocket('wss://your-proxy/…')` from a page on any site is not. The
handshake goes out, and the browser attaches whatever cookies your host is scoped
for. If a cookie authenticates the connection, a hostile page has just opened a
socket as your logged-in user and can read everything pushed to it. This is
cross-site WebSocket hijacking, and there is no preflight to stop it.

What stops it today is `SameSite` on the session cookie: `Strict` or `Lax` means
the browser does not attach it to a handshake initiated from another site. That
works, and it remains the primary defence. The problem is where it lives — the
cookie is set by whatever issues your sessions, possibly in another codebase owned
by another team, and this proxy cannot see the attribute or know when someone
relaxes it to `SameSite=None` for an unrelated reason. When that happens nothing
fails visibly; the protection is simply gone.

`ALLOWED_ORIGINS` is the second, independent control. Set it and cross-site
hijacking stays blocked whatever the cookie says.

### What it covers

Only this proxy's own credential-bearing endpoints: the SSE stream, the WebSocket
upgrade, and `/_/message`.

**Proxied traffic is deliberately exempt.** An upstream that serves browsers does
its own CORS, and gating forwarded requests here would break routes that
intentionally answer cross-origin callers. Origin is about who may open a
connection *to the proxy*, not about what the proxy may forward.

A refusal is a plain `403 Forbidden`, identical to an auth failure. A caller that
could tell the two apart could probe the allowlist.

### Matching

Exact by default; `*` is a glob. `https://*.example.com` matches
`https://app.example.com` and nothing outside that suffix — in particular not
`https://app.example.com.evil.net`, the substring bug that makes hand-rolled
allowlists worse than none. Scheme and host compare case-insensitively per RFC
6454; **the port is part of the origin**, so `http://localhost:3000` does not
admit `http://localhost:3001`. A bare `*` permits everything while still
appearing in the startup summary, with a warning.

### The missing-header decision

A request with no `Origin` header is **admitted** by default. Browsers always send
one on a WebSocket handshake and on cross-origin requests, so an absent header
means a non-browser client — curl, a native app, a server-side consumer. Those are
exactly the callers this check cannot help against, because anything that is not a
browser can put whatever it likes in the header. Rejecting them would turn away
honest clients and stop no attacker.

Set `ORIGIN_REQUIRED=true` only if every legitimate client is a browser. It is a
tidiness measure, not a security boundary.

## Startup Policy Summary

The effective policy is assembled from three places — the server-wide `auth`
option, each handler's own `auth`, and path rules arriving as environment
variables — and none of them shows the outcome. So the proxy prints it once, at
startup:

```
app: effective policy:
app:   routes (3), in match order:
app:     elastic.js     host=/apm\..../      auth: NONE (route sets auth: false)
app:     messages.js    host=/messages..../   auth: oidc
app:     prometheus.js  host=/metrics..../    auth: NONE (route sets auth: false)
app:     (unmatched)    anything else         auth: oidc
app:   path auth: require=[/admin] public=[/health]
app:     (require overrides the auth column above, including auth: false)
app:   path filter: deny=[/_/message] → 404
app:   publish endpoint /_/publish: gated by "internal"
```

One `kubectl logs` answers "why is this route open?" and "why is this 403?" without
cross-referencing a config Secret against a source file against a startup option —
which is otherwise what an incident looks like.

Three details are deliberate:

- **The `(unmatched)` row.** A request matching no handler falls through to the
  default route, and that row is the one people forget exists — it is how an
  unauthenticated WebSocket got in before the server-wide default was set.
- **Path rules are reported as overrides, not folded into the route column.** They
  match per request URL and a route matches many URLs, so a single fully-resolved
  answer per route would be neater and wrong.
- **`UNGATED` is spelled out with its consequence**, not just the setting name,
  because that is the line someone needs to understand at a glance.

A proxy with nothing configured says so, which is usually the point:

```
bare:   WARNING: nothing is authenticated and no auth plugins were discovered
```

Set `logPolicySummary: false` to suppress it. `describePolicy()` is exported if you
would rather render it somewhere else.

## Unmatched Requests

A request no handler matches gets the built-in **404** fallback.

Before 3.0 there was none: an unmatched request inherited no `backend`, so the
proxy resolved the one literally named `default` — silently forwarding everything
unmatched to it, or answering `502 Unknown backend: default`, a gateway error
blaming a healthy upstream for a request that simply had no route.

The fallback is a real `RouteHandler` (`notFoundRoute`), so it shows up in the
startup policy summary and obeys the same path and auth rules as anything else.

```ts
startServer({ fallback: false })         // pre-3.0 pass-through to `default`
startServer({ fallback: myHandler })     // answer unmatched traffic yourself
```

`fallback: false` is right for a deployment using this as a catch-all in front of
a single upstream. Note that an `AUTH_PATHS` rule still answers 403 before the
404, because authorization runs ahead of the route's `onRequest`.

## Surfaces

> **Endpoints are derived, not declared.** Which control endpoints exist follows
> from what the loaded routes can do, and each is placed by its audience —
> browser-facing on the untrusted surface, backend-facing on the one declared
> `trusted`. A surface that names its own `endpoints` opts the whole deployment
> out of that derivation, and then has to be kept in step with the handlers by
> hand.
>
> ```ts
> surfaces: {
>   public:   { proxy: true },                                  // client, worker, message
>   internal: { port: 3001, trusted: true, auth: 'internal' },  // callback, publish
> }
> ```

A **surface** is a named way into the proxy: a group of control endpoints bound to
an address, with its own trust level and its own authentication. Requests are
tagged with the surface they arrived through, which is what lets a plugin
authenticate by provenance.

```typescript
startServer({
  surfaces: {
    public:   { endpoints: ['client', 'worker', 'message'], proxy: true },
    internal: { port: 3001, endpoints: ['publish', 'callback'],
                auth: 'internal', trusted: true },
  },
});
```

It is deliberately not called a *listener* or a *server*: two surfaces may share a
port and differ only by prefix, so neither name would be true. A surface names the
way in, not the socket.

**Asked for on the wrong port.** A control endpoint that another port's surface
hosts answers **404** on this one (`POST /_/publish` on the public port, when the
internal surface hosts `publish`), in both runtimes; it is not passed to the
routes. A control path that no surface hosts at all is forwarded to the routes
like any other path, and the startup warning says so. `publish` is derived whenever
a pub-sub transport runs, including one chosen by automatic selection (a Redis URL
and no transport named), so such a deployment has it on its trusted surface. Held to
`test/fixtures/control-hosts.json`.

### Why not just frontend and backend

The previous model had a fixed pair, and it welded `publish` to `callback`. That
made one common arrangement inexpressible: AWS SNS delivers to `publish` from
public AWS addresses, so `publish` cannot be internal-only — but `callback` should
be. Endpoint placement is now data:

```typescript
surfaces: {
  public:   { endpoints: ['client', 'worker', 'message'], proxy: true },
  ingest:   { prefix: '/_ingest', endpoints: ['publish'] },   // SNS can reach this
  internal: { port: 3001, endpoints: ['callback'], trusted: true },
}
```

It also removed the `publishAuth` option, which existed only because there was no
general way to say "this endpoint authenticates differently". A surface says how it
authenticates; the special case is gone.

### Surface options

| Option | Default | Meaning |
|---|---|---|
| `port` | the proxy port | Bind here. Omit to share the proxy port and be distinguished by `prefix`. |
| `prefix` | `/_` | Path prefix for this surface's control endpoints. |
| `endpoints` | none | Which of `publish`, `callback`, `message`, `client`, `worker` it hosts. Each endpoint belongs to exactly one surface. |
| `auth` | none | Auth plugin gating this surface's control endpoints. |
| `trusted` | `false` | Declares that this address is unreachable from the public internet. |
| `proxy` | `false` | Whether this surface serves the proxying route pipeline. |

### Trust is declared, never inferred

`trusted` is what the `internal` auth plugin keys on, and it is a statement about
the *address*, not the name. A surface called `internal` that shares a port with a
public one is reachable by anyone. Nothing infers trust from a name, and
`startServer` warns when the topology contradicts the declaration:

```
surface "internal" is marked trusted but shares port 3000 with untrusted
surface(s) "public". Anything that can reach that port can reach "internal", so
the trust is not real — give it its own port.
```

### Two behaviours worth knowing

**A control path bound elsewhere is refused, not proxied.** Move `publish` to its
own port and the old URL no longer falls through to the route pipeline — which
previously forwarded it to an upstream backend, so a stray callback was delivered
to whatever the route pointed at. A path that is a control path on *some* surface
is never ordinary proxy traffic.

**Callback URLs take their port from the surface that hosts `callback`.**
`callbackBaseUrl` supplies the host — the point of it is routing callbacks to the
pod that owns the connection — and is used verbatim while `callback` shares the
proxy port. Once `callback` has its own port, the override cannot possibly name it,
so the port comes from the surface. The two can no longer drift apart.

### Migrating from `controlPath` (removed in 3.0.0)

`controlPath` was removed in 3.0.0; surfaces say everything it said and more. The
translation is mechanical — `backend` and `frontend` become two surfaces owning the
endpoint groups they always owned, a number still means "own port", a string still
means "own prefix":

| 2.x | 3.0.0 |
|---|---|
| `controlPath: '_x'` | `surfaces: { main: { prefix: '_x', endpoints: [...CONTROL_ENDPOINTS], proxy: true } }` |
| `controlPath: { backend: '_a', frontend: '_b' }` | `surfaces: { backend: { prefix: '_a', endpoints: [...BACKEND_ENDPOINTS] }, frontend: { prefix: '_b', endpoints: [...FRONTEND_ENDPOINTS] }, main: { endpoints: [], proxy: true } }` |
| `controlPath: { backend: 4000 }` | `surfaces: { backend: { port: 4000, endpoints: [...BACKEND_ENDPOINTS] }, main: { endpoints: [...FRONTEND_ENDPOINTS], proxy: true } }` |

`BACKEND_ENDPOINTS` and `FRONTEND_ENDPOINTS` are exported for exactly this, so the
old grouping stays expressible without spelling it out.

The reason for the removal is not tidiness: `controlPath` welded `publish` to
`callback`, so it could not express "SNS reaches `publish` from the public internet
while `callback` stays internal" — which is the configuration a real deployment
wants. `StartServerResult.backendServer` / `.frontendServer` went with it; use
`surfaceServers`, keyed by port.

> **⚠ Two *other* `controlPath` options survive, and are not this one.** They
> share only the name:
>
> | where | what it is | status |
> |---|---|---|
> | `startServer({ controlPath })` | the server option above | **removed in 3.0.0** |
> | `messaging.init({ controlPath })` | browser client — which prefix to call | **kept** |
> | `<MessageClientProvider controlPath>` | React prop — builds the `client.js` URL | **kept** |
>
> The client-side pair tells a browser where the server's endpoints *are*; the
> removed option told the server where to *put* them. A sweep that removed all
> three on the strength of this section would break every browser client while
> the server kept working — so the failure would surface far from its cause.

## TLS, mTLS and HTTP/3

By default the gateway serves plaintext and a load balancer in front of it holds the certificate. Terminating TLS in the gateway buys the two things a layer-4 load balancer cannot do — **client certificates (mTLS)** and **HTTP/3**:

```typescript
startServer({
  tls: {
    cert: '/etc/tls/tls.crt',
    key: '/etc/tls/tls.key',
    clientCa: '/etc/tls/clients.pem',   // trust anchors for client certificates
    clientCert: 'optional',             // 'none' | 'optional' | 'required'
  },
  listener: { http3: true },            // QUIC beside HTTPS; implies the native listener
});
```

`tls` falls back to `TLS_CERT` / `TLS_KEY` / `TLS_CLIENT_CA` from the environment, and the certificate files are re-read every five minutes, so a rotated Secret takes effect without a restart. With a client CA, the `mtls` auth method identifies callers by certificate (see [Authentication Plugins](#authentication-plugins)).

HTTP/3 requires TLS — there is no plaintext QUIC. The gateway advertises it with `Alt-Svc` on its HTTP/1.1 and HTTP/2 responses, so a browser discovers and upgrades on its own; `listener.http3Port` is the UDP port advertised in `Alt-Svc` (default 443) and bound; `listener.http3BindPort` binds a different one when a load balancer maps ports (default: `http3Port`, else the TCP port). `docs/HTTP3.md` has the table. Requests over HTTP/3 go through the same routes, path policy and authentication as TCP ones, including WebSockets (RFC 9220). Upstream, the gateway also upgrades to HTTP/3 for backends that advertise it. A renewed certificate (the files changing, as cert-manager renews them) reaches the QUIC listener as it reaches TCP. Behind an AWS Network Load Balancer's QUIC or TCP_QUIC listener, see `docs/HTTP3.md`.

## Runtime Reconfiguration

A small set of settings can change on a running gateway, through the `config` control endpoint — for an operator who cannot wait for a release:

```bash
curl http://127.0.0.1:3001/_/config                       # what is overridden now
curl -X POST http://127.0.0.1:3001/_/config \
  -d '{"http3OptOut":["payments"]}'                              # stop upgrading a backend to HTTP/3
```

Every override is **in memory only** and gone on restart; configuration stays the source of truth. Backends, authentication and TLS are deliberately not reconfigurable. The endpoint exists only on a surface that lists `config` in its endpoints — it is in no default list, so a deployment has to place it somewhere private on purpose (see [Surfaces](#surfaces)).

## Route Handlers

A handler declares what it matches, where it forwards, and **what it is allowed
to do**. The capability fields are new in 3.0 and all default to off:

| Field | Default | What it does |
|---|---|---|
| `shouldHandle` | — | Matches host, path or headers. Never identity — see `matchPrincipal` |
| `name` | the filename | What configuration names when scoping a rule (`DENY_PATHS=elastic:/x`) |
| `messaging` | `false` | May hold a WebSocket **or** SSE connection: `true`, or `{ byReference }` (below) |
| `pubsub` | server default | Transport this route publishes through, by name |
| `auth` | server default | Which scheme authenticates it; `false` opts out |
| `authConfig` | — | Per-route settings merged over the global for that scheme |
| `matchPrincipal` | — | Extra condition on **who** is asking |
| `rpc` | server default | Per-connection RPC limits |
| `backend` | `"default"` | Where matched requests are forwarded |
| `replay` | off | Records topic messages so a client can resume with `since` |
| `leadership` | off | One subscriber per topic leads, optionally holding the topic's state (below) |
| `presence` | off | Subscribers see who else is on a topic, with a little data each sets (below) |

```ts
export default {
  shouldHandle: { host: /^messages\.example\.com$/ },
  auth: 'oidc',
  messaging: true,          // WebSocket + SSE; denied unless stated
  pubsub: 'redis',          // cross-instance delivery
} satisfies RouteHandler;
```

`leadership: { topics: { '<glob>': { eligible?, graceMs?, state? } } }` leads every exact topic a glob matches (first match wins). `eligible` is `'writers'` (default: members allowed to publish to the topic) or `'all'`; `graceMs` (default 0) keeps a disconnected leader's place for its principal. `state: true` or `{ maxBytes?, keepMs? }` gives the topic a state only the leader sets (`{ action: 'state', dataBase64, covers, term }`, or a binary POST to its message URL) and that every newcomer receives before the messages after it; `maxBytes` defaults to 1 MiB, `keepMs` (how long the state outlives the topic's last member) to 0. `gateway.leader(topic)` and `gateway.topicState(topic)` read them on the server. See `docs/LEADERSHIP.md`.

`presence: true` or `{ topics: { '<glob>': { maxDataBytes?, data? } } }` tells every exact subscriber of a matching topic who else is subscribed: the list when it subscribes, then each `join`, `update` and `leave`. A member sets a little data with `{ action: 'presence', data }` (at most `maxDataBytes` of JSON, default 1024, up to 4096; `data: 'writers'`, the default, lets only members allowed to publish set it, `'all'` any member). Kept per instance and shared over the cluster; it turns the cluster on. `gateway.presence(topic)` reads it on the server. See `docs/PRESENCE.md`.

`messaging: { byReference: { minBytes, ttlMs?, maxHeldBytes? } }` turns messaging on and sends frames larger than `minBytes` by reference: the server keeps the frame and sends `{ byRef: { url, bytes, contentType } }` in its place, and the client GETs `url` (the connection's message URL with `?ref=`) once, within `ttlMs` (default 30 s), through any pod. `maxHeldBytes` (default 16 MiB) bounds what one connection's kept frames hold; past it the oldest are dropped. Off by default; it turns the cluster on (`cluster: 'auto'`). See `docs/BY-REFERENCE.md`.

### Matching on who is asking

`shouldHandle` matches what the request carries in itself. `matchPrincipal` runs
only for the candidates it admitted, each authenticated with **its own** `auth`
scheme — which is what lets two routes on one path name different identity
providers:

```ts
// enterprise.js — must come BEFORE the catch-all below
export default {
  shouldHandle: { host: 'api.example.com' },
  auth: 'oidc',
  matchPrincipal: ({ principal }) => principal?.claims?.tier === 'enterprise',
  backend: 'enterprise',
};

// standard.js
export default { shouldHandle: { host: 'api.example.com' }, backend: 'standard' };
```

A rejected credential or an unreachable provider is "not this route", never an
error. **Ordering matters**: a candidate with no `matchPrincipal` accepts
everyone, so nothing after it is reachable — use `priority` where filename order
is not enough. Authentication is memoised per request, so routing and the auth
gate share one verification.

Route handlers let you execute different hooks based on the incoming request. Each handler is a `.js` file that default-exports a `RouteHandler` object with a `shouldHandle` predicate and optional lifecycle hooks.

At startup, the proxy reads all handler files from the handlers directory. Handlers with a `priority` property are evaluated first (lower numbers run first), followed by unprioritized handlers in alphabetical filename order. The **first handler whose `shouldHandle` matches** processes the request. If no handler matches, the default pass-through behavior is used.

### Creating a Handler

```typescript
import type { RouteHandler } from 'gatecast';

const handler: RouteHandler = {
  shouldHandle: '/api',

  onAuthorize: (req) => {
    return req.headers['x-api-key'] === 'secret';
  },

  onRequest: (ctx) => ({
    headers: { ...ctx.headers, 'x-forwarded-by': 'my-proxy' },
  }),
};

export default handler;
```

### `shouldHandle` Predicate

The `shouldHandle` property determines whether a handler processes a given request. It can be one of five types:

#### String — Path Prefix

A plain string matches as a **path prefix**:

```typescript
{ shouldHandle: '/api' }          // matches /api, /api/users, /api/v2/data
```

#### String — Glob Pattern

If the string contains `*`, it is treated as a **glob pattern** (`*` matches any characters except `/`, `**` matches anything including `/`):

```typescript
{ shouldHandle: '/api/*' }        // matches /api/users but NOT /api/users/123
{ shouldHandle: '/api/**' }       // matches /api/users and /api/users/123
{ shouldHandle: '/static/*.json' } // matches /static/config.json
```

#### RegExp — Path Pattern

A `RegExp` is tested against the full request path:

```typescript
{ shouldHandle: /^\/api\/v\d+/ }  // matches /api/v1/..., /api/v2/...
{ shouldHandle: /\.(jpg|png)$/ }  // matches paths ending in .jpg or .png
```

#### Object — Header Matcher

An object whose keys are header names and values are glob strings or RegExps. **All entries must match** (AND logic):

```typescript
// Match requests with a specific content type
{ shouldHandle: { 'content-type': 'application/json' } }

// Match with glob pattern
{ shouldHandle: { 'content-type': 'application/*' } }

// Match with RegExp
{ shouldHandle: { authorization: /^Bearer / } }

// Multiple headers — all must match
{ shouldHandle: { 'content-type': 'application/*', 'x-api-key': 'sk-*' } }
```

#### List — Several Ways In

An array of entries, any of which admits the request. Each entry names a `host`, a `path` (the string and RegExp rules above) and/or `headers`, and everything it names must match. An entry may take its own `stripPrefix` off the path when it is the one that matched, so a route reachable on its own host and under a path on another host sees the same paths either way:

```typescript
{
  shouldHandle: [
    { host: 'messages.example.com' },
    { host: 'example.com', path: '/_/messages', stripPrefix: '/_/messages' },
  ],
}
// messages.example.com/socket and example.com/_/messages/socket both reach the route as /socket
```

The prefix comes off at a segment boundary only (`/_/messages/x`, `/_/messages?q`, `/_/messages`, never `/_/messagesx`). A request is routed once: after its prefix is stripped, it keeps the route it was given. The Rust router has the same form (`ShouldHandle::any_of` with `RouteMatch::host(..).with_path(..).stripping(..)`); a TypeScript route using it is matched by the TypeScript pipeline only on the native listener.

#### Function — Custom Logic

A function receives the raw `IncomingMessage` and returns a boolean (sync or async):

```typescript
{ shouldHandle: (req) => req.method === 'DELETE' }
{ shouldHandle: async (req) => { /* async check */ return true; } }
```

### Handler Properties

| Property | Required | Description |
|---|---|---|
| `shouldHandle` | Yes | Predicate that determines whether this handler processes a request (see above) |
| `backend` | No | Name of the backend to forward matched requests to (default: `"default"`) |
| `auth` | No | Authentication plugin for this route, by name (e.g. `'oidc'`). Omit to inherit the server-wide `auth` default; `false` opts out of it. See [Authentication Plugins](#authentication-plugins). |
| `priority` | No | Evaluation order — lower numbers run first. Unprioritized handlers run after all prioritized ones, in alphabetical filename order. |
| `disconnectDelay` | No | Milliseconds to wait after a connection closes before firing `onDisconnected`. Default: 0 (fire immediately). |
| `onAuthorize` | No | Return `true` to allow, `false` for 403, or throw with a custom `statusCode` |
| `onRequest` | No | Modify the outgoing request, or return a direct response (with `statusCode`) to skip the backend. Call `ctx.body()` to buffer and inspect/replace the body. |
| `onResponse` | No | Modify the backend response. Call `ctx.body()` to buffer and inspect/replace the body. |
| `onMessage` | No | Intercept client messages (SSE POST or WebSocket). Remap IDs, modify body/headers, override backend/path/method. |
| `onConnected` | No | Fire-and-forget after a persistent connection (SSE/WebSocket) is established. |
| `onDisconnected` | No | Fire-and-forget after a persistent connection is closed (optionally delayed). |
| `onTopicAuth` | No | Authorize client-initiated pub-sub actions. Return `true` to allow, `false` to reject. Default: all actions allowed. |
| `allowPaths`, `allowMethods` | No | The route's whole inventory: anything not listed is 404 and never forwarded ([docs/MODULES.md](../../docs/MODULES.md)). |
| `signAws` | No | `{ service, region? }`: sign forwarded requests with AWS SigV4 ([docs/AWS.md](../../docs/AWS.md)). |
| `connectionRegistry` | No | `true` or `{ keyPrefix?, ttlSeconds?, url? }`: keep each principal's callback URLs in Redis ([docs/REGISTRY.md](../../docs/REGISTRY.md)). |
| `browser`, `sessionMint`, `mount` | No | Presets for one session across the server's `site` ([docs/SESSION.md](../../docs/SESSION.md)). |

## Lifecycle Hooks

The proxy supports hooks executed in order on each request:

1. **`onAuthorize(req)`** — Return `true` to allow, `false` for 403, or throw with a custom `statusCode`. Runs *after* the route's [auth plugin](#authentication-plugins), if it has one, and can read the verified principal via `getPrincipal(req)`.
2. **`onRequest(ctx)`** — Modify the outgoing request (method, path, headers). Call `ctx.body()` to buffer and inspect/replace the body. Return a `{ statusCode, headers?, body? }` object to respond directly without calling the backend (see [Direct Responses](#direct-responses) below).
3. **`onResponse(ctx, req)`** — Modify the response (statusCode, headers). Call `ctx.body()` to buffer and inspect/replace the body.

For persistent connections (SSE/WebSocket):

4. **`onConnected(info, req)`** — Fire-and-forget after the connection is established. Receives `{ connectionId, callbackUrl, subscribe, unsubscribe, principal }`.
5. **`onDisconnected(info, req)`** — Fire-and-forget after the connection is closed (optionally delayed by `disconnectDelay`).

For client messages (POST to `/_/message/{id}` or WebSocket message):

6. **`onMessage(msg)`** — Intercept a client message before pub-sub handling or backend forwarding. Returns `ClientMessageResult` to override any of: `connectionId` (remap the URL ID to a real connection), `body`, `headers`, `backend`, `path`, `method`. Return `void` to pass through unchanged.

The full message pipeline is: `onRequest` → `onMessage` → pub-sub check → backend forward → `onResponse`.

### Streaming vs. Buffered

By default, bodies are **streamed** (piped directly) for minimal latency and memory. Each hook receives a lazy `body()` method — if you never call it, the stream pipes through untouched. If you call it, the body is buffered into memory so you can read or replace it.

### Direct Responses

`onRequest` can short-circuit the proxy pipeline by returning an object with a `statusCode` property. The proxy responds directly to the client without calling the backend:

```typescript
onRequest: (ctx) => {
  if (ctx.path === '/health') {
    return { statusCode: 200, body: 'ok' };
  }
  if (ctx.path === '/blocked') {
    return {
      statusCode: 403,
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ error: 'Forbidden' }),
    };
  }
  // Return void or a ProxyRequestResult to proxy normally
},
```

The result is duck-typed: if it has `statusCode`, it's a direct response (`ProxyRequestResponse`). Otherwise it's treated as request modifications (`ProxyRequestResult`). The `body` field accepts `Buffer` or `string`.

### Programmatic Usage

You can pass hooks directly to `startServer` (bypasses handler file loading):

```typescript
import { startServer } from 'gatecast';

startServer({
  backends: { default: 'http://localhost:4000' },
  hooks: {
    onAuthorize: (req) => {
      return req.headers['x-api-key'] === 'secret';
    },

    onRequest: (ctx) => ({
      headers: { ...ctx.headers, 'x-forwarded-by': 'my-proxy' },
    }),

    onResponse: async (ctx) => {
      const raw = await ctx.body();
      const json = JSON.parse(raw.toString());
      json.proxyTimestamp = Date.now();
      return { body: Buffer.from(JSON.stringify(json)) };
    },
  },
});
```

## Persistent Connections

The proxy supports SSE and WebSocket connections with automatic connection management.

### SSE

Clients requesting `Accept: text/event-stream` are upgraded to SSE connections. The first event contains `{ connectionId, callbackUrl }`.

### WebSocket

Clients connecting via WebSocket upgrade receive the same init message as the first WS frame.

### Backend Callbacks

Backends can push data to connected clients by POSTing to the `callbackUrl`. The callback URL is HMAC-signed per connection.

Callbacks go through the full `onRequest` → `onMessage` → `onResponse` pipeline:
- **`onRequest`** fires first on the raw POST (can modify body/headers)
- **`onMessage`** fires next (can remap the recipient `connectionId`, modify body/headers)
- **`onResponse`** fires before pushing to the client (can transform the response)

### Client Messages

Connected clients can send messages to the backend:
- **WebSocket**: Send directly over the socket
- **SSE**: POST to `/_/message/{connectionId}`

Messages go through the full `onRequest` → `onMessage` → backend → `onResponse` pipeline.

## Request/Response over a Connection

A connected client can make a request and await its reply on the same socket.
The proxy has always been able to forward a client message to a backend and push
the reply back — what it could not do is say *which* reply belonged to which
message, because the response was pushed as a bare body. One request in flight
worked; two did not, and the client had no way to know it had them confused.

### Wire protocol

```json
// client → proxy
{ "_ref": "a1", "request": { "method": "GET", "path": "/v1/documents/42" } }

// proxy → client
{ "_ref": "a1", "response": { "status": 200, "headers": {}, "body": { "id": 42 } } }
{ "_ref": "a1", "error":    { "status": 504, "message": "backend did not respond within 30000ms" } }
```

A message **without** both `_ref` and `request` takes the old path unchanged, so
existing clients are unaffected. Pub-sub messages also carry `_ref`, which is why
the envelope is recognised by `request` rather than by `_ref` alone — and pub-sub
is checked first regardless.

`request` fields are all optional: `method` (default `POST`), `path` (default the
path the connection was opened on), `headers`, `body` (an object is JSON-encoded,
a string is sent as-is), and `backend` (a named backend, resolved exactly as a
route's `backend` is).

### From the browser

```javascript
const client = MessageClient.init({ transport: 'websocket' });
client.connect();

const res = await client.request({ method: 'GET', path: '/v1/documents/42' });
console.log(res.status, res.body);
```

`request()` **resolves for any status the backend returns** — 404 and 500 are
answers, not failures. It rejects only when no answer arrives: a proxy error
frame, the client-side timeout, or a closed socket. A rejected error carries
`.status`. Available on both `MessageClient` and `MessageClient.SharedConnection`.

### Limits

Two bounds apply per connection, because without them a client can open one
socket and queue unbounded work against the backend:

| Option | Env | Default | Meaning |
|---|---|---|---|
| `rpc.maxInFlight` | `RPC_MAX_IN_FLIGHT` | 32 | Concurrent requests on ONE connection. Beyond it the proxy replies `429` — correlated, so the caller knows which request was refused. |
| `rpc.timeoutMs` | `RPC_TIMEOUT_MS` | 30000 | Time before the forwarded request is abandoned. The backend socket is **destroyed**, not merely ignored — a timeout that leaves the request running turns a slow backend into a resource leak. |

```typescript
startServer({ rpc: { maxInFlight: 8, timeoutMs: 10_000 } });
```

The identity established when the socket was authorized is carried onto every
request it makes, as `x-principal-id`, rather than being re-verified per frame.

## Pub-Sub Topics

The proxy includes a topic-based pub-sub layer that fans out messages from an external system to subscribed clients.

### Subscribing Connections to Topics

In your `onConnected` hook, use `info.subscribe(pattern)` to subscribe the connection to topic patterns:

```typescript
const handler: RouteHandler = {
  shouldHandle: { host: 'messages.example.com' },

  onConnected(info, req) {
    // Exact match
    info.subscribe('script.12345');

    // Glob — * matches non-/ characters
    info.subscribe('script.*');

    // Glob — ** matches anything
    info.subscribe('user.**');

    // RegExp
    info.subscribe(/^doc\.\d+$/);
  },
};
```

Use `info.unsubscribe(pattern)` to remove a subscription. Subscriptions are automatically cleaned up when the connection closes.

### Who May Publish

There are two publish paths and they are not equivalent:

| Endpoint | Facing | Requires |
|---|---|---|
| `{backendPrefix}/publish/{topic}` | backends | Nothing by default; gate it with `publishAuth`. Publishes to any topic without holding a connection. |
| `{frontendPrefix}/message/{id}` | clients | The route's auth **and** a live connection named by `{id}`. |

The client path enforces both. Authentication runs before anything else, and a
publish must name a connection that actually exists — the caller's own. Neither
was true before: the message endpoint ran no authorization at all, and publish
skipped the connection lookup entirely, so an unauthenticated POST to
`/_/message/<any-invented-uuid>` carrying a `topic` fanned out to every
subscriber of that topic, with `onTopicAuth` powerless to stop it because the
principal it received was always empty.

Connectionless publishing remains available where it belongs — the backend
endpoint — and `publishAuth: 'internal'` restricts that to callers whose
provenance says they are inside. Note that AWS SNS delivers from public addresses,
so a deployment using the `sns` transport cannot simply close it.

### Publishing Messages

An external pub-sub system pushes messages by POSTing JSON to `/_/publish/{topic}`:

```bash
curl -X POST http://proxy:3000/_/publish/script.42 \
  -H 'Content-Type: application/json' \
  -d '{"event": "saved", "userId": "u1"}'
```

The proxy:
1. Parses the JSON body and adds a `topic` field from the URL
2. Finds all connections with subscriptions matching the topic
3. Passes each message through the connection's `onResponse` hook
4. Pushes the result to the client (SSE event or WS frame)
5. Returns `202 { ok: true, recipients: N }`

### Topic Matching

- **Exact string** (no `*`): `topic === pattern`
- **Glob**: `*` matches within ONE segment; `**` matches across segments
- **RegExp**: `pattern.test(topic)`

Topic segments are separated by **`.` or `/`** — both, because both conventions
are in use (`user.42`, `chat/room1`):

| Pattern | `user.42` | `user.42.private` | `user.a.b.c` |
|---|---|---|---|
| `user.42` | ✅ | — | — |
| `user.*` | ✅ | — | — |
| `user.**` | ✅ | ✅ | ✅ |
| `user.*.private` | — | ✅ | — |

This mirrors how every comparable system works — RabbitMQ topic exchanges (`.`
with `*` and `#`), NATS (`.` with `*` and `>`), MQTT (`/` with `+` and `#`).

> **Changed in 3.0.0.** `*` previously stopped only at `/`, so `user.*` also
> matched `user.42.private`. The failure that invited was **over-delivery** — a
> subscription receiving more than it asked for, silently, which for a per-user
> topic is a privacy bug rather than a cosmetic one. Use `**` where the old
> behaviour was what you wanted.

**Paths are unaffected.** `ALLOW_PATHS`, `DENY_PATHS` and route `shouldHandle`
matching keep `/` as the only separator, with `.` an ordinary character — a
path rule like `/static/*.json` still means what it always did. The two use
different matchers on purpose (`topicToRegex` vs `globToRegex`).

### Server Lifecycle Hooks

> For SNS or Redis, use a [pub-sub plugin](#pub-sub-plugins) instead — the wiring
> below is already implemented there. These callbacks remain the escape hatch for a
> broker with no plugin.

Use `onListening` and `onShutdown` in `ServerOptions` to integrate with an external pub-sub system. Both are observers — they run alongside the active transport's `start()` and `stop()` rather than replacing them:

```typescript
startServer({
  backends: { default: 'http://localhost:4000' },

  async onListening(publishPath) {
    // publishPath is '/_/publish'
    // Register with your external pub-sub system
    await externalPubSub.subscribe(`https://proxy.example.com${publishPath}`);
  },

  async onShutdown() {
    await externalPubSub.unsubscribe();
  },
});
```

### Custom Message Decoding

> The SNS envelope handling shown below is exactly what the built-in
> [`sns` plugin](#pub-sub-plugins) does. Reach for `decodePublishMessage` only for an
> envelope no plugin covers.

Use `decodePublishMessage` to transform incoming publish endpoint messages before fan-out. This is useful for unwrapping message envelopes from systems like AWS SNS:

```typescript
startServer({
  backends: { default: 'http://localhost:4000' },

  async decodePublishMessage(body, headers, urlTopic) {
    const snsType = headers['x-amz-sns-message-type'];

    if (snsType === 'SubscriptionConfirmation') {
      const envelope = JSON.parse(body.toString());
      await fetch(envelope.SubscribeURL); // auto-confirm
      return null; // skip fan-out
    }

    if (snsType === 'Notification') {
      const envelope = JSON.parse(body.toString());
      const inner = JSON.parse(envelope.Message);
      return { topic: inner.topic ?? urlTopic, message: inner };
    }

    // Plain JSON — pass through
    return { topic: urlTopic, message: JSON.parse(body.toString()) };
  },
});
```

Return `null` to skip fan-out (e.g., for subscription confirmations). Return `{ topic, message }` to override the topic and message content before fan-out. When `decodePublishMessage` is not provided, the default behavior parses the body as plain JSON and uses the topic from the URL path.

## Client Pub-Sub

Connected clients (WebSocket or SSE) can subscribe to topics, publish messages, and receive topic messages directly through their connection — no backend round-trip required.

### Wire Protocol

Any JSON message with a string `topic` property is treated as a pub-sub message. Messages without `topic` are forwarded to the backend through the normal pipeline.

**Client to server:**

```json
{ "topic": "user.42", "action": "subscribe", "_ref": "abc123" }
{ "topic": "user.42", "action": "unsubscribe", "_ref": "def456" }
{ "topic": "user.42", "data": { "text": "hello" }, "_ref": "ghi789" }
```

**Server to client (ack/nack — echoes `_ref` for correlation):**

```json
{ "topic": "user.42", "action": "subscribed", "_ref": "abc123" }
{ "topic": "user.42", "action": "unsubscribed", "_ref": "def456" }
{ "topic": "user.42", "action": "published", "_ref": "ghi789", "data": { "recipients": 3, "id": "lz3k…-1-a1b2c3" } }
{ "topic": "user.42", "action": "error", "_ref": "abc123", "data": "Forbidden" }
```

`id` is the message's replay id, present when the route's `replay` recorded it. `Forbidden` is the answer. `Unavailable` (with `retryAfterMs`) means the topic authorizer could not answer — a backend timing out, often a cold one — and is worth asking again: the browser client does so by itself for `subscribe` and `publish`, after `retryAfterMs` (capped at 30 s), up to `unavailableRetries` times (default 3, `0` to hand the refusal straight back). A refusal reaching the caller is an `Error` whose message is the reason and which carries `retryAfterMs` when the gateway sent one.

**Server to client (incoming topic message):**

```json
{ "topic": "user.42", "data": { "text": "hello" }, "sender": "conn-xyz" }
```

⚠ A topic message never carries its publisher's `_ref` (the publisher's ack does); only an `echo: true` publisher's own copy does, last. The first message on a connection, `{ connectionId, callbackUrl, messageUrl, frames: 1 }`, says the gateway marks its own frames (`"$gatecast": true`; docs/LEADERSHIP.md, "Only the gateway's frames").

### Topic Authorization

Authentication established *who* is asking. Whether they may subscribe to a given
topic is a separate question, and only the application can answer it — the proxy
can verify a token on its own, but it has no idea that `script.42` is readable by
its collaborators. `onTopicAuth` is where that judgement goes.

```typescript
const handler: RouteHandler = {
  shouldHandle: { host: /messages\./ },
  auth: 'oidc',

  async onTopicAuth(ctx) {
    // ctx: { action, topic, connection, principal, transport, origin, message }
    if (!ctx.principal) return false;
    if (ctx.action !== 'subscribe') return true;
    return authorizationApi.canRead(ctx.principal.id, ctx.topic);
  },
};
```

It fires on `subscribe`, `unsubscribe` and `publish`, and it is awaited — a
rejection reliably prevents the action rather than racing it. `ctx.principal` is
the identity of the **connection**, established when it was opened, so a
subscription cannot be attributed to anyone else. On a publish, `ctx.message`
carries the full body so a decision can rest on payload as well as topic.

`ServerOptions.onTopicAuth` sets a default for routes that define none — including
the fall-through route, which is the one nobody remembers.

When no hook is defined, every action is allowed. That is the wrong default for
anything real: define the hook, and make it **fail closed**. Returning `true`
because your authorization service was unreachable converts an outage into an
authorization bypass. Cache the decision, too — a reconnect storm becomes an API
storm otherwise.

### Server-Level Pub-Sub Hooks

> Forwarding to a broker is a [pub-sub plugin](#pub-sub-plugins)'s job. These hooks
> are for observing client pub-sub activity — logging, metrics, presence.

Use `onClientSubscribe`, `onClientUnsubscribe`, and `onClientPublish` in `ServerOptions` to integrate with an external system (e.g., forward published messages to AWS SNS):

```typescript
startServer({
  backends: { default: 'http://localhost:4000' },

  async onClientPublish(message, info) {
    // Forward to external pub-sub
    await externalPubSub.publish(message.topic, message.data);
  },

  onClientSubscribe(topic, info) {
    console.log(`Connection ${info.connectionId} subscribed to ${topic}`);
  },
});
```

These hooks fire after the action succeeds (after authorization and internal fan-out). They are fire-and-forget — errors are logged but do not affect the client response.

### Server-Side Topic Handlers

The `StartServerResult` object returned by `startServer()` provides `.on()` and `.off()` methods for registering server-side topic handlers. Handlers fire whenever a topic message is published through any path (client publish, external HTTP publish, or programmatic `publishToSubscribers`).

```typescript
const proxy = await startServer({
  backends: { default: 'http://localhost:4000' },
});

// Listen for all topic messages
proxy.on('topic', (topic, message) => {
  console.log('Topic:', topic, 'Message:', message);
});

// Filter by glob pattern
proxy.on('topic', 'script.*', (topic, message) => {
  console.log('Script event:', topic, message);
});

// Filter by RegExp
proxy.on('topic', /^chat\.room\.\d+$/, (topic, message) => {
  console.log('Chat message:', topic, message);
});

// .on() returns an unsubscribe function
const unsub = proxy.on('topic', 'user.*', (topic, message) => {
  console.log('User event:', topic, message);
});
unsub(); // remove handler

// Or use .off() to remove by reference
function myHandler(topic: string, message: Record<string, unknown>) { /* ... */ }
proxy.on('topic', myHandler);
proxy.off('topic', myHandler);
```

Handlers are called in registration order. Errors in individual handlers are caught and logged without affecting other handlers or the publish flow.

The lower-level functions `addTopicHandler`, `removeTopicHandler`, `dispatchToTopicHandlers`, and `clearTopicHandlers` are also exported from `gatecast` for advanced use cases.

## Peer Mesh (direct browser-to-browser messages)

Browsers subscribed to the same topic can talk **directly** over WebRTC data
channels, with the proxy as signaling channel and fallback relay. A runnable
example and a deployment guide are in [docs/PEER-MESH.md](../../docs/PEER-MESH.md). The proxy
already relays every message (the TURN role, at the application layer); the
mesh lets peers stop needing it when they can reach each other.

```ts
await startServer({
  peerMesh: {
    iceServers: [{ urls: 'stun:stun.example.com:3478' }], // handed to every member on join
    candidates: 'all',                                    // or 'private', 'lan', 'none' — see below
  },
  stun: { port: 3478 },                                   // optional: be your own STUN server
});
```

```js
// In the browser, after subscribing:
await client.subscribe('document.42');
const mesh = client.mesh('document.42');
await mesh.join();
mesh.on('message', ({ data, sender, via }) => {});  // via: 'direct' | 'relay'
mesh.on('peer', ({ connectionId, direct, state }) => {}); // joined | direct | relayed | left
mesh.send({ cursor: 120 });
```

**Delivery.** `send` goes straight to every member with an open channel, and as
ONE relayed copy through the proxy to the rest (directly-reached members skip
it). Each member receives a message exactly once.

**Same network, no STUN.** Browsers offer local-network (host) candidates first,
so two members inside one office connect directly with no ICE servers at all.
Across NATs, server-reflexive candidates from STUN let most pairs connect;
symmetric NATs and strict firewalls fall back to the relay.

**Who may join, who may send.** A `hello` requires a live subscription to the
topic (the read was authorized there) and is also decided by `onTopicAuth` as a
**publish**: allowed makes the member a **writer**, denied joins it
**read-only** (it receives; `mesh.send` throws; `mesh.writer` says which). The
proxy stamps every signal with the verified sender (`from`, `sender`) and its
`writer` status. A reader may not relay through the proxy, and because the
proxy cannot see a data channel, a writer's client drops whatever a reader
sends on one. The DTLS fingerprint travels inside the stamped SDP, binding each
channel to the identity the proxy vouched for. Only `unavailable` refuses a
join, so a client retries rather than settling for read-only.

**Leaving.** Unsubscribe, revocation and disconnect make the proxy send `bye`
to the remaining members, which close their channels — a revoked collaborator
is cut off from peers, not just from the proxy. After a reconnect,
re-subscribing to the topic rejoins its mesh.

**⚠ Privacy: `candidates`.** With `all` (the default), members learn each
other's public IP address — that is what STUN discovers and what direct
connections across the internet need. `private` allows host candidates and
server-reflexive ones with a private address (a STUN server inside a corporate
network): direct connections across its routed segments, no public address.
`lan` uses no ICE servers and exchanges only host candidates: direct
connections within one network segment, the relay for everyone else. `none`
exchanges no candidates at all: every message goes through the relay. Enforced
by the gateway (a signal with a candidate the policy does not allow is
refused) and by both clients. A member can opt out on its own with
`client.mesh(topic, { direct: false })`. Who meets whom is decided by the
topic, not the network: see docs/PEER-MESH.md, "Corporate networks".

**Not the topic.** Mesh messages bypass server-side topic handlers, backends and
subscribers that never joined, carry no history and no cross-member ordering.
Use them for ephemeral, latency-sensitive traffic (cursors, selections,
presence); durable changes still go through `publish`.

**Publishing by the fastest route.** `client.publish(topic, data, { direct: true })`
is a normal publish — authorized, recorded, delivered to every subscriber by
the gateway — that also goes, with the same message id (`mid`), straight to
every member of the topic's joined mesh with an open channel. A member delivers
whichever copy comes first (`msg.via === 'direct'`) and drops the other; the
gateway's copy, with its replay id, goes to `on('duplicate')`. Only a writer's
copies are taken, and only with a message id of its own connection.
`client.collab()` joins the mesh and publishes this way by itself.
`mesh.peers` lists each member's route (`'direct'` or `'relayed'`) and
`rttMs`, the round trip last measured over its channel (when it opened, and on
`await mesh.measure()`); `mesh.on('peers', fn)` fires with the list when it
changes. See docs/PEER-MESH.md, "Direct publishes".

**On the shared connection** (the default, `shared: 'auto'`) the browser is
ONE member of a topic's mesh, however many tabs join it: the first tab that
joined runs it (`mesh.runsMesh`), the others see its state, peers and
messages, and what any tab sends — `mesh.send`, or a publish with
`direct: true` — goes out over its channels. Direct copies it receives reach
every tab subscribed to the topic, once. When that tab closes, the next one
takes over: the peers see the old member leave and meet the new one. The
same API, the same writer and reader rules. See docs/SHARED-CONNECTION.md,
"The peer mesh".

Signals cross pods via
the configured transport but never through a consumer's `onPublish`, and every
delivery path (local, transport, publish endpoint, directed callback) shows
them only to members.

### STUN

`stun: { port, host? }` answers RFC 5389 Binding requests on UDP — the only
STUN message browsers send. No TURN, and no authentication (a Binding response
reveals only the caller's own address to the caller). Responses are 32/44
bytes and malformed requests get none, so it is a poor reflector.

**Parity with gatecast-native (3.1.0).** The STUN codec and the mesh's
decisions — signal validation, join outcome, who may receive a signal, who may
relay — have Rust twins in `gatecast_core` (`stun`, `peer_mesh`), held to these by
`test/conformance/{stun,peer-mesh}.conformance.test.ts`. The all-Rust
`gatecast-server` serves both: `peerMesh` and `stun` blocks in its config file (or
`PEER_MESH*` / `STUN_PORT`), signaling over its WebSocket control plane. In
this pipeline connections and pub-sub run in JavaScript, so the twins are not
called at runtime here.

⚠ The reported address is only right if datagrams arrive with the client's
real source address. AWS NLB UDP target groups always preserve it; anything
that SNATs UDP makes every client learn the SNAT address, and direct
connections quietly fail.

## gRPC and REST Transcoding

An OpenAPI 3 document compiles to a protobuf descriptor and HTTP rules, which let one backend serve REST and gRPC clients — in either direction:

```typescript
import { compileOpenApi, Transcoder } from 'gatecast';

const { descriptorSet, httpRules, diagnostics } = compileOpenApi(openApiDoc, {
  packageName: 'shop',
  serviceName: 'Orders',
});
const transcoder = Transcoder.from(descriptorSet, httpRules);

const match = transcoder.match('GET', '/v1/orders/42');      // which rpc, which path params
```

`restToGrpc` / `grpcToRest` convert a request or response between JSON and gRPC frames; `gRPC-Web` and streaming helpers are exported beside them. OpenAPI cannot express streaming, so an operation declares it with `x-grpc-streaming: server | client | bidi` — a server stream is bridged to SSE, client and bidirectional streams to the WebSocket request/response envelope. Status codes map both ways and are deliberately **not** round-trip lossless. The Rust runtime's `gatecast-codec` produces byte-identical output, pinned by conformance tests.

## Plugins

Three things in this package are collections of interchangeable parts: route
handlers, pub-sub transports and authentication schemes. All three use the same
pattern — a directory of modules, each default-exporting one object that satisfies
a plugin interface, autoloaded into a typed array at startup. Adding one means
adding a file; there is no registration list to keep in sync.

```typescript
// The shape every collection shares.
const plugins = await loadPluginDir<MyPlugin>(dir, { kind: 'my', validate });
```

Files are loaded in alphabetical order. `.js`, `.mjs`, `.ts` and `.mts` are treated
as modules; declaration files, test files, and names starting with `_` or `.` are
skipped, so a plugin directory can hold helpers alongside the plugins. A module
that fails validation is skipped with a warning rather than taking the server down.

When several directories are given, later ones win by name — that is how a consumer
overrides a built-in with its own file of the same name.

### Writing Plugins Against the Injected Context

A plugin never imports the proxy's runtime state. Everything it needs arrives in a
context argument:

```typescript
const plugin: PubSubPlugin = {
  name: 'nats',
  publish(topic, message, ctx) { ctx.log.info('sending', topic); },
  start(ctx) { subscribe(ctx.publishPath, (t, m) => ctx.deliver(t, m)); },
};
```

This is not stylistic. A consumer that bundles gatecast into its own output
(as an embedding application might) leaves the built-in plugins to be loaded from the *installed*
package instead — so a plugin that imported `publishToSubscribers` directly would
reach a second, empty copy of the connection registry and silently deliver nothing.
Taking `deliver` from the context makes a plugin indifferent to how its host was
built. Import types freely; import runtime values from this package not at all.

## Pub-Sub Plugins

> **Plugins take typed configuration, not `ctx.env(name)`.** Each declares a
> config interface, exported from the package index so the host application's
> literal is checked by the compiler:
>
> ```ts
> pubsubConfig: { elasticsearch: { url, index, apiKey } satisfies ElasticsearchConfig }
> ```
>
> Config is keyed by plugin name; a plugin with no entry gets `{}` and, if it
> needs configuration to run, is simply never activated. Parsing belongs to the
> host — numbers arrive as numbers and booleans as booleans.

The pub-sub *core* — the topic registry, client subscribe/unsubscribe, local
fan-out and the `{prefix}/publish/{topic}` ingress — is built in and always
present. A plugin supplies only the part that reaches *other instances*.

### Broadcast and Directed Transports

Transports come in two shapes, and the difference decides how they scale:

- **Broadcast** — publish once, every instance receives it, each filters against
  its own subscribers. Simple and robust, but a message crosses the network once
  per instance whether or not anyone there wants it. Everything below except
  ElasticSearch works this way, and the local filtering is `ctx.deliver`.
- **Directed** — the transport keeps a registry of who subscribed to what, and a
  publish goes straight to those subscribers. Cost scales with subscribers rather
  than fleet size. Requires the `onSubscribe` / `onUnsubscribe` /
  `onConnectionClosed` hooks so the registry stays truthful.

Eight ship with the package, each behind an optional peer dependency imported
lazily — you install only what you activate:

| Plugin | Priority | Activates when | Peer dependency | Notes |
|---|---|---|---|---|
| `sns` | 10 | `SNS_TOPIC_ARN` + `SNS_ENDPOINT_URL` | `@aws-sdk/client-sns` | Subscribes its publish endpoint to the topic; **verifies message signatures** |
| `redis` | 20 | `REDIS_URL` | `redis` | Pattern-subscribes to `{REDIS_KEY_PREFIX}:pubsub:*` |
| `nats` | 30 | `NATS_SERVERS` | `nats` | Subject hierarchy does coarse filtering |
| `kafka` | 40 | `KAFKA_BROKERS` | `kafkajs` | **One consumer group per instance** — see below |
| `mqtt` | 50 | `MQTT_URL` | `mqtt` | Subscribes `{prefix}/#` |
| `amqp` | 60 | `AMQP_URL` | `amqplib` | Topic exchange, **exclusive queue per instance** |
| `gcp-pubsub` | 70 | `GCP_PUBSUB_TOPIC` | `@google-cloud/pubsub` | **Own subscription per instance**, auto-expiring |
| `kinesis` | 80 | `KINESIS_STREAM_NAME` | `@aws-sdk/client-kinesis` | Polling; see the latency note below |
| `elasticsearch` | 25 | `ES_PUBSUB_URL` | none — plain `fetch` | **Directed**; also works against OpenSearch |
| `postgres` | 90 | `POSTGRES_PUBSUB_URL` | `pg` | LISTEN/NOTIFY; 8000-byte payload cap |
| `multicast` | 200 | `MULTICAST_ADDRESS` | none — `node:dgram` | Brokerless UDP; **LAN only**, best-effort |

Automatic selection takes the lowest priority whose configuration is present, so
a deployment with several configured lands on the same one every time. A newer or
more specialised transport should sit high in that order and be pinned with
`pubsub: '<name>'` — that way adding its configuration changes nothing until
somebody deliberately switches over.

One more needs no broker at all and is never selected automatically: **`peer`**
(`pubsub: 'peer'`, `pubsubConfig: { peer: { dns | urls, secret } }`) connects
the instances to each other over authenticated WebSockets and carries messages
by interest — every recorded message and cluster message to every instance, so
replay, topic leadership and the topic state work without Redis. It is meant for
tens of instances; see [docs/PEER-TRANSPORT.md](../../docs/PEER-TRANSPORT.md).
With **gossip** (`gossip: { seeds }`, [docs/GOSSIP.md](../../docs/GOSSIP.md)) the
instances find each other over unicast UDP from one seed, and the cluster's
membership and failure detection stop growing with the square of the fleet.

Three of these need the same non-obvious thing: **a consumer identity per
instance**. Kafka delivers a partition to one consumer per group, GCP delivers a
message to one subscriber per subscription, and AMQP delivers to one consumer per
queue. Sharing any of those across replicas load-balances the messages, so each
instance sees a slice and the subscribers on the others silently miss theirs.
Each plugin therefore derives its group / subscription / queue from `instanceId`,
and the resources are disposable by design.

`kinesis` is the one to think twice about: it is a log, not a bus, so every
instance polls every shard with its own iterators. Latency is bounded below by the
poll interval, `GetRecords` is rate-limited to 5/s per shard *shared across all
your replicas*, and each call is billed. Reasonable when a stream already exists;
not a choice for latency-sensitive fan-out.

`mqtt` speaks plain MQTT, so any broker works: Mosquitto, EMQX, HiveMQ, AWS IoT
Core. What differs between brokers is how a client authenticates. `username` /
`password` cover most (HiveMQ Cloud: `mqtts://<cluster>:8883`). For a broker
that wants a client certificate — **AWS IoT Core**, or any broker requiring
mutual TLS — set `tls: { cert, key }` (each inline PEM or a file path), with
`ca` when the broker's certificate is not signed by a public CA (`ca` replaces
the default roots). The client id is `<clientIdPrefix>-<instanceId>`
(`clientIdPrefix` defaults to `gatecast`); two replicas never share one. For AWS
IoT Core:

```ts
pubsubConfig: { mqtt: {
  url: 'mqtts://<endpoint>-ats.iot.<region>.amazonaws.com:8883',
  tls: { cert: '/certs/thing.pem.crt', key: '/certs/thing.pem.key' },
  clientIdPrefix: 'gatecast-prod',
  qos: 1,
} }
```

- The thing's policy must allow `iot:Connect` on `client/<clientIdPrefix>-*`,
  `iot:Subscribe` on `topicfilter/<prefix>/#`, and `iot:Publish` and
  `iot:Receive` on `topic/<prefix>/*` (`<prefix>` defaults to `proxy/pubsub`).
- QoS 0 or 1 only: AWS IoT Core closes a connection that asks for 2.
- A message is at most 128 KB.

`gatecast-server` reads `MQTT_TLS_CA`, `MQTT_TLS_CERT`, `MQTT_TLS_KEY` and
`MQTT_CLIENT_ID_PREFIX`. The Rust transport takes the same settings.

`postgres` earns its place by needing no new infrastructure — but NOTIFY caps a
payload at 8000 bytes, and oversized messages are dropped with an error rather
than truncated into corruption.

### `elasticsearch` — the directed transport

The only built-in that is *directed* rather than broadcast. A subscription is a
document mapping topic → the connection's `callbackUrl`, which addresses the exact
process holding it; publishing is a search followed by a direct POST to each
subscriber. Delivery cost scales with subscribers rather than fleet size, and
"who is listening to this topic?" becomes a query no broadcast transport can
answer.

It needs no client library — four HTTP APIs over `fetch` — so it adds no
dependency to a package most consumers will never point at ElasticSearch. The
same four APIs exist in OpenSearch, and the mapping uses no Elastic-only types.

| Variable | Default | Description |
|---|---|---|
| `ES_PUBSUB_URL` | — | Base URL. Activates the plugin. |
| `ES_PUBSUB_INDEX` | `proxy-subscriptions` | Index name |
| `ES_PUBSUB_API_KEY` | — | `Authorization: ApiKey <value>` |
| `ES_PUBSUB_USERNAME` / `ES_PUBSUB_PASSWORD` | — | Basic auth alternative |
| `ES_PUBSUB_TTL_SECONDS` | `86400` | Subscription lifetime |
| `ES_PUBSUB_MAX_SUBSCRIBERS` | `1000` | Cap per publish |
| `ES_PUBSUB_CALLBACK_HEADERS` | — | JSON object of headers sent with each delivery |

Three things to know before choosing it:

- **A publish is a search plus N HTTP requests**, so per-message latency is higher
  than a broker's push.
- **Subscribes use `refresh=wait_for`.** ElasticSearch is near-real-time, so
  without it a message published moments after a subscribe would not find the
  subscription. The client is told the subscribe succeeded only once it is visible.
- **Set `ES_PUBSUB_CALLBACK_HEADERS` if your `callback` endpoint authenticates.**
  A surface with `auth` set rejects an unadorned POST, and the symptom is silent
  non-delivery.

Topic patterns are matched in process. A stored `user.*` cannot be found by a term
query for `user.alice` — the comparison runs backwards from what a search engine
does — so exact subscriptions are matched in ElasticSearch and pattern
subscriptions are fetched and matched locally. That is bounded by how many
*pattern* subscriptions exist, normally few; if they become common, ElasticSearch's
`percolate` query is the built-for-purpose replacement.

The registry outlives nothing silently: documents carry a TTL, expired ones are
swept at startup, undeliverable ones are pruned on the spot, and a clean shutdown
removes the instance's own.

### `multicast` — brokerless, and honest about it

Each instance joins a UDP multicast group; a publish is one datagram the network
fans out. Nothing to run, nothing to configure per instance, and instances find
each other by being on the same segment.

| Variable | Default | Description |
|---|---|---|
| `MULTICAST_ADDRESS` | `239.255.42.99` | Group address. An IPv6 address selects udp6. Activates the plugin. |
| `MULTICAST_PORT` | `41234` | Group port |
| `MULTICAST_INTERFACE` | — | Local interface address, for multi-homed hosts |
| `MULTICAST_TTL` | `1` | Hop limit — stays on the local segment |
| `MULTICAST_LOOPBACK` | `true` | Deliver to other processes on this host |
| `MULTICAST_MAX_BYTES` | `1400` | Refuse payloads above this |
| `MULTICAST_SECRET` | — | Shared secret; datagrams are HMAC-signed and unsigned ones discarded |

The limits are the point, so they are stated plainly:

- **Delivery is best-effort.** No acknowledgement, retry or ordering. A dropped
  datagram is a message some subscribers never see. Suitable for presence, cache
  invalidation, or updates the next one supersedes; wrong for anything a user
  would notice missing.
- **One datagram per message.** Oversized payloads are dropped with an error
  rather than fragmented, because a lost fragment costs the whole message and a
  truncated one is worse than an absent one.
- **Most cloud networks do not carry multicast.** AWS VPC does not, outside
  Transit Gateway multicast domains, and neither the AWS VPC CNI nor Calico
  forwards it between pods. This is for a LAN, bare metal, a docker bridge
  network, or local development — **not for EKS**.
- **The group is open unless you sign it.** Anything that can reach the address
  can publish to any topic. Set `MULTICAST_SECRET` on any network you do not
  wholly control.

Its priority is 200 — last — so it can never win automatic selection over a broker
that is also configured.

### SNS Message Signatures

The SNS publish endpoint has to be reachable from the public internet, because SNS
delivers from AWS's address space rather than from inside your VPC. Network
provenance therefore cannot protect it, and the signature is the only thing
separating a genuine delivery from anyone who guessed the URL — which would
otherwise be a direct injection into every subscriber's message stream.

Verification is **on by default** and covers the parts that are easy to get wrong:

- The signing certificate must come from an AWS-owned host. Without that check the
  whole exercise is theatre — an attacker signs with their own key and points
  `SigningCertURL` at a certificate they control.
- `TopicArn` is pinned to `SNS_TOPIC_ARN`. A valid signature proves AWS sent the
  message, not that it came from *your* topic.
- Messages older than an hour are rejected, so a captured message is not valid
  forever.
- Verification runs **before** any field of the envelope is acted on — in
  particular before fetching `SubscribeURL`, which would otherwise let a stranger
  point the process at a URL of their choosing.

Set `SNS_VERIFY_SIGNATURES=false` to disable it. There is no good reason to.

### Selecting a Transport

```typescript
startServer({ pubsub: 'redis' });        // pin one
startServer({ pubsub: false });          // local fan-out only
startServer({});                          // auto-select
```

Auto-selection walks plugins in priority order and takes the **first** whose
configuration is present — never more than one, since two live transports would
deliver every cross-instance message twice. Naming a plugin explicitly activates it
whether or not its configuration is present, so a misconfigured deployment fails
loudly instead of quietly falling back to a different transport. An unknown name
throws at startup, listing what was available.

### The `PubSubPlugin` Interface

```typescript
interface PubSubPlugin {
  name?: string;          // defaults to the filename
  description?: string;
  priority?: number;      // auto-selection order, lower first (default 100)

  canActivate?(ctx): boolean | Promise<boolean>;
  start?(ctx): void | Promise<void>;   // once the server is listening
  stop?(ctx): void | Promise<void>;    // on shutdown

  /** Forward a locally-published message to the broker. Local fan-out already happened. */
  publish?(topic, message, ctx): void | Promise<void>;

  /**
   * Decode a POST to the publish endpoint before fan-out — typically unwrapping a
   * broker envelope. `null` acknowledges without fanning out (a handshake);
   * `undefined` declines, and the body is parsed as plain JSON. Throwing → 400.
   */
  decode?(body, headers, urlTopic, ctx): DecodedPublish | null | undefined;

  // Directed transports only — a broadcast transport ignores these.
  onSubscribe?(topic, subscriber: SubscriberRef, ctx): void | Promise<void>;
  onUnsubscribe?(topic, subscriber: SubscriberRef, ctx): void | Promise<void>;
  onConnectionClosed?(subscriber: SubscriberRef, ctx): void | Promise<void>;
}

interface SubscriberRef {
  connectionId: string;
  /** Addresses the specific process holding the connection. */
  callbackUrl: string;
  principalId?: string;
  instanceId: string;
}
```

`callbackUrl` is the point of `SubscriberRef`. Connection state and HMAC secrets
are per-process, so a load-balanced URL reaches the wrong replica; a directed
transport records this and delivers straight there. `onConnectionClosed` is not
optional in practice for such a transport — without it the registry keeps
attracting deliveries to a dead pod, and eventually to whatever else answers on
that address.

An error in any of these is logged, never thrown: a transport failing to record a
subscription must not fail the client's subscribe. The client is subscribed
locally either way; the transport is degraded, not the connection.

The context carries `deliver(topic, message)` for inbound fan-out, `publishPath`,
`publishUrl`, `instanceId`, `env(name)` and a scoped `log`.

A plugin that throws in `start`, `publish` or `stop` is logged and stepped over: an
unreachable broker leaves the proxy serving local subscribers correctly, just
single-instance. It never takes the server down.

### Relationship to the Server-Level Callbacks

The seven per-server pub-sub callbacks all still work, and they are not one thing.
Five are **observers** — they run alongside the transport and displace nothing:

- `onListening` / `onShutdown` — run alongside the plugin's `start()` / `stop()`.
- `onClientSubscribe` / `onClientUnsubscribe` — run alongside the plugin's
  `onSubscribe()` / `onUnsubscribe()` registry bookkeeping.
- `onClientPublish` — a notification with no plugin counterpart.

Two **wrap** the active transport. Each receives the plugin's own implementation as
a final `next` argument and decides whether to call it:

```typescript
startServer({
  async onPublish(topic, message, next) {
    metrics.published.add(1, { topic });
    await next();                       // transport still delivers
  },

  async decodePublishMessage(body, headers, urlTopic, next) {
    const decoded = await next();       // transport unwraps and verifies
    if (!decoded) return decoded;
    return { ...decoded, topic: rewrite(decoded.topic) };
  },
});
```

**Not calling `next()` replaces the transport's behaviour for that operation.**
That is occasionally what you want and is the reason the hooks exist — but it is
now a decision you make rather than a side effect of setting the option.

> **Changed in 3.0.0.** Both hooks previously *replaced* the plugin outright with
> no warning. Two consequences bit in practice: setting `decodePublishMessage` on
> an `sns` deployment silently disabled SNS signature verification, and setting
> `onPublish` silently ended cross-instance delivery while every local subscriber
> kept working. To restore the old behaviour deliberately, simply do not call
> `next()`.

Prefer a plugin for anything that amounts to "talk to a broker": it is the same
contract, but named, discoverable, and testable on its own.

## Authentication Plugins

> **Plugins take typed configuration, not `ctx.env(name)`.** Each declares a
> config interface, exported from the package index so the host application's
> literal is checked by the compiler:
>
> ```ts
> authConfig: { oidc: { jwksUri, issuer, audience } satisfies OidcConfig }
> ```
>
> Config is keyed by plugin name; a plugin with no entry gets `{}` and, if it
> needs configuration to run, is simply never activated. Parsing belongs to the
> host — numbers arrive as numbers and booleans as booleans.

`onAuthorize` answers a yes/no question and nothing more, which is why consumers
that needed the caller's *identity* had to smuggle it out of the hook through a
side map keyed by the credential. An auth plugin answers the same question and
returns the verified principal with it — and the proxy carries that principal
through to the request context, the connection, and both connection lifecycle
hooks.

One ships with the package:

| Plugin | Verifies | Configuration |
|---|---|---|
| `oidc` | A JWT against a remote OIDC JWKS, via the optional `jose` peer dependency | `JWKS_URI` (required), `JWT_ISSUER`, `JWT_AUDIENCE`, `JWT_USER_CLAIM` (default `uid`), `JWT_COOKIE` |

`JWT_COOKIE` names a cookie to read the token from when there is no `Authorization`
header. Browsers cannot set headers on `EventSource` or `WebSocket`, so on a
persistent connection a cookie is the only credential a browser can present. Unset
by default; the `Authorization` header always takes precedence.

### Selecting a Scheme

A route names its scheme; the server supplies the default for routes that do not:

```typescript
// handlers/messages.ts — authenticated
export default { shouldHandle: { host: /messages\./ }, auth: 'oidc', /* ... */ };

// handlers/metrics.ts — explicitly public
export default { shouldHandle: { host: /metrics\./ }, auth: false };

startServer({ auth: 'oidc' });  // default for routes that name nothing
```

`auth` takes four forms — the same in the Rust runtime and in `gatecast-server`'s `ROUTES`:

| Form | Meaning |
|---|---|
| `'oidc'` | that method, required |
| `['mtls', 'oidc']` | each in order, the first that verifies wins; required |
| `{ methods: ['oidc'], required: false }` | **optional**: verify if offered, admit either way |
| `false` | no authentication |

Optional authentication is for routes that want an identity when one is available — a public telemetry endpoint that should attribute signed-in users without turning anyone away. A verified caller's principal is forwarded to the backend in the principal header; a caller with no credential, a forged one, or one that cannot be checked right now is admitted **anonymously**, never with a principal it did not prove. It is attribution, not a boundary: a caller can always decline to present a credential.

There is no automatic selection: an authentication scheme is never something to
infer from whichever environment variables happen to be set. A route is
authenticated because it says it is. Every name referenced by a route or the server
default is resolved at startup, so a typo is a boot failure listing the available
plugins, not a 403 in production.

### The Principal

```typescript
interface Principal {
  id: string;                          // the claim the deployment treats as the user
  claims?: Record<string, unknown>;    // everything the credential carried
  token?: string;                      // the raw credential
  via?: string;                        // the plugin that authenticated it
}
```

It reaches you in three places:

```typescript
const handler: RouteHandler = {
  shouldHandle: '/events',
  auth: 'oidc',

  // 1. onAuthorize — apply your own rules on top of a verified identity
  onAuthorize: (req) => getPrincipal(req)?.claims?.tier === 'pro',

  // 2. onRequest / onResponse — via the request context
  onRequest: (ctx) => ({ headers: { ...ctx.headers, 'x-user-id': ctx.principal?.id } }),

  // 3. onConnected / onDisconnected — no cross-hook state of your own
  onConnected: (info) => info.subscribe(`user.${info.principal!.id}`),
  onDisconnected: (info) => registry.remove(info.principal!.id, info.callbackUrl),
};
```

The principal is held on the connection entry, so `onDisconnected` still has it
after `disconnectDelay` has elapsed and the original request object is long gone.

### Credential Transports

A browser cannot set headers on `EventSource` or `WebSocket`, so a bearer token —
the only credential the proxy used to accept — reaches exactly the callers that
need it least. Five transports are supported, and which of them a deployment
accepts is configuration, because it is a security decision:

| Transport | Works on | Notes |
|---|---|---|
| `bearer` | HTTP, message POST | `Authorization: Bearer <token>` |
| `cookie` | anything the browser sends cookies on | Default name `access_token`. Needs a cookie scoped to the proxy's host. |
| `subprotocol` | WebSocket only | `Sec-WebSocket-Protocol: bearer.<token>`. The only way to authenticate a browser WebSocket without putting the token in a URL. |
| `header` | HTTP, message POST | Default name `x-access-token` |
| `query` | anything | `?access_token=<token>`. **Off by default.** |

```
JWT_TOKEN_SOURCES=bearer,cookie,subprotocol    # default: all of these plus header
JWT_COOKIE=access_token
JWT_QUERY_PARAM=access_token
JWT_HEADER=x-access-token
JWT_SUBPROTOCOL_PREFIX=bearer.
```

`query` is excluded from the default allowlist deliberately. A token in a URL is
written to the proxy's access log, to every load balancer and CDN log in front of
it, to browser history, and to the `Referer` header of anything the page loads
next — it is the one transport that leaks a live credential into systems never
meant to hold one. Enable it knowingly, and prefer short token lifetimes if you do.

Precedence is fixed by the transport list above, not by the order you write the
allowlist, so `bearer,query` and `query,bearer` cannot mean different things. An
unrecognised name is dropped with a warning rather than accepted — a typo must
never widen what is trusted.

`ServerOptions.tokenSources` sets the same list in code, for every plugin at once;
a plugin reading its own configuration still overrides it for itself.

**The credential rides beside the protocol.** Every gatecast socket offers the
protocol it speaks (`gatecast.json.v1`, or `graphql-transport-ws`;
`docs/TYPED-STREAMS.md`), and a socket offering none the route serves is refused
at the handshake (400). The `bearer.<token>` entry is offered beside it: the
server reads the credential from the offer and confirms the protocol in the
handshake response, never the credential. The served client and `gatecast/client`
do this for you; a hand-written client offers both, e.g.
`new WebSocket(url, ['gatecast.json.v1', 'bearer.' + token])`.

### Authenticating by Provenance

Not every caller has a token. A backend inside the VPC publishing to the proxy is
identified by the fact that it reached a listener the internet cannot — and that is
an authentication question like any other, so it is an auth plugin.

The built-in `internal` plugin answers it:

| Variable | Default | Description |
|---|---|---|
| `INTERNAL_CIDRS` | — | Peer networks considered internal. `private` expands to loopback + RFC1918; `*` trusts anything (tests only). |

It returns a principal marked `internal: true`, which is what endpoints gate on.
Both checks read the **socket**, never `X-Forwarded-For` — that header is
attacker-controlled on any request reaching the proxy directly, so trusting it
would let anyone claim to be internal.

For rules the package cannot ship — "requests through this particular load
balancer are internal" — pass a plugin inline instead of authoring a file:

```typescript
startServer({
  authPlugins: [{
    name: 'vpc',
    authenticate: (req, ctx) =>
      ctx.connection.localPort === 8443 ? { id: 'vpc', internal: true } : null,
  }],
  publishAuth: 'vpc',
});
```

`ctx.connection` carries `remoteAddress`, `remotePort`, `localAddress`,
`localPort`, `encrypted`, `listener` and `kind`.

### The `AuthPlugin` Interface

```typescript
interface AuthPlugin {
  name?: string;          // defaults to the filename
  description?: string;
  priority?: number;

  canActivate?(ctx): boolean | Promise<boolean>;
  start?(ctx): void | Promise<void>;
  stop?(ctx): void | Promise<void>;

  /** Return a Principal to allow, or null to reject with 403. */
  authenticate(req, ctx): AuthResult | Promise<AuthResult>;
}
```

The context carries `env(name)` and a scoped `log`.

Order of evaluation on every request, SSE connection and WebSocket upgrade:

1. The route's plugin runs (or the server default, unless the route set `auth: false`).
2. On rejection the request gets a 403 and `onAuthorize` never runs.
3. On success the principal is recorded, then `onAuthorize` runs and keeps the final
   say — a plugin can only ever admit a caller the hook may still turn away.

A plugin that *throws* is treated as a rejection, not a server error: a malformed or
expired token is a client problem and must never surface as a 500.

## Server-Side Messaging

The `gatecast/server` subpath export provides a `messaging` singleton for interacting with the proxy's messaging capabilities from any Node.js backend (Lambda handlers, route handlers, etc.):

```typescript
import { messaging } from 'gatecast/server';

// Configure the proxy's base URL
messaging.init({ baseUrl: 'https://proxy.example.com', controlPath: '_' });

// Send a message to a specific connection via its callback URL
await messaging.send(callbackUrl, { hello: 'world' });

// Publish to all subscribers of a topic
await messaging.publish('chat/room1', { text: 'hi' });

// Listen for server-side topic events (in-process only)
const off = messaging.onTopic((topic, message) => { /* ... */ }, 'user.*');
off(); // unsubscribe
```

`send()` and `publish()` use HTTP (fetch), so they work from anywhere — in-process, same host, or remote. `onTopic()` wraps `addTopicHandler()` for in-process listening only.

## Browser Client Library

The proxy serves a browser client library at `/_/client` (or `/_/client.js`), built for the prefix of the surface serving it and the server's `connectionPath`. It needs no `baseUrl` either: the gateway is the script's own URL up to `<prefix>/client` — its origin plus any path in front, for a gateway reached through an ingress path. The script says what it found in `MessageClient.served` (`{ baseUrl, prefix, path }`), so one URL, the script's, is all a page has to be given.

Its types are served beside it at `/_/client.d.ts` (the client's types and the `window.MessageClient` global), and `client.js` names them in an `X-TypeScript-Types` header. Save them into a project that loads the script with a `<script>` tag; an app on `gatecast/react` or `gatecast/client` has them already.

```html
<script src="/_/client.js"></script>
<script>
  var client = MessageClient.init({ transport: 'sse' });
  client.onConnect(function (info) { console.log('Connected:', info.connectionId); });
  client.onMessage(function (data) { console.log('Message:', data); });
  client.connect();
</script>
```

To override the default path, pass it in the options object:

```javascript
var client = MessageClient.init({ path: '/events', transport: 'sse' });
```

### Authenticating the Connection

`EventSource` and `WebSocket` cannot set headers, so the client needs to be told
how to present its credential:

```typescript
MessageClient.init({
  baseUrl: 'https://messages.example.com',
  transport: 'websocket',
  // A function is re-invoked on every connect and reconnect, so a refreshed
  // token is picked up instead of being pinned to the value at startup.
  token: () => auth.getAccessToken(),
  tokenTransport: 'auto',
});
```

| `tokenTransport` | Effect |
|---|---|
| `auto` (default) | `subprotocol` on WebSocket, `query` on SSE |
| `subprotocol` | WebSocket only — the token rides in `Sec-WebSocket-Protocol` |
| `query` | Either transport. The server must permit `query`, which it does not by default. |
| `cookie` | Sends `withCredentials`; needs a cookie scoped to the proxy's host |
| `none` | Send nothing on connect |

Prefer `subprotocol` for WebSocket: it is the only browser transport that
authenticates the connection without putting the token in a URL.

`sendMessage` (and so `subscribe`, `unsubscribe` and `publish` over SSE) is a plain
`fetch`, so it sends the token as an `Authorization` header regardless of
`tokenTransport`. It has to — the message endpoint authenticates, and a subscribe
without a credential is a 403.

A cross-origin `EventSource` sends no cookies unless `withCredentials: true`, which
also requires the proxy to answer with `Access-Control-Allow-Credentials`. The
SharedWorker path resolves the token in the page and hands the value to the worker,
which has no access to your auth state.

### SharedWorker

For cross-tab connection sharing, use `MessageClient.SharedConnection`:

```javascript
var shared = new MessageClient.SharedConnection({ path: '/events', transport: 'websocket' });
shared.onConnect(function (info) { console.log('Connected:', info.connectionId); });
shared.onMessage(function (data) { console.log('Message:', data); });
shared.connect();
```

The SharedWorker script is served at `/_/worker.js`. Falls back to a regular `MessageClient` instance if `SharedWorker` is unavailable.

### Singleton API

`MessageClient` provides static methods for managing a single shared instance per page. This is the recommended approach — React hooks use it internally, and it simplifies console testing:

```javascript
// Initialize (creates a SharedConnection, or MessageClient if SharedWorker is unavailable)
MessageClient.init();

// Or with explicit options
MessageClient.init({ path: '/events', transport: 'websocket' });

// Use static methods (delegate to the singleton instance)
MessageClient.connect();
MessageClient.subscribe('user.42');
await MessageClient.publish('chat', { text: 'hi' });
await MessageClient.send({ query: 'test' });

// Read-only properties
MessageClient.isConnected;   // boolean
MessageClient.connectionId;  // string | null
MessageClient.instance;      // the singleton instance

// Properties
MessageClient.logLevel = 'verbose'; // 'SILENT' | 'ERROR' | 'WARN' | 'INFO' | 'DEBUG'
MessageClient.baseUrl = 'https://proxy.example.com'; // set/get the proxy base URL

// Tear down
MessageClient.destroy();
```

Calling `MessageClient.init()` multiple times returns the existing singleton. The React `useMessageClient` hook calls `init()` internally.

### BroadcastChannel

For cross-tab messaging and tab discovery:

```javascript
var channel = new MessageClient.Channel('my-channel');
channel.onBroadcast(function (data, fromTabId) { console.log(fromTabId, data); });
channel.onTabJoin(function (tab) { console.log('Tab joined:', tab.tabId); });
channel.onTabLeave(function (tab) { console.log('Tab left:', tab.tabId); });
channel.broadcast({ hello: 'world' });
```

### Event Listeners — `.on()` / `.off()` / `.addEventListener()`

Both `MessageClient` and `MessageClient.SharedConnection` support a familiar event listener API. `.on()` returns an unsubscribe function, and `.addEventListener()` is an alias for `.on()`:

```javascript
var client = MessageClient.init({ transport: 'websocket' });
client.connect();

// Connection lifecycle events
var unsub = client.on('connect', function (info) { console.log('Connected:', info.connectionId); });
client.on('disconnect', function () { console.log('Disconnected'); });
client.on('error', function (err) { console.error('Error:', err); });

// Direct messages only (no topic field) — NOT the same as onMessage() which fires for all messages
client.on('message', function (data) { console.log('Direct message:', data); });

// Topic (pub-sub) messages — with optional pattern filtering
client.on('topic', function (msg) { console.log('Any topic:', msg.topic); });
client.on('topic', 'user.*', function (msg) { console.log('User event:', msg.data); });
client.on('topic', /^chat\.room\.\d+$/, function (msg) { console.log('Chat:', msg.data); });

// .addEventListener() is an alias for .on()
client.addEventListener('topic', 'user.*', function (msg) { console.log('User event:', msg.data); });

// Remove by reference
client.off('topic', myHandler);

// Or use the unsubscribe function returned by .on()
unsub();
```

**Event semantics:**
- `.on('message')` fires only for **direct messages** (messages without a `topic` field)
- `.on('topic')` fires only for **pub-sub messages** (messages with a `topic` field)
- The existing `onMessage()` callback fires for **all messages** (backward compatible)

**Topic patterns:**
- **Exact string**: `'user.42'` — strict equality
- **Glob**: `'user.*'` — `*` matches non-`/` characters, `**` matches anything
- **RegExp**: `/^chat\.room\.\d+$/` — full regex matching

### Pub-Sub Methods

Both `MessageClient` and `MessageClient.SharedConnection` support client-initiated pub-sub:

```javascript
var client = MessageClient.init({ transport: 'websocket' });
client.connect();

// Subscribe to a topic (returns a Promise)
client.subscribe('user.42').then(function (ack) {
  console.log('Subscribed:', ack.topic);
});

// Receive topic messages (all topics)
client.onTopicMessage(function (msg) {
  console.log('Topic:', msg.topic, 'Data:', msg.data);
});

// Receive topic messages filtered by pattern
client.onTopicMessage('user.*', function (msg) {
  console.log('User event:', msg.data);
});
client.onTopicMessage(/^chat\.room\.\d+$/, function (msg) {
  console.log('Chat:', msg.data);
});

// Publish a message to all subscribers of a topic
client.publish('user.42', { text: 'hello' }).then(function (ack) {
  console.log('Delivered to', ack.data.recipients, 'recipients');
});

// Ephemeral: delivered live, never recorded for replay (cursors, typing)
client.publish('doc.42', { cursor: 120 }, { ephemeral: true });

// Direct: also straight to the topic's peer-mesh members with an open
// channel (a joined mesh, below); the gateway's copy still goes to everyone
client.publish('doc.42', { cursor: 121 }, { direct: true, ephemeral: true });

// Wait for the connection (at once if it is up; rejects after the timeout)
await client.whenConnected(10000);

// Unsubscribe: the client forgets the topic (its resume position and the
// state it kept), so subscribing again is a fresh join
client.unsubscribe('user.42');

// Join afresh while subscribed: no resume, and on a topic with state, the
// state and the replay after it
client.subscribe('doc.42', { fresh: true });
```

A connection never receives its own publishes, so two parts of one client publishing on a topic do not hear each other; only other connections do.

**Each message once, by the fastest route.** Every publish carries a message id, `msg.mid` (`<connectionId>.<seq>`); the gateway keeps it only when it names the publishing connection, so no client can pass its message off as another's. A message can reach a client more than once — the gateway's copy, a mesh member's direct copy (`direct: true`), a sibling tab's copy (below) — and the client delivers whichever comes first, once: `msg.via` says how (`'server'`, `'direct'` or `'tab'`). A later copy goes to `on('duplicate')` instead of `on('topic')`; the gateway's copy brings the replay `id` and the `sender` it vouches for, which a direct or tab copy cannot:

```javascript
client.on('topic', 'doc.*', function (msg) { render(msg.data, msg.via); });
client.on('duplicate', 'doc.*', function (msg) { remember(msg.id); });  // optional
```

**Tabs with a connection each** (per-tab mode, or where the shared connection is unavailable) also post their publishes to each other over a BroadcastChannel, so a sibling tab subscribed to the topic has them at once (`via: 'tab'`) rather than after the gateway's round trip. A tab posts copies on a topic only once the gateway accepted a publish of its own connection there, and a copy carries no `sender` or replay `id`. Off with `tabChannel: false`; on the shared connection the hub does the same for its tabs. See docs/SHARED-CONNECTION.md, "Tabs without a shared connection".

### Errors

Pub-sub calls (`subscribe`, `unsubscribe`, `publish`) reject with an `Error` whose `message` is the gateway's reason (`Forbidden`, `Unavailable`, …) and whose `code` is stable:

| `code` | When |
|---|---|
| the reason in snake case: `forbidden`, `unavailable`, `rate_limited`, `too_many_subscriptions`, `connection_not_found`, … | the gateway refused it over the socket (`retryAfterMs` when it asked for a wait) |
| `invalid`, `unauthorized`, `forbidden`, `not_found`, `conflict`, `too_large`, `rate_limited`, `unavailable`, else `http_error` | an SSE client's message POST failed: 400, 401, 403, 404, 409, 413, 429, 503, other; `status` is the HTTP status |
| `timeout` | no reply within 10 s |
| `disconnected` | the connection closed while it waited |
| `not_connected` | there was no connection to send it on |

`setState` rejects with `not_leader`, `too_large` or `invalid` (below); a presence `set` with `not_member`, `too_large`, `invalid` or `forbidden`. A failed `byRef` GET is an `on('error')` with `byRef`, `topic` and `status`.

`isPubSubError(err, code?)` (`gatecast/client`, `gatecast.isPubSubError` on the served script) tells them apart:

```javascript
try { await client.publish('doc.42', change); }
catch (err) { if (isPubSubError(err, 'forbidden')) showReadOnly(); else throw err; }
```

### Topic Leadership

On a topic a route leads (`leadership`, docs/LEADERSHIP.md), `client.leadership(topic)` says who leads, hands over the topic's state, and lets the leader set it. Each call returns a handle of its own: its handlers are its own, and its `close()` removes only them. Subscribe to the topic itself for the connection to be told anything:

```javascript
var lead = client.leadership('doc.42');
lead.on('change', function (leader) { console.log(leader && leader.you ? 'I lead' : 'someone else leads'); });
lead.on('state', function (state) { if (state) load(state.data, state.covers); });  // Uint8Array, replay id, term
lead.on('stateWanted', function () { lead.setState(snapshot(), lastPublishedId); });
await client.subscribe('doc.42');

lead.leader;    // { connectionId, principal?, term, you } | null
lead.isLeader;  // leader.you
await lead.setState(bytes, coversId);  // rejects 'not_leader' | 'too_large' | 'invalid' (err.code)
lead.close();
```

- `change` fires when the leader changed (its connection, its term or `you`; `null` and back count), not on every subscribe reply.
- The `leader`, `state` and `stateWanted` frames go to the leadership, never to `on('topic')` or `onMessage()`; an app that never calls `leadership()` sees its topic messages as before.
- `setState` uses the term of the latest leader frame. A state whose frame fits `socketMaxBytes` (`client.leadership(topic, { socketMaxBytes })`, default 1 MiB) goes over the connection; a larger one is POSTed as bytes to the connection's message URL, with the same credentials as a message POST.
- A `state` handler added after a state arrived is given the last one at once; `unsubscribe(topic)` and `subscribe(topic, { fresh: true })` forget it.
- On the shared connection the leadership is the connection's, so the browser's: every tab that opened it sees the same leader (`you` in each) and the same states, `stateWanted` fires in each of them, and any of them may `setState` through the shared socket (setting the same state twice in a term is harmless).
- `lead.whileLeader(start)` runs `start` while this connection leads (at once if it does, again each time it leads after losing it) and calls the stop function `start` returns when the leadership ends, the connection drops or the handle closes; on the shared connection it runs in one tab only. `await lead.whenLeader()` resolves when this connection leads.

```javascript
lead.whileLeader(function () {
  var timer = setInterval(saveToBackend, 10000);
  return function () { clearInterval(timer); };
});
```

- A state must never name a `covers` newer than what it holds (docs/LEADERSHIP.md, "`covers`: never too new"). `coversTracker()` is that rule on its own, the one `collab()` uses: `seen(id)` every replay id received (and each publish ack's `data.id`), `applied(covers)` every state applied, then `covers()` when encoding and `waitMs()` when none has settled yet.

### Large Messages by Reference

On a route with `messaging: { byReference }` (docs/BY-REFERENCE.md), a large frame arrives as `{ byRef: { url, bytes, contentType, topic } }`. The client fetches it (with the message POST's credentials) and handles it as if it had arrived on the socket; the frames after it wait, so order holds. When the fetch fails, `on('error')` gets an `Error` with `byRef`, `topic` and the HTTP `status`, the message is dropped, and the frames behind it go on; the client then joins that topic again so nothing is resumed past the hole (a topic with state afresh, any other from the last id before the hole; with nowhere to resume from, `gap`). On the shared connection the fetch is made where the socket is (the SharedWorker or the leader tab).

### Collaborative Editing

`client.collab(topic)` keeps a CRDT document in step with every client on a topic: local changes are published, others' are applied, and a newcomer gets the leader's copy of the document (the topic state) and the changes after it from replay. With no adapter it uses [Yjs](https://yjs.dev), loaded on demand — the served script loads `<prefix>/yjs.js` from its gateway, and `gatecast/client` imports `gatecast/yjs` (the `yjs` dependency, which the app's bundler splits out); neither `client.js` nor `worker.js` contains it:

```javascript
const collab = client.collab('doc.42');
await collab.ready;                        // Yjs loaded; rejects if it cannot be
bindEditor(collab.doc.getText('body'));    // collab.doc: a Y.Doc; collab.Y: its Yjs module
await collab.whenSynced();
```

An app that imports Yjs itself passes its own document instead, so the page holds one copy of Yjs (two copies of Yjs in one page break its type checks). It works with any CRDT through an adapter; `yjsAdapter` is built in for Yjs:

```javascript
import * as Y from 'yjs';
import { MessageClient, yjsAdapter } from 'gatecast/client';

const doc = new Y.Doc();
const collab = client.collab('doc.42', yjsAdapter(Y, doc));
collab.on('synced', function (s) {
  // s.state: 'applied' (the document came from others) or 'none' (nobody has one yet)
  if (s.state === 'none' && s.isLeader) doc.getText('body').insert(0, 'Untitled');
});
collab.on('error', function (err) { console.warn(err.code, err.message); });
// …edit `doc` as usual (bind it to an editor); collab publishes each change.
await collab.close();  // pending changes go, the leader sets a last state, then it unsubscribes
```

With the served `client.js`, the adapter is `gatecast.yjsAdapter(Y, doc)`.

The route leads the topic with a state, and records replay; large documents go by reference:

```javascript
hooks: {
  messaging: { byReference: { minBytes: 256 * 1024 } },
  replay: { topics: { 'doc.*': true } },
  leadership: { topics: { 'doc.*': { state: { maxBytes: 8 * 1024 * 1024 } } } },
}
```

- **API:** `synced`, `isLeader`, `leader` (`{ connectionId, term, you } | null`), `pending` (unacknowledged changes), `online`; `on('synced' | 'leader' | 'error' | 'pending' | 'status', fn)` returning an unsubscribe; `flush()` (resolves once every change so far is acknowledged, rejects if a publish fails); `close()` (resolves after the last state, bounded by `closeTimeoutMs`; never touches the document) and `destroy()` (the same, not awaited).
- **Errors:** every rejection and `error` event carries a `code` (`isPubSubError`): `flush()` rejects `not_connected` offline, `not_synced` before the first sync, `closed` once closed (`whenSynced()` too), else with the failed publish's error. A refused call keeps the client's error (its `message` and `code`) and says which it was, `operation` (`'subscribe'`, `'publish'` or `'setState'`), and on which `topic`. A revoked subscription is an `error` with `code: 'revoked'`.
- **Closing and opening again:** on one connection, a topic `collab()` closed (or the app unsubscribed) starts over: the messages it delivered are forgotten, so a new `collab()` with a fresh document is filled by the state and the replay after it, and its first join is always fresh (no resume from an earlier position).
- **After the gateway lost the topic** (a restart with no Redis: the reconnect's resume is a gap), a member that does not lead publishes what the new leader's state lacks, with the adapter's `diff(state)` (`yjsAdapter` has it), so a change only it had is not lost.
- **Options:** `readOnly` (false), `batchMs` (50), `stateIntervalMs` (30 000: how often the leader sets the state while the document changed), `coversLagMs` (1000), `stateWaitMs` (5000), `closeTimeoutMs` (2000), `leadership` (`{ socketMaxBytes }`), `compress` (false), `encode` and `decode` (below).
- **`await collab.whenSynced()`** resolves with the `synced` event's `{ state, isLeader }` (at once if it fired).
- **Payloads:** `compress: true` gzips updates and states when it makes them smaller; it is self-describing, so every client reads them whether or not it compresses. On a measured Yjs text document the state shrank to 0.40 of its size, while small updates barely change (0.97): it pays for large documents. `encode(bytes, kind)` and `decode(bytes, kind)` (`kind`: `'update'` or `'state'`; may be async) are the app's own transform, end-to-end encryption for example, after compression; every client of a topic uses the same pair. See docs/LEADERSHIP.md, "Payloads".
- **Seeding:** changes made before `synced` wait, and `synced` fires before they go, so a handler can seed an empty document. Two writers seeding at the same moment both publish, and the content appears twice: seed only when `isLeader`, or seed deterministically (Yjs: a fixed `clientID` for the seeding transaction).
- **Origins:** collab applies others' changes with the origin `COLLAB_ORIGIN` (or `yjsAdapter(Y, doc, { remoteOrigin })`) and publishes every other change to the document, whatever its origin.
- **Wire:** each update is a publish on the topic with `contentType: 'application/vnd.gatecast.collab'` (`COLLAB_CONTENT_TYPE`), as bytes. Other messages on the topic pass through to `on('topic')` as before; the app's listeners also see collab updates, and can skip them by content type.
- **The peer mesh:** where the gateway offers a mesh (`peerMesh`, below) collab joins the topic's mesh (read-only for a reader) and publishes its updates with `direct: true`, so members with an open channel apply them without the gateway's round trip. Only a writer's direct copies are taken, and only with its own message id. The gateway's copy still goes to every subscriber and is recorded; dropped as a duplicate, its replay id still counts for the leader's `covers`.
- **Embedded Yjs:** `collab.doc`, `collab.Y` (undefined with an adapter) and `collab.ready` (resolves once Yjs is loaded, at once with an adapter; `whenSynced()` rejects too if it cannot be). Nothing is subscribed until it is loaded. To have the served script's `collab(topic)` use the page's own Yjs: `gatecast.setYjsLoader(() => Promise.resolve(Y))`.
- **One per topic per client:** a second `collab()` on an open topic throws. On the shared connection each tab has its own document and its own `collab()`; one tab answers for the browser's leadership, and a tab opened later gets a sibling's document.

How it works (the `covers` rule, waiting, the pushed-state catch-up): docs/LEADERSHIP.md, "Collaborative editing".

### Presence

On a topic a route gives presence (`presence`, docs/PRESENCE.md), `client.presence(topic)` says who else is subscribed, each with a little data it set. Each call returns a handle of its own; subscribe to the topic to be a member and be told:

```javascript
var room = client.presence('doc.42');
room.on('join', function (m) { console.log(m.connectionId, 'joined'); });
room.on('leave', function (m) { console.log(m.connectionId, 'left'); });
room.on('update', function (m, previous) { moveCursor(m.connectionId, m.data); });
room.on('change', function (members) { render(members); });   // the whole list, on any change
await client.subscribe('doc.42');
var members = await room.whenReady();   // [{ connectionId, principal?, since, data?, you }]
await room.set({ name: 'Ann', color: '#c33' });  // null clears; rejects 'not_member' | 'too_large' | 'invalid' | 'forbidden'
room.close();
```

- The first list fires `change` only; `join`, `leave` and `update` are changes to it. `unsubscribe`, a revocation and a dropped connection clear it (`change` with `[]`).
- Presence frames never reach `on('topic')`.
- On the shared connection the browser is one member: every tab sees the same list (`you` on the browser's member), and `set` from any tab sets the browser's data, the last one winning.

### Helpers

The functions are exported by `gatecast/client` and are on `window.gatecast` from the served script; the rest are methods of the client and its handles:

| Helper | What it does |
|---|---|
| `isPubSubError(err, code?)` | Whether `err` is a pub-sub error (it has a string `code`), and, given a code or a list of them, one of those |
| `toBase64(bytes)`, `fromBase64(text)` | Bytes (any typed array or `ArrayBuffer`) as standard base64 and back, as the wire's `dataBase64` carries them |
| `coversTracker({ lagMs? })` | The `covers` rule for an app's own `setState` loop (above) |
| `client.whenConnected(timeoutMs?)` | Resolves when the connection is up |
| `lead.whileLeader(start)`, `lead.whenLeader()` | Work only the leader runs; wait to lead |
| `collab.whenSynced()` | Wait for the document's first fill |
| `COLLAB_CONTENT_TYPE`, `COLLAB_GZIP_CONTENT_TYPE` | The content types of collab updates, for an app's own `on('topic')` listeners to skip them |
| `client.publish(topic, data, { direct: true })` | Publish by the fastest route: the gateway's copy, and directly to the topic's mesh members with an open channel |
| `client.on('duplicate', [pattern], fn)` | Later copies of a message already delivered (same `mid`), with the gateway's replay `id` |
| `mesh.peers`, `mesh.measure(timeoutMs?)`, `mesh.on('peers', fn)` | Each mesh member's route (`'direct'` or `'relayed'`) and round trip (`rttMs`); `measure` pings them now; `peers` fires when the list changes |
| `mesh.runsMesh` | On the shared connection: this tab runs the browser's member (the others share it) |
| `client.collab(topic)`, `collab.ready` | Collaborative editing with the embedded Yjs (`collab.doc`, `collab.Y`) |
| `createDeduper({ windowSize?, maxSenders? })` | The filter every client delivers topic messages through: `accept(mid)` is true once per message id (per sender: the highest sequence and a window behind it) |
| `createTopicDeduper({ maxTopics?, … })` | The same per topic, as the client keeps it: `accept(topic, mid)`, `forget(topic)` when a topic is left (its replay is then delivered again) |
| `formatMid(connectionId, seq)`, `parseMid(mid)` | A message id, and its `{ sender, seq }` |
| `createTabChannel(name)`, `tabChannelName(key)` | The tab channel: `post(topic, message)` to the other tabs of the origin, `on(fn)` for theirs |
| `loadYjs()`, `setYjsLoader(loader)`, `scriptYjsLoader(url)` | The embedded Yjs, loaded once; where it comes from |

### Message Class

`MessageClient.Message` provides a structured way to create pub-sub messages:

```javascript
// Constructor — topic + optional action string + optional options
var sub = new MessageClient.Message('user.42', 'subscribe');
var msg = new MessageClient.Message('user.42', 'publish', { data: { text: 'hello' } });

// Constructor — topic + options object (action inside options)
var msg2 = new MessageClient.Message('user.42', { action: 'publish', data: { text: 'hello' } });

// Static factories
MessageClient.Message.subscribe('user.42');     // { topic: 'user.42', action: 'subscribe' }
MessageClient.Message.unsubscribe('user.42');   // { topic: 'user.42', action: 'unsubscribe' }
MessageClient.Message.publish('user.42', data); // { topic: 'user.42', data: data }

// Instance methods
msg.isSubscribe();  // false
msg.isUnsubscribe(); // false
msg.toJSON();       // { topic: 'user.42', action: 'publish', data: { text: 'hello' } }
```

## React Integration

The library provides React components and hooks for integrating the browser client into React applications. Import from `gatecast/react` — this entry point contains **no server-side code** and is safe for browser bundlers.

### Installation

React 18+ is required as a peer dependency:

```bash
npm install react
```

### Setup

Wrap your application with `MessageClientProvider`:

```tsx
import { MessageClientProvider } from 'gatecast/react';

function App() {
  return (
    <MessageClientProvider baseUrl="">
      <MyApp />
    </MessageClientProvider>
  );
}
```

**Props:**

| Prop | Type | Default | Description |
|---|---|---|---|
| `scriptUrl` | `string` | — | The gateway's served script, e.g. `https://messages.example.com/_/client.js`. Loaded as is; the gateway's base URL, prefix and connection path come from the script (`MessageClient.served`), so this one URL is the whole configuration. `baseUrl` and `controlPath` are ignored with it. |
| `baseUrl` | `string \| undefined` | — | Base URL of the proxy server (not needed with `scriptUrl`). Use `""` for same-origin or `"https://proxy.example.com"` for cross-origin. When `undefined`, the provider installs a stub on `window.MessageClient` and defers script loading (see below). |
| `controlPath` | `string` | `'_'` | Control endpoint path prefix (without leading slash). Used to construct the client script URL: `{baseUrl}/{controlPath}/client.js`. |
| `enabled` | `boolean` | `true` | When `true`, connection hooks create live connections. Set to `false` to load the client script without connecting. |
| `children` | `ReactNode` | — | Child components. |

The provider injects a `<script>` tag for `{baseUrl}/{controlPath}/client.js` and manages the client lifecycle internally via React context. The `MessageClient` constructor is not exposed — all functionality is accessed through hooks.

#### Deferred Base URL

When `baseUrl` is `undefined`, the provider does **not** load the client script. Instead, it installs a lightweight stub on `window.MessageClient` with a `baseUrl` setter. External code can trigger script loading later by setting the base URL:

```javascript
// From any script — triggers the provider to load client.js from this URL
window.MessageClient.baseUrl = 'https://proxy.example.com';
```

Once the base URL is set, the provider loads the client script, initializes the real `MessageClient`, and replaces the stub on `window`. This is useful when the proxy URL is not known at render time (e.g., it comes from an API response or runtime configuration).

If `baseUrl` changes after the client has already loaded, the provider reloads the client script from the new URL.

### Hooks

#### `useMessageClient` — Connection

The primary connection hook. Uses a SharedWorker so all tabs share a single connection; falls back to a per-tab connection when SharedWorker is unavailable.

```tsx
import { useMessageClient } from 'gatecast/react';

function ChatRoom() {
  const { client, isConnected, connectionId, error, connect, disconnect } = useMessageClient({
    transport: 'websocket',
    autoConnect: true, // default
  });

  useEffect(() => {
    if (!client) return;

    client.onMessage((data) => console.log('Message:', data));
    client.onTopicMessage((msg) => console.log('Topic:', msg.topic, msg.data));
  }, [client]);

  return <div>Connected: {String(isConnected)}</div>;
}
```

Returns `null` client and no-op functions when `enabled` is `false` on the provider.

#### `useMessageClientInstance` — Per-Component Connection

Same API as `useMessageClient`, but creates a dedicated per-component instance instead of sharing via SharedWorker. Use this when a component needs its own isolated connection.

```tsx
import { useMessageClientInstance } from 'gatecast/react';

function IsolatedWidget() {
  const { client, isConnected } = useMessageClientInstance();
  // This connection is NOT shared with other tabs or components
}
```

#### `useChannel` — Cross-Tab Messaging

```tsx
import { useChannel } from 'gatecast/react';

function TabSync() {
  const { channel, tabId, tabs, broadcast } = useChannel('my-channel');

  return (
    <div>
      <p>Tab ID: {tabId}</p>
      <p>Other tabs: {tabs.length}</p>
      <button onClick={() => broadcast({ action: 'sync' })}>Broadcast</button>
    </div>
  );
}
```

`useChannel` works independently of `enabled` — it uses BroadcastChannel and does not require a WebSocket/SSE connection.

### Pub-Sub

With a connection established:

```tsx
import { useMessageClient } from 'gatecast/react';

function PubSubExample() {
  const { client } = useMessageClient();

  async function subscribeAndPublish() {
    if (!client) return;

    await client.subscribe('user.42');
    await client.publish('user.42', { text: 'hello' });
  }

  useEffect(() => {
    if (!client) return;
    client.onTopicMessage((msg) => {
      console.log(`[${msg.topic}]`, msg.data);
    });
  }, [client]);

  return <button onClick={subscribeAndPublish}>Subscribe & Publish</button>;
}
```

### TypeScript Types

Instance and option types are exported for typing hook return values and parameters. Constructor types are internal and not exported — all instantiation is handled by the hooks.

```tsx
import type {
  IMessageClient,           // Client instance returned by useMessageClient / useMessageClientInstance
  ISharedConnection,  // SharedWorker-backed client instance
  IChannel,           // Channel instance returned by useChannel
  IMessage,           // Pub-sub message received via onTopicMessage
  ConnectInfo,        // { connectionId, callbackUrl } from onConnect
  TabInfo,            // { tabId, url, lastSeen? } from useChannel
  MessageClientOptions,     // Transport, reconnect, headers options
  MessageOptions,     // { action?, sender?, data?, _ref? }
} from 'gatecast/react';
```

## Telemetry

The proxy integrates with OpenTelemetry for metrics, tracing, and log forwarding. The consuming application sets up the OTel SDK; the proxy initializes instruments when `telemetry` is provided:

```typescript
startServer({
  telemetry: {
    serviceName: 'my-proxy',
    serviceVersion: '1.0.0',
    overrideConsole: true, // forward console.log/warn/error to OTel log records
  },
});
```

**Metrics** (via `getInstruments()`): `httpRequests`, `httpAuthorized`, `httpUnauthorized`, `messagesReceived`, `messagesForwarded`, `pubsubActions`, `pubsubFanout`, `callbacksReceived`, `errors`, `connectionsActive`, `subscriptionsActive`, `httpRequestDuration`, `backendRequestDuration`, `pubsubFanoutRecipients`.

**Tracing**: W3C Trace Context is extracted from incoming requests and injected into outgoing backend requests. Each request creates a `SpanKind.SERVER` span.

## Development

```bash
npm install
npm test               # Run tests once
npm run test:watch     # Run tests in watch mode
npm run build          # Compile TypeScript
npm run publish:npm    # Publish to gatecast on npm
```

## Publishing

The TypeScript package is published to npm as `gatecast`, the addon as `@gatecast/native` (with one `@gatecast/native-<platform>` package per target), and each broker client's native transport as its own optional `@gatecast/native-<transport>` (Kafka today; install it to run that transport in Rust with `engine: { pubsub: 'native' }`); the Rust crates go to crates.io as `gatecast-*`. Releases are tag-driven from CI — see the repository README.

```bash
npm run publish
```

Authentication is resolved in order:
1. `$NPM_TOKEN` environment variable (a temporary `.npmrc` is created and cleaned up)
2. `~/.npmrc` with an `_authToken` entry
3. Fails with an error if neither is found

The package is published as `gatecast` with restricted access.

## Project Structure

```
gatecast/
├── src/
│   ├── index.ts           # Public API exports
│   ├── server.ts          # startServer(options) entry point
│   ├── log.ts             # Configurable log prefix
│   ├── config.ts          # Configuration loading with overrides
│   ├── hooks.ts           # Hook types, RouteHandler, ShouldHandle
│   ├── proxy.ts           # Core proxy pipeline (streaming + buffered)
│   ├── router.ts          # Route matching, glob, handler loading
│   ├── connections.ts     # Connection CRUD, HMAC signatures, disconnect scheduling
│   ├── topics.ts          # Pub-sub topic subscriptions and fan-out
│   ├── sse.ts             # SSE transport
│   ├── ws.ts              # WebSocket transport
│   ├── message-handler.ts # Client message pipeline
│   ├── pubsub-message.ts  # PubSubMessage class and type guard
│   ├── pubsub-handler.ts  # Client pub-sub message processing
│   ├── topic-handlers.ts  # Server-side topic handler registry
│   ├── plugins/
│   │   ├── loader.ts      # Generic plugin autoloader (readdir → import → collect)
│   │   └── types.ts       # PluginLogger, shared by every collection
│   ├── pubsub/
│   │   ├── types.ts       # PubSubPlugin interface + context
│   │   ├── registry.ts    # Discovery, selection, and the runtime the server drives
│   │   └── plugins/       # Built-in transports — one file each
│   │       ├── sns.ts     # AWS SNS
│   │       └── redis.ts   # Redis pub/sub
│   ├── auth/
│   │   ├── types.ts       # AuthPlugin interface, Principal
│   │   ├── principal.ts   # Request→principal WeakMap
│   │   ├── registry.ts    # Discovery, in-use resolution, authenticate()
│   │   ├── gate.ts        # The single authorization gate all entry points use
│   │   └── plugins/       # Built-in schemes — one file each
│   │       └── oidc.ts    # JWT bearer against a remote JWKS
│   ├── telemetry.ts       # OpenTelemetry metrics, tracing, log forwarding
│   ├── browser-bundle.ts  # Compiles browser client/worker at startup via esbuild
│   ├── browser/
│   │   ├── client.ts      # Browser client library (MessageClient)
│   │   └── worker.ts      # SharedWorker script
│   ├── server/
│   │   └── index.ts       # Server-side messaging singleton (./server export)
│   └── react/             # React integration (separate tsconfig, no server imports)
│       ├── index.ts        # Barrel export
│       ├── types.ts        # TypeScript interfaces for browser globals
│       ├── context.ts      # Internal React context
│       ├── global.d.ts     # Window.MessageClient augmentation
│       ├── MessageClientProvider.tsx  # Script injection + context provider
│       ├── tsconfig.json   # JSX + DOM config
│       └── hooks/
│           ├── useMessageClient.ts              # Connection hook (SharedWorker, singleton)
│           ├── useMessageClientInstance.ts       # Per-component connection hook
│           └── useChannel.ts                    # BroadcastChannel hook
├── scripts/
│   └── publish.sh         # npm publish script
├── test/
│   ├── client.test.ts
│   ├── config.test.ts
│   ├── connections.test.ts
│   ├── control-path.test.ts
│   ├── debug.test.ts
│   ├── on-message.test.ts
│   ├── proxy.test.ts
│   ├── publish.test.ts
│   ├── pubsub-handler.test.ts
│   ├── plugin-loader.test.ts
│   ├── plugin-integration.test.ts
│   ├── pubsub-registry.test.ts
│   ├── pubsub-plugins.test.ts
│   ├── auth-registry.test.ts
│   ├── auth-oidc.test.ts
│   ├── pubsub-message.test.ts
│   ├── router.test.ts
│   ├── router-integration.test.ts
│   ├── server-messaging.test.ts
│   ├── sse.test.ts
│   ├── subscribe-decode.test.ts
│   ├── telemetry.test.ts
│   ├── topic-handlers.test.ts
│   ├── topics.test.ts
│   ├── worker.test.ts
│   └── ws.test.ts
├── package.json
└── tsconfig.json
```

## Further Reading

| Document | What it covers |
|---|---|
| [CHANGELOG.md](../../CHANGELOG.md) | Interface changes per release |
| [PARITY.md](../../PARITY.md) | How the TypeScript and Rust implementations are kept in step |
| [`bench/`](bench) | Benchmarks for the hot paths — `glob`, `codec`, `fanout`, `pipeline` |
| [`load/`](load) | Load driver and latency harness |
| `src/engine.ts` | Per-stage selection between the JS and native implementations; the startup summary reports which is live |
