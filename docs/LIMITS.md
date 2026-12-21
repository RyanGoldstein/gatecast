# Limits: rate limiting, connection caps, timeouts and IP lists

**Status: design, decided; being built.** Every part lands in both runtimes, as usual.

gatecast today has no rate limiting and no connection caps of any kind. It
sets no timeout for slow clients and none for backends. Its limits are on
sizes only: WebSocket frames, RPC, webhooks, GraphQL, the session endpoint
and transcoding. This document proposes the missing pieces. Every
configuration is supported; fd-proxy's configuration is in the last section.

## 1. The client's address

A per-IP limit needs the caller's address. Behind a load balancer, the
socket's peer is the balancer. gatecast never reads `X-Forwarded-For` or
`Forwarded`, and that stays true for auth and for provenance (`internal`).

New: `trustedProxies` (CIDRs, default none).
- When the socket peer is in that list, the client address is the rightmost
  `X-Forwarded-For` hop (or `Forwarded` `for=`) that is **not** itself in the
  list.
- With no list, or a peer outside it, the address is the socket peer.
- Anything left of the first untrusted hop is client-written and never read.

The client address is used **only** for limits, IP lists and logs. It is
recorded on the request as `clientAddress`, beside the socket's
`remoteAddress`, which auth keeps using.

**Built (part 1):** `clientAddress: { trustedProxies, header }` in both
runtimes (`gatecast-server`: config `clientAddress`, env
`CLIENT_TRUSTED_PROXIES` / `CLIENT_ADDRESS_HEADER`; napi `clientTrustedProxies`
/ `clientHeader`). The address is on the request span as `client.address`.
`*` and anything that is not an address or CIDR refuse to start.

`trustedProxies` could later be set per surface as well (not built). One list for the whole
listener is only safe when **every** connection from a trusted range really
came through a proxy that writes the header.

⚠ **The trap.** If an L4 balancer's traffic arrives from the same ranges as a
header-writing proxy's, trusting those ranges trusts a client-forged header
on every L4 connection. That happens with an NLB through kube-proxy with
`externalTrafficPolicy: Cluster`, which rewrites the source to a node IP. The
fix is to keep the real client address on the L4 path
(`externalTrafficPolicy: Local` with client-IP preservation, or PROXY
protocol), or to give the two paths different surfaces (ports).

Per-IP limits are meaningless where every client shares a few node
addresses. In that case key by user, or fix the address first.

## 2. Rate limits

A list of limits, each one a GCRA token bucket (rate + burst, one stored
timestamp per key):

```ts
limits: {
  rate: [
    { name: 'connect', count: 'connections', key: 'user-or-ip', rate: '10/min', burst: 20 },
    { name: 'publish', count: 'publishes', key: 'user', rate: '50/s', burst: 100, routes: ['rooms'] },
    { name: 'api', count: 'requests', key: 'ip', rate: '600/min', paths: ['/api/**'] },
  ],
  store: 'local',        // or 'redis' (fleet-wide)
}
```

**What a limit counts:** `requests` (HTTP); `connections` (WebSocket/SSE
opened); `messages` (client frames on a connection); `publishes` and
`subscribes` (pub-sub actions, from any transport).

**What it is keyed by:**
- `ip` (the client address, §1);
- `user` (the authenticated principal, with anonymous callers unlimited by
  this limit);
- `user-or-ip`;
- `header:<name>`;
- `route` (one shared bucket);
- `global`.

**Where it applies:** every request, or only `routes` / `paths`. A request
is checked against every limit that matches it; the first refusal wins.

**The refusal:**
- HTTP: `429` with `Retry-After`. This happens before the backend is called,
  and after auth when the key needs the user.
- A connection refused at open: `429` before the upgrade.
- A message, publish or subscribe on an open connection: the action's error
  reply with `code: 'rate_limited'`. A connection that keeps sending past
  its limit for `closeAfter` refusals (default 20) is closed with code 4429.

**Built (part 3), per process (`store: local`):** every count and key, in
both runtimes and `gatecast-server` (`limits`). Requests: 429 with
`Retry-After`. Connections: 429 with `Retry-After` before the upgrade. A
refused message, publish or subscribe gets
`{"topic":…,"action":"error","_ref":…,"data":"RateLimited","retryAfterMs":…}`
(the same shape as a topic-auth refusal); on SSE's message endpoint that body
comes with 429 and `Retry-After`.

Not built, or different from the design above:
- `closeAfter` (closing a connection that keeps sending past its limit):
  Rust has no way to close one socket with a chosen code from the control
  plane yet.
- `header:<name>` keys apply to requests and connections only; a frame has
  no headers.
- GraphQL subscriptions (`graphql-transport-ws`) are not counted as
  `subscribes`.
- With the native listener, Rust and JavaScript keep separate buckets: a
  limit spanning routes served by both counts each side separately.

**Store:**
- `local`: per process. It is exact and costs nothing.
- `redis`: fleet-wide, one `EVAL` per decision against the pub-sub transport's
  Redis (the same URL and key prefix as replay). The Rust Redis client gains
  `EVAL`. If Redis cannot answer within 50 ms, the decision falls back to the
  local bucket, so an outage never refuses everyone, and
  `proxy.limits.store_errors` counts it.

Per pod, the effective fleet limit grows with the pod count. That is the
accepted trade for `local`.

**Built (part 5):** `limits.store: "redis"` in both runtimes, using the
pub-sub transport's Redis (`pubsubConfig.redis` / `gatecast-server`
`pubsub.redis`) and its key prefix: keys `<prefix>:ratelimit:<limit>|<key>`.
One `EVAL` of the GCRA script per decision, on Redis's own clock (the same
script in both runtimes, held equal by a test). Each step is bounded at 50 ms;
on a failure the local bucket answers, `proxy.limits.store_errors` counts it
once, and Redis rests for 5 s. Connection caps stay per process. ⚠ Each
process uses one Redis connection for its decisions, so they are serialised
per process; enough for fd-proxy's rates, a pool if it is not. The live tests
(two instances sharing a bucket) need a Redis: `RATE_REDIS_URL=…`.

## 3. Connection caps

```ts
limits: {
  connections: { total: 20000, perKey: 50, key: 'user-or-ip' },
  subscriptionsPerConnection: 200,
}
```

- **At the cap:** opening a connection answers `503` for `total` and `429`
  for `perKey`.
- **Past the subscription cap:** a subscribe is refused with
  `data: "TooManySubscriptions"` (a topic already held does not count).
- **Scope:** per process. A fleet-wide count would need a heartbeat to
  release crashed pods' counts, which is out of scope.

## 4. Timeouts (slow clients and slow backends)

| Setting | Meaning | Default |
|---|---|---|
| `timeouts.headers` | Time to receive a request's headers (slowloris) | 10 s |
| `timeouts.bodyIdle` | Longest pause while a request body is uploading | 30 s |
| `timeouts.keepAlive` | Idle time on a kept-alive connection | 5 s (Node's default today) |
| `timeouts.backendHeaders` | Time for a backend to start its response | 60 s |
| `timeouts.backendIdle` | Longest pause in a backend's response body | off (SSE and long poll) |
| `limits.maxHeaderBytes` | Request header block | 16 KiB (Node's default today) |

- **Node:** these map onto `headersTimeout`, `requestTimeout` and
  `maxHeaderSize`.
- **hyper:** they map onto `header_read_timeout` (which needs a timer; none is
  set today, so hyper waits forever) and the connection builder's limits.

**Built (part 2):** `timeouts.headersMs`, `timeouts.backendHeadersMs` and
`maxHeaderBytes` in both runtimes (`gatecast-server`: `timeouts`,
`maxHeaderBytes`). `bodyIdle` is not built: Node has no per-pause body timeout
that leaves SSE alone, and hyper has none. `keepAlive` stays Node's 5 s.
`backendHeadersMs` runs from when the request starts, so a slow upload counts
against it. Off (0) means no limit in Rust; in Node the header timeout falls
back to Node's own 60 s.

**SSE keep-alive (0.2.0):** `timeouts.sseKeepAliveMs`, default 25 000, writes a
`: keepalive` comment to every open SSE stream on that interval, so an
intermediary that closes idle reads (CloudFront's origin read timeout is 30 s by
default) does not cut a quiet stream. 0 turns it off. Rust:
`ProxyConfig.sse_keep_alive`; `gatecast-server`: `timeouts.sseKeepAliveMs`.

⚠ **Two of these change behaviour by default:**
- `headers` 10 s;
- `backendHeaders` 60 s (a slow backend answers `504` instead of holding the
  connection).

Both are what a proxy should do. See **Decisions**.

## 5. Size parity

Three gaps where only one runtime has the limit:

| Gap | Fix |
|---|---|
| WebSocket frames and messages: TypeScript has no cap (the `ws` library's 100 MiB); Rust caps at 1 MiB / 8 MiB | TypeScript gains `websocket.maxFrameBytes` / `maxMessageBytes`, with Rust's defaults (⚠ a behaviour change in TypeScript) |
| RPC limits: TypeScript can set them, server-wide and per route; Rust always uses 32 / 30 s | `gatecast-server` config `rpc` and route `rpc` |
| Control-endpoint body: Rust caps at 1 MiB; TypeScript has no cap | TypeScript gains the same cap |

Optional per-route `maxBodyBytes` for proxied requests (default off: bodies
stream).

**Built (part 2):**
- TypeScript `websocket.maxMessageBytes` (default 8 MiB). ⚠ The `ws`
  library caps messages only, so Rust's 1 MiB frame cap has no TypeScript
  counterpart: a single frame between 1 and 8 MiB is refused by Rust and
  accepted by TypeScript.
- `gatecast-server` `rpc` (server-wide; no per-route setting in Rust).
- TypeScript's 1 MiB control-body cap (callback, message, publish, config).
- 🔒 Found on the way: TypeScript never listened for a WebSocket's `error`
  event, so one malformed frame from any client was an uncaught exception
  that stopped the process. Fixed; `@finaldraft/dynamic-proxy` 3.x has the
  same code.

## 6. IP lists

Per route, `allowCidrs` / `denyCidrs`, and server-wide the same. They are
checked against the client address (§1). Deny is checked first. A refusal
is `403`, before auth.

`webhooks.allowCidrs` keeps its meaning (socket peer); a note says so.

**Built (part 4):** route `allowCidrs` / `denyCidrs` and server-wide
`allowCidrs` / `denyCidrs` in both runtimes (`gatecast-server`: top-level
`allowCidrs`, `denyCidrs` and route fields; napi: the native route plan
carries a route's lists, and `ipLists` the server-wide ones). A route's lists
are checked before its authentication and before a connection is admitted;
the server-wide ones for every request after the path filter, control
endpoints and the session included. `*` and malformed rules refuse to start.

## 6a. On the route

A route carries its own limits and IP lists (`RouteHandler` in both
runtimes; a route's JSON in `gatecast-server`):

```ts
export default {
  name: 'messages', shouldHandle: { host: /^messages\./ }, messaging: true,
  allowCidrs: [...], denyCidrs: [...],
  limits: {
    rate: [{ name: 'connect', count: 'connections', key: 'user-or-ip', rate: '30/min', burst: 30 }],
    connections: { perKey: 20, key: 'user-or-ip' },
    subscriptionsPerConnection: 100,
  },
};
```

A route's rate limits apply to that route (no `routes` field) and are named
`<route>/<limit>`; its caps count connections opened on it, beside the
server's; its `subscriptionsPerConnection` replaces the server's for its
connections. Rust: `RouteHandler::allow_cidrs`, `deny_cidrs`, `limits` (JSON
in this shape), compiled by `start_server` (`route_options`).

## 7. Refusal metrics

One counter, `proxy.refusals`, with attribute `reason`. (`route` is added
with the rate limits, where every refusal knows its route; today's earliest
refusals happen before routing.)

`reason` is one of:
- `rate_limited`
- `connection_cap`
- `subscription_cap`
- `ip_denied`
- `path_filtered`
- `origin_denied`
- `body_too_large`
- `header_timeout`
- `backend_timeout`
- `unauthorized` (also kept as `proxy.http.unauthorized`)

Today the path filter, origin, `413` and webhook refusals count nowhere.

`proxy.limits.store_errors` covers the Redis fallback.

Each refused request is also logged as one line with a finer reason code (`docs/REJECTIONS.md`): `token_expired` rather than `unauthorized`.

## 8. Parity and tests

- **Shared corpora (TypeScript writes them, Rust must match):**
  - client-address derivation: `X-Forwarded-For` / `Forwarded`, trusted and
    untrusted chains, malformed values;
  - GCRA decisions with an injected clock;
  - key derivation.
- **Cross-runtime tests:** the native listener and `gatecast-server` refuse
  the same requests with the same status and `Retry-After`.
- **Redis:** the fleet store against a real Redis (the existing `*_LIVE`
  pattern), plus the fallback when Redis stalls.

## 9. fd-proxy

Your call (12-01) was per pod, keyed by user when signed in, else IP:

```ts
trustedProxies: [/* the load balancer's ranges, from DevOps */],
limits: {
  store: 'local',
  rate: [
    { name: 'connect', count: 'connections', key: 'user-or-ip', rate: '30/min', burst: 30 },
    { name: 'messages', count: 'messages', key: 'user-or-ip', rate: '20/s', burst: 50 },
    { name: 'session', count: 'requests', key: 'ip', rate: '30/min', burst: 10, paths: ['/_/session'] },
  ],
  connections: { perKey: 20, key: 'user-or-ip' },
  subscriptionsPerConnection: 100,
},
```

The numbers are starting points to tune against real traffic.

**The hop chains (DevOps Engineer, read 12-01, us-west-2):**
- **messages, apm and metrics:** an internet-facing NLB terminates TLS onto
  instance targets with client-IP preservation on. The Service has
  `externalTrafficPolicy: Cluster`, so pods see a node IP in the private
  subnets (172.16.136.0/21, 172.16.152.0/21), never the client, and no
  forwarding header is added.
- **`/_/session` on the main site:** CloudFront (appends the viewer IP to
  `X-Forwarded-For`) → VPC origin → the internal ALB in the same private
  subnets (appends its peer) → the pod.

**So for fd-proxy:**
- The Service moves to `externalTrafficPolicy: Local`. Path A then shows the
  real client IP as the socket peer.
- `trustedProxies` becomes those two private subnets, which is right for
  the ALB path and never matches a path-A client.
- Until that change, `trustedProxies` stays empty and limits key on the user
  only: an `ip` key would put every client in a few shared buckets.
- prod's us-east-1 standby has the same layout and the same trap: its own
  NLB in public subnets 172.17.0.0/19 and 172.17.64.0/19, with nodes and the
  ALB in private subnets 172.17.32.0/19 and 172.17.96.0/19. prod's
  `trustedProxies` is therefore all four private ranges, us-west-2's two plus
  us-east-1's two.

## Order of work

1. Client address (§1) and refusal metrics (§7): everything else uses them.
2. Timeouts (§4) and size parity (§5): small, and they close the slow-client
   gap on their own.
3. Local rate limits and connection caps (§2, §3): what fd-proxy uses.
4. IP lists (§6).
5. The Redis store (§2).

## Decisions (Ryan, 2026-12-01)

1. The header timeout (10 s) and the backend-headers timeout (60 s) are on
   by default.
2. TypeScript's WebSocket caps default to Rust's 1 MiB / 8 MiB.
3. When Redis cannot answer, the decision falls back to the local bucket.
4. fd-proxy's Service moves to `externalTrafficPolicy: Local` (the DevOps
   Engineer, with the port rename).
5. All five parts are built before fd-proxy moves to gatecast.
