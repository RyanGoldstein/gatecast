# Limits: rate limiting, connection caps, timeouts and IP lists

**Status: design, not built.** Every part lands in both runtimes, as usual.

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

**Store:**
- `local`: per process. It is exact and costs nothing.
- `redis`: fleet-wide, one `EVAL` per decision against the pub-sub transport's
  Redis (the same URL and key prefix as replay). The Rust Redis client gains
  `EVAL`. If Redis cannot answer within 50 ms, the decision falls back to the
  local bucket, so an outage never refuses everyone, and
  `proxy.limits.store_errors` counts it.

Per pod, the effective fleet limit grows with the pod count. That is the
accepted trade for `local`.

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
  `code: 'too_many_subscriptions'`.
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

## 6. IP lists

Per route, `allowCidrs` / `denyCidrs`, and server-wide the same. They are
checked against the client address (§1). Deny is checked first. A refusal
is `403`, before auth.

`webhooks.allowCidrs` keeps its meaning (socket peer); a note says so.

## 7. Refusal metrics

One counter, `proxy.refusals`, with attributes `reason` and `route`.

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

The numbers are starting points to tune against real traffic. The DevOps
Engineer needs to confirm the hop chain in front of fd-proxy (ALB, NLB,
CloudFront) for `trustedProxies`. A wrong list either limits everyone as
one load-balancer address or lets a client choose its own address.

## Order of work

1. Client address (§1) and refusal metrics (§7): everything else uses them.
2. Timeouts (§4) and size parity (§5): small, and they close the slow-client
   gap on their own.
3. Local rate limits and connection caps (§2, §3): what fd-proxy uses.
4. IP lists (§6).
5. The Redis store (§2).

## Decisions

1. **The two behaviour-changing defaults:** a 10 s header timeout and a 60 s
   backend-headers timeout (§4). Alternatively, both stay off unless
   configured.
2. **TypeScript WebSocket caps:** take Rust's 1 MiB / 8 MiB defaults (§5), or
   stay uncapped unless configured.
3. **Redis failure:** fall back to the local bucket (proposed), or refuse.
