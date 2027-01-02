# The cluster

Instances of one gateway know each other: each announces itself over the pub-sub transport (or, with gossip, finds the others over UDP — docs/GOSSIP.md), keeps a registry of where the others are reached, and forwards a **pod-addressed** control URL to the instance it names. So a URL handed out by one pod can be posted to any pod — through a load balancer, say — and still reach the connection it is for. Topic leadership and the topic state (docs/LEADERSHIP.md) and large frames fetched by GET (docs/BY-REFERENCE.md) build on it. Both runtimes implement this page; `test/fixtures/cluster.json` holds their rules to each other and `test/cross-runtime/cluster.parity.test.ts` holds a mixed fleet to it.

## When it runs

Only when something needs it: a deployment that uses none of its features sends nothing extra over its transport (which may be billed per message), and its transport plugins never see `$gatecast.cluster`. The server option `cluster` decides — TypeScript `startServer({ cluster })`, `gatecast-server`'s config key `"cluster"`:

| `cluster` | The cluster |
|---|---|
| `'auto'` (default) | on when gossip is configured (docs/GOSSIP.md); on when a route uses a feature that needs it (`clusterNeeded` / `cluster_needed`): topic leadership (`leadership`, docs/LEADERSHIP.md), presence and frames fetched by reference (`messaging.byReference`, docs/BY-REFERENCE.md); and when the **peer transport** is selected (`transportNeedsCluster` / `transport_needs_cluster`, docs/PEER-TRANSPORT.md): its instances are already connected, so the cluster costs no broker traffic, and it gives the peers discovery by `hello` and replay across instances. `cluster: false` still turns it off. |
| `true` | on |
| `false` | off; gossip then refuses to start (docs/GOSSIP.md); a route with `leadership` then refuses to start; one with `messaging.byReference` runs, with plain message URLs (a ref is then fetched only from the pod that keeps it) |

**Off:** no `hello`, no Redis lease, no `$gatecast.cluster` subscription on a directed transport, and callback URLs keep their plain form. A pod-addressed URL naming this instance is still served here; one naming any other instance answers 404. Topics under `$gatecast.` are reserved either way. `gatecast-server` run from the deprecated environment has no setting: `'auto'`.

**On**, an instance logs `cluster: on (…)` at startup, and what it can do depends on what it is given:

| It has | Announces itself | Others can reach it | Its callback URLs |
|---|---|---|---|
| a transport and `callbackBaseUrl` | yes | yes | pod-addressed |
| a transport, no `callbackBaseUrl` | yes, without an address | no | as before |
| no transport | no | only through a Redis lease (below) | as before |
| gossip and `callbackBaseUrl`, with or without a transport | by gossip, not `hello` | yes | pod-addressed |

## Announcing: `hello` on `$gatecast.cluster`

*With gossip on (docs/GOSSIP.md) there are no `hello`s: gossip feeds the registry instead — every live member, every period; a dead or departed one is removed at once — and the Redis lease below stays. Membership then costs a few datagrams per instance per period, whatever the fleet's size, rather than a `hello` from every instance to every other.*

Every 5 seconds (and once at start) an instance publishes `{ "op": "hello", "from": "<tag>", "base": "<callbackBaseUrl>" }` on the transport, on the reserved topic `$gatecast.cluster`. The others record it; one not heard from for **15 seconds** is dropped.

- **The tag** is the instance id, lower case, letters and digits only (a UUID loses its dashes). It must be unique: routing depends on it.
- **`base`** is `callbackBaseUrl` — with the callback surface's own port when it has one. Without `callbackBaseUrl` the instance announces itself with no address: known, but not routable.
- **Broadcast transports** (Redis, NATS, Kafka, …) carry the message to every instance; it is handed to the cluster, never to subscribers or topic handlers, and never recorded for replay.
- **Directed transports** (Elasticsearch) deliver only to recorded subscribers, so each instance subscribes itself to `$gatecast.cluster` as the pseudo-connection `cluster:<instanceId>`, with a signed callback URL on its `callbackBaseUrl`. A directed transport therefore needs `callbackBaseUrl` for the cluster to work; without it the instance logs so and hears nothing.
- **SNS** (which delivers through the publish endpoint) carries them too: a cluster message the transport decoded is handed to the cluster.
- **The peer transport** (docs/PEER-TRANSPORT.md) — instances connected to each other, no broker — sends every cluster message to every connected instance; a `hello` it carries also tells it one more address to dial.
- **Your own transport plugin** sees these publishes (only with the cluster on) beside content, on `$gatecast.cluster`. They go to the transport directly, never through `onPublish` (which is for content).
- An instance ignores its own `hello`; unknown `op`s are ignored, not refused, so later features can add messages.

With the app's Redis configured (`pubsubConfig.redis` / `pubsub.redis`), every instance also keeps a **lease**: `<keyBase>:inst:<tag>` = its base (empty without one), set every 5 seconds to expire after 15, and deleted on an orderly stop. An instance that has not heard a `hello` from a tag asks Redis before giving up on it, and topic leadership reaps the members of an instance whose lease is gone.

**Timing:** `clusterTiming: { intervalMs, leaseMs }` (TypeScript `startServer`, `gatecast-server`'s `"clusterTiming"`; Rust `Cluster::set_timing`) changes the 5-second interval and the 15-second lease: the `hello`s, the registry, the Redis lease and leadership's messages all follow it. It is meant for tests; in production keep the defaults, and the same values on every instance.

**Other messages on `$gatecast.cluster`:** topic leadership's `leader`, `members`, `state.wanted`, `state.changed` and `state.request` (docs/LEADERSHIP.md), and replay's `replay.request` (docs/REPLAY.md). A message about one topic names it in `subject`, never `topic`: a directed transport (Elasticsearch) sets a delivery's `topic` to `$gatecast.cluster`, overwriting a field of that name.

## Gatecast's own topics

Topics under `$gatecast.` are reserved. A client's subscribe, unsubscribe or publish naming one is refused (`Forbidden`) before any `onTopicAuth` hook runs, and the publish endpoint answers 403 — except for a cluster message a transport decoded. Nobody can inject cluster messages from outside.

## Pod-addressed URLs

```
{prefix}/i/{tag}/callback/{connectionId}/{signature}
```

The instance named by the tag serves it as `{prefix}/callback/{connectionId}/{signature}`. Any other instance:

| The tag is | Answer |
|---|---|
| this instance's | served here |
| a registered instance's, request not yet forwarded | **forwarded** to `{its base}{prefix}/i/{tag}/…` with method, headers and body streamed, plus `Gatecast-Hop: 1`; the answer streams back |
| a registered instance's, request already carries `Gatecast-Hop` | 508 (a loop) |
| unknown, or known without an address (with the cluster off, every other tag) | 404 |
| a registered instance's that does not answer | 502 |

- **Only to registered instances.** The destination is the base the instance announced (or leased), never an address taken from the URL, so the forwarder cannot be pointed at arbitrary hosts.
- **Only endpoints the receiving surface itself serves.** A routed URL is matched as the endpoint it names: a surface that does not host `callback` neither serves nor forwards `/i/{tag}/callback/…`, so a public surface cannot reach another pod's internal one.
- **Served whatever the Host.** A callback, plain or pod-addressed, is served by the connection it names, with the hooks of the route that connection was opened on, never the route its `Host` header matches. A backend posts to the URL exactly as handed out, whose Host is `callbackBaseUrl`'s (`<pod IP>:<port>`), which no host-matched route matches. ⚠ Before this release TypeScript resolved the route by Host, so on a deployment with host-matched routes that URL reached the fallback route and was answered 404 `{"error":"Not found"}`: every cross-pod delivery of a directed transport and every backend push to a stored callback URL was lost (with or without the native addon, which hands control endpoints to TypeScript). Rust always used the connection's route. A callback for a connection that has gone runs no route's hooks: the signature is checked (403), then 404 `Connection not found`. Held to `packages/gatecast/test/fixtures/control-hosts.json` (`scripts/gen-control-hosts-fixture.mjs`), which `test/control-hosts.test.ts` and `crates/gatecast-proxy/tests/control_hosts.rs` replay.
- **The signature is checked by the instance that owns the connection**, with its own secret, as for any callback. A forwarder checks nothing but the route.
- `callback` and `message` are routable: a connection's message POST (a topic state upload among them, docs/LEADERSHIP.md) reaches it through any pod as `{prefix}/i/{tag}/message/{connectionId}`. The route's auth is checked by the instance that owns the connection, on the forwarded request. A GET on the message URL with `?ref=` (a frame kept by reference, docs/BY-REFERENCE.md) is routed the same way, query and all. The cluster's own callback URL (pseudo-connection `cluster:<instanceId>`) also takes state transfers (docs/LEADERSHIP.md).

**Which URLs are pod-addressed:** with the cluster on, a transport and `callbackBaseUrl`, every connection's `callbackUrl` (the greeting's, and the one a directed transport records) takes the routed form, still on `callbackBaseUrl`: a backend may post it to that pod directly, as before, or to any pod. The greeting's `messageUrl` takes it too, `{base}{prefix}/i/{tag}/message/{connectionId}`, on the base it always had (the address the client reached, or the `message` surface's own port), so a client behind a load balancer reaches its connection whichever pod answers. Without `callbackBaseUrl` no other instance can reach this one, so both keep the plain form. The plain form is accepted in every case.

## In code

| | TypeScript | Rust |
|---|---|---|
| Whether it runs | `cluster-route.ts`: `ClusterSetting`, `clusterNeeded`, `clusterEnabled` | `gatecast_core::cluster`: `ClusterSetting`, `cluster_needed`, `cluster_enabled` |
| Rules (pure, held to the fixture) | `cluster-route.ts`: `instanceTag`, `isReservedTopic`, `parseRoutedPath`, `routeDecision`, `decodeCluster`, `helloMessage`, `ClusterRegistry` | `gatecast_core::cluster`: `instance_tag`, `is_reserved_topic`, `parse_routed_path`, `route_decision`, `decode_cluster`, `hello_message`, `ClusterRegistry` |
| Runtime | `cluster.ts`: `Cluster` (`getCluster()`) | `gatecast_proxy::cluster::Cluster`; `ControlPlane::enable_cluster`, `ControlPlane::cluster`; `gatecast_proxy::cluster_base` |
| Gossip (docs/GOSSIP.md) | `gossip-rules.ts`, `gossip.ts`: `Gossip`; `Cluster.gossip`, `bindGossip()`, `announced` | `gatecast_core::gossip`, `gatecast_proxy::gossip::Gossip`; `Cluster::{enable_gossip, gossip, announced}` |

A Rust embedder that attaches a transport itself (rather than running `gatecast-server`) decides with `cluster_enabled(setting, routes)`, and when it is on calls `ControlPlane::enable_cluster(base, redis)` and `Cluster::start()` once the transport has started; `gatecast-server` does all three. Without `enable_cluster` the cluster is off. For gossip, it calls `Cluster::enable_gossip(settings)` (which binds the socket) between the two.
