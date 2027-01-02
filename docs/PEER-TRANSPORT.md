# The peer transport

Instances of one gateway connect to each other directly and carry pub-sub messages between themselves, with no broker: no Redis, NATS or Kafka to run. With the cluster on (docs/CLUSTER.md), topic leadership, the topic state (docs/LEADERSHIP.md) and replay across instances (docs/REPLAY.md) work over it too. Both runtimes implement this page; `test/fixtures/peer.json` holds their rules to each other and `test/cross-runtime/peer.parity.test.ts` runs a mixed TypeScript and Rust fleet on it.

It is meant for **tens of instances, up to about a hundred with gossip**: every instance keeps one connection to every other (a full mesh, n × (n − 1) / 2 connections), and a message a subscriber elsewhere wants crosses the network once per instance that wants it. With gossip (docs/GOSSIP.md) finding the instances and carrying interest digests, the per-interval traffic no longer grows with the square of the fleet, but the connections stay a full mesh (see Limits). For more, use a broker.

## Turning it on

Only by name — it is never picked automatically, whatever is configured:

| Where | Select it | Configure it |
|---|---|---|
| TypeScript `startServer` | `pubsub: 'peer'` | `pubsubConfig: { peer: { … } }` (`PeerConfig`) |
| `gatecast-server` config file | `"pubsub": { "plugin": "peer", "peer": { … } }` | the same fields, same names |
| `gatecast-server` environment | `PUBSUB_PLUGIN=peer` | `PEER_*` below |
| Rust library | `PubSubConfig.select = Selection::Named("peer".into())` | `PubSubConfig.peer` (`gatecast_core::peer::PeerConfig`, snake_case fields) |

| Field | Environment | Default | Meaning |
|---|---|---|---|
| `secret` | `PEER_SECRET` | **required** | The shared secret every instance proves itself with; at least 16 characters. Without it the server refuses to start. |
| `dns` | `PEER_DNS` | — | A base URL whose host name resolves to every instance, e.g. `http://gatecast-peers.app.svc:8081` (a Kubernetes headless Service). Each address is dialed on the URL's scheme and port. |
| `urls` | `PEER_URLS` | — | The other instances' base URLs (as their `callbackBaseUrl`): a list, or one comma-separated string. |
| `resolveIntervalMs` | `PEER_RESOLVE_INTERVAL_MS` | `10000` | How often `dns` is resolved again. |
| `cidrs` | `PEER_CIDRS` | the internal networks | Networks peers may connect from (CIDRs, comma-separated; `private` for loopback and RFC 1918). Default: `authConfig.internal.cidrs` / `INTERNAL_CIDRS`. |
| `queueMessages` | `PEER_QUEUE_MESSAGES` | `10000` | One peer's outbound queue, in messages. |
| `queueBytes` | `PEER_QUEUE_BYTES` | 16 MiB | One peer's outbound queue, in bytes. |

At least one of `dns` and `urls` is required — unless gossip is on (docs/GOSSIP.md), which finds the others; each must be a plain `http(s)://host[:port]`. A configuration that cannot run fails startup (`startServer` throws; `gatecast-server` exits 2), never the first message.

```ts
await startServer({
  pubsub: 'peer',
  pubsubConfig: { peer: { dns: 'http://gatecast-peers.app.svc:8081', secret: process.env.PEER_SECRET } },
  // cluster: 'auto' (the default) is on with the peer transport: hello discovery,
  // replay across instances, leadership (docs/CLUSTER.md). `cluster: false` turns it off.
  callbackBaseUrl: `http://${podIp}:8081`,       // so the others can reach this one
  authConfig: { internal: { cidrs: 'private' } }, // the networks peers may connect from
});                                               // peers connect to the surface hosting `callback`
```

The peer transport may be named beside others (a route's `pubsub`), like any transport; it carries what is published through it.

## Finding the others

- **`urls`**: dialed as given.
- **`dns`**: resolved at start and every `resolveIntervalMs`; a new address is dialed, and an address gone from the answer is no longer dialed (its connection, if any, stays until it closes). Addresses are sorted and unique (IPv6 bracketed).
- **The cluster's `hello`** (docs/CLUSTER.md): an instance that receives a `hello` over a peer connection also dials the `base` it names, and keeps doing so while the `hello`s keep coming (the cluster lease, 15 seconds). So when only one of two instances names the other, both ends can restore the connection after it drops. `hello`s are not forwarded: discovery is not transitive, and every pair must be named by at least one of its two ends (a `dns` name covering every instance does that).
- **Gossip** (docs/GOSSIP.md), when configured: every live member's `callbackBaseUrl` is dialed, for as long as gossip keeps naming it (the same lease as a `hello`). Gossip spreads membership, so one seed is enough and every pair is found; with gossip on the cluster sends no `hello`s.

An instance that finds itself (by its tag, at the handshake) closes the connection (`4000`) and never dials that address again.

## One connection per pair: a WebSocket

A peer connects with a WebSocket upgrade, subprotocol `gatecast.peer.v1`, to `{prefix}/peer` on the surface hosting the `callback` endpoint (`{CONTROL_PREFIX}/peer` in `gatecast-server`). Why a WebSocket: both runtimes already accept WebSocket upgrades on every surface, with their own frame codecs, and TypeScript has a client and a server for it (`ws`); it is full-duplex, message-framed and ordered, so one connection carries both directions. HTTP/2 streams would need cleartext h2c on control surfaces, which TypeScript does not serve.

- **Both ends may dial.** When two authenticated connections to one peer exist, the one dialed by the instance with the smaller tag is kept and the other closed (`4009`); both ends choose the same (`keepConnection` / `keep_connection`). Two dialed by the same end (it reached the peer under two addresses) keep the older.
- **Reconnects** back off from 100 ms, doubling to 5 seconds, with jitter (between half and all of the wait); a connection that worked resets it.
- **Idle:** each end sends its full interest list every cluster interval (5 seconds, or `clusterTiming.intervalMs`) — with gossip on, a WebSocket ping instead — and a connection that hears nothing (a ping included) for three intervals plus a second is closed and dialed again.
- **A peer not connected for 30 seconds** is forgotten: its queue and interest go.
- **TLS:** an `https` base is dialed as `wss`. TypeScript checks the certificate against Node's CAs; Rust against the webpki roots.

## Security

Nobody outside the fleet can join it, inject messages, or send `$gatecast.cluster` frames through it.

- **A secret is mandatory.** Without one (or shorter than 16 characters) the server refuses to start.
- **Where it listens:** only on the surface hosting `callback`. That surface must be trusted, or the networks peers connect from known (`cidrs`, default the internal networks); otherwise startup fails. Before the upgrade, a caller on an untrusted surface from outside `cidrs` is answered **403**; when the transport is not running, **404**; an upgrade that is not a proper WebSocket offering `gatecast.peer.v1`, or a plain HTTP request to `/peer`, **400**. `/peer` is never proxied to a backend, and the surface's path and IP rules run first.
- **The handshake proves both ends**, in the first frames, within 5 seconds:
  1. the listener sends `{ "op": "challenge", "from": <tag>, "nonce": <nonceL> }`;
  2. the dialer answers `{ "op": "auth", "from": <tag>, "to": <listener tag>, "nonce": <nonceD>, "sig": <proof> }`;
  3. the listener checks it and answers `{ "op": "accept", "from": <tag>, "sig": <proof> }`, which the dialer checks in turn.

  A proof is HMAC-SHA256 with the secret over `gatecast-peer/1\n<kind>\n<from>\n<to>\n<nonceA>\n<nonceB>` (kind `auth` or `accept`), base64url without padding. Each side's proof covers both nonces, so a recorded handshake cannot be replayed. A wrong proof closes the connection with `4401` and counts a refusal; nothing else is read before the handshake completes (frames that arrive early are buffered, then dropped if it fails).
- **After the handshake** only `msg`, `interest`, `sync`, `lost` and `bye` frames are read. A `msg` on a topic under `$gatecast.` other than `$gatecast.cluster` is dropped.
- The secret never crosses the wire; the nonces are random (at least 16 characters).

## What crosses a connection

Every frame is one JSON object in a text WebSocket message, at most 16 MiB.

| Frame | Meaning | Fixture section |
|---|---|---|
| `{ "op": "challenge", "from", "nonce" }`, `{ "op": "auth", "from", "to", "nonce", "sig" }`, `{ "op": "accept", "from", "sig" }` | the handshake, above | `proofs`, `verify`, `built` |
| `{ "op": "msg", "topic", "message" }` | a published message, exactly as published: its `id` (docs/REPLAY.md) and every other field intact | `frames`, `built` |
| `{ "op": "interest", "full": true, "round", "part", "parts", "patterns": [...] }` | the sender's full interest list, in parts of at most 60,000 bytes | `interestFrames`, `interestTable` |
| `{ "op": "interest", "add": [...], "remove": [...] }` | a change to it | `frames`, `interestTable` |
| `{ "op": "sync" }` | send me your full interest list now (with gossip on: this end's view of the receiver's list has not matched its gossiped digest for two intervals; docs/GOSSIP.md) | `test/fixtures/gossip.json` `peer` |
| `{ "op": "lost" }` | the sender dropped messages meant for this peer (below) | `frames` |
| `{ "op": "bye" }` | an orderly stop: nothing was lost | `frames` |

An unknown `op` is ignored (later versions may add frames); a frame that is not a JSON object with an `op` closes nothing and is ignored.

## Interest: who gets what

Each instance tells every peer the topics and patterns its subscribers hold (a client's subscription, a topic handler's pattern): at once when one is added or removed (a delta), and in full every interval (which repairs anything missed). A full list arriving in parts applies only once every part of its round has arrived; a newer round replaces an incomplete one.

**With gossip on** (docs/GOSSIP.md), the full list is not sent every interval. Each instance's gossip record carries its list's version and digest; a peer whose view of that list does not match the digest for two intervals in a row sends `sync`, and the full list comes back at once. A new connection still starts with the full list. So a mismatch always converges, and a quiet fleet sends no lists at all.

A publish goes:

- **to every peer** when it is on `$gatecast.cluster` (the cluster's `hello`, leadership's and replay's messages), or when replay records it (a string `id`, not `ephemeral`) — so every instance's replay memory stays whole;
- **otherwise only to peers with a matching subscriber** (exact topic, or a pattern with `*` / `**`).

So the peer transport is a **broadcast** transport for replay and the cluster (docs/REPLAY.md), and interest-filtered for everything else. Topics under `$gatecast.` are never reported as interest.

## Backpressure

Each peer has an outbound queue, bounded by `queueMessages` and `queueBytes`. A connection writes while less than 1 MiB is in flight on it; a slow peer lets its queue grow.

- **A full queue drops its oldest messages**, and the next frame sent to that peer is `{ "op": "lost" }`.
- **A message queued for more than 30 seconds** (the peer down or too slow) is dropped the same way.
- **A connection lost without `bye`** may have lost what was in flight.

A `lost` frame, or a connection lost without `bye`, makes the receiving instance's replay memory **not whole** from that moment (docs/REPLAY.md): a resume from before it is answered by another instance, or from Redis, or is a gap — never served with a hole in it. Live delivery continues.

## Metrics

OpenTelemetry instruments, the same name, unit and attributes in both runtimes (`test/conformance/telemetry.conformance.test.ts`):

| Instrument | Kind | Attributes | Counts |
|---|---|---|---|
| `proxy.pubsub.peer.connected` | UpDownCounter | — | peers connected now |
| `proxy.pubsub.peer.messages` | Counter | `direction`: `sent`, `received` | `msg` frames |
| `proxy.pubsub.peer.bytes` | Counter (`By`) | `direction` | their bytes |
| `proxy.pubsub.peer.interest` | UpDownCounter | — | entries in the table of peers' interest |
| `proxy.pubsub.peer.reconnects` | Counter | — | connections made again after one was lost |
| `proxy.pubsub.peer.refused` | Counter | `reason`: `network`, `unauthorized` | connections refused |
| `proxy.pubsub.peer.dropped` | Counter | `reason`: `queue_full`, `expired` | messages dropped from a queue |
| `proxy.replay.remote.requests` | Counter | — | `replay.request`s sent (docs/REPLAY.md) |
| `proxy.replay.remote.answers` | Counter | `direction`: `sent`, `received` | answers |
| `proxy.replay.remote.gaps` | Counter | — | resumes no instance could answer |

With gossip on, `proxy.cluster.gossip.interest` (`outcome`: `sent`, `skipped`) counts the full lists sent and those spared (docs/GOSSIP.md).

## Limits

- **Tens of instances; about a hundred with gossip.** A full mesh: each instance holds a connection, a queue and an interest table per other instance. Without gossip it also sends its full interest list to each every interval, and the cluster's `hello`s cross every connection every interval: the per-interval traffic grows with the square of the fleet. Gossip (docs/GOSSIP.md) removes both — membership costs a few datagrams per instance per period, and a full list goes only to a peer whose view does not match — so the ceiling becomes the mesh itself: n − 1 connections, queues and tables per instance, and (below) every recorded message crossing every connection. The connections stay a full mesh on purpose: recorded messages go everywhere so that any instance can answer a resume.
- **Recorded messages go everywhere.** On a topic replay records, every message reaches every instance whether it has subscribers or not (that is what keeps replay whole). Use `ephemeral` for high-rate traffic nobody resumes (docs/REPLAY.md).
- **At-most-once.** A message dropped from a queue, or in flight on a lost connection, is not sent again; subscribers resuming with replay get it from another instance, or a gap.
- **Discovery is what you give it:** `dns` and `urls`, plus the `hello`s from connected peers, never forwarded. Two instances neither of which names the other stay apart (with `urls`, list every instance on each; with `dns`, one name covers all). With gossip, one seed is enough: membership spreads.
- **One secret per fleet.** Rotating it means a restart of every instance; instances with different secrets refuse each other.
- **Not in the native transport engine.** TypeScript always runs the peer transport itself, whatever `engine.pubsub` says.
