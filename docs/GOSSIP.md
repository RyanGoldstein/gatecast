# Gossip: cluster membership over UDP

With gossip on, instances of one gateway find each other and notice failures by gossiping over unicast UDP, SWIM-style. This replaces the cluster's `hello` broadcast (docs/CLUSTER.md). With `hello`, every instance sends to every other instance every interval, so traffic grows with the square of the fleet. With gossip, each instance sends a few small datagrams per period whatever the fleet's size, and one seed address is enough to join.

What gossip learns feeds the cluster's registry, which is where pod-addressed URLs are routed. With the peer transport (docs/PEER-TRANSPORT.md), it also tells the transport whom to dial and what each peer's interest list should be.

Both runtimes implement this page:

- `packages/gatecast/test/fixtures/gossip.json` holds their rules to each other: the codec byte for byte with every reject, and SWIM sequences step by step with an injected clock and random source.
- `test/gossip.test.ts` and `crates/gatecast-proxy/tests/gossip.rs` run a fleet on loopback.
- `test/cross-runtime/gossip.parity.test.ts` runs a mixed TypeScript and Rust fleet.

## Turning it on

Gossip is off unless configured. It needs the cluster:

- Under `cluster: 'auto'` (the default), configuring gossip turns the cluster on.
- With `cluster: false`, startup is refused: `startServer` throws `gossip needs the cluster (docs/GOSSIP.md): remove` `` `cluster: false` ``, and `gatecast-server` exits 2.

| Where | Configure it |
|---|---|
| TypeScript `startServer` | `gossip: { port, seeds, secret, cidrs, intervalMs }` (`GossipConfig`) |
| `gatecast-server` config file | `"gossip": { "port", "seeds", "secret", "cidrs", "intervalMs" }` (unknown keys refused) |
| `gatecast-server` environment | `GOSSIP_*` below; setting any one of them turns gossip on |
| Rust library | `Cluster::enable_gossip(settings)` before `Cluster::start()` (`gatecast_core::gossip::{GossipConfig, resolve_gossip}`) |

| Field | Environment | Default | Meaning |
|---|---|---|---|
| `seeds` | `GOSSIP_SEEDS` | **required** | Where to join. Either `host[:port]` entries (a list, or one comma-separated string) or a DNS name that resolves to every instance, such as a Kubernetes headless Service. A missing port means `port`. IPv4 addresses and DNS names only. Seeds are resolved at start and again every 30 periods. An instance may be its own seed. |
| `port` | `GOSSIP_PORT` | `7946` | The UDP port, the same on every instance. `0` picks a free port; such an instance can join but cannot be a seed. |
| `secret` | `GOSSIP_SECRET` | the peer transport's `secret` | The fleet secret every datagram is signed with, at least 16 characters. It is required: without it the server refuses to start. |
| `cidrs` | `GOSSIP_CIDRS` | the internal networks | The networks datagrams are accepted from: CIDRs, comma-separated, or `private` for loopback and RFC 1918. The default is `authConfig.internal.cidrs` / `INTERNAL_CIDRS` / `provenance.internalCidrs`. If the list is empty, startup is refused. |
| `intervalMs` | `GOSSIP_INTERVAL_MS` | `1000` | The protocol period. Use the same value on every instance. |

A configuration that cannot run fails startup, never the first datagram. That includes a socket that cannot bind, for example a port already in use. At start, an instance logs `gossip: on (udp/<port>, <n> seeds, every <ms> ms)`. Without `callbackBaseUrl` it warns that other instances know it but cannot reach it.

```ts
await startServer({
  pubsub: 'peer',
  pubsubConfig: { peer: { secret: process.env.PEER_SECRET } }, // no dns or urls needed: gossip finds the others
  gossip: { seeds: 'gatecast-peers.app.svc' },                 // a headless Service; port 7946; the peer secret
  callbackBaseUrl: `http://${podIp}:8081`,
  authConfig: { internal: { cidrs: 'private' } },
});
```

### Deploying it

- **Open the UDP port between instances.** That means a `containerPort` with `protocol: UDP` in Kubernetes, plus any network policy or security group rule that lets instances reach each other on it. Only instances need to reach it, never clients.
- **Multicast is not needed.** Every datagram is unicast to one address.
- **IPv4 only.** The socket binds `0.0.0.0`; IPv6 seeds are refused.
- For seeds, a headless Service name is the simplest choice: it always resolves to the instances that are up, this one included.

## What gossip does

Each instance keeps a list of members: a **record** per other instance, plus its own record.

| Key | Meaning |
|---|---|
| `i` | the instance's tag (docs/CLUSTER.md) |
| `b` | its `callbackBaseUrl` (absent without one) |
| `a` | its gossip address, `ip:port`. An instance leaves it out of its own record, and the receiver takes the datagram's source address instead. |
| `n` | its incarnation: only the instance itself raises it |
| `st` | `alive`, `suspect`, `dead` or `left` |
| `v`, `h` | its interest list's version and digest (below) |

**Each period:**

1. The instance probes one member with a `ping`. Members are taken in a shuffled round-robin, so each member is probed once per round. A member learned during a round goes to a random place in what is left of it.
2. If no `ack` has come after half a period, it sends a `ping-req` to up to **k = 3** other members, asking each of them to ping the member on its behalf and relay the `ack`.
3. If still nothing has come by the end of the period, the member becomes **suspect**.

A suspect member becomes **dead** after the **suspicion timeout**: 4 × scale periods. The scale is the number of decimal digits in the count of live members, this instance included: 1 up to 9, 2 up to 99, 3 up to 999. At the defaults that is 4 s for fewer than 10 instances and 8 s for fewer than 100. A dead member, or one that left, is remembered for 30 periods and then forgotten.

**Refuting.** Only an instance speaks for itself. When it hears a record about itself that would override its own (a suspicion, a death, or an older life at a higher incarnation), it refutes that record by setting its incarnation to the heard one plus one. The record that wins, in both runtimes (`gossipOverrides` / `gossip_overrides`):

- a higher incarnation;
- at the same incarnation, a higher rank: `alive` < `suspect` < `dead` = `left`;
- between two `alive` records at the same incarnation, a higher interest version.

**Spreading changes.** Each change to a record is piggybacked on the datagrams the instance sends anyway (pings, acks, ping-reqs), least-sent first, as many as fit. Each change is sent 4 × scale times (λ·log n). There are at most 64 records per datagram.

**Joining and anti-entropy:**

- While an instance knows no live member, it sends a `sync` to up to 3 of its seeds every period.
- Once it knows some, it sends a `sync` every 30 periods to a random seed, or to a random member if it has no seeds.
- An instance that receives a `sync` answers with `members`: its members in pages, in tag order. Each page fits the request's size, and a cursor `c` says where to ask next.

**Leaving.** An orderly stop tells every live member directly with a `leave` datagram carrying the record `left`. The member is then forgotten without being suspected. Both servers leave after the drain and before they exit. A crash sends nothing: the member is suspected and then found dead.

**What it feeds:**

- **The cluster registry.** Every live member is heard every period, and a dead, departed or forgotten one is removed from the registry at once. With gossip on, the transport carries no `hello`, so an instance is known even with no transport at all. The Redis lease (docs/CLUSTER.md) stays as it was.
- **The peer transport.** It dials every live member's `b`, for as long as gossip keeps naming it (a `hello`'s lease), in addition to `dns` and `urls`, which become optional.

Logs, with the same text in both runtimes:

- `gossip: <tag> joined (<base>)` or `(no callbackBaseUrl)`
- `gossip: <tag> is suspect`, `is dead`, `is alive again`, `left`
- `gossip: refuted a suspicion of this instance (incarnation <n>)`

## Interest digests and the peer transport

Without gossip, the peer transport sends its full interest list to every peer every interval, to repair any change a peer missed. With gossip, each instance's own record carries its interest list's:

- **version** `v`: one more for every local change;
- **digest** `h`: 16 hex characters, the first 8 bytes of SHA-256 over the JSON array of its patterns, deduplicated and sorted by their UTF-8 bytes (`interestHash` / `interest_hash`).

The peer transport then works like this:

- **Deltas still go at once,** as before.
- **Full lists are no longer sent every interval.** Each interval a WebSocket ping keeps the connection from idling out. This is counted as `skipped` under `proxy.cluster.gossip.interest`.
- **Each interval, an instance compares** the digest it computes over its view of a peer's list with the digest that peer gossips. After two mismatching intervals in a row, it sends the peer `{ "op": "sync" }`. The peer answers at once with its full list, counted as `sent`. Two intervals, rather than one, leave room for a delta still on its way. A mismatch therefore always converges: either the delta arrives or the full list does.
- **A new connection** still starts with the full list, counted as `sent`.

## The datagram

```
"GCG1"  HMAC-SHA256(secret, "GCG1" ‖ body)  body
4 bytes           32 bytes                  UTF-8 JSON, then spaces (padding)
```

A datagram is at most **1,150 bytes**, under any path MTU an internal network has. The body's keys, in this order:

| Key | Meaning |
|---|---|
| `k` | kind: `ping`, `ack`, `ping-req`, `sync`, `members` or `leave` |
| `f` | the sender's tag |
| `s` | the sender's sequence number, one more per datagram. It starts at the start time in ms × 1000, so a restarted instance continues above its earlier life. |
| `t` | the sender's clock, ms since the epoch |
| `p` | a probe id (`ping`, `ack`, `ping-req`) |
| `x` | the member to probe (`ping-req`) |
| `c` | a page cursor (`sync`, `members`) |
| `me` | the sender's own record, with no `a` |
| `m` | piggybacked records, each with its `a` |

Record keys are in the order `i`, `b`, `a`, `n`, `st`, `v`, `h`. Unknown keys are ignored. A body that breaks a rule is `malformed`: a wrong type, a kind missing a field it needs, a tag that is not a tag, a `me` naming someone other than `f`, more than 64 records, a base that is not `http(s)://`, an address that is not `IPv4:port`, or a hash that is not 16 hex characters.

## Security and limits

Nobody outside the fleet can join it, inject members, or use it to flood a third party.

- **Every datagram is signed** with the fleet secret, and checked before anything is read, in this order:
  1. the source network (`cidrs`);
  2. the size (at most 1,150 bytes);
  3. the magic;
  4. the signature (compared in constant time);
  5. the UTF-8 and the JSON;
  6. the timestamp: more than **30 s** from this instance's clock is `stale`;
  7. the sequence number: each sender's last **64** are remembered, in an LRU of 4,096 senders, and one seen before, or older than those 64, is a `replay`.
- **A datagram that fails a check is dropped and counted** under `proxy.cluster.gossip.dropped` with its `reason`: `network`, `oversize`, `malformed`, `signature`, `stale` or `replay`. It is never answered.
- **No answer is larger than what it answers:** an `ack`, a `members` page, a relayed `ping` and a relayed `ack` are each budgeted to the bytes of the datagram that asked. So a requester pads its `ping`, `ping-req` and `sync` to 1,150 bytes to leave the answer room. Gossip cannot amplify.
- **A `ping-req` is only relayed to a live member gossip already knows,** never to an address taken from the request.
- **Only an instance speaks for itself:** a record claiming this instance's tag is never stored, only refuted.
- **One secret per fleet.** Rotating it means restarting every instance; instances with different secrets drop each other's datagrams as `signature`.
- **Clocks** must agree within 30 s.

## Defaults

| | Value |
|---|---|
| Protocol period | 1,000 ms (`intervalMs`) |
| Direct probe wait, then indirect | half a period |
| Indirect probes (k) | 3 |
| Suspicion timeout | 4 × scale periods (scale = decimal digits of the live count) |
| Piggyback retransmits (λ·log n) | 4 × scale |
| Records per datagram | at most 64 |
| Dead or departed members kept | 30 periods |
| Anti-entropy sync | every 30 periods; every period while alone (up to 3 seeds) |
| Seeds resolved again | every 30 periods |
| Datagram size | at most 1,150 bytes |
| Timestamp window | ±30 s |
| Replay window | 64 sequence numbers per sender, 4,096 senders |

## Metrics

OpenTelemetry instruments, with the same name, unit and attributes in both runtimes (`test/conformance/telemetry.conformance.test.ts`):

| Instrument | Kind | Attributes | Counts |
|---|---|---|---|
| `proxy.cluster.gossip.datagrams` | Counter | `direction`: `sent`, `received`; `kind` | datagrams (only those that passed the checks count as received) |
| `proxy.cluster.gossip.dropped` | Counter | `reason`: `network`, `oversize`, `malformed`, `signature`, `stale`, `replay` | datagrams dropped |
| `proxy.cluster.gossip.members` | UpDownCounter | `state`: `alive`, `suspect`, `dead`, `left` | members known now, this instance counted `alive` |
| `proxy.cluster.gossip.suspicions` | Counter | — | members this instance came to see as suspect |
| `proxy.cluster.gossip.deaths` | Counter | — | members this instance came to see as dead |
| `proxy.cluster.gossip.refutations` | Counter | — | suspicions of this instance refuted |
| `proxy.cluster.gossip.interest` | Counter | `outcome`: `sent`, `skipped` | peer-transport full interest lists sent, and those spared because digests carried them |

## In code

| | TypeScript | Rust |
|---|---|---|
| Rules (pure, held to the fixture) | `gossip-rules.ts`: `resolveGossip`, `gossipConfigError`, `gossipSeeds`, `encodeGossip`, `decodeGossip`, `GossipInbox`, `GossipReplayGuard`, `gossipOverrides`, `interestHash`, `GossipMachine`, the `GOSSIP_*` constants | `gatecast_core::gossip`: the same, snake_case |
| Runtime | `gossip.ts`: `Gossip` (a `dgram` socket), owned by `Cluster` (`cluster.gossip`, `bindGossip()`, `announced`) | `gatecast_proxy::gossip::Gossip` (a tokio `UdpSocket`), owned by `Cluster` (`enable_gossip`, `gossip()`, `announced()`) |
| The peer transport's side | `PeerTransport.discovered`, `interestDigest`, `peerDigest`, `useGossip`; the `sync` frame (`SYNC_FRAME`, `peerWantsSync`) | `PeerHandle::{discovered, interest_digest, peer_digest, use_gossip}`; `gatecast_core::peer::{SYNC_FRAME, peer_wants_sync}` |
