# Topic leadership

For each topic a route names, gatecast picks one subscribed connection as the topic's **leader**: the eligible member that subscribed longest. Every subscriber is told who leads and is told again when that changes, so an app can give one client a job (save the document, run the timer, answer newcomers) without electing anything itself. Off unless a route turns it on. Both runtimes implement this page; `test/fixtures/leadership.json` holds their rules to each other and `test/cross-runtime/leadership.parity.test.ts` holds a mixed fleet to it.

## Turning it on

On a route, by topic glob, as `replay` is set: a TypeScript handler's `leadership` (or `hooks.leadership` in the server options, for the default route), a `gatecast-server` route's `leadership` (same JSON):

```js
leadership: {
  topics: {
    'doc.secret': { eligible: 'all' },   // first match wins
    'doc.*': { graceMs: 5000 },
    'room.**': {},
  },
}
```

| Field | Default | Meaning |
|---|---|---|
| `eligible` | `'writers'` | `'writers'`: members whose `publish` to the topic was allowed when they subscribed. `'all'`: every member. |
| `graceMs` | `0` | how long a leader that disconnects keeps its place (below) |
| `state` | `{ maxBytes: 1048576, keepMs: … }` | parsed and checked, not used yet: leader-held topic state comes later |

- **Globs** are the topic globs of `replay.topics` and topic authorization, with the same matcher: `*` matches within one segment, `**` across segments (`'doc.*'` leads `doc.a`; `'doc.**'` leads `doc.a` and `doc.a.b`; neither leads `doc`).
- **One policy for the gateway:** every route's rules, in the router's precedence (the default route last), form one list; a topic is led under the first glob that matches it.
- **Checked at startup:** an unknown field, a wrong type, a negative `graceMs` or a `maxBytes` that is not a positive whole number refuses to start, naming the route and the glob (`route "docs": leadership.topics["doc.*"].eligible must be "writers" or "all"`).
- **It needs the cluster** (docs/CLUSTER.md). `cluster: 'auto'` (the default) turns the cluster on for any route with `leadership`; `cluster: false` with `leadership` refuses to start.

## Exact topics only

A connection is a member of a topic it subscribed to **exactly**. A pattern subscription (`doc.*`) is never a member, its reply has no `leader`, and it is not told of changes, even when the topic it matches is led. Subscribe to the topic itself to take part.

## Who leads

The members are ordered by when they joined; the leader is the first one that is **eligible** and **live**.

- **Eligible** is decided once, when the member subscribes: with `eligible: 'writers'` the gateway asks the route's `onTopicAuth` (or the cache) whether this connection may `publish` to the topic. No hook allows. Revoking the subscription (`revokeSubscriptions`, a principal's revocation) removes the member, and the next one leads. A change to the publish decision without a revocation changes nothing until the member subscribes again.
- **Live:** connected, or disconnected and still within its grace (below).
- **The term** increases by one every time the leader changes, including to nobody. A subscriber compares terms to know which news is newer; a push with a lower term than one already seen is stale.

Subscribing again to a topic it is already a member of keeps a member's place and updates its eligibility. Unsubscribing gives the place up at once: an orderly leave hands over immediately.

## Grace: keeping a disconnected leader's place

With `graceMs`, a **leader** whose connection closes keeps its place for that long. During the grace it still leads, and nobody is told anything. A new connection with the **same principal** that subscribes to the topic within the grace takes the place back (a new term, since the connection id changed). When the grace runs out, the place is dropped and the next member leads.

- **Keyed by principal only.** The client sends no resume key of its own when it reconnects (only `since`, the replay position), so any connection of the same principal reclaims the place. An anonymous leader (no principal) gets no grace.
- Only the **leader** is held. A member that is not leading leaves at once.
- An unsubscribe or a revocation is never held, whatever `graceMs` says.
- In transport-only mode (below) a held place is reclaimed only through the instance that held it. On another instance the same principal joins as a new member.

## Where membership is kept

| The gateway has | Membership is kept | Who leads is |
|---|---|---|
| the app's Redis (`pubsubConfig.redis` / `gatecast-server`'s `pubsub.redis`, as for replay), whatever the transport | in Redis | the same everywhere, at once |
| a pub-sub transport and no Redis | by the instances themselves, told to each other over the transport | **eventually agreed** (below) |
| neither: one instance | in memory | exact |

The mode is logged at startup: `leadership: 2 topic rules, kept in Redis` (or `by the transport (eventually agreed: docs/LEADERSHIP.md)`, or `in memory (one instance)`).

### Redis

Membership lives in three keys per topic, sharing the `{<topic>}` hash tag so that a Redis Cluster keeps them in one slot:

| Key | Type | Holds |
|---|---|---|
| `<keyPrefix>:lead:{<topic>}:m` | sorted set | connection id → join number |
| `<keyPrefix>:lead:{<topic>}:d` | hash | connection id → `{ c, p?, e, i, j, h? }` (principal, eligible, instance tag, join number, held until) |
| `<keyPrefix>:lead:{<topic>}:s` | hash | `seq` (the last join number), `term`, `leader` |

`<keyPrefix>` follows replay's convention (default `proxy:connections`). Every `join`, `leave` and `reap` keeps the keys for 10 more minutes; since each instance with members reaps every 5 seconds, they live as long as the topic has members.

- **Changed only by one Lua script**, `leadership.lua`, that both runtimes load (Rust embeds it from `gatecast-core`; the npm package ships it as `dist/leadership.lua`). Its steps are `join`, `leave`, `reap`, `read` and `instances`; each runs atomically, so the join numbers (from the topic's counter, never a clock) and the term are exact, and every instance sees the same leader at the same moment.
- **Telling the others:** a step that changed the leader makes its instance publish `{ op: 'leader', from, topic, term, leader? }` on `$gatecast.cluster`; each instance pushes it to its own subscribers.
- **An instance that crashes** leaves its members behind. Every instance keeps a lease while it runs (`<keyPrefix>:inst:<tag>`, refreshed every 5 s, expiring after 15 s, docs/CLUSTER.md), and every 5 s each instance with members in a topic asks the script which instances hold members there, checks their leases, and reaps the members of those whose lease is gone. A crashed instance's leader hands over within about 15 to 20 seconds.
- **When Redis fails** (each step is bounded at one second, then Redis is left alone for 30 seconds), the steps are skipped: a subscribe is answered from what the instance last knew, and a join, leave or reap made meanwhile is not recorded. Leadership is right again once Redis is back and the members subscribe again; a member that subscribed while Redis was down is not a member until then.

### Transport-only: "eventually agreed"

Without Redis there is no shared store. Each instance keeps its own members and tells the others:

- **Every 5 seconds, and on every change,** each instance publishes `{ op: 'members', from, full, topics: { <topic>: { members: [{ c, p?, e, j, h? }], term } } }` on `$gatecast.cluster`. `full` messages list every topic the instance has members in; the others replace what they knew of that instance with it.
- **Order** is by subscribe time (the subscribing instance's clock, in milliseconds), then instance tag, then connection id. With no shared counter, clocks are all there is to compare.
- **An instance not heard from for 15 seconds** is dropped with all its members, and whoever is next leads. A crashed instance's leader hands over within about 15 seconds; an orderly stop sends its members' leaves first, so it hands over at once.
- **Each instance works out the leader itself** from its own members and the others' last messages, and tells its own subscribers when its answer changes.
- **The term** is best effort: an instance that sees a new leader takes the highest term it has seen from anyone, plus one. Every instance's terms increase, so a subscriber can still order the pushes it gets; but two instances may number the same change differently, so compare terms only from the instance a client is connected to.

#### Two leaders for a moment

Transport-only leadership is eventually agreed: **for a short window after a change, two instances can disagree on who leads, and two clients can each be told they are the leader.**

When it happens:
- A member joins or leaves on one instance; the others learn of it with the next `members` message, which is sent at once but takes the transport's delivery time to arrive. Until then they still have their old answer.
- Two members on different instances subscribe at nearly the same time, and the instances' clocks disagree by more than the gap between them: each instance can briefly order them differently until both have heard of both.
- A message is lost (most transports are at-most-once): the instances agree again after the next periodic message, within 5 seconds.
- An instance is cut off from the transport without crashing: the others drop its members after 15 seconds and elect someone else, while the cut-off instance's clients still think their leader leads. It lasts as long as the cut.

What it means:
- Each client is told the leader its own instance sees. Until the instances agree, clients connected to different instances can be told different leaders, and both "leaders" may act.
- Every disagreement ends on its own: once the instances have heard from each other, they agree, and every subscriber is pushed the agreed leader.

Use it when acting twice is harmless:
- merging state (a CRDT such as Yjs), where two writers converge;
- idempotent work (refreshing a cache, sending a heartbeat);
- "someone should do this", where an occasional duplicate is fine.

**Use Redis when exactly one leader matters** (a single writer, a lock, anything that must not happen twice). With Redis, the leader is decided atomically in one place and there is no such window.

Also note:
- A `members` message lists every member of every topic an instance has, so it grows with the members. Transports cap message sizes (Postgres `NOTIFY` at 8 KB, SNS at 256 KB): with many members per instance, use Redis.

## The wire

The subscribe reply for a topic a rule leads carries `leader`, top level, `null` when nobody leads:

```json
{ "topic": "doc.1", "action": "subscribed", "_ref": "s1",
  "leader": { "connectionId": "c-…", "principal": "user-7", "term": 3, "you": false } }
```

- `principal` is left out for an anonymous leader.
- `you` is true on the leader's own connection.
- A topic no rule leads, or a pattern, has no `leader` in its reply, as before.

A change is pushed to the topic's exact subscribers on every instance:

```json
{ "topic": "doc.1", "action": "leader", "leader": { "connectionId": "c-…", "term": 4, "you": true } }
{ "topic": "doc.1", "action": "leader", "leader": null }
```

`action: "leader"` marks it as gatecast's own frame, as `revoked` does: a frame with a topic and no action would read as a message on the topic. The connection whose subscribe caused the change learns of it from its reply, not from a push.

## On the server

| | TypeScript | Rust |
|---|---|---|
| Who leads a topic | `await gateway.leader(topic)` (`startServer`'s result, `createServer`'s `Gatecast`): `{ connectionId, principal?, term }` or `null` (nobody, or no rule leads it) | `ControlPlane::leader(topic).await` → `Option<TopicLeader>` |
| Changes | `gateway.on('leader', ({ topic, leader, previous }) => …)`, returns an unsubscribe function | `ControlPlane::leader_changes()`: a `tokio::sync::broadcast::Receiver<LeaderChange>` |
| The rules (pure, held to the fixture) | `leadershipRules`, `leadershipRuleFor`, `pickLeader`, `graceHold`, `boardJoin`/`boardLeave`/`boardReap`/`boardRead`, `leadershipKeys`, `wireLeader` | `gatecast_core::leadership`: `LeadershipRules`, `leadership_rules`, `rule_for`, `pick_leader`, `grace_hold`, `Board`, `redis_keys`, `wire_leader`, `LEADERSHIP_LUA` |
| The runtime | `Leadership` (`leadership.ts`) | `gatecast_proxy::leadership::Leadership`; `ControlPlane::set_leadership` |

- In Redis mode `leader(topic)` reads Redis; otherwise it answers from the instance's own view.
- A change event fires on **every instance that sees it**, each for its own view: with three instances, a handover fires three events, one per instance. Handle it on one instance (or make the handler idempotent) when it must run once.

A Rust embedder that runs its own `ControlPlane` (rather than `gatecast-server`) builds the rules with `LeadershipRules::from_routes(routes)`, enables the cluster, then calls `Leadership::new(&plane, rules, cluster, redis)`, `plane.set_leadership(…)` and `leadership.start()`; on shutdown, `leadership.stop().await` before `cluster.stop().await`.

## Timing

The 5-second interval and the 15-second lease are the cluster's (docs/CLUSTER.md). `clusterTiming: { intervalMs, leaseMs }` (TypeScript `startServer`, `gatecast-server`'s `"clusterTiming"`) changes both. It is meant for tests; in production keep the defaults, and the same values on every instance.
