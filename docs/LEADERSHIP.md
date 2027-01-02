# Topic leadership

For each topic a route names, gatecast picks one subscribed connection as the topic's **leader**: the eligible member that subscribed longest. Every subscriber is told who leads and is told again when that changes, so an app can give one client a job (save the document, run the timer, answer newcomers) without electing anything itself. A topic can also have a **state** that only its leader sets and that every newcomer receives first, then the messages after it (below). Off unless a route turns it on. Both runtimes implement this page; `test/fixtures/leadership.json` holds their rules to each other and `test/cross-runtime/leadership.parity.test.ts` holds a mixed fleet to it.

## Turning it on

On a route, by topic glob, as `replay` is set: a TypeScript handler's `leadership` (or `hooks.leadership` in the server options, for the default route), a `gatecast-server` route's `leadership` (same JSON):

```js
leadership: {
  topics: {
    'doc.secret': { eligible: 'all' },   // first match wins
    'doc.*': { graceMs: 5000, state: { maxBytes: 262144, keepMs: 604800000 } },
    'room.**': {},
  },
}
```

| Field | Default | Meaning |
|---|---|---|
| `eligible` | `'writers'` | `'writers'`: members whose `publish` to the topic was allowed when they subscribed. `'all'`: every member. |
| `graceMs` | `0` | how long a leader that disconnects keeps its place (below) |
| `state` | none | the topic has a leader-held state (below). `true` or `{}` for the defaults; `{ maxBytes, keepMs }` |
| `state.maxBytes` | `1048576` (1 MiB) | the largest state, in bytes (decoded) |
| `state.keepMs` | `0` | how long the state is kept after the last member leaves; `0` drops it with the last member |

- **Globs** are the topic globs of `replay.topics` and topic authorization, with the same matcher: `*` matches within one segment, `**` across segments (`'doc.*'` leads `doc.a`; `'doc.**'` leads `doc.a` and `doc.a.b`; neither leads `doc`).
- **One policy for the gateway:** every route's rules, in the router's precedence (the default route last), form one list; a topic is led under the first glob that matches it.
- **Checked at startup:** an unknown field, a wrong type, a negative `graceMs` or `keepMs`, or a `maxBytes` that is not a positive whole number refuses to start, naming the route and the glob (`route "docs": leadership.topics["doc.*"].eligible must be "writers" or "all"`).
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

## Topic state

With `state` on its rule, a topic has one **state**: bytes its leader sets, naming the replay id of the last message they include (`covers`). A subscriber that joins fresh receives the state, then the recorded messages after `covers`, then live messages, so a newcomer catches up from a snapshot and not from the whole history. gatecast never reads the bytes.

### Setting it

The leader sends, on its socket (or an SSE client on its message URL, as JSON):

```json
{ "topic": "doc.1", "action": "state", "dataBase64": "AQID", "covers": "lz3k…-1-a1b2c3", "term": 3, "_ref": "st" }
```

- `covers` is the replay id of the last message the state includes. The publish ack carries the id of the message just published, `{ "action": "published", "data": { "recipients": 2, "id": "lz3k…" } }` (both runtimes, when replay recorded it), so the leader can name its own last publish. `covers` is not checked: an id replay does not know is a gap for the joiner (below). `""` means the state holds nothing yet: a joiner is sent everything replay still holds for the topic after it (below).
- `term` is the term of the leadership the sender was told it holds. The set is **fenced**: it succeeds only for the current leader naming the current term, so a leader that has just lost its place cannot overwrite its successor's state. With Redis the check is made by the Lua script, atomically with the write.
- The answers:

```json
{ "topic": "doc.1", "action": "state", "_ref": "st", "ok": true }
{ "topic": "doc.1", "action": "error", "_ref": "st", "error": "not_leader", "leader": { "connectionId": "c-…", "term": 4, "you": false } }
{ "topic": "doc.1", "action": "error", "_ref": "st", "error": "too_large" }
{ "topic": "doc.1", "action": "error", "_ref": "st", "error": "invalid" }
```

  `not_leader` carries who leads now (`null` when nobody does); `too_large` is a state over `maxBytes` (decoded); `invalid` is a frame without base64 `dataBase64`, string `covers` and a whole-number `term`.
- On a topic **without** `state` in its rule, `{ action: "state" }` is not intercepted: it is an ordinary publish, as before this feature.
- **No new authorization.** Being the leader is the permission: with `eligible: 'writers'`, that means the route allowed this connection to publish to the topic when it subscribed.

### Large states: the upload POST

A state bigger than the socket's frame limit is POSTed as raw bytes to the connection's own **message URL** (the `messageUrl` of its greeting, `{prefix}/message/{connectionId}`, or its pod-addressed form `{prefix}/i/{tag}/message/{connectionId}`, which any pod forwards to the one holding the connection: docs/CLUSTER.md):

```
POST {messageUrl}
Content-Type: application/octet-stream
Gatecast-Topic: doc.1
Gatecast-Covers: lz3k…-1-a1b2c3
Gatecast-Term: 3

<bytes>
```

- It is authorized as every message POST: the route's auth on this request, `limits.rate` on messages and `onRequest`. `onMessage` does not run: the body is not a message.
- The body is capped at the topic's `maxBytes`, not the 1 MiB control-body cap; a body over it is refused before authorization, as every oversized control body is.
- The answer is the socket answer above (without `_ref`), with the status: `200` ok, `409` `not_leader`, `413` `too_large`, `400` `invalid` (a missing `Gatecast-Covers`, a `Gatecast-Term` that is not a whole number, or a topic without `state`), `404` an unknown connection. `Gatecast-Topic` is used as sent (no percent-decoding).
- A POST is told apart from a JSON message POST only by `Content-Type: application/octet-stream` together with `Gatecast-Topic`; anything else on the message URL is a message, as before.

### Joining

A subscriber that subscribes to a topic with state **with no `since`, or whose resume is a gap**, is sent, before the subscribe reply:

1. `{ "topic": "doc.1", "action": "state", "state": { "dataBase64": "AQID", "covers": "lz3k…", "term": 3 }, "$gatecast": true }`;
2. the recorded messages after `covers`, as a resume sends them;
3. live messages: those published while 1 and 2 were prepared first (below), then the reply, `{ "action": "subscribed", "data": { "replayed": 2 }, "leader": … }`, and the rest as they come.

- **Nothing overtakes the state, nothing comes twice.** The joiner is subscribed before its state is read, so nothing published meanwhile is missed; while the state and the replay after it are prepared (a Redis read can take milliseconds), the live messages for it on that topic are **held** in a queue of its own and sent after the replay. Those the state or the replay already carries are dropped: by replay id, everything in the queue up to the last one the replay sent or the state covers, since it was recorded before the replay was read. A message with no replay id (the topic is not recorded) is always sent.
- **The queue is bounded** by replay's `maxMessages` for the topic (1000 when replay does not record it). Past that, what it held is dropped, holding goes on from the next message, and the reply says `"gap": true`: the joiner has the state, possibly some replay, then live messages from where the queue was cut. So many messages within one join also outrun replay's own window, which is a gap anyway.

- **`covers` trimmed from replay** (or a route without replay): the state is followed by no messages and the reply says `{ "replayed": 0, "gap": true }`. The joiner **waits** for the next state (below). Set the state more often than replay's retention.
- **An empty `covers`** (`""`: the state holds nothing yet): the state is followed by **every** message replay still holds for the topic, oldest first, and the reply counts them (`{ "replayed": 2 }`). It is a gap (`{ "replayed": 0, "gap": true }`, and the joiner waits) only when older messages were already trimmed, by `maxMessages` or `maxAgeMs`, or replay cannot say: a route without replay, a directed transport without Redis (its memory is never whole), or an instance that learned it missed messages since it started (docs/REPLAY.md). With Redis, a topic whose list is full counts as trimmed. ⚠ Without Redis, an instance knows only what it has received since it started: messages published before that are not in its memory, and it cannot tell that they existed. Fixture: `test/fixtures/leadership.json` `afterCovers` (`replayAfterCovers` in TypeScript, `gatecast_core::replay::replay_after_covers` in Rust).
- **No state yet:** the joiner is sent `{ "topic": "doc.1", "action": "state", "state": null, "$gatecast": true }`, then whatever its resume gives. It **waits** for the next state.
- **Waiting.** On a topic with state, a subscriber waits when it was sent `state: null`, or when its subscribe reply says `"gap": true`, whether or not it was sent a state: `covers` trimmed from replay, more live messages held than the queue keeps (above), or an exact resume whose held queue overflowed. What it has is incomplete. The next state the leader sets is pushed to it once, `{ "topic": "doc.1", "action": "state", "state": { … } }`, and the leader is asked for one (`stateWanted`, below). Until then it reconciles from live messages. Subscribers that are not waiting are not sent later states; they follow live messages.
  - Transport-only, the subscriber's instance gets the next state as it gets any (`state.changed`, then a `state.request` to the instance holding it, below).
- **An exact resume** (`since` replay knows) is sent no state: the messages after `since` are all it needs. It waits only if its reply says `"gap": true` (its held queue overflowed).
- **Use replay with state.** On a route without replay, a state can never be followed by the messages after it, so every joiner's reply says `"gap": true` and every joiner waits. The leader is then asked for a new state at most once per state it sets: after each set, the first joiner to arrive asks again, and joiners until the next set share that ask. So the leader sets about once per set-then-join cycle, bounded by how often subscribers join. With replay keeping more than the leader's set interval, joiners get the state and the messages after it, and nobody waits.
- The state frame says `action: "state"` for the reason `leader` frames do: a frame with a topic and no action would read as a message on the topic.

### Asking the leader: `stateWanted`

When a subscriber is waiting (`state: null`, or a state followed by a gap) and someone else leads, the leader's connection is sent:

```json
{ "topic": "doc.1", "action": "stateWanted", "stateWanted": true, "$gatecast": true }
```

It should set the state now, as it does on its timer. It is sent at most **once per topic per term** until a state is set: more waiting subscribers do not send it again, and a new leader is asked when subscribers are still waiting. A joiner that is itself the leader is not asked. An instance keeping a copy of the state still asks: a joiner after a gap needs a newer one. When the leader is on another instance, the waiting instance publishes `{ op: 'state.wanted', from, subject, leader }` (`subject`: the topic) on `$gatecast.cluster` and the leader's instance sends the frame.

### Where the state is kept

| Leadership kept | The state is kept | A joiner elsewhere gets |
|---|---|---|
| in Redis | in Redis, `<keyPrefix>:lead:{<topic>}:t` (below), and in memory on the leader's instance | the state, read from Redis |
| in memory (one instance) | in memory | the state |
| by the transport | in memory on the leader's instance, and a copy on each instance that fetched it | the state, moved from the instance holding it (below); `state: null` and waits when none answers within 2 s |

Each set publishes `{ op: 'state.changed', from, subject, term, covers }` on `$gatecast.cluster`: instances drop an older copy, and subscribers waiting there are sent the new state (read from Redis, or, transport-only, fetched as below).

A cluster message about one topic names it in `subject`, not `topic`: a directed transport (Elasticsearch) delivers a cluster message with its `topic` set to `$gatecast.cluster`, which would overwrite a field of that name.

### Moving the state without Redis: `state.request`

Transport-only, an instance with no copy of a topic's state asks for it when a subscriber joins (or when `gateway.topicState` is called):

1. **The request.** It publishes `{ op: 'state.request', from, subject, requestId, replyUrl }` on `$gatecast.cluster`. `replyUrl` is its own cluster callback URL (the pseudo-connection `cluster:<instanceId>`, signed, in its pod-addressed form, docs/CLUSTER.md); `requestId` is 128 random bits, base64url. Joiners of one topic on one instance share one request: any number of joiners, one request, one answer.
2. **The answer.** Every instance holding a copy (the leader's, one keeping it for `keepMs`, or one that fetched it earlier) POSTs the raw bytes to `replyUrl`: `Content-Type: application/octet-stream`, `Gatecast-Covers`, `Gatecast-Term` and `Gatecast-Request: <requestId>`. No base64, no transport size limit; the receiver reads at most the topic's `maxBytes` (413 past it). Instances without a copy ignore the request. It posts only to a `replyUrl` under the base the asker announced (its `hello`), so a forged request cannot make it post a state anywhere else.
3. **The check.** The asker checks the callback's signature (403), then the request id: it must be one it sent, for this topic, still within its wait. An id is used by the first answer that names it, so a second answer, a late one or one naming any other id is refused (404) and its bytes discarded.
4. **Delivery.** The joiners get the state, then the replay after `covers`, then live messages (held meanwhile, as for any join, above). The asker keeps the copy, under the same rules as the leader's (`keepMs` after the last member leaves), and serves later joiners from it without asking. A `state.changed` naming its term or a newer one (a new set) drops it; the next joiner asks again.
5. **No answer within 2 s** (nobody holds a copy, or the holder crashed): the joiners get `state: null`, then replay and live messages, and wait for the next state, which reaches them as soon as the leader sets one (the `state.changed` makes their instance fetch it). The request id is gone with the wait, so an answer after it is discarded.

- **No request when nobody else could answer:** a topic with no members on any other instance and `keepMs: 0` has no state anywhere, so the joiner gets `state: null` at once rather than after 2 s.
- **With Redis** the state is read from Redis and nothing is requested; the transfer is only for transport-only mode.
- A state larger than the route's `messaging.byReference.minBytes` reaches the joiner by reference (docs/BY-REFERENCE.md), in the state frame's place.
- In the window where two instances each think a different member leads (below), each holder answers with its own copy; the asker takes the first.

### After the last member leaves: `keepMs`

- `keepMs: 0` (the default): the state is dropped with the last member.
- `keepMs > 0`: the state is kept for that long after the last member leaves. The first member to join within it receives the kept state (and leads, being the only member); the countdown stops while there are members and starts again from the next last leave.
- **In memory** a timer drops it; a restart loses it.
- **With Redis** the state key's expiry is the countdown: while the topic has members the key lives as long as the membership keys (10 minutes, refreshed by every step and by the 5-second sweep, or `keepMs` if longer); after the last leave it expires `keepMs` later. The `:s` key (the term) is kept at least as long, so the term keeps rising across the gap.
- **Transport-only**: the leader's instance keeps its copy for `keepMs` after the topic's last member anywhere leaves.

## Where membership is kept

| The gateway has | Membership is kept | Who leads is |
|---|---|---|
| the app's Redis (`pubsubConfig.redis` / `gatecast-server`'s `pubsub.redis`, as for replay), whatever the transport | in Redis | the same everywhere, at once |
| a pub-sub transport and no Redis — a broker's, or the peer transport with no broker at all (docs/PEER-TRANSPORT.md) | by the instances themselves, told to each other over the transport | **eventually agreed** (below) |
| neither: one instance | in memory | exact |

The mode is logged at startup: `leadership: 2 topic rules, kept in Redis` (or `by the transport (eventually agreed: docs/LEADERSHIP.md)`, or `in memory (one instance)`).

### Redis

Membership (and a topic's state) lives in four keys per topic, sharing the `{<topic>}` hash tag so that a Redis Cluster keeps them in one slot:

| Key | Type | Holds |
|---|---|---|
| `<keyPrefix>:lead:{<topic>}:m` | sorted set | connection id → join number |
| `<keyPrefix>:lead:{<topic>}:d` | hash | connection id → `{ c, p?, e, i, j, h? }` (principal, eligible, instance tag, join number, held until) |
| `<keyPrefix>:lead:{<topic>}:s` | hash | `seq` (the last join number), `term`, `leader` |
| `<keyPrefix>:lead:{<topic>}:t` | hash | the topic state: `data` (base64), `covers`, `term`, `keep` (`keepMs`), `until` (when a kept state runs out) |

`<keyPrefix>` follows replay's convention (default `proxy:connections`). Every `join`, `leave` and `reap` keeps the keys for 10 more minutes; since each instance with members reaps every 5 seconds, they live as long as the topic has members.

- **Changed only by one Lua script**, `leadership.lua`, that both runtimes load (Rust embeds it from `gatecast-core`; the npm package ships it as `dist/leadership.lua`). Its steps are `join`, `leave`, `reap`, `read`, `instances`, `state` (a fenced set) and `getstate`; each runs atomically, so the join numbers (from the topic's counter, never a clock) and the term are exact, and every instance sees the same leader at the same moment.
- **Telling the others:** a step that changed the leader makes its instance publish `{ op: 'leader', from, subject, term, leader? }` (`subject`: the topic) on `$gatecast.cluster`; each instance pushes it to its own subscribers.
- **An instance that crashes** leaves its members behind. Every instance keeps a lease while it runs (`<keyPrefix>:inst:<tag>`, refreshed every 5 s, expiring after 15 s, docs/CLUSTER.md), and every 5 s each instance with members in a topic asks the script which instances hold members there, checks their leases, and reaps the members of those whose lease is gone. A crashed instance's leader hands over within about 15 to 20 seconds.
- **When Redis fails** (each step is bounded at one second, then Redis is left alone for 30 seconds), the steps are skipped: a subscribe is answered from what the instance last knew, and a join, leave or reap made meanwhile is not recorded. Leadership is right again once Redis is back and the members subscribe again; a member that subscribed while Redis was down is not a member until then.

### Transport-only: "eventually agreed"

Without Redis there is no shared store. Each instance keeps its own members and tells the others, over whichever transport runs — the peer transport included, which sends every `$gatecast.cluster` message to every connected instance (docs/PEER-TRANSPORT.md), so a fleet needs no Redis and no broker for leadership and the topic state (`state.request`, above):

- **Every 5 seconds, and on every change,** each instance publishes `{ op: 'members', from, full, topics: { <topic>: { members: [{ c, p?, e, j, h? }], term } } }` on `$gatecast.cluster`. `full` messages list every topic the instance has members in; the others replace what they knew of that instance with it.
- **In parts of at most 6,000 bytes:** a list that would be bigger goes as several messages, `{ op: 'members', from, full, round, part, parts, topics }`, each with whole members (a topic's list may span parts). The others apply a round only once they have all its parts, merged; a newer round from the same instance replaces an incomplete one. A single member bigger than that (a very long principal) goes alone, over the limit.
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
- Member lists are sent in parts of at most 6,000 bytes, under Postgres `NOTIFY`'s 8 KB limit and SNS's 256 KB. A lost part loses its whole round until the next one, 5 seconds later; with many members per instance the lists are many messages every 5 seconds, so prefer Redis there.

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
{ "topic": "doc.1", "action": "leader", "leader": { "connectionId": "c-…", "term": 4, "you": true }, "$gatecast": true }
{ "topic": "doc.1", "action": "leader", "leader": null, "$gatecast": true }
```

`action: "leader"` marks it as a leadership frame, as `revoked` marks its own: a frame with a topic and no action would read as a message on the topic. The connection whose subscribe caused the change learns of it from its reply, not from a push.

### Only the gateway's frames: `$gatecast`

⚠ Every frame the gateway itself makes for a client, `leader`, `state`, `stateWanted`, `presence` (docs/PRESENCE.md), `byRef` (docs/BY-REFERENCE.md), `revoked`, `expired` and a peer-mesh `signal` (docs/PEER-MESH.md), ends with `"$gatecast": true`, and **only the gateway sets that field**. The greeting, the first message on every connection, says so: `{ connectionId, callbackUrl, messageUrl, frames: 1 }`.

- **Every topic message loses it**, at its top level, whoever published it and however: a client's socket publish or message POST, the publish endpoint (and `gatecast/server`'s `messaging.publish`), `gateway.publish` and `createServer`'s `publish`, webhooks, and messages from other instances over the transport. So does what replay records and what a `byRef` GET returns. **It loses the publisher's `_ref` too**: that is the publisher's own reference (the answer to its own publish carries it), never another subscriber's, which would read it as the answer to a call of its own. Subscribers, replay, `onPublish`, topic handlers and the transport never see it; an `echo: true` publisher's own copy carries it, last, so the tab that published knows its own.
- **Every body a backend pushes to a connection loses it**: a callback, a backend's reply to a client message, the publish endpoint's per-subscriber `onResponse` output, and a function backend's `caller().push`. A body that could spell the field (it contains `gatecast` or a `\u` escape) is parsed and written again without it; one the gateway cannot parse is sent as a non-JSON body is, `{ "contentType": "application/json", "data": "<base64>" }`. Any other body goes as it is, byte for byte.
- **The browser client reads a `leader`, `state`, `stateWanted`, `presence` or `byRef` frame only with the field**, and gives anything else to `on('topic')` as a message. Those frames are new in this release, so no gateway sends them unmarked.
- **It reads a `revoked`, `expired` or `signal` frame only with the field when the greeting said `frames: 1`.** An older gateway sends those unmarked (and does not remove the field from what others publish), so a client told nothing reads them as before: a new client on an older gateway still honours a real revocation or expiry.
- **The graphql-transport-ws bridge** ends a subscription on a `revoked` frame only with the field.

So a publisher cannot move a client's leader, hand it a state, ask it for its state, change its presence list, make it fetch a URL, drop its subscription, tell it its credential expired, or feed its peer mesh a signal, on any topic: one with leadership or presence, one without, one with replay or without. Before this, every one of those frames could be forged by publishing its shape, on topics where the gateway did not intercept that action (TypeScript `contentMessage`, `contentPush`, `gatecastFrame`, `GATECAST_FRAME`; Rust `gatecast_core::frames`; held to `test/fixtures/frames.json`, and `test/cross-runtime/frame-forgery.parity.test.ts` tries each forgery by each path against both runtimes).

The field is removed at the top level only: `{ "data": { "$gatecast": true } }` is delivered as it is. A client of your own that reads these frames should check the field as the browser client does (`isGatecastFrame`, `framesMarked`, `ownFrame`, `GATECAST_FRAME` in `gatecast/client`).

**Trusted paths.** A few paths hand the gateway what it then sends as its own frame, or write what it later sends. Each is controlled by the deployment, not by a client, and is trusted as the gateway is:

- **A peer-mesh signal arriving from another instance**: over the pub-sub transport, at the publish endpoint (`{ topic, action: 'signal', … }`), or at a member's callback URL (a directed transport delivers signals there). The gateway marks it where it pushes it, to members it may reach only (a member, not its author, the addressee when addressed); what crosses the transport is not marked. Whoever can publish to the publish endpoint or hold a member's callback URL can therefore signal that member: keep the publish endpoint on an internal or authenticated surface (the startup summary warns when it is not) and callback URLs with the transports and backends they are given to.
- **The route's `onResponse`, and every body a backend pushes to a connection** (a callback, a reply, `caller().push`): the field is removed after them, so what they send is content, but they keep `_ref`, because a backend's reply answers a client's call by it. A backend that copies one client's text into a push to another connection can answer that connection's pending call: your code decides what it pushes. (The browser client's refs are 128 random bits, so nobody can guess one.)
- **Whatever writes the replay store** (the app's Redis, when replay uses it): messages are recorded without the field and without `_ref`, and replayed as recorded. A writer of its own to those keys is trusted as the gateway is.

## In the browser

The browser client (`gatecast/client`, the served `client.js`) reads all of the above for the app:

```ts
const lead = client.leadership('doc.1');          // a handle of its own per call
lead.on('change', (leader) => { /* { connectionId, principal?, term, you } | null */ });
lead.on('state', (state) => { /* { data: Uint8Array, covers, term } | null */ });
lead.on('stateWanted', () => lead.setState(snapshot(), lastId));
await client.subscribe('doc.1');                  // the connection is told only once subscribed

lead.leader; lead.isLeader;                       // as last told
await lead.setState(bytes, covers);               // rejects 'not_leader' | 'too_large' | 'invalid'
lead.close();                                     // this handle's handlers go; the subscription stays the app's
```

- **The frames are the leadership's.** `leader`, `state` (with `state`, no `dataBase64`) and `stateWanted` frames, and the subscribe reply's `leader`, go to `leadership()`, never to `on('topic')` or `onMessage()`. A published `action: 'state'` on a topic without state carries `dataBase64` and stays an ordinary message. An app that never calls `leadership()` sees its topic messages as before.
- **A handle per call.** Each `leadership(topic)` returns a handle of its own over what the connection was told of the topic: its handlers are its own, and `close()` removes only them, so two parts of an app (or the app and `collab()`, below) never take each other's handlers away.
- **What the connection was told is kept**, per topic: a `leadership()` opened after the subscribe starts with its leader, and a `state` handler added after a state arrived is given the last one at once. The kept state is the current subscription's only: `unsubscribe(topic)` and `subscribe(topic, { fresh: true })` forget it (docs/REPLAY.md, "Resuming"), so a handler added after them waits for the next state.
- **`change` fires when the leader changed**: its connection, its term or `you` (`null` to a leader and back counts). A subscribe reply or a `leader` frame naming the leader already known fires nothing.
- **A connection never receives its own publishes** (the gateway does not echo them), so two parts of one client publishing on a topic do not hear each other: only other connections do. On the shared connection that is the browser's connection; the hub hands a tab's publish to the other tabs subscribed, as it would have arrived.
- **`setState(data, covers)`** sends under the term of the latest leader frame. It is refused at once (`not_leader`, with `leader`) when the connection was told it does not lead, and `invalid` when `data` is not bytes. When the frame fits `socketMaxBytes` (`client.leadership(topic, { socketMaxBytes })`, default 1 MiB: under the 1 MiB message-body cap an SSE client's JSON POST meets, and the WebSocket's 8 MiB) it is the socket's `action: 'state'`; a binary socket carries the bytes as the frame's payload, and an empty state goes by POST there. Otherwise it is the upload POST above, with the credentials of a message POST. The refusals reject with an `Error` whose message and `code` are `not_leader` (with `leader`), `too_large` or `invalid`; 409, 413 and 400 map to the same.
- **Work while leading: `whileLeader(start)`.** Runs `start` when this connection leads (at once if it does) and again each time it leads after losing it; `start` may return a stop function (or a promise of one), called when the leadership is lost, the connection drops, the handle closes or the returned unsubscribe is called. It is the loop an app keeps only on the leader — saving to a backend, a periodic `setState`, a timer:

  ```ts
  lead.whileLeader(() => {
    const timer = setInterval(() => saveToBackend(), 10_000);
    return () => clearInterval(timer);
  });
  await lead.whenLeader();   // resolves when this connection leads (at once if it does); rejects if the handle closes first
  ```

  On the shared connection the leadership is the browser's, but the work runs in **one tab**: the first that asked, then the next when that one stops asking or its tab goes (the hub's `answer` and `answerClose` calls, as `collab()`'s state work).
- **`coversTracker()`: the `covers` rule on its own.** An app keeping its own state with `setState` must name a `covers` that is never too new (below, "`covers`: never too new"). `coversTracker({ lagMs? })` is the rule `collab()` uses: feed it every replay id (`seen(id)`: messages received, and the `data.id` of its own publishes' acks) and every applied state's `covers` (`applied(covers)`); `covers()` is the id a state encoded now may name, and `waitMs()` how long to wait when none has settled yet.

  ```ts
  const covers = coversTracker();
  client.on('topic', 'counter.1', (m) => { if (m.id) covers.seen(m.id); apply(m.data); });
  lead.on('state', (s) => { if (s) { load(s.data); covers.applied(s.covers); } });
  lead.on('stateWanted', async () => {
    const wait = covers.waitMs();
    if (wait > 0) await new Promise((r) => setTimeout(r, wait));
    await lead.setState(encode(), covers.covers());
  });
  ```
- **A disconnect ends it:** leadership is per connection, so on a close every topic's leader becomes `null` (`change`), and the reconnected connection is told afresh when it subscribes again.
- **The shared connection** (docs/SHARED-CONNECTION.md) holds one socket per browser, so the leadership is the browser's: every tab that opened `leadership(topic)` sees the same leader (`you` in each tab), the same states and every `stateWanted`. `stateWanted` therefore may fire in several tabs; any of them may answer, and setting the same state twice in a term is harmless. `setState` from any tab goes through the shared socket (or its POST is made where the socket is), under the term the connection was last told, with the `socketMaxBytes` of the tab that opened the topic's leadership first.
- **In code:** `TopicLeadership` (`packages/gatecast/src/browser/leadership.ts`), `CoversTracker` (`covers.ts`), opened by `MessageClient.leadership` (`client.ts`) or, on the shared connection, by `SharedClient.leadership` through the hub's `leadership`, `leadershipClose` and `setState` calls and its `leadership` event (`shared/hub.ts`; a tab gives the hub's leadership back when its last handle closes). The types are `ITopicLeadership`, `TopicLeader` and `TopicState` in `gatecast/react` and the served `client.d.ts`.

## Collaborative editing

`client.collab(topic, adapter, options?)` keeps a CRDT document in step with every client on a topic, using only what this page and replay provide: the topic's messages and their replay ids, the leadership and the leader-held state. It knows nothing of the CRDT: an adapter turns the document into bytes and back (`yjsAdapter(Y, doc)` for Yjs; any CRDT with mergeable updates fits `CollabAdapter`). The README's "Collaborative Editing" shows the app's side; this section is how it works.

```ts
const collab = client.collab('doc.42', yjsAdapter(Y, doc));
collab.on('synced', ({ state, isLeader }) => { if (state === 'none' && isLeader) seed(doc); });
```

The route needs the topic led with state, and replay: `leadership: { topics: { 'doc.*': { state: true } } }`, `replay: true` (or `replay.topics` naming them); `messaging: { byReference }` for documents larger than a frame.

**With no adapter**, `client.collab(topic, options?)` uses Yjs, loaded on demand (`loadYjs()`), and makes the `Y.Doc` itself: `collab.doc` and `collab.Y` (its Yjs module) once `await collab.ready` resolved. Nothing is subscribed until then; if Yjs cannot be loaded, `ready` and `whenSynced()` reject and `on('error')` says why. Neither `client.js` nor `worker.js` contains Yjs:

- the served script loads `<prefix>/yjs.js` from its gateway (a `<script>` element; `importScripts` in a worker), a separate asset built with the package (yjs and lib0, minified, their MIT notices at the top) and served by both runtimes as `client.js` is — a redirect to `yjs.<hash>.js`, that one cached for a year (gatecast-server: `control.yjsBundle`, the file, or `YJS_BUNDLE`);
- `gatecast/client` imports `gatecast/yjs`, which re-exports the `yjs` dependency, so the app's bundler resolves the one Yjs in its `node_modules` and splits it into a chunk of its own.

⚠ **One copy of Yjs.** A page with two copies of Yjs breaks its `instanceof` checks (Yjs warns "Yjs was already imported"). An app that imports Yjs itself — for its editor bindings, say — passes its own document, `client.collab(topic, yjsAdapter(Y, doc))`, or sets `setYjsLoader(() => Promise.resolve(Y))` so `collab(topic)` uses its copy.

### What it does

- **Local changes** (the adapter's `onUpdate`) are batched for `batchMs` (50), merged (`mergeUpdates`) and published on the topic as bytes with `contentType: 'application/vnd.gatecast.collab'` (`COLLAB_CONTENT_TYPE`): a binary payload on a binary socket, `dataBase64` on a JSON one. One publish is in flight at a time; a failed one is put back and goes with the next.
- **Others' changes** on the topic with that content type are applied (`applyUpdate`). Every message on the topic still reaches the app's own `on('topic')` listeners, collab updates included (they can filter on `contentType`); collab ignores everything else.
- **The state** sent to a joiner is applied (`applyState`), then the replay after its `covers`. The leader sets it (`encodeState`) when asked (`stateWanted`), when it takes over, every `stateIntervalMs` (30 000) while the document changed, and on `close()`; never with `readOnly`.
- **Resume and gaps are the gateway's.** After a reconnect collab subscribes again from the last id it received: the replay after it, or a gap, after which it waits for the next state as a joiner does.
- **After the history is gone.** A resume that is a gap means the gateway lost what the member missed (a restart with no Redis, say), and an update published just before may have reached this member and not the leader. So when the next state comes, a member that does not lead publishes what the state lacks, as an update (the adapter's `diff(state)`; `yjsAdapter`'s is `encodeStateAsUpdate(doc, encodeStateVectorFromUpdate(state))`; an adapter without it publishes nothing). The leader's document is the base, so the leader never does.
- **The first join is fresh** on a connection of its own (no `since`, whatever the connection resumed from before), and a topic left is forgotten: `unsubscribe()` (which `close()` sends) forgets the topic's resume position, its kept state and the message ids delivered on it, and drops what was still on its way. A `collab()` opened again on the same connection, with a fresh document, is filled by the state and the replay after it as any joiner is.
- **The fastest route.** Where the gateway offers a peer mesh (docs/PEER-MESH.md), collab joins the topic's mesh once subscribed (read-only for a reader; quietly not at all with no mesh, on a binary socket, or where the app opened its own mesh on the topic) and publishes its updates with `direct: true`: members with an open channel apply them at once, from a writer only and with its own message id. The gateway's copy still goes to every subscriber and is recorded; it arrives as a duplicate (same `mid`) and is not applied again.

### Joining and `synced`

Local changes made before `synced` are queued, not published. `on('synced', { state, isLeader })` fires once, **before** that queue is published:

- `state: 'applied'`: a state (the leader's, or on the shared connection a sibling tab's document) or others' changes filled the document.
- `state: 'none'`: no state exists anywhere and nothing arrived. The app may seed the document now (in the handler); the seed goes out with the queue.

`await collab.whenSynced()` resolves with the same `{ state, isLeader }` once `synced` has fired (at once if it has), and rejects if the collab closes first.

A joiner sent `state: null`, or whose reply says `gap: true`, waits (above, "Waiting"): the gateway asks the leader, and the next state is pushed to it. When another connection leads, collab waits for that state up to `stateWaitMs` (5000) before firing `synced` anyway; when nobody else leads (it leads itself, or nobody does), there is no one to wait for and it fires at once (`'none'` unless something arrived).

⚠ **Seeding.** Two writers that both see `'none'` and seed at the same moment both publish their seed, and the CRDT merges both: the content appears twice. Seed only from the leader (`isLeader` in the event), or seed deterministically, so the two seeds are the same operations (Yjs: the same fixed `clientID` for the seeding transaction, the same content).

**A pushed state the leader encoded before this client subscribed.** The pushed state carries no replay. If the leader encoded it before the joiner subscribed but it landed after, updates published in between are in neither the state nor the joiner's live stream. So on a pushed state, collab catches up: it subscribes again with `since: covers` (with `fresh` when `covers` is empty), and the replay fills the hole. If that catch-up is itself a gap, the next pushed state is taken as it is.

### `covers`: never too new

A state must cover only messages it contains. If `covers` named an id whose message is not yet in the document, a joiner would be sent the state, then the replay after that id, and that message would be in neither. Too old is harmless: the replay re-sends a few updates the state already has, and applying a CRDT update twice changes nothing. So collab errs old.

It names the last replay id, in arrival order, that arrived at least `coversLagMs` (1000) before the state is encoded. A state set within `coversLagMs` of a change therefore names the id before it; once the newest id settles, the leader sets the state again (unless the document changed since, when the interval does), so a joiner is not sent updates the state already holds. The candidates are the ids of messages received on the topic, the ids in its own publishes' acks (`data.id`), and, on the shared connection, the ids of sibling tabs' publishes the hub hands over. A state that was applied counts as covering its own `covers` at once.

**Copies that came first.** An update can arrive first by a direct or tab copy, which carries no replay id. Its id comes with the gateway's copy, which collab drops as a duplicate (`on('duplicate')`) but still counts: in arrival order after the update was applied, and as of when the gateway's copy arrived, exactly as if it had been the one applied. The rule above holds unchanged, because an id is counted only when its message is in the document and only from the gateway's own delivery.

Why that is never too new: a replay id is given when the message is recorded, and it reaches every subscriber in recording order on one instance. Across instances, a message recorded before another can arrive after it, but only by the time the transport takes between instances (δ). So when id *X* arrived more than `coversLagMs` ≥ δ ago, every message recorded before *X* has arrived too and is in the document. If no id has settled yet but some have arrived, the set waits until the first one settles (at most `coversLagMs`); with no ids at all, `covers` is `''`: a joiner is sent the state and everything replay still holds for the topic, or a gap when older messages were trimmed, and then waits for the next one (above). Raise `coversLagMs` if the transport between your instances can take longer than a second.

### Payloads: compression and your own codec

Between the adapter and the wire, every update and state passes through two optional steps:

- **`compress: true`** gzips an update or a state (`CompressionStream`; ignored where the browser has none) when it is at least 64 bytes and the result is smaller. It is self-describing, so every client reads compressed payloads whether or not it compresses: a compressed update is published with `contentType: 'application/vnd.gatecast.collab+gzip'` (`COLLAB_GZIP_CONTENT_TYPE`), and a compressed state starts with the four bytes `00 47 43 5A` (`\0GCZ`), which no Yjs update starts with. Measured on a synthetic Yjs text document (three writers, 6,000 edits of words inserted, deleted and formatted): the state went from 119,391 to 47,362 bytes (0.40 of its size), while updates averaged 27.5 bytes and batches of five averaged 113 bytes, which gzip brought to 110 (0.97), smaller for only 699 of 1,198 batches. So compression pays for states (joiners, `stateWanted`, uploads) and barely for updates; the 64-byte floor and the smaller-only rule keep it from costing anything there.
- **`encode(bytes, kind)` / `decode(bytes, kind)`**, the app's own transform (end-to-end encryption, a custom codec), `kind` being `'update'` or `'state'`. `encode` runs after compression on the way out, `decode` before decompression on the way in; either may be async (incoming payloads are applied in arrival order all the same). Every client of a topic must use the same pair. A payload `decode` throws on is reported on `on('error')` and skipped.

Ephemeral messages on the topic (docs/REPLAY.md, "Ephemeral messages") are never collab updates: collab ignores them.

### Errors, status and closing

- `on('error')`: a subscribe or a publish failed (`flush()` rejects; the change stays pending and goes again), a state was refused (`too_large`, `invalid`; `not_leader` is quiet, the `leader` event says who leads), the subscription was revoked (`code: 'revoked'`), or a `byRef` frame on the topic failed. A failed call's error is the client's (its `message` and `code`), with `operation` (`'subscribe'`, `'publish'` or `'setState'`) and `topic`. The client then joins the topic afresh (docs/BY-REFERENCE.md, "The client"): the state and the replay after it.
- `pending` and `on('pending', n)`: local updates not yet acknowledged. `await flush()` publishes now and resolves once every change made so far is acknowledged; it rejects when a publish fails, and at once offline (`code: 'not_connected'`) or before `synced` (`not_synced`); `closed` once closed.
- `online` and `on('status', online)` follow the connection; changes made offline go once it is back and the topic is joined again.
- `isLeader`, `leader` and `on('leader', { connectionId, term, you } | null)`: who answers for the topic.
- `close()` publishes what is pending and, when leading, sets a last state, both bounded by `closeTimeoutMs` (2000), then unsubscribes, so the next member leads at once. It resolves after that and never rejects. It never touches the document. `destroy()` is the same, not awaited.
- **One per topic per client:** a second `collab()` on an open topic throws. A connection never receives its own publishes, so two collabs on one connection would never hear each other.

### On the shared connection

The tabs share one connection, so one leadership. Each tab keeps its own document:

- a tab's publishes reach the other tabs through the hub: at once where the connection is a writer, and again with their replay ids (counted for `covers`, not applied twice);
- the first tab that opened collab on the topic answers for the browser's leadership (sets the state, answers `stateWanted`). When it closes, the next tab answers;
- a tab opened later asks the other tabs for their document, since the connection is already subscribed and the gateway sends it nothing new.

See docs/SHARED-CONNECTION.md.

## On the server

| | TypeScript | Rust |
|---|---|---|
| The topic state | `await gateway.topicState(topic)`: `{ bytes: Buffer, covers, term }` or `null` | `ControlPlane::topic_state(topic).await` → `Option<TopicStateValue { bytes, covers, term }>` |
| Who leads a topic | `await gateway.leader(topic)` (`startServer`'s result, `createServer`'s `Gatecast`): `{ connectionId, principal?, term }` or `null` (nobody, or no rule leads it) | `ControlPlane::leader(topic).await` → `Option<TopicLeader>` |
| Changes | `gateway.on('leader', ({ topic, leader, previous }) => …)`, returns an unsubscribe function | `ControlPlane::leader_changes()`: a `tokio::sync::broadcast::Receiver<LeaderChange>` |
| The rules (pure, held to the fixture) | `leadershipRules`, `leadershipRuleFor`, `pickLeader`, `graceHold`, `boardJoin`/`boardLeave`/`boardReap`/`boardRead`/`boardSetState`/`boardGetState`, `joinWithState`, `joinWaits`, `stateFrame`, `stateWantedFrame`, `membersMessages`/`mergeMemberParts`, `leadershipKeys`, `wireLeader`, `TransferBook`, `transferWanted`, `replyUrlAllowed`, `TRANSFER_WAIT_MS` | `gatecast_core::leadership`: `LeadershipRules`, `leadership_rules`, `rule_for`, `pick_leader`, `grace_hold`, `Board` (`set_state`, `get_state`), `join_with_state`, `join_waits`, `state_frame`, `state_wanted_frame`, `members_messages`/`merge_member_parts`, `redis_keys`, `wire_leader`, `LEADERSHIP_LUA`, `TransferBook`, `transfer_wanted`, `reply_url_allowed`, `TRANSFER_WAIT_MS` |
| The runtime | `Leadership` (`leadership.ts`) | `gatecast_proxy::leadership::Leadership`; `ControlPlane::set_leadership` |

- In Redis mode `leader(topic)` and `topicState(topic)` read Redis; otherwise they answer from the instance's own view (transport-only: `topicState` on an instance without a copy asks the others, as a joiner does, and is `null` when none answers within 2 s).
- A change event fires on **every instance that sees it**, each for its own view: with three instances, a handover fires three events, one per instance. Handle it on one instance (or make the handler idempotent) when it must run once.

A Rust embedder that runs its own `ControlPlane` (rather than `gatecast-server`) builds the rules with `LeadershipRules::from_routes(routes)`, enables the cluster, then calls `Leadership::new(&plane, rules, cluster, redis)`, `plane.set_leadership(…)` and `leadership.start()`; on shutdown, `leadership.stop().await` before `cluster.stop().await`.

## Timing

The 5-second interval and the 15-second lease are the cluster's (docs/CLUSTER.md). `clusterTiming: { intervalMs, leaseMs }` (TypeScript `startServer`, `gatecast-server`'s `"clusterTiming"`) changes both. It is meant for tests; in production keep the defaults, and the same values on every instance.
