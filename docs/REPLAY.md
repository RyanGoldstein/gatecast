# Replay

A client that reconnects receives what was published to its topics while it was away, within a retention window, or is told plainly that it missed too much. Off unless a route turns it on. Both runtimes implement this page; `test/cross-runtime/replay.parity.test.ts` holds them to it.

## Turning it on

On a route — a TypeScript handler's `replay`, a `gatecast-server` route's `replay` (same JSON), or a Rust `RouteHandler::replay()` (the same, as `gatecast_core::json::Value`):

```js
replay: true                                    // every topic, default retention
replay: { maxMessages: 500, maxAgeMs: 60_000 }  // every topic, own retention
replay: {                                       // narrowed by topic (first match wins)
  topics: {
    'chat.*': { maxMessages: 2000 },
    'presence.*': false,                        // never recorded
    '**': true,
  },
}
```

Defaults: **1,000 messages or 5 minutes per topic**, whichever is smaller. Patterns are topic globs, as in topic authorization.

The routes' settings, in the router's precedence, form one gateway-wide policy: a topic is recorded under the first pattern that matches it in any route; `false` stops the search. A route with `replay` also lets its connections resume.

## Messages get an id

A recorded message carries `id` — an opaque string, appended last — before it is delivered or sent to the pub-sub transport, so every instance delivers the same id. A client cannot choose it: an `id` in a client's publish is replaced. A message arriving from another instance keeps the id it was given there.

## Ephemeral messages

A publish marked `ephemeral: true` is delivered live, as any other, and never recorded: it gets no `id`, a resume never replays it, and a joiner's state never `covers` it. Use it for traffic that is stale a moment later — cursors, selections, typing indicators — on a topic whose other messages are recorded. Only the boolean `true` marks it; the flag travels in the message, so an instance receiving it through the transport skips it too.

- **Browser:** `client.publish(topic, data, { ephemeral: true })`; the message arrives with `ephemeral: true` (`msg.ephemeral`). `collab()` ignores ephemeral messages on its topic.
- **Wire:** `{ topic, data, ephemeral: true }` over the socket or the message POST; a body field on the HTTP publish endpoint (the body is the message).
- **Server:** TypeScript `publish(topic, data, { ephemeral: true })` on `createServer`'s gateway and on `attach`'s; `gatecast/server`'s `messaging.publish(topic, data, { ephemeral: true })`, which posts to the publish endpoint, so `data` must be an object (the flag is merged into it); Rust `ControlPlane::publish_server` with `"ephemeral": true` in the message.

## Storage, and the fallback

- **Memory, always:** each instance keeps the recorded messages per topic, trimmed by count and age. With a broadcast transport (Redis, NATS, Kafka, … and the peer transport, which sends every recorded message to every instance: docs/PEER-TRANSPORT.md) instances receive each other's messages, so a client reconnecting to another instance can resume too — from what that instance has seen. Memory answers only from where it is **whole**: since the instance started, or since it last learned that it missed messages (the peer transport's `lost` frame, or a peer connection lost without an orderly `bye`). A resume from before that is asked of the others (below), read from Redis, or is a gap. ⚠ A **directed** transport (elasticsearch) delivers to an instance only while one of its own clients is subscribed, so its memory can hold the client's last id and still have missed what followed: there, memory never answers a resume — Redis does, or it is a gap.
- **Redis, when one is configured** — TypeScript `pubsubConfig.redis`, `gatecast-server`'s `pubsub.redis` (or `REDIS_URL`/`REDIS_KEY_PREFIX`), Rust `ServerOptions.replay_redis` — even when another transport is selected: also written to a list per topic (`<keyPrefix>:replay:<topic>`, trimmed, expiring), and read first, so a new or restarted instance can serve messages from before it started. The entry is `{"id","at","frame"}`, the same from both runtimes, so a mixed fleet shares one store.
  - Only the instance that gives a message its id writes it to Redis. One that arrives with an id (through the transport, or a backend's publish carrying one) goes to that instance's memory only — otherwise every instance would write it again, and the list would hold each message once per instance.
  - The connection is made at start-up, and writes go in the background, in order. A resume on another instance within moments of a publish — before that one write lands — can miss it.
- **When Redis fails** (every step is bounded at one second; then it is left alone for 30 seconds), reads and writes continue from memory. A resume that memory cannot answer is reported as a gap, never served incompletely.

### Across instances, without Redis

Without Redis, a resume this instance's memory cannot answer — it started after the client's last message, or its memory is not whole since then — is asked of the other instances. It works on any transport that is not directed, with the cluster on (docs/CLUSTER.md: `cluster: true`, or `'auto'` with the peer transport or a route that needs it — replay alone does not turn it on over a broker) and a `callbackBaseUrl`; with Redis nothing changes (Redis answers, as above).

1. The instance publishes on `$gatecast.cluster`: `{ "op": "replay.request", "from", "subject", "since", "requestId", "replyUrl" }` — `subject` is the topic (never `topic`: a directed transport overwrites that field), `replyUrl` the instance's own signed cluster callback URL, as `state.request`'s (docs/LEADERSHIP.md). Fixture: `test/fixtures/peer.json` `replay.request`, `replay.decode`.
2. Every instance whose memory holds `since` and is whole since then answers, if the frames come to at most 4 MiB: an HTTP `POST` to `replyUrl`, `Content-Type: application/json`, header `gatecast-replay: <requestId>`, body `{ "frames": ["<frame>", …] }` — each frame exactly as recorded (fixture `replay.bodies`, `replay.answers`). A `replyUrl` not under the base its sender announced is ignored, so a request cannot make an instance post anywhere else.
3. The asker takes the first answer for a request it still waits on (`200`; a later or unknown one `404`; a bad signature `403`; over 4 MiB `413`; malformed `400`) and replays it (fixture `replay.book`).
4. No answer within **1 second** is a gap, as before.

Only a resume of one topic by its id is asked for; a pattern resume's new topics (below) and leadership's covers are answered from memory and Redis only. A leadership state with an empty `covers` (it holds nothing yet) is followed by everything held for the topic: from Redis when its list is not full, otherwise from memory when it is whole since the instance started and never trimmed the topic; anything else is a gap (docs/LEADERSHIP.md, "Joining"). Metrics: `proxy.replay.remote.requests`, `proxy.replay.remote.answers` (`direction`: `sent`, `received`), `proxy.replay.remote.gaps` (docs/PEER-TRANSPORT.md).

## Resuming

The client remembers the last id it received per topic and, when it subscribes again (after a reconnect), sends it:

```json
{ "topic": "chat.1", "action": "subscribe", "since": "lfx2a-3k-9q", "_ref": "s7" }
```

After authorizing and subscribing, the gateway sends every recorded message after `since` (within retention), then the reply:

```json
{ "topic": "chat.1", "action": "subscribed", "_ref": "s7", "data": { "replayed": 3 } }
```

A process with nothing in memory — a server-side subscriber after a restart — passes the id it stored: `client.subscribe(topic, { since })`.

What the browser client remembers lasts while the app is subscribed. A transport reconnect resumes exactly, from the last id received. An explicit `unsubscribe(topic)` forgets the topic: its last id, the ids it drops as repeats, and the topic state it kept (docs/LEADERSHIP.md), so subscribing again is a fresh join. `client.subscribe(topic, { fresh: true })` forgets them the same way while subscribed: no `since`, and on a topic with state, the state and the replay after it.

`data.gap: true` (with `replayed: 0`) when it cannot resume exactly: `since` is unknown or aged out, the topic is not recorded, or the route has no `replay`. The client then emits `gap` (`client.on('gap', topic => …)`; `useTopic`'s `onGap`) — the app reloads that topic's state. A subscribe without `since` is answered as before.

Live messages on the topic published while the replay is read wait for it: the gateway subscribes the connection first, holds its live messages for that topic in a queue (bounded by the topic's `maxMessages`; past it, the reply says `gap: true`), and sends them after the replay, without the ones the replay already carried. A message from another instance that reaches this one only after the replay was sent can still arrive twice (live and replayed); the client drops a repeated id. Pattern resumes are not held.

### Patterns (`chat.*`)

A pattern subscription on a replaying route is answered with `data.at`: the server's clock (ms) as live delivery begins. The client remembers it, and the last id of each topic it received under the pattern (up to 256 topics), and resumes with both:

```json
{ "topic": "chat.*", "action": "subscribe", "since": { "topics": { "chat.1": "lfx2a-3k-9q" }, "at": 1796000000000 }, "_ref": "s8" }
```

- Each named topic resumes from its id, as above (Redis first, then memory).
- Every other topic matching the pattern — one that began while the client was away — is replayed from `at` less a 2-second margin (the clocks of different instances), from this instance's memory.
- The reply carries the new `at` (`{ "replayed": 2, "at": … }`), gap or not.

A gap when any part cannot be answered exactly:

- a named topic's id is unknown or aged out, a named topic does not match the pattern, or more than 256 are named (the client then sends no `at`);
- `at` less the margin is before this instance's memory was last whole (when it started, or last missed messages), or older than the shortest retention;
- a new topic dropped messages by count after it;
- the transport is **directed** (elasticsearch): an instance receives only what its own clients subscribed to, so its memory cannot vouch for a topic it never heard of. With a broadcast transport (Redis, NATS, Kafka, …, peer) or a single instance, every instance has seen every message.

So a client may reconnect to any instance. New topics come from memory only: their Redis lists are not searched (that would scan keys).

A process restarted with nothing in memory cannot resume a pattern (`since` names one topic's id).

## Not covered (yet)

- The publish endpoint's per-subscriber `onResponse` transform is not applied again to a replayed message: a replay sends the message as recorded.
- Retention beyond the configured window, or durable history: use a database; replay bridges reconnects.
