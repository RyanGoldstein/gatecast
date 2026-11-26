# Replay

A client that reconnects receives what was published to its topics while it was away, within a retention window, or is told plainly that it missed too much. Off unless a route turns it on. Both runtimes implement this page; `test/cross-runtime/replay.parity.test.ts` holds them to it.

## Turning it on

On a route (TypeScript handler, Rust route, `gatecast-server` route JSON):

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

## Storage, and the fallback

- **Memory, always:** each instance keeps the recorded messages per topic, trimmed by count and age. Instances receive each other's messages through the transport, so a client reconnecting to another instance can resume too — from what that instance has seen.
- **Redis, when one is configured** (the `redis` pub-sub transport's URL): also written to a list per topic (`<keyPrefix>:replay:<topic>`, trimmed, expiring), and read first — so a new or restarted instance can serve messages from before it started.
- **When Redis fails,** reads and writes continue from memory. A resume that memory cannot answer is reported as a gap, never served incompletely.

## Resuming

The client remembers the last id it received per topic and, when it subscribes again (after a reconnect), sends it:

```json
{ "topic": "chat.1", "action": "subscribe", "since": "lfx2a-3k-9q", "_ref": "s7" }
```

After authorizing and subscribing, the gateway sends every recorded message after `since` (within retention), then the reply:

```json
{ "topic": "chat.1", "action": "subscribed", "_ref": "s7", "data": { "replayed": 3 } }
```

`data.gap: true` (with `replayed: 0`) when it cannot resume exactly: `since` is unknown or aged out, the topic is a pattern, the topic is not recorded, or the route has no `replay`. The client then emits `gap` (`client.on('gap', topic => …)`; `useTopic`'s `onGap`) — the app reloads that topic's state. A subscribe without `since` is answered as before.

A message published while the replay is being sent can arrive twice (live and replayed); the client drops a repeated id.

## Not covered (yet)

- Resuming a pattern subscription (`chat.*`): reported as a gap.
- Retention beyond the configured window, or durable history: use a database; replay bridges reconnects.
