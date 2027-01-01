# Presence

Who is on a topic right now: every connection subscribed to it, each with a little data it set (a name, a colour, a cursor). Subscribers are sent the list when they subscribe and every change after it. Off unless a route turns it on. Both runtimes implement this page; `test/cross-runtime/presence.parity.test.ts` holds them to it, frame for frame, and in a mixed fleet.

## Turning it on

On a route — a TypeScript handler's `presence` (or `hooks.presence`), a `gatecast-server` route's `presence` (same JSON):

```js
presence: true                                        // every topic, the defaults
presence: { topics: {
  'doc.*':  { maxDataBytes: 256 },                    // members' data at most 256 bytes of JSON
  'room.*': { data: 'all' },                          // any member may set its data
  'feed.*': true,                                     // the defaults
} }
```

- **Topic globs** are those of `replay.topics` and `leadership.topics`; the first match wins, across routes in order.
- **`maxDataBytes`**: the largest data a member may set, in bytes of its JSON. Default 1024, at most 4096 (every instance carries every member's data).
- **`data`**: who may set data. `'writers'` (default): a member whose **publish** to the topic `onTopicAuth` allows, decided when it sets; `'all'`: any member.
- A malformed option refuses to start, naming the field.
- ⚠ Presence turns the cluster on (`cluster: 'auto'`; docs/CLUSTER.md), and `cluster: false` with presence refuses to start.

## Who is a member

Every connection subscribed to the exact topic. A pattern subscription (`doc.*`) is not a member and is told nothing. Subscribing makes a connection a member (`onTopicAuth` decided the read there); unsubscribing, a revoked subscription and a closed connection end it. Members are listed in the order they joined (`since`, then connection id).

A member is `{ connectionId, principal?, since, data? }`: `principal` is its verified principal, absent when anonymous; `since` is when it subscribed, in ms since the epoch on its instance's clock; `data` is what it set, absent until it sets any.

## The wire

When a connection subscribes to a topic with presence, the list (itself included) is sent to it **before** the subscribe reply:

```json
{ "topic": "doc.1", "action": "presence", "members": [ { "connectionId": "…", "since": 1767225600000 }, … ], "$gatecast": true }
```

Every change after that is pushed to the topic's members, changes only:

```json
{ "topic": "doc.1", "action": "presence", "join":   [ { "connectionId": "…", "since": … } ], "$gatecast": true }
{ "topic": "doc.1", "action": "presence", "update": [ { "connectionId": "…", "since": …, "data": { "name": "Ann" } } ], "$gatecast": true }
{ "topic": "doc.1", "action": "presence", "leave":  [ "<connectionId>" ], "$gatecast": true }
```

A member that joins is not sent its own `join` (its list has it). A frame may carry more than one of `join`, `update` and `leave`. None of these frames has `data` at the top level, a `_ref` or an `id`. ⚠ Each ends with `"$gatecast": true`, a field only the gateway sets: it is removed from everything published and everything a backend pushes, and the browser client reads a presence frame only with it (docs/LEADERSHIP.md, "Only the gateway's frames").

A member sets its data:

```json
{ "topic": "doc.1", "action": "presence", "data": { "name": "Ann" }, "_ref": "r1" }
```

answered `{ "topic": "doc.1", "action": "presence", "_ref": "r1", "ok": true }`, and every member (the setter included) is sent an `update` when the data changed. `data: null` clears it. The refusals are `{ "topic", "action": "error", "_ref", "error": … }` with:

| `error` | When |
|---|---|
| `not_member` | the connection is not subscribed to the exact topic |
| `too_large` | the data's JSON is over `maxDataBytes` |
| `invalid` | no `data` |
| the publish refusal (`data: "Forbidden"`) | `data: 'writers'` and `onTopicAuth` refuses this connection's publish |

⚠ On a topic **without** a presence rule, `action: 'presence'` is not intercepted: it stays an ordinary publish, as before.

## Across instances

Each instance owns its own members: they are its live connections. It tells the other instances its list for a topic when that list changes, and all its lists every cluster interval (5 s), as `{ op: 'presence', from, full, topics: { <topic>: { members, term: 0 } } }` on `$gatecast.cluster`: the leadership's `members` message under its own `op`, split the same way into parts of about 6,000 bytes (`round`, `part`, `parts`) and applied once a round is complete. An instance that has not been heard for the lease (15 s) is forgotten, with its members (`leave`). With no transport, presence is the one instance's.

There is no Redis store, and none is needed: presence is the state of live connections, which only the instance holding each one knows. Nothing has to be agreed (unlike a leader), and when an instance dies its connections are gone too; the lease makes the others see it. A list may lag a change on another instance by the transport's delivery time, and a crashed instance's members linger for at most the lease.

## In the browser

`client.presence(topic)` (`gatecast/client` and the served `client.js`) reads all of the above for the app. Subscribing is the app's: the connection becomes a member when it subscribes, and is told nothing before.

```ts
const room = client.presence<{ name: string }>('doc.42');   // a handle of its own per call
room.on('join',   (m) => toast(`${m.data?.name ?? 'Someone'} joined`));
room.on('leave',  (m) => toast(`${m.data?.name ?? 'Someone'} left`));
room.on('update', (m, previous) => moveCursor(m.connectionId, m.data));
room.on('change', (members) => render(members));            // any change, the whole list
await client.subscribe('doc.42');
const members = await room.whenReady();                     // [{ connectionId, principal?, since, data?, you }]
await room.set({ name: 'Ann' });                            // rejects 'not_member' | 'too_large' | 'invalid' | 'forbidden' (err.code)
room.close();                                               // this handle's handlers go; the subscription stays the app's
```

- **The first list fires `change` only** and resolves `whenReady()`; `join`, `leave` and `update` are changes to a list already known, so subscribing does not "join" everyone already there.
- **`you`** marks this connection's own member.
- **Cleared on leaving:** `unsubscribe(topic)`, a revoked subscription and a dropped connection clear the list (`change` with `[]`, `ready` false); the next subscribe's list fills it again. Members are not known while disconnected.
- **The frames are presence's**, never `on('topic')` messages. Only the gateway's own are read (`"$gatecast": true`): a message published in their shape, on any topic, is an ordinary message. On a topic without presence, `presence()` stays empty.
- **A handle per call**: its handlers are its own, and `close()` removes only them; a handle opened after the list arrived starts with it.
- **On the shared connection** (docs/SHARED-CONNECTION.md) presence is per connection, so the browser is **one member** however many tabs subscribe. Every tab that opens `presence(topic)` sees the same list, with `you` on the browser's member, and `set` from any tab sets the browser's data: the last one set wins. For one member per tab, use `shared: false`.
- **In code:** `TopicPresence` (`packages/gatecast/src/browser/presence.ts`), opened by `MessageClient.presence` (`client.ts`) or `SharedClient.presence` (the hub's `presence`, `presenceClose` and `presenceSet` calls and its `presence` event). The types are `ITopicPresence` and `PresenceMember` in `gatecast/react` and the served `client.d.ts`.

## On the server

- **TypeScript:** `gateway.presence(topic)` (also on `createServer`'s gateway) resolves to the topic's members on every instance, in order.
- **Rust:** `ControlPlane::presence(topic)`; `gatecast-server` enables it from the routes' `presence`.
- The rules are pure functions held to `packages/gatecast/test/fixtures/presence.json`: TypeScript `presenceRules`, `presenceRuleFor`, `presenceDataError`, `presenceChanges`, `presenceListFrame`, `presenceChangeFrame` (`presence-rules.ts`); Rust `gatecast_core::presence`.

## Presence, mesh, or ephemeral messages

- **Presence** is who is here, and a little state each sets that every member sees: names, colours, the selection a collaborator is on. The gateway knows it and tells joiners.
- **Ephemeral messages** (docs/REPLAY.md) are high-rate traffic that is stale a moment later (a pointer moving): delivered live, never replayed. A joiner learns nothing from earlier ones.
- **The peer mesh** (docs/PEER-MESH.md) carries the same traffic browser to browser, when the network allows.
