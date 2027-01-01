# Large frames fetched by GET

A frame larger than a route's `messaging.byReference.minBytes` is not sent over the connection. The server keeps it and sends a small `byRef` frame in its place, and the client fetches the frame with one GET. A large topic state sent to a joiner (docs/LEADERSHIP.md) is one such frame, but so is any frame: a published message, a callback push, a reply. Both runtimes implement this page; `test/fixtures/by-reference.json` holds their rules to each other and `test/cross-runtime/leadership.parity.test.ts` holds a mixed fleet to it.

## Turning it on

On a route, `messaging` takes an object in place of `true`:

```ts
export default {
  shouldHandle: { path: '/' },
  messaging: { byReference: { minBytes: 64 * 1024 } },   // ttlMs?, maxHeldBytes?
} satisfies RouteHandler;
```

| Field | Default | What it does |
|---|---|---|
| `minBytes` | required | A frame larger than this many bytes (UTF-8) goes by reference |
| `ttlMs` | 30 000 | How long a kept frame waits for its GET |
| `maxHeldBytes` | 16 MiB | The most bytes kept for one connection (below) |

- `messaging: {}` and `messaging: true` are the same: messaging on, nothing by reference. Any other field, or a value that is not a positive whole number, refuses to start (`messaging.byReference.minBytes must be a positive whole number`).
- `gatecast-server` takes the same object in a route's `"messaging"`.
- It turns the cluster on (`cluster: 'auto'`, docs/CLUSTER.md), so the URL reaches the connection through any pod.

## The frame

```json
{ "byRef": { "url": "https://gw.example.com/_/i/3f9c…/message/c-…?ref=IQeECFkWFhXEq8cjTyl52A", "bytes": 1039, "contentType": "application/json", "topic": "doc.1" }, "$gatecast": true }
```

- ⚠ `"$gatecast": true`, last, marks it as the gateway's own: only the gateway sets that field (docs/LEADERSHIP.md, "Only the gateway's frames"), so a publisher or a backend cannot send a `byRef` frame that a client would fetch.

- It goes **where the frame would have gone**, in the same position in the stream: the frames before it and after it are sent as they are.
- `bytes` is the kept frame's size. `contentType` is always `application/json`: what is kept is the text frame, exactly as it would have been sent.
- `topic` is the kept frame's own top-level `topic`, when it has a string one (a topic message, a state, a leadership frame, a reply to a subscribe), and is absent otherwise. It is there so a client whose GET fails knows which topic has a hole. It is the last field, so a frame without it is byte for byte what an older gateway sent (`byRefFrame(url, bytes, topic?)`, `frameTopic`; Rust `by_ref_frame(url, bytes, topic)`, `frame_topic`).
- It applies to every frame after the greeting, over WebSocket and SSE. The greeting is never sent by reference: it carries the `messageUrl` the refs are built on.

## The URL

`{messageUrl}?ref={refId}`: a GET on the connection's own message URL, the one the greeting gives (docs/CLUSTER.md). With the cluster on, a transport and `callbackBaseUrl`, that is the pod-addressed form, `{base}{prefix}/i/{tag}/message/{connectionId}`, so any pod forwards the GET to the one keeping the frame, query and all. Otherwise it is the plain form, which only the pod keeping the frame can serve.

- **The ref id** is 128 random bits, base64url (22 characters).
- **Single use.** The first GET that finds it takes it; every later one is 404.
- **Bound to the connection.** A ref is found only under the connection it was made for. The same `?ref=` on another connection's message URL is 404 and does not use it up.
- **Short-lived.** After `ttlMs` it is gone.
- **Gone with the connection.** When the connection closes, its kept frames are dropped.

| Answer | When |
|---|---|
| 200, the frame, `Content-Type: application/json`, `Cache-Control: no-store` | the ref is this connection's, unused and within `ttlMs` |
| 404 `{ "error": "Not found" }`, `Cache-Control: no-store` | anything else: unknown, used, expired, dropped, another connection's, or not a well-formed ref. The reasons are not told apart. |
| 403 | the request is not authorized (below) |
| 429 | the connection's `limits.rate` for messages is spent |
| 405 | a GET on the message URL with no query (it was never anything else) |

**Authorized exactly as a message POST is:** the route's authentication on this request (cookies over HTTP/1, as for SSE), the origin allowlist, the connection's `limits.rate` (each GET counts as a message) and the route's `onRequest`. The ref id is never logged: a refusal logs the path without its query.

## Memory

What a server keeps is bounded per connection:

- **`maxHeldBytes`** (default 16 MiB) caps the bytes kept for one connection. Keeping a new frame drops the expired ones first, then the oldest, until the total fits. A single frame larger than the cap is still kept, alone. A dropped frame's GET is 404.
- **`ttlMs`** (default 30 s): a timer drops each frame when it expires, whether or not it was fetched.
- **Closing** the connection drops everything it kept.

So one server keeps at most `maxHeldBytes` × open connections on routes with `byReference`, and in practice what its clients have not fetched in the last `ttlMs`. Lower `maxHeldBytes` on routes with many connections.

## The client

A client fetches `url` once and treats the body as the frame it replaces, keeping the frames after it until then, so order holds.

The browser client (`gatecast/client`, the served `client.js`) does this for every frame, over WebSocket (either protocol) and SSE:

- **In order.** A `byRef` frame is fetched at once; every frame after it is held until it has been handled, so the app sees the frames in the order they were sent. Several `byRef` frames in a row are fetched together and handled in order. With nothing held, a frame is handled as it arrives.
- **As if it had arrived on the socket.** The body is handled as the frame it replaces: a topic message reaches `on('topic')`, a reply settles its call (a subscribe, a publish, a `request()`), a leadership frame reaches `leadership()` (docs/LEADERSHIP.md).
- ⚠ **Only the gateway's, only for this connection.** A `byRef` frame is read only with `"$gatecast": true` and only when `url` starts with the greeting's `messageUrl` followed by `?ref=`; anything else is an ordinary frame. The GET carries the connection's credentials, so it is never sent anywhere else.
- **The GET** carries the credentials of a message POST: the `Authorization` header when the client has a token, the client's `headers` (without `Content-Type`), and `credentials: 'include'` with `withCredentials` (else `same-origin`). `cache: 'no-store'`.
- **A failed GET** (any status but 200, or a network error) drops that message and fires `on('error')` with an `Error` naming it: its `byRef` (`url`, `bytes`, `contentType`, `topic`), its `topic`, and the HTTP `status` when there was one. The frames behind it are then released.
- **The topic is joined again**, so nothing is resumed past the hole, when the frame names a topic the client subscribes to (an exact topic). The subscribe is sent before the frames that waited behind the dropped one are handled, so its `since` is still the last id before the hole:
  - a topic whose state the client holds (docs/LEADERSHIP.md) joins afresh (`{ fresh: true }`): the state, then the replay after it;
  - any other topic resumes from that last id (`{ since }`), and its replay re-sends the dropped message; the messages after it that were already handled are dropped as repeats;
  - with no id received yet, a topic with leadership joins afresh too (with no state yet, the joiner is sent the next one), and any other cannot be resumed: the client emits `gap` and the app reloads it.

  At most once per topic every 5 s: a message that fails again within that time is left as a hole (`error` only). A frame without `topic` (an older gateway) is only reported.
- **A close drops what is held.** The gateway drops a connection's kept frames when it closes, so frames still waiting behind a GET are dropped with the connection, and a GET that answers afterwards is ignored. None of them was handed to the app, so a resume (docs/REPLAY.md) sends their messages again.
- **The shared connection** (docs/SHARED-CONNECTION.md): the GET is made where the socket is, in the SharedWorker or the leader tab, and the tabs get the frames as the hub passes them on, in order. An `error` for a failed GET goes to every tab, with its `topic`; the topic is joined again once, by the hub's connection.

## In code

| | TypeScript | Rust |
|---|---|---|
| The rules (pure, held to the fixture) | `by-reference-rules.ts`: `byReferenceRule`, `messagingEnabled`, `byRefWanted`, `byRefUrl`, `byRefFrame`, `refQuery`, `RefStore`, `BY_REFERENCE_DEFAULT_TTL_MS`, `BY_REFERENCE_DEFAULT_MAX_HELD_BYTES` | `gatecast_core::by_reference`: `by_reference_rule`, `messaging_enabled`, `by_ref_wanted`, `by_ref_url`, `by_ref_frame`, `ref_query`, `new_ref_id`, `RefStore`, `DEFAULT_TTL_MS`, `DEFAULT_MAX_HELD_BYTES`; `Route.by_reference` |
| The runtime | `by-reference.ts`: `byReferencePush`, `takeRef` | `ControlPlane::egress`, `ControlPlane::take_ref` |
| The browser client (one for both) | `browser/client.ts`: `MessageClient._receive`, `_fetchByRef`, `_drain` | |
