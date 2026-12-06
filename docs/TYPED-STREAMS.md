# Typed streams (design, proposed for 0.3.0)

**Status: agreed with Ryan 2026-12-06 (phase 1 for 0.3.0, the names below, explicit protocols only — the untyped protocol is removed). Being built.**

A gatecast WebSocket declares what it carries when it opens, through the WebSocket subprotocol, and the gateway never guesses the encoding of a frame again. A client opens one socket per kind of traffic; over HTTP/2 and HTTP/3 (RFC 8441, RFC 9220) those sockets are streams of one connection, so they cost no extra handshake and a large message on one no longer delays the others.

## Why

Today one messaging socket per browser carries everything — topic messages, publishes, request/response calls — and the gateway works out what each frame is:

- **Incoming:** the frame's opcode (text or binary) is ignored. The frame is tried as a pub-sub envelope (JSON), then as an RPC envelope (`_ref` + `request`), and otherwise forwarded to the backend as a bare client message (`ws.ts`, Rust `websocket.rs`).
- **Outgoing:** a reply that is not JSON or text is base64-wrapped as `{ contentType, data }` (`rpc.ts`), about a third larger than the bytes themselves.
- **Head-of-line blocking:** messages on one socket are sequential, so a large RPC response holds up the topic messages behind it.

The GraphQL socket shows the better shape: its type (`graphql-transport-ws`) is fixed at the handshake, its handler is chosen once, and a binary frame is refused (`4400`).

## Goals

1. A socket's protocol is fixed at the handshake; no per-frame detection.
2. Binary payloads travel as bytes, not base64.
3. A client can open several sockets (one per purpose or priority) that share one HTTP/2 or HTTP/3 connection.
4. Both runtimes, held to a shared corpus, as every protocol here is (parity rule).
5. Explicit protocols only. Today's untyped protocol (frames sniffed as pub-sub, RPC or raw) is removed: everything it carried is `gatecast.json.v1` (JSON) or `gatecast.binary.v1` (bytes with a declared type), and a socket that offers no protocol the route serves is refused at the handshake.
6. The protocol is independent of the HTTP version: every protocol works over HTTP/1.1, HTTP/2 and HTTP/3. Only the cost of a second socket differs (a TCP connection on HTTP/1.1, a stream otherwise).

Not goals: WebTransport (later, see the end); changing SSE (it stays JSON).

## The protocols

Each is a WebSocket subprotocol, versioned so a later change is a new name rather than a silent break.

### `gatecast.json.v1` — today's messaging, strict

The envelopes clients send today, unchanged: `{ topic, action: 'subscribe' | 'unsubscribe' | 'signal', since?, _ref? }`, a publish `{ topic, data, echo?, _ref? }`, an RPC `{ _ref, request: { method, path, headers?, body?, backend? } }`, and a bare client message (any other JSON object, forwarded to the backend). Server frames as today: the greeting `{ connectionId, callbackUrl, messageUrl }`, deliveries `{ topic, data, id? }`, replies `{ topic, action, _ref, data }`, RPC answers `{ _ref, response | error }`.

The differences: **text frames only** (a binary frame closes the socket with `1003`, unsupported data), and a frame that is not a JSON object closes it with `4400`, rather than being forwarded as raw bytes. An RPC answer whose body is not JSON or text is still base64-wrapped here; a client that wants bytes uses the binary protocol.

### `gatecast.binary.v1` — the same operations, payloads as bytes

**Binary frames only** (a text frame closes with `1003`). Every frame, both directions:

```
uint32 big-endian   H = header length
H bytes             header: a UTF-8 JSON object — the envelope without its payload
the rest            the payload, raw bytes
```

- The header is exactly the `gatecast.json.v1` envelope with its payload field removed (`data` for a publish or delivery; `request.body` for an RPC; `response.body` for its answer), plus `contentType` (default `application/octet-stream`) describing the payload.
- So `publish('room', bytes)` is `{"topic":"room","contentType":"image/png"}` followed by the PNG, and the subscriber receives `{"topic":"room","contentType":"image/png","id":"…"}` followed by the same bytes. An RPC's backend response arrives with its real `content-type` and its body untouched.
- A header that is not a JSON object, or `H` beyond the frame, closes with `4400`. `H` is capped (64 KiB); the frame as a whole is capped by the existing message limit (`wsMaxMessageBytes`).

Why a length-prefixed JSON header rather than a fixed binary layout: the operations and their fields stay those of the JSON protocol (one design, one set of rules, one authorization path); only the payload leaves JSON.

### `gatecast.grpc.v1` — a gRPC call over a socket (phase 2)

One socket is one gRPC call, including client-streaming and bidirectional ones, which gRPC-Web cannot do in a browser. The call's method is the socket's path (`/<package>.<Service>/<Method>`) on a route with `grpc: true` (new route option), and the gateway carries it to the backend as native gRPC over HTTP/2 — the client already built for `transcode: { expose: 'rest' }` (`grpc-upstream.ts`, Rust `grpc_upstream`).

- Binary frames only. Each frame is one gRPC length-prefixed message (gRPC's own 5-byte prefix: flags, uint32 length), as gRPC-Web frames them.
- The client ends its side with an empty binary frame (half-close). The server ends the call with a trailer frame (flag `0x80`, then `grpc-status` and friends as HTTP/1-style header lines — gRPC-Web's trailer frame), then closes the socket normally.
- Request metadata travels as the upgrade request's headers and query; the caller's verified identity is added by the gateway, as for any forwarded request.

This is the larger piece, so it is phase 2 (below).

## Negotiation

- The client offers its protocol in `Sec-WebSocket-Protocol`, beside a `bearer.<token>` credential when it has one. The gateway echoes the **typed protocol** when one is offered and served on the route (as it already echoes `graphql-transport-ws` over a credential); the credential is still read from the offer, so authentication is unchanged.
- Served per route: a new route option `protocols` lists which a messaging route accepts — default `['json']`, so binary is opt-in like everything realtime (a route with a `graphql` option also serves `graphql-transport-ws`).
- **A socket offering none of the route's protocols is refused at the handshake**: `400` with `{"error":"…","protocols":[…]}` naming what the route serves. There is no default protocol and no guessing — on any HTTP version: a client's protocol is what it offers, never inferred from how it connected.
- The served `client.js` always comes from the gateway it talks to, so it always offers what that gateway serves. An app bundling `gatecast/client` upgrades it with the gateway.

## Several sockets per client

- `MessageClient` gains `open(kind, options?)`: another socket of that protocol to the same gateway (`kind`: `'json' | 'binary'`, later `'grpc'`), returning a connection with the same API (`subscribe`, `publish`, `request`, `on`). The main connection stays as it is.
- Each socket is its own gatecast connection (its own connection id, subscriptions and limits). Nothing is shared between them on the server; a client that wants a topic on both subscribes on both. That keeps the server's model as it is, and the per-connection limits mean several sockets do not dodge a cap meant for one client (the existing per-user connection limits apply across them).
- Over HTTP/2 and HTTP/3 the sockets are streams of one connection (browsers that support RFC 8441 do this by themselves); over HTTP/1.1 each is a TCP connection, as today.
- Typical split: topic traffic on the main `json` socket, large or binary request/response on a second `binary` socket, so neither waits for the other.
- React: `useMessageClient({ protocol: 'binary' })` and friends take the kind; the provider keeps one socket per kind.

## Server design (both runtimes)

- The protocol is chosen once, at accept, from the echoed subprotocol — the same switch that selects `graphql-transport-ws` today (`ws.ts` `handleUpgrade`, Rust `websocket::accept`). Each protocol is a handler of its own; no handler inspects frames to decide what they are.
- The binary frame codec (split header and payload, and join them) is a pure function in each runtime, held to a shared corpus (`test/fixtures/binary-frames.json`), like the session and GraphQL corpora. The operations behind it (subscribe, publish, RPC) are the existing control-plane calls, with the payload passed as bytes.
- **Pub-sub transports, by what each can carry.** No temporary encoding; each transport carries a binary message the way its broker allows, and declares which (`binary: true` on the plugin, Rust `PubSubTransport::binary()`):
  - **Byte-capable brokers** (Redis, NATS, Kafka, MQTT, AMQP, Kinesis, GCP Pub/Sub, multicast): the message crosses as the `gatecast.binary.v1` frame itself — header, then payload — one codec for sockets and transports. A JSON message keeps today's JSON envelope, so existing instances and the mixed-runtime wire format are unchanged for everything that is not binary.
  - **Text-only brokers** (Postgres `NOTIFY`, SNS, Elasticsearch documents): the payload is base64 inside the JSON envelope (`dataBase64` beside `contentType`). That is not a stopgap: these brokers carry text, so it is the lasting encoding for them.
- **Delivery to a JSON socket or SSE.** A binary message reaching a subscriber that speaks JSON is base64-wrapped as `{ contentType, data }` — the form RPC answers already use. That is the only way a text protocol can carry bytes, so it stays; a client that wants the bytes subscribes on a binary socket.
- **Replay** records binary messages too. The shared store's entries stay `{"id","at","frame"}`, with a binary frame base64-encoded in `frame` and marked (`"binary":true`) — the store is JSON in both runtimes and Redis lists are read by both; resuming a binary socket delivers bytes.
- **Backends:** a binary publish from the publish endpoint (`POST <prefix>/publish/<topic>` with a non-JSON content type) becomes a binary message; a bare client message on a binary socket is POSTed to the backend with its own `content-type` and raw body (today a non-JSON frame is forwarded the same way, without a declared type).

## Security notes

- Opt-in per route (`protocols`), as messaging itself is.
- The opcode is enforced per protocol, so a binary frame can never be read as a JSON envelope or the reverse.
- The header cap (64 KiB) bounds JSON parsing; the frame cap is the existing limit; topic authorization, rate limits and `requireAuth`-style rules are the existing ones, applied to the header's fields.
- `contentType` is the client's statement and is passed on as given, never used to decide how the gateway parses anything.

## Phases

1. **0.3.0, step 1:** explicit protocols — `gatecast.json.v1` (strict), the untyped protocol removed, both clients offering it, both servers refusing a socket without it. **Step 2:** `gatecast.binary.v1`, the route option `protocols`, `MessageClient.open`, the React option; transports carry binary messages natively where the broker can (base64 only for the text-only ones); replay and JSON/SSE delivery as above; corpus and cross-runtime tests; docs. Medium-large, both runtimes.
2. **Later in 0.3.x or 0.4.0:** `gatecast.grpc.v1` (gRPC calls over a socket, streaming included) on top of the HTTP/2 upstream client.
3. **Later:** WebTransport over HTTP/3 — one session, many independent streams and datagrams, each stream opened with a short type marker (as HTTP/3 labels its own unidirectional streams). Waits for fd-proxy's UDP path and a check of browser support.

## Decisions (Ryan, 2026-12-06)

1. Phase 1 is the scope for 0.3.0; gRPC over a socket after it.
2. Explicit protocols only: the untyped protocol is removed, and a socket offering no protocol the route serves is refused (400).
3. Names: `gatecast.json.v1`, `gatecast.binary.v1`, `gatecast.grpc.v1`.
4. No temporary base64: binary crosses byte-capable transports natively; base64 only where the medium is text (text-only brokers, JSON and SSE subscribers, the JSON replay store).
