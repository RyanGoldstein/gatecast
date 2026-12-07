# Typed streams

**Status:** `gatecast.json.v1` and `gatecast.binary.v1` are built in both runtimes and both clients for 0.2.0 (Ryan, 2026-12-06); `gatecast.grpc.v1`, byte-native transports and WebTransport are later (see Phases).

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

- The header is the `gatecast.json.v1` envelope with its payload left out (a header carrying `data` or `dataBase64` is refused). Every frame the gateway sends is a binary frame too: a message without a payload is a header alone.
- A header that is not a JSON object, `H` beyond the frame, or malformed metadata closes the socket with `4400`; `H` is capped at 64 KiB, the frame by the message limit (`wsMaxMessageBytes`).

**Metadata** — fields on the message itself, on either protocol, passed through to every subscriber unchanged:

| Field | | |
|---|---|---|
| `contentType` | string | The payload's media type. Default `application/octet-stream` when there is a payload. |
| `filename` | string | A name for the payload. |
| `correlationId` | string | Ties messages together: a JSON message and the payloads that belong to it carry the same one (or a payload names a delivered message's `id`). |
| `meta` | object | Anything else the application wants to say about the payload. |

Strings are non-empty, at most 1,024 characters, without control characters. The gateway never reads them to decide anything.

**Routing** — what the header says the frame is:

- **`topic`** — a message in its own right: `subscribe`/`unsubscribe` (no payload), or a publish whose payload is the message. `{"topic":"room","contentType":"image/png","filename":"logo.png","correlationId":"m1"}` then the PNG; every subscriber receives that header (with `id` when the topic is recorded) and the same bytes.
- **`_ref` + `request`** — an RPC whose body is the payload, sent to the backend untouched with `contentType` as its `content-type`. The answer comes back with its body as the payload and its content type in `response.contentType`.
- **Neither** — raw bytes for the backend: POSTed with `contentType`, never read as pub-sub or RPC whatever they contain. The backend's reply comes back as a payload.

**An attachment to another message**: publish the JSON message with a `correlationId` (and, say, a list of the attachments' filenames), then each payload on the same topic with the same `correlationId`. Subscribers join them by that id; nothing in the gateway has to know they belong together.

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

- `new MessageClient({ protocol: 'binary' })` opens a binary socket; a client wanting both kinds keeps two `MessageClient`s (the shared cross-tab connection stays JSON). On either protocol, `publish(topic, bytes, { contentType, filename, correlationId, meta })` and `request({ body: bytes })` take bytes, and every received message with a payload has `bytes` (`Uint8Array`) beside its metadata — on a JSON socket they travel as `dataBase64`.
- Each socket is its own gatecast connection (its own connection id, subscriptions and limits). Nothing is shared between them on the server; a client that wants a topic on both subscribes on both. That keeps the server's model as it is, and the per-connection limits mean several sockets do not dodge a cap meant for one client (the existing per-user connection limits apply across them).
- Over HTTP/2 and HTTP/3 the sockets are streams of one connection (browsers that support RFC 8441 do this by themselves); over HTTP/1.1 each is a TCP connection, as today.
- Typical split: topic traffic on the main `json` socket, large or binary request/response on a second `binary` socket, so neither waits for the other.

## Server design (both runtimes)

- The protocol is chosen once, at accept, from the echoed subprotocol — the same switch that selects `graphql-transport-ws` today (`ws.ts` `handleUpgrade`, Rust `websocket::accept`). Each protocol is a handler of its own; no handler inspects frames to decide what they are.
- The binary frame codec (split header and payload, and join them) is a pure function in each runtime, held to a shared corpus (`test/fixtures/binary-frames.json`), like the session and GraphQL corpora. The operations behind it (subscribe, publish, RPC) are the existing control-plane calls, with the payload passed as bytes.
- **Inside the gateway a payload is `dataBase64`.** A binary socket converts at its own edge only: an incoming frame becomes the same message a JSON client would send (payload as `dataBase64`, an RPC body as `request.bodyBase64`), and every outgoing message is framed back (`dataBase64`, an RPC answer's body, or a raw reply's bytes becoming the payload). So fan-out, topic authorization, rate limits, replay, every pub-sub transport and a mixed TypeScript/Rust fleet carry binary messages unchanged, and a JSON or SSE subscriber receives the payload as `dataBase64` with the same metadata.
- **Byte-native transports (later, an optimisation):** brokers that carry bytes (Redis, NATS, Kafka, MQTT, AMQP, Kinesis, GCP Pub/Sub, multicast) could carry the binary frame itself and save the base64 on the way across instances; text-only brokers (Postgres `NOTIFY`, SNS, Elasticsearch documents) keep `dataBase64` for good. Nothing a client sees changes.
- **Any socket may send bytes:** `dataBase64` on a JSON publish and `request.bodyBase64` on a JSON RPC are what the binary protocol becomes inside, so a JSON client sends bytes the same way.

## Security notes

- Opt-in per route (`protocols`), as messaging itself is.
- The opcode is enforced per protocol, so a binary frame can never be read as a JSON envelope or the reverse.
- The header cap (64 KiB) bounds JSON parsing; the frame cap is the existing limit; topic authorization, rate limits and `requireAuth`-style rules are the existing ones, applied to the header's fields.
- `contentType` is the client's statement and is passed on as given, never used to decide how the gateway parses anything.

## Phases

1. **0.2.0 (built):** explicit protocols — `gatecast.json.v1` (strict), the untyped protocol removed; `gatecast.binary.v1` with its metadata and routing, the route option `protocols`, `MessageClient`'s `protocol` option and bytes in `publish`/`request`; the frame corpus and cross-runtime tests.
2. **Next:** byte-native carriage on the brokers that take bytes (above); a React option for the protocol.
3. **Later:** `gatecast.grpc.v1` (gRPC calls over a socket, streaming included) on top of the HTTP/2 upstream client.
4. **Later:** WebTransport over HTTP/3 — one session, many independent streams and datagrams, each stream opened with a short type marker (as HTTP/3 labels its own unidirectional streams). Waits for fd-proxy's UDP path and a check of browser support.

## Decisions (Ryan, 2026-12-06)

1. Phase 1 is the scope for 0.3.0; gRPC over a socket after it.
2. Explicit protocols only: the untyped protocol is removed, and a socket offering no protocol the route serves is refused (400).
3. Names: `gatecast.json.v1`, `gatecast.binary.v1`, `gatecast.grpc.v1`.
4. No temporary base64. In 0.2.0 a payload is `dataBase64` inside the gateway — it is what makes every transport, replay and JSON subscriber carry bytes at once — and byte-native carriage on the brokers that can take bytes is the follow-up optimisation (2026-12-06, for shipping 0.2.0 tonight).
5. Metadata: `contentType`, `filename`, `correlationId`, `meta`; a frame is routed by `topic`, `_ref` + `request`, or neither (raw to the backend).
