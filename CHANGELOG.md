# Changelog

Interface changes per release, for both runtimes. "Interface" means anything a host application touches: package and crate names, exports, config fields, defaults, wire formats (pub-sub envelopes, Redis keys and channels), telemetry names, log and debug names. Add an entry under **Unreleased** in the same change that makes it.

## Unreleased

- **HTTP/2 on the TypeScript listener (on by default).** Every listener now serves HTTP/2 beside HTTP/1.1 on the same port: by ALPN over TLS (default `tls.alpnProtocols` is `['h2', 'http/1.1']` again — served this time), and with prior knowledge over plaintext (the HTTP/2 preface, as gRPC clients send it). Handlers see the usual `req`/`res`: pseudo-headers are removed from `req.headers` and `:authority` becomes `host`; connection-specific response headers (`Connection`, `Keep-Alive`, `Transfer-Encoding`, …) are dropped on HTTP/2 responses; drain sends each HTTP/2 session a GOAWAY. WebSockets stay on HTTP/1.1 (no RFC 8441, as in Rust); the `Upgrade: h2c` handshake is not supported. New `ServerOptions.http2` (`false` = HTTP/1.1 only); `createListener(handler, tls?, http2 = true)` — ⚠ a host calling `createListener` directly now gets HTTP/2 too; new export `tlsForHttp2(tls, http2)` for the matching ALPN. Rust already served HTTP/2; pinned by `test/cross-runtime/http2.parity.test.ts`.
- 🔒 **TypeScript TLS listener: ALPN no longer advertises `h2`** (superseded by HTTP/2 above, which serves it). The listener serves HTTP/1.1 (Node's `https` server) but offered `h2`, so every HTTP/2 client — every browser — negotiated it and failed (`ERR_HTTP2_PROTOCOL_ERROR`). Default is now `['http/1.1']`, and `tls.alpnProtocols` containing `h2` is refused at start. Only affects deployments that set `tls` (TLS terminated in the gateway); the Rust listener serves HTTP/1.1 and HTTP/2.

- **Redis channel names (both runtimes):** a `keyPrefix` ending in `:` no longer gets a second one — `app:env:` now gives `app:env:pubsub:<topic>` (was `app:env::pubsub:<topic>`). An empty `keyPrefix` now means the default in TypeScript too (was `:pubsub:<topic>`); Rust already did. ⚠ **Wire change** for deployments whose prefix ends in `:`: instances on either side of the upgrade use different channels, so cross-instance messages are lost during a rolling deploy with messaging on. Prefixes without a trailing `:` are unaffected. New exports: `redisKeyBase`, `redisChannel` from `gatecast` (TS); `gatecast_core::broadcast::{redis_key_base, redis_channel, REDIS_DEFAULT_PREFIX}` (Rust).

## 0.1.0

First release as gatecast. Same behaviour as `@finaldraft/dynamic-proxy` / `@finaldraft/dynamic-proxy-native` at their 2026-10-18 `main` (3.1.0 plus `responseHeaders`), renamed:

- npm `@finaldraft/dynamic-proxy` → `gatecast`; `@finaldraft/dynamic-proxy-native` (+ `-<platform>`) → `@gatecast/native` (+ `-<platform>`). Both public.
- crates `dp-*` → `gatecast-*` (`dp_core::` → `gatecast_core::` …); h3 forks published as `gatecast-h3` / `gatecast-h3-quinn` — no `[patch]` needed downstream.
- Rust: HTTP/3 is the `http3` feature of `gatecast-proxy` and `gatecast-server` (default on).
- `debuglog` section `dynamic-proxy` → `gatecast` (set `NODE_DEBUG=gatecast`).
- Defaults when the host sets none: log prefix, telemetry service/scope name `dynamic-proxy` → `gatecast`; GCP Pub/Sub subscription, Kafka group and Kafka/MQTT client ids start `gatecast-`.
- New: `responseHeaders` (headers set on every response), both runtimes.
- Unchanged: Redis keys and channels, Elasticsearch documents, pub-sub envelopes, span and instrument names (`proxy.*`).
