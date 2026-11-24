# Changelog

Interface changes per release, for both runtimes. "Interface" means anything a host application touches: package and crate names, exports, config fields, defaults, wire formats (pub-sub envelopes, Redis keys and channels), telemetry names, log and debug names. Add an entry under **Unreleased** in the same change that makes it.

## Unreleased

- **Route transcoding (both runtimes, opt-in):** a route option `transcode: { spec, expose: 'grpc', packageName?, serviceName?, maxBodyBytes? }` serves a REST backend to gRPC clients through the same route, compiled from its OpenAPI spec at start-up (a spec that does not compile fails the start, naming the route). gRPC-Web in both runtimes; native gRPC (HTTP/2, status in trailers) in Rust only. Unary only. See `docs/TRANSCODING.md`. TypeScript: `RouteHandler.transcode`. Rust: `RouteHandler::transcode()` (default `None`) returning `TranscodeOption`; `ProxyConfig.transcodes`; gatecast-server routes accept `"transcode"` with `spec` as a file path. ⚠ **Rust struct literal:** `ResponseParts` gains `trailers: Option<HeaderMap>` — add `trailers: None` where you build one.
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
