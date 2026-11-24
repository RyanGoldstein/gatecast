# Changelog

Interface changes per release, for both runtimes. "Interface" means anything a host application touches: package and crate names, exports, config fields, defaults, wire formats (pub-sub envelopes, Redis keys and channels), telemetry names, log and debug names. Add an entry under **Unreleased** in the same change that makes it.

## Unreleased

- **Kafka (both runtimes): the transport creates its topic when it does not exist**, with the broker's defaults for partitions and replication. Before, Rust dropped every message on a fresh broker ("topic … has no partitions"), and TypeScript worked only where the broker auto-creates topics. A broker that forbids topic creation still needs the topic made by its operator; the failure is logged at start.
- **Rust: route auth takes every selector form.** `Route.auth` is now `Option<AuthSelector>` (was `Option<String>`): one method, several (`["mtls","oidc"]`, first that verifies wins), or optional (`{ "methods": […], "required": false }`). `gatecast-server`'s `ROUTES` accepts the same JSON forms as TypeScript; `RouteHandler::auth_selector()` (defaults to `auth()`) lets a Rust handler use them. Migration: `route.auth = Some("oidc".into())` → `Some(AuthSelector::required("oidc"))`.
- 🔒 **Rust: an unreadable route `auth` no longer opens the route.** `ROUTES` used to read any non-string `auth` (an array, an object, `""`) as *unauthenticated*; it now parses it or refuses to start, naming the route.
- **Rust: optional route auth now verifies.** The HTTP path only ran required selectors, so an optional route never verified an offered credential or forwarded a principal. It now does, and — as TypeScript — admits anonymously when nothing verifies (absent, rejected, or the key supply unreachable).
- **Transcoding: compiled descriptor sets carry `google.api.http` annotations (both runtimes).** `compileOpenApi` / `compile_openapi` now put each HTTP rule on its method as the standard `google.api.http` option (path variables named as request fields, e.g. `{order_id}`), so Envoy's transcoder, gRPC-Gateway and `buf` can read the output directly. The set gains three files ahead of the compiled one — `google/protobuf/descriptor.proto`, `google/api/http.proto`, `google/api/annotations.proto` — and the compiled file depends on `google/api/annotations.proto`. `httpRules` is still returned. Code that walks `descriptorSet.file` by index should look files up by name. New: `annotateHttpRules` (TS) ⇄ `gatecast_codec::annotate` (Rust).
- **TypeScript: a refused HTTP request on a required route now answers 401 or 503, as Rust does** (was always 403). **401** when no method verified a credential; **503** `{"error":"authentication is temporarily unavailable"}` when a method could not check it (it threw — e.g. the JWKS is unreachable); **403** only when authentication passed and the route's `onAuthorize` refused. The `oidc` plugin now rethrows key-supply failures (anything but a token error) instead of reporting them as a bad token. Connection admission (WebSocket/SSE) and control surfaces still answer 403. ⚠ Clients that treat 401 specially (refresh, sign-out) will now see it.

- **New auth method `signed` (both runtimes):** short-lived EdDSA (Ed25519) JWTs minted by the application, sent as `Authorization: Signed <token>`, verified against public keys only. Principal `anonymous:<audience>`, claims `{ via: 'signed', sub? }`. TypeScript: `authConfig.signed = { keys, audience, maxLifetimeSec?, leewaySec? }`. Rust: `ProxyConfig.signed` and `ServerOptions.signed` (`SignedSettings`; a `ServerOptions` struct literal needs `signed: None`), `gatecast_core::oidc::verify_signed`, and a `signed` block in `gatecast-server`'s config file. See `docs/SIGNED-TOKENS.md`.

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
