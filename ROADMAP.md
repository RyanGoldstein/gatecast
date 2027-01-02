# Roadmap

Where gatecast stands and what is open. Grouped by area; **the order within and between areas is not set yet.** Every behaviour item lands in both the TypeScript and the Rust implementation (see `CLAUDE.md`, parity rule).

## Where it stands (0.6.0, 2027-01-01)

- **Published on npm:** `gatecast` 0.6.0 and the native addon families 0.2.5 (`@gatecast/native` with Linux and macOS packages, and the nine transport addons). Release notes: `CHANGELOG.md`.
- **Both runtimes are at parity** for the whole gateway: routing, auth (oidc / mtls / internal, optional or required), path policy and kill switches, origin checks, pub-sub messaging over SSE and WebSocket with topic authorization and revocation, RPC over WebSocket, peer mesh signalling and STUN, gRPC/REST transcoding, HTTP/3 (streamed bodies, RFC 9220 WebSockets), runtime reconfiguration, TLS reload, any number of surfaces, telemetry (64 instruments + spans), console → OpenTelemetry logs, and eleven pub-sub transports. Each is pinned by a conformance or cross-runtime suite.
- **Since 0.1.0, also in both runtimes:** function backends, typed streams (`gatecast.binary.v1`), GraphQL over the socket, replay with pattern resumes, QUIC-LB connection IDs, route lists, `logUpstream`, log timestamps, rejection logging, the gateway's own origin as same-origin, `caller()` in function backends, the `NODE_DEBUG=gatecast` debug lines, and the startup policy summary. Nothing is one runtime only; deliberate differences are in `PARITY.md`.
- **New in 0.6.0, in both runtimes:** route pipelines compiled once, for HTTP and for messaging (`docs/MODULES.md`); a plugins folder of WebAssembly components against the `gatecast:module` WIT contract (`docs/PLUGINS.md`); topic leadership, topic state, presence and large frames by reference; the browser client's `collab`, fastest-route publishes and tab channel; messaging without a broker (the `peer` transport, replay across instances, UDP gossip for membership); AWS request signing and a KMS session signer; OpenTelemetry setup; the connection registry; route allow lists; site and session presets.
- **Not on crates.io yet.**

## Open

### Releases and platforms
- **crates.io:** the `gatecast-*` crates and the two forks (`scripts/publish-crates`).
- **Retire the h3 forks** (`gatecast-h3`, `gatecast-h3-quinn`) once a released `h3` includes `Protocol::WEBSOCKET` — upstream `master` has it; the last release is 0.0.8 (May 2025). See `vendor/h3/PATCHED.md`.

### The Rust standalone server
`gatecast-server` passes the conformance suites but has never carried production traffic. Exit criteria:
- a production soak at parity with the TypeScript gateway;
- the standalone binary passing the full conformance suite as a deployed process.

### Web apps
Client module, React hooks, `attachGateway`, a Next.js example (`docs/WEB-APPS.md`) and replay (`docs/REPLAY.md`), pattern subscriptions included, are in.

### GraphQL (Track 181, `docs/GRAPHQL.md`)
- **The guard** in both runtimes: limits, introspection, persisted queries, telemetry, access by operation type (`requireAuth`).
- **GraphQL over the socket** (`graphql-transport-ws`), both runtimes: subscriptions from gatecast topics; queries and mutations on the route's backend.
- **GraphQL from OpenAPI** (`transcode: { expose: 'graphql' }`).

### The native listener
Wired (`docs/NATIVE-LISTENER.md`): plain proxying is served in Rust with built-in auth, `stripPrefix`, `upstreamTls`, full telemetry and HTTP/3. Still handed to JavaScript: hooks, messaging connections, custom auth plugins and per-route auth settings. Next:
- **Surfaces on dedicated ports** keep JavaScript listeners. Assessed 2026-12-06: such a surface serves only control endpoints, which the native listener hands to JavaScript anyway (the control plane is JavaScript's), so a native listener there would add a hop and gain nothing. Worth doing only together with a control plane in Rust under a TypeScript server — a redesign, not a listener change.

### HTTP/3
In both runtimes, off by default (`http3` feature in the Rust crates; TLS terminates in the gateway, as HTTP/3 requires). Shown in a real browser (2026-11-24, `scripts/h3-browser-check.mjs`): Chromium loads pages and fetches over `h3` from both runtimes, and on a returning visit races HTTP/3 from the remembered `Alt-Svc`.
- **Through a real deployment:** the same check against a deployed gateway, and a load-balancer guide (UDP passthrough, health checks for the UDP path).

### gRPC and transcoding
Code complete in both runtimes.
- **Route transcoding, next steps** (both directions for unary rpcs in both runtimes, `docs/TRANSCODING.md`: a REST backend to gRPC and gRPC-Web clients, and `expose: 'rest'`, a gRPC backend to REST clients): streaming rpcs; compressed messages; literal paths before templates when matching.

### Telemetry intake
- **Optional authentication** works on routes in both runtimes (`{ methods, required: false }`): a signed-in caller's principal reaches the collector in the principal header, anyone else is admitted anonymously. Open:
  - put the principal *inside* the telemetry (e.g. OTLP `enduser.id`), for collectors that ignore request headers — needs a decision on rewriting request bodies per format.
  - ⚠ An optional credential is not a security boundary: it improves attribution, it does not prevent anonymous submission.
- **Investigate an adaptive transport for browser OpenTelemetry.** Measure first: if HTTP/3 to the collector route beats a WebSocket, there is nothing to build. The likely high-value piece is OTLP over gRPC-Web through the gateway.

### Pub-sub transports
Kafka, AMQP and Postgres now run against real brokers in both runtimes and as a mixed fleet. **Open:** SNS's own AWS calls (subscribe, publish) have still never run against AWS.

## Decisions

- **Runtime plugins are WebAssembly components (0.6.0, `docs/PLUGINS.md`).** A plugins folder both runtimes load (`pluginsDir`): components built against `gatecast:module@0.6.0` run in `gatecast-server` (wasmtime) and under Node (jco), sandboxed, with the same results; under Node a folder may also hold JavaScript plugins. HTTP phases (authenticate, on-request, on-response) now; messaging runs as modules since 0.6.0, and its WIT interface comes later (`docs/MODULES.md`). Transports stay cargo features. Native dynamic libraries stay out (`docs/dynamic-plugins.md`).
- **Parity:** one design, two implementations; a deliberate divergence is recorded in `PARITY.md`, an unrecorded one is a bug.
- **No environment reads in the libraries.** Both take typed config; mapping environment to config is the host application's job (`gatecast-server` has its own mapping).
- **HTTP/3 is optional** in the Rust crates (`http3` feature), so users who do not need QUIC do not link it.

## Security notes

Fixed before 0.1.0, kept here because the same mistakes are easy to reintroduce:
- **Bare-slash CIDR:** `10.0.0.0/` matched every address (`Number('') === 0`). Found by the differential suite between the runtimes.
- **Unanchored host patterns:** a host regex without anchors matched attacker-controlled `Host` values, and a WebSocket upgrade reached the message bus on routes that never asked for it. Host patterns are anchored and realtime is opt-in per route.
- **Anonymous publish:** WebSocket publishes are locked down, and `ALLOW_PATHS` / `DENY_PATHS` give operators a configuration-only kill switch.
