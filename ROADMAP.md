# Roadmap

Where gatecast stands and what is open. Grouped by area; **the order within and between areas is not set yet.** Every behaviour item lands in both the TypeScript and the Rust implementation (see `CLAUDE.md`, parity rule).

## Where it stands (0.1.0)

- **Both runtimes are at parity** for the whole gateway: routing, auth (oidc / mtls / internal, optional or required), path policy and kill switches, origin checks, pub-sub messaging over SSE and WebSocket with topic authorization and revocation, RPC over WebSocket, peer mesh signalling and STUN, gRPC/REST transcoding, HTTP/3 (streamed bodies, RFC 9220 WebSockets), runtime reconfiguration, TLS reload, any number of surfaces, telemetry (37 instruments + spans), console → OpenTelemetry logs, and eleven pub-sub transports. Each is pinned by a conformance or cross-runtime suite.
- **Not published yet.** First release: 0.1.0 to npm and crates.io.

## Open

### Releases and platforms
- **Publish 0.1.0** (npm: `gatecast`, `@gatecast/native` + six platform packages; crates.io: the `gatecast-*` crates and the two forks).
- **macOS addon packages.** Never published before; the release workflow now builds darwin-arm64 and darwin-x64 on macOS runners. Until they ship, macOS runs every stage in JavaScript.
- **Retire the h3 forks** (`gatecast-h3`, `gatecast-h3-quinn`) once a released `h3` includes `Protocol::WEBSOCKET` — upstream `master` has it; the last release is 0.0.8 (May 2025). See `vendor/h3/PATCHED.md`.

### The Rust standalone server
`gatecast-server` passes the conformance suites but has never carried production traffic. Exit criteria:
- a production soak at parity with the TypeScript gateway;
- published latency numbers per hook-mask class (which stages run native vs JavaScript);
- the standalone binary passing the full conformance suite as a deployed process.

### HTTP/3
In both runtimes, off by default (`http3` feature in the Rust crates; TLS terminates in the gateway, as HTTP/3 requires). `Alt-Svc` advertisement is in place.
- **End-to-end proof:** a browser negotiating HTTP/3 through a real deployment, not just the test harness.
- **Deployment guide:** HTTP/3 needs UDP to the gateway and TLS material in the process; document the load-balancer patterns that allow it (UDP passthrough, health checks for the UDP path).

### gRPC and transcoding
Code complete in both runtimes.
- **Emit real `google.api.http` annotations** in the generated descriptor, so Envoy, gRPC-Gateway and `buf` can consume the output directly (today the HTTP rules are returned beside the descriptor).
- **`x-grpc-streaming: server|client|bidi`** OpenAPI extension, since OpenAPI cannot express streaming.
- **Exit criteria:** a golden corpus round-trips identically through both engines, and one real OpenAPI spec serves both a REST and a gRPC client against a single backend.

### Peer mesh and STUN
Built and published, off unless enabled.
- **Client adoption:** examples and a guide for `client.mesh(topic)`, including relay-only readers.
- **Candidate policy guidance:** `lan` (default; no public IP leaves a browser) vs `all` (direct connections across the internet, but members learn each other's public IPs). A privacy decision for each deployment, so the docs must say so plainly.
- **STUN deployment guide** (a UDP listener reachable by browsers).

### Telemetry intake
- **Optional authentication** exists (`{ methods, required: false }`). Open:
  - carry the principal to the collector as an attribute, so telemetry can be attributed per user without requiring sign-in;
  - a signed, short-lived token for unauthenticated pages — issued by the application, verifiable by the gateway, no user identity needed.
  - ⚠ An optional credential is not a security boundary: it improves attribution, it does not prevent anonymous submission.
- **Investigate an adaptive transport for browser OpenTelemetry.** Measure first: if HTTP/3 to the collector route beats a WebSocket, there is nothing to build. The likely high-value piece is OTLP over gRPC-Web through the gateway.

### Pub-sub transports
Kafka, AMQP and Postgres (and SNS's own AWS calls) are compiled and wire-pinned but have not run against a real service. Run the live suites (`KAFKA_TEST_BROKERS`, `AMQP_TEST_URL`, `POSTGRES_TEST_URL`) before relying on them.

### Redis key-prefix delimiter (proposed)
A configured `REDIS_KEY_PREFIX`/`keyPrefix` that ends in `:` gets a second `:` appended, in the connection registry's keys and in the Redis transport's channel names (`app:env::pubsub:<topic>`). Proposed fix: strip exactly one trailing `:` before joining, in both runtimes. ⚠ Changing channel names means old and new instances do not hear each other during a rolling deploy where messaging is on — ship it as a minor version with that note.

### Documentation
- `packages/gatecast/README.md` predates peer mesh, surfaces and the transport set — refresh it.
- Regenerate the OIDC test fixtures with a neutral audience (they are JWTs signed with a discarded throwaway key).

## Decisions

- **Runtime (dynamic) plugins: deferred.** No need while every plugin is first-party (`docs/dynamic-plugins.md`). If it returns: WebAssembly components (wasmtime + WIT) for hooks and auth, cargo features for transports — never native dynamic libraries.
- **Parity:** one design, two implementations; a deliberate divergence is recorded in `PARITY.md`, an unrecorded one is a bug.
- **No environment reads in the libraries.** Both take typed config; mapping environment to config is the host application's job (`gatecast-server` has its own mapping).
- **HTTP/3 is optional** in the Rust crates (`http3` feature), so users who do not need QUIC do not link it.

## Security notes

Fixed before 0.1.0, kept here because the same mistakes are easy to reintroduce:
- **Bare-slash CIDR:** `10.0.0.0/` matched every address (`Number('') === 0`). Found by the differential suite between the runtimes.
- **Unanchored host patterns:** a host regex without anchors matched attacker-controlled `Host` values, and a WebSocket upgrade reached the message bus on routes that never asked for it. Host patterns are anchored and realtime is opt-in per route.
- **Anonymous publish:** WebSocket publishes are locked down, and `ALLOW_PATHS` / `DENY_PATHS` give operators a configuration-only kill switch.
