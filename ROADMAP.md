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
- the standalone binary passing the full conformance suite as a deployed process.

### HTTP/3
In both runtimes, off by default (`http3` feature in the Rust crates; TLS terminates in the gateway, as HTTP/3 requires). Shown in a real browser (2026-11-24, `scripts/h3-browser-check.mjs`): Chromium loads pages and fetches over `h3` from both runtimes, and on a returning visit races HTTP/3 from the remembered `Alt-Svc`.
- **Dual-stack QUIC listener.** Both runtimes bind QUIC on `0.0.0.0` (IPv4 only). A client that resolves the host to IPv6 first (`localhost` → `::1`, dual-stack networks) gets nothing on UDP and stays on TCP. Proposal: bind `[::]` dual-stack, falling back to `0.0.0.0` where IPv6 is unavailable — needs a decision on the fallback.
- **`gatecast-server` environment mode: `TLS_CERT`/`TLS_KEY` secure only QUIC** — TCP stays plaintext, so `Alt-Svc` (honoured only on HTTPS) never reaches a browser. The config file's `tls` block secures both. Document it, or apply TLS to TCP in environment mode too (environment mode is deprecated).
- **Protocol version in telemetry** (both runtimes): neither records whether a request came over HTTP/1.1, HTTP/2 or HTTP/3 — a new attribute on `proxy.http.*` (`network.protocol.version`), added in both at once.
- **WebSockets over HTTP/2** (RFC 8441, extended CONNECT), both runtimes: today browsers open an HTTP/1.1 connection for them.
- **Through a real deployment:** the same check against a deployed gateway, and a load-balancer guide (UDP passthrough, health checks for the UDP path).

### gRPC and transcoding
Code complete in both runtimes.
- **`x-grpc-streaming: server|client|bidi`** OpenAPI extension, since OpenAPI cannot express streaming.
- **Route transcoding, next steps** (v1 serves a REST backend to unary gRPC-Web clients in both runtimes and native gRPC clients in Rust, `docs/TRANSCODING.md`): `expose: 'rest'` (a gRPC backend served to REST clients); native gRPC in TypeScript (needs an HTTP/2 listener); streaming rpcs; compressed messages.
- **Exit criterion:** a golden corpus round-trips identically through both engines.

### Telemetry intake
- **Optional authentication** works on routes in both runtimes (`{ methods, required: false }`): a signed-in caller's principal reaches the collector in the principal header, anyone else is admitted anonymously. Open:
  - put the principal *inside* the telemetry (e.g. OTLP `enduser.id`), for collectors that ignore request headers — needs a decision on rewriting request bodies per format.
  - ⚠ An optional credential is not a security boundary: it improves attribution, it does not prevent anonymous submission.
- **Investigate an adaptive transport for browser OpenTelemetry.** Measure first: if HTTP/3 to the collector route beats a WebSocket, there is nothing to build. The likely high-value piece is OTLP over gRPC-Web through the gateway.

### Pub-sub transports
Kafka, AMQP and Postgres now run against real brokers in both runtimes and as a mixed fleet. **Open:** SNS's own AWS calls (subscribe, publish) have still never run against AWS.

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
