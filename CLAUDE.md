# CLAUDE.md

Guidance for Claude Code (and anyone) working in this repository.

## What this is

gatecast is a realtime edge gateway with two implementations of one design:

- **TypeScript** — `packages/gatecast` (npm `gatecast`): routing, auth plugins (oidc / mtls / internal), pub-sub over SSE and WebSocket with topic authorization, peer mesh + STUN, HTTP/3 advertisement, OpenTelemetry instruments, and a per-request module pipeline.
- **Rust** — `crates/gatecast-*` (crates.io) and the napi addon `packages/native` (npm `@gatecast/native`), which can run pipeline stages natively, plus a standalone binary (`gatecast-server`).

Neither library **reads the environment**. Both take typed config; turning env into config is the embedding application's job.

## ⚠ Parity rule — every behaviour change lands in BOTH languages

TypeScript and Rust are two implementations of ONE gateway. Any change to behaviour in one — a feature, a fix, a security change, a config field, an instrument, a wire format — is made in the other in the same change, unless it is genuinely language-specific (the JS plugin loader, React bindings, napi glue).

- Put each decision in a **pure function with the same name in both** (`packages/gatecast/src/<x>.ts` ⇄ `gatecast_core::<x>`), export it from `gatecast-napi`, and pin it with a conformance test in `packages/gatecast/test/conformance/` (TS vs the addon over a table of inputs). Every parity bug so far was a *decision* difference.
- Behaviour that only shows end to end goes in `packages/gatecast/test/cross-runtime/` (the same session against `startServer` and `gatecast-server`).
- A deliberate divergence is written down in `PARITY.md`; an unrecorded difference is a bug.
- Prove each new test can fail (one mutation), then restore.

## Commands (from the repo root)

```bash
npm install
npm run build:debug -w @gatecast/native   # after ANY Rust change, before the TS suites
cargo build -p gatecast-server            # the cross-runtime suites run this binary
npm test                                  # cargo test --workspace + vitest
npm run checks                            # + clippy (warnings are errors via [workspace.lints]; also without `http3`), addon build, TS build and typecheck
```

`node scripts/bench-gateways.mjs` measures each engine setup's overhead (see `docs/PERFORMANCE.md`).

`node scripts/gen-transcode-golden.mjs` (after `npm run build -w gatecast`) regenerates the transcoding golden corpus — only for an intended wire change; review the diff.

`cargo run -p gatecast-codec --example gen_google_api` regenerates the vendored `google.api.http` descriptors (`crates/gatecast-codec/data/google-api.binpb` and its TypeScript twin) — never edit those by hand.

`scripts/version <x.y.z>` sets one version everywhere (every package.json and the Cargo workspace).

## Live broker tests

Kafka, AMQP and Postgres have live suites in both runtimes, skipped unless their URL is set:

```bash
podman run -d --name gatecast-live-kafka -p 19092:9092 -e JAVA_TOOL_OPTIONS=-XX:UseSVE=0 \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:19092 \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false docker.io/apache/kafka:3.9.0
podman run -d --name gatecast-live-rabbit -p 15672:5672 docker.io/library/rabbitmq:3.13
podman run -d --name gatecast-live-pg -p 15432:5432 -e POSTGRES_PASSWORD=gatecast-test -e POSTGRES_DB=gatecast docker.io/library/postgres:16
npm install --no-save kafkajs amqplib pg
export KAFKA_TEST_BROKERS=127.0.0.1:19092 AMQP_TEST_URL=amqp://guest:guest@127.0.0.1:15672/%2f \
  POSTGRES_TEST_URL=postgres://postgres:gatecast-test@127.0.0.1:15432/gatecast
cargo test -p gatecast-proxy --features transports-all --test transports LIVE
cargo build -p gatecast-server --features transports-all
npx -w gatecast vitest run test/cross-runtime/pubsub.parity.test.ts test/kafka-live.test.ts
```

Redis (replay, and the native pub-sub transport — `engine: { pubsub: 'native' }`):

```bash
podman run -d --rm --name gatecast-live-redis -p 16379:6379 docker.io/library/redis:7-alpine
REPLAY_REDIS_URL=redis://127.0.0.1:16379 REDIS_TEST_URL=redis://127.0.0.1:16379 npm run checks
```

The native pub-sub stage per transport: the main addon carries redis and elasticsearch; each broker client is its own addon package (`packages/native-<transport>`, crate `gatecast-napi-<transport>`), generated with `node scripts/new-transport-addon.mjs <transport>` and then added to the `[workspace]` members, the npm workspaces and `release.yml`'s `addon` matrix. Kafka, natively, in a mixed fleet:

```bash
npm run build:debug -w @gatecast/native-kafka
cargo build -p gatecast-server --features transports-all
npm install --no-save kafkajs
KAFKA_TEST_BROKERS=127.0.0.1:19092 npx -w gatecast vitest run test/cross-runtime/pubsub-native.parity.test.ts
```

The other transports, the same way (each case runs when its variable is set; build its addon with `npm run build:debug -w @gatecast/native-<transport>` and install its JavaScript client `--no-save`: `amqplib`, `pg`, `nats`, `mqtt`, `@aws-sdk/client-kinesis`):

```bash
podman run -d --rm --name gatecast-live-nats -p 14222:4222 docker.io/library/nats:2
podman run -d --rm --name gatecast-live-mqtt -p 11883:1883 docker.io/library/eclipse-mosquitto:2 mosquitto -c /mosquitto-no-auth.conf
podman run -d --rm --name gatecast-live-localstack -p 14566:4566 -e SERVICES=kinesis docker.io/localstack/localstack:4.4.0
AMQP_TEST_URL=amqp://guest:guest@127.0.0.1:15672/%2f POSTGRES_TEST_URL=postgres://postgres:gatecast-test@127.0.0.1:15432/gatecast \
  NATS_TEST_URL=nats://127.0.0.1:14222 MQTT_TEST_URL=mqtt://127.0.0.1:11883 MULTICAST_TEST=1 \
  KINESIS_TEST_ENDPOINT=http://127.0.0.1:14566 npx -w gatecast vitest run test/cross-runtime/pubsub-native.parity.test.ts
```

GCP Pub/Sub, on the emulator. ⚠ The image's `gcloud` dies with an illegal instruction in the podman VM, so the emulator is launched directly; install `@google-cloud/pubsub --no-save` and build `@gatecast/native-gcp-pubsub`:

```bash
podman run -d --rm --name gatecast-live-gcp -p 18085:8085 gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators \
  /google-cloud-sdk/platform/pubsub-emulator/bin/cloud-pubsub-emulator --host=0.0.0.0 --port=8085
GCP_TEST_EMULATOR=127.0.0.1:18085 npx -w gatecast vitest run test/cross-runtime/pubsub-native.parity.test.ts
```

SNS is not run locally: both runtimes require `https` subscriptions and confirmation URLs, and LocalStack's are `http`.

⚠ Kinesis, SNS and GCP: emulators on loopback only. This Mac's default AWS credential chain can write to a real account; the Kinesis case refuses a non-loopback endpoint and sets dummy credentials, a fixed region and no shared config before any SDK call.

`REDIS_TEST_URL` also turns on `scripts/check-native-pubsub-exit.mjs` in `npm run checks`: a server with the native transport stops and the PROCESS exits by itself (the transport's callback into JavaScript must not hold the event loop open).

`JAVA_TOOL_OPTIONS=-XX:UseSVE=0` works around the JVM crashing (SIGILL) on Apple M4 inside a Linux VM. Auto-creation is off on purpose: it is the case the topic-creation code exists for.

## HTTP/3 in a real browser

`node scripts/h3-browser-check.mjs --runtime ts|rust` (needs openssl and `npm install --no-save playwright`) makes a throwaway certificate, starts the gateway with TLS and HTTP/3, and reports the protocol Chromium used — forced over QUIC, and by `Alt-Svc` discovery across a relaunch. Chromium ignores `Alt-Svc` on a connection whose certificate error was waived, so discovery needs a trusted certificate: `H3_CERT`, `H3_KEY` and `H3_TRUSTED=1` with a CA you trusted (remove it afterwards). Use `127.0.0.1`, not `localhost` — QUIC binds IPv4 only (see ROADMAP).

## Releasing

1. `scripts/version <x.y.z>` — every package.json, the npm pins between them, the Cargo workspace and internal crate versions, both lockfiles. The forks in `vendor/` keep their upstream versions.
2. Commit, then `git tag v<x.y.z>` and push the tag.
3. `.github/workflows/release.yml` re-runs the checks, builds the addon on six targets (macOS runners for darwin, zig cross-compiles for Linux), then publishes npm (platform packages → `@gatecast/native` → `gatecast`, with provenance) and crates.io (`cargo publish --workspace`; forks only if their version is new).

⚠ Publishing is a **dry run** until the repository variable `PUBLISH` is `true`. Secrets: `NPM_TOKEN`, `CARGO_REGISTRY_TOKEN`. Locally, `node scripts/publish-npm.mjs` and `scripts/publish-crates` dry-run the same steps.

**Without a runner, on a Mac** (Rust with the six targets, zig, cargo-zigbuild; `npm install --package-lock=false` until the lockfile has the platform packages — `npm ci` once it does):

1. `npm run release:version -- <x.y.z>` (`--minor` for a breaking release, `--dry-run` to only print). `gatecast` takes `<x.y.z>`; each addon family (a loader and its six platform packages, pinned to each other exactly) is compared with what npm holds at its current version by **source fingerprint** (`scripts/release-lib.mjs`: every workspace crate its napi crate reaches, the external crate versions, the loader's own files, versions left out — a binary's bytes differ every build, so they cannot say "changed"). Unchanged: it keeps its version and is not published. Changed: a patch bump (or minor). Not on npm yet: it keeps its version. The fingerprint is recorded in the loader's `package.json` (`gatecastSource`) and published with it; `gatecast`'s range on `@gatecast/native` is `^<its version>`. The crates keep their versions (not published until Rust parity). Commit, then tag `v<x.y.z>`.
2. `npm run release:build` builds every addon for every platform, the loaders and the TypeScript package (over an hour).
3. `npm run release:plan` shows what is not on npm yet; `npm run release:stage` stages it (no 2FA); `npm run release:approve -- --otp=<code>` publishes it.

`scripts/publish-npm.mjs` takes each package at its own version, one at a time; asks the PUBLIC registry, anonymously, whether it is already there (no account, not the rate limit); remembers what it staged, approved or published in `<tmp>/gatecast-release-<version>.json`, keyed `name@version` (`--fresh` forgets), so a rerun asks npm nothing about those; pauses 20 s after every authenticated npm request (`--pace=`); waits out a 429 (`--backoff=`, 300 s); reads only npm's `npm error` lines for a verdict; and, when the one-time code expired, asks for a fresh one in the terminal. It refuses to stage or publish while a platform binary is missing (`--allow-missing` skips them), while a build is **stale** (a binary older than the newest source it is built from, or `dist` older than `src` — a pull without a rebuild), or while a loader's recorded fingerprint is not its source's (run `release:version` again). Script names match aigile's.

## Layout

| Path | What |
|---|---|
| `crates/gatecast-core` | pure decisions (no I/O): routing, hosts, auth, topics, peer mesh, STUN |
| `crates/gatecast-codec` | gRPC / REST transcoding |
| `crates/gatecast-http3` | HTTP/3 (behind the `http3` feature) |
| `crates/gatecast-proxy` | the Rust pipeline, pub-sub transports, telemetry |
| `crates/gatecast-server` | standalone binary |
| `crates/gatecast-napi`, `crates/gatecast-wasm` | addon and wasm builds (not published to crates.io) |
| `packages/gatecast` | the TypeScript library |
| `packages/native` | the addon loader + one npm package per platform (`npm/<platform>`) |
| `vendor/h3`, `vendor/h3-quinn` | forks published as `gatecast-h3` (h3 0.0.8 + RFC 9220 `:protocol: websocket`) and `gatecast-h3-quinn` (built on it); see `vendor/h3/PATCHED.md` |

## Conventions and landmines

- Never `any`; strict types. A `reject` reason goes to the log, never the response body (both languages).
- Identity: listener facts (`Forwarded`, verified client cert) are applied at context construction; the principal is asserted by `forward` from `ctx.principal`, stripping any inbound value.
- `hooks.onResponse` runs only over a response from later in the array (`respondedBy === 'forward'`).
- Peer mesh: `signalEligible` must be applied on EVERY delivery path (local fan-out, publish, the publish endpoint, directed-transport callbacks); a path that skips it leaks SDP (IP addresses) to non-members.
- Cargo: `split-debuginfo = "off"` keeps `target/` from accumulating hundreds of thousands of object files; run `cargo clean` when you are done for a while.
