# Realtime messaging parity — TypeScript (gatecast) ↔ Rust (this repo)

**Status 2026-10-02.** Inventory of every messaging behaviour, with where each
runtime stands. The TypeScript pipeline is the reference; Rust matches it or
the gap is listed here. Update the row when a gap closes — this file is the
checklist, not a design doc.

Legend: ✅ parity · 🔶 partial · ❌ absent in Rust · 🔒 security-relevant

## Phase 1 — Rust-only security defects

| Behaviour | Rust before | Now |
|---|---|---|
| 🔒 HMAC secret for callback URLs | hex of start-time nanos (guessable) | ✅ 32 bytes from the OS CSPRNG |
| 🔒 Connection ids | time-seeded xorshift (predictable) | ✅ RFC 4122 v4 UUIDs, as `randomUUID()` |
| 🔒 `{action:'auth'}` frame with a `topic` | treated as a PUBLISH — the token fans out | ✅ handled before the topic check, never published |
| SSE connection close | never removed from the registry (leak; mesh never told) | ✅ removed when the stream ends |

## Phase 2 — Identity at connect (route admission) — ✅ done

| Behaviour | TS | Rust now |
|---|---|---|
| Where a client connects | the route's own path: SSE (`Accept: text/event-stream`) or WebSocket upgrade | ✅ same (`lib.rs::admit`); SSE is never proxied upstream |
| 🔒 `messaging` gate | 404 before auth | ✅ 404 before auth |
| 🔒 Connect-time authentication | route's auth scheme; 403 on failure | ✅ route's selector via `auth::authenticate` (OIDC); 403; optional auth admits anonymously |
| 🔒 Route auth selector on HTTP requests: one method, several, or optional (`{ methods, required: false }`) | `normaliseAuth`; optional verifies if offered, admits anonymously otherwise | ✅ `Route.auth: Option<AuthSelector>`, `AuthSelector::from_json` for config; `AuthModule` admits anonymously when optional (was: Rust routes held one required method, ran only required selectors, and read a non-string `auth` in ROUTES as none). Pinned by `tests/authenticated.rs` `OPTIONAL_*` ⇄ `test/optional-route-auth.test.ts` |
| Connection record | route, principal (claims incl. `exp`), transport | ✅ `Admission`: route, handler, principal, selector |
| Connection details | `{connectionId, callbackUrl, messageUrl}`, absolute URLs | ✅ absolute (`X-Forwarded-Proto`/TLS + `Host`) |
| `{prefix}/client`, `/worker` | serve the browser bundles | ✅ serve them when configured (`clientBundle`/`workerBundle`), else 404 — never a connection |
| `{prefix}/yjs.js` (the embedded Yjs, for `client.collab(topic)` with no adapter) | `browser-bundle.ts` (`getYjsJS`, built into `dist/served/yjs.js`), served as the client is (`yjs.<hash>.js`, immutable) | ✅ served from `control.yjsBundle` / `YJS_BUNDLE` when configured, else 404; `BundlePath.yjs` held to `bundle-paths.json`; `messaging_parity.rs`; `test/cross-runtime/mid.parity.test.ts` (same bytes, headers and redirect) |
| Credential subprotocol | `bearer.` echoed (`selectSubprotocol`) | ✅ echoed; Rust default prefix is now `bearer.` |
| `POST {prefix}/message/{id}` (SSE clients' pub-sub actions) | handled; reply returned and pushed | ✅ pub-sub actions; 405 for non-POST. Forwarding non-pub-sub bodies to a backend: 501 (roadmap) |

## Phase 3 — Topic authorization and lifecycle — ✅ done

Pure rules shared by name: `src/messaging-rules.ts` ↔ `gatecast_core::messaging_rules`,
pinned by `test/conformance/messaging-rules.conformance.test.ts` (200 random
cache scripts replayed through both, plus grids).

| Behaviour | TS | Rust now |
|---|---|---|
| 🔒 `onTopicAuth` on subscribe / unsubscribe / publish / mesh hello | yes | ✅ `on_topic_auth`, with `transport` and `message` in the context |
| Decision cache | key, `ttlMs`, `unavailable` never cached, single-flight, 10 000 | ✅ `TopicDecisionCache` (same eviction order) + `OnceCell` single-flight |
| Refusal envelopes | `Forbidden`, `Unavailable` + `retryAfterMs`, `Connection not found` | ✅ same fields |
| 🔒 Sender stamping | `sender` = verified principal | ✅ `stamp_publish` |
| 🔒 Credential expiry downgrade | timer at `exp`; push `expired` | ✅ generation-guarded task; a negative `exp` is now "already expired" in BOTH (was "never" in Rust) |
| Re-auth `{action:'auth', token}` | same-subject → `authenticated {id, expiresAt?}` | ✅ against the route's selector with the pipeline's own OIDC/JWKS |
| 🔒 Revocation | `revoke(...)` → `revoked`, forget decisions, mesh `bye` | ✅ `ControlPlane::revoke` |
| Mesh hello | writer / reader / refused | ✅ |
| `on_connected` / `on_disconnected` (+ disconnect delay) | yes | ✅ (`disconnect_delay_ms`) |
| Unsubscribe from an unknown connection | error | ✅ error |
| Publish endpoint body | JSON object required (400 `Invalid JSON`), `{...parsed, topic}` | ✅ |
| Frames handled concurrently | per-message async handlers | ✅ each frame on its own task |
| Server-side topic handlers `server.on('topic', [pattern], handler)` | after client and backend publishes, in order, never signals | ✅ `ControlPlane::on_topic` / `off_topic` |
| `startServer` options for realtime | control endpoints, OIDC, internal CIDRs | ✅ `ServerOptions.control`, `control_endpoints`, `oidc`, `internal_cidrs`; `auth::oidc_settings_from` maps the shared `JWKS_URI`/`JWT_*` names |
| Principal `token` / `internal` | yes | ✅ |

## Cross-runtime

`gatecast/test/cross-runtime/messaging.parity.test.ts` runs one scripted
client session against `startServer` and `gatecast-server` and requires identical
transcripts.

`gatecast/test/cross-runtime/webhooks.parity.test.ts` does the same for webhook
intake: replies, refusals, and the published message byte for byte.

`gatecast/test/cross-runtime/replay.parity.test.ts` does the same for replay
(`docs/REPLAY.md`): ids, resumes, gaps, the publish endpoint — key order included.
With `REPLAY_REDIS_URL` it also runs a mixed fleet on one Redis store, each
runtime resuming from what the other recorded, and requires each message to be
stored once.

`gatecast/test/cross-runtime/peer.parity.test.ts` runs the peer transport
(`docs/PEER-TRANSPORT.md`) across runtimes: the handshake between a TypeScript
transport and `gatecast-server` (and a wrong secret refused at both ends),
messages both ways in a fleet of one TypeScript and two Rust instances, replay
across instances without Redis in both directions (a late TypeScript instance
answered from Rust memory, a late Rust one from TypeScript memory), and topic
leadership handing over when the TypeScript leader's instance stops.

`gatecast/test/cross-runtime/gossip.parity.test.ts` runs gossip
(`docs/GOSSIP.md`) across runtimes: two TypeScript and two Rust instances on
the peer transport, given one seed and no peer `urls`, learn each other, their
peer transports dial what gossip found and messages cross both ways; a killed
Rust instance is found dead by both runtimes, and a TypeScript and a Rust
instance stopped in order are heard as leaving.


## Later phases — beyond authorization (roadmap)

| Behaviour | TS | Rust |
|---|---|---|
| Forwarding non-pub-sub client messages (WS frames, `POST /message`) to the backend | yes | ✅ `gatecast_proxy::client_message` — bare reply via `rpc::format_for_push`; `Unknown backend: <name>` when unresolved; route's `on_response` over the reply |
| RPC over WebSocket (`_ref` + `request`) | yes | ✅ in-flight cap (429), timeout on the response head (504), correlated frames (`rpc::response_frame` / `error_frame`, pinned by `rpc-frames.conformance.test.ts`) |
| `onMessage` hook (before pub-sub; body/headers/backend/path/method; SSE connection remap) | yes | ✅ `RouteHandler::on_message` |
| 🔒 `POST /message` passes the route's auth itself | yes | ✅ (was: any holder of a connection id acted as it) |
| 🔒 A client message cannot set the principal header | ❌ → ✅ fixed in BOTH | SSE POST headers and RPC `request.headers` (any casing) used to reach the backend; RPC now carries the verified principal only (`client-message-principal.test.ts`, `tests/client_messages.rs`) |
| Cross-runtime transcript covers RPC / bare / unknown backend | — | ✅ `messaging.parity.test.ts` |
| Pub-sub transport plugins (cross-pod) | all eleven | ✅ all eleven behind `gatecast_proxy::pubsub::PubSubTransport` — `redis` + `elasticsearch` always; sns, multicast, nats, kafka, mqtt, amqp, gcp-pubsub, kinesis, postgres each behind a cargo feature OFF by default (never in the napi addon). Same wire format (`gatecast_core::broadcast`, pinned by `pubsub-wire.conformance.test.ts`); mixed TS/Rust fleets proven for redis, elasticsearch and multicast (`test/cross-runtime/pubsub.parity.test.ts`). See "Beyond messaging" below |
| Redis key base: unset/empty prefix = default; exactly one trailing `:` dropped before `:pubsub:` | `redisKeyBase` / `redisChannel` | ✅ `gatecast_core::broadcast::redis_key_base` / `redis_channel`; pinned by `pubsub-wire.conformance.test.ts` (was: TS used an EMPTY prefix as-is, Rust as the default; both doubled a trailing `:`) |
| Transport hooks: client publish, mesh signals + byes, client subscribe/unsubscribe, close, inbound `deliver` | yes | ✅ fire-and-forget, as TS (`tests/pubsub_hooks.rs`) |
| 🔒 Revocation unsubscribes from the transport | ❌ → ✅ fixed in BOTH | a directed registry kept revoked subscriptions, so other pods kept delivering through the callback (`test/pubsub-revocation.test.ts`) |
| `callbackBaseUrl` (POD_IP) / dedicated callback port in callback URLs | yes | ✅ `ProxyConfig.callback_base_url` / `callback_port`; an application can derive it from `POD_IP` |
| Internal-auth header names (`InternalAuthConfig`) | yes | ✅ `gatecast_proxy::auth::InternalAuthConfig` (an application maps its own header settings) |
| ⚠ Configuration is TYPED; the library reads no environment | yes (`src/config.ts`) | ✅ `OidcConfig`, `InternalAuthConfig`, `PubSubConfig` — the embedding application maps its environment to them; gatecast-server keeps its own mapping |
| Server hooks `onClientSubscribe/Unsubscribe/Publish`, `onPublish` | yes | ✅ `handler::ServerHooks` via `ControlPlane::set_server_hooks`; `on_publish` wraps the transport (`PublishNext`); mesh signals bypass it, as in TS |
| Connection-metadata header allowlist | yes | ✅ `ServerOptions.connection_headers` → `ConnectionInfo.headers`; gatecast-server `connectionMetadata.headers` |
| 🔒 Origin allowlist on connections | yes | ✅ `gatecast_core::origins::OriginPolicy` on SSE, WebSocket and `POST /message` (403 before auth); `ALLOWED_ORIGINS` / `ORIGIN_REQUIRED`; pinned by `origins.conformance.test.ts` |
| 🔒 `ALLOW_PATHS` / `DENY_PATHS` / `AUTH_PATHS` / `PUBLIC_PATHS` / `DISABLED_PATH_STATUS` | yes | ✅ `ServerOptions.paths` (`PathPolicyConfig`), mapped by the embedding application; kill switch tested through the binary (`tests/kill_switch.rs`) |
| 🔒 Control-surface auth (`surfaceAllows`, `publishAuth`) | yes | ✅ each surface's `auth` (`ResolvedSurface.auth`) ahead of its control endpoints (405 before it, 403 on a required miss); gatecast-server `control.auth` / `CONTROL_AUTH` |
| 🔒 `internal` auth method (provenance; `x-internal-principal` / `x-internal-claims`) | yes | ✅ `gatecast_core::net::internal_principal`, on routes, connections and surfaces; pinned by `internal-auth.conformance.test.ts` |
| 🔒 `signed` auth method (application-minted EdDSA tokens) | `src/auth/plugins/signed.ts` (`verifySigned`, jose) | ✅ `gatecast_core::oidc::verify_signed` + `auth::SIGNED_METHOD`; same verdict on every jose-minted fixture (`signed.conformance.test.ts`, mutation-checked), lifetime boundary pinned |
| Trusted second surface (`surfaces.internal`, e.g. an `INTERNAL_PORT` setting) | yes | ✅ `ServerOptions.surfaces` — any number now, see "Beyond messaging" below |
| Connectionless publish with NO surface auth | served, startup warning | ⚠ refused without provenance — deliberate, fail-closed |
| Callback hooks + content-type wrapping, `delivered:false` | yes | ✅ `serve_callback`: `on_request`, signature (403 `Invalid signature`), `on_message` remap, 404, signal eligibility (202 `delivered:false`), `on_response`, `format_for_push` |
| Publish endpoint per-subscriber `onResponse` + content-type wrapping | yes | ✅ `ControlPlane::publish_endpoint`. The `decodePublishMessage` decoder is n/a (only SNS decodes; not ported) |
| Byte-level JSON key order (frames, envelopes, wrapped pushes) | `JSON.stringify` order | ✅ the same: `gatecast_core::json::Map` keeps insertion order and writes array-index keys first; pinned byte for byte by `messaging.parity.test.ts` and `json.rs`'s `key_order` test |
| Rejection line (`docs/REJECTIONS.md`): one warning per refused request, reason code, no credential or query | `rejection-log.ts` (`logRejection`, `joseRefusal`, `preferRefusal`) | ✅ `gatecast_core::rejection_log` + `gatecast_proxy::log::rejected`; same codes, line byte for byte, same multi-method choice, and the same reason from each verifier for every jose-minted fixture token (`test/fixtures/rejection-log.json`, `tests/rejection_log.rs` in both crates). The Rust verifier now checks `iss`, `aud`, `nbf`, `exp` in jose's order, so the reasons agree (verdicts unchanged); one recorded difference below |
| Telemetry (whole proxy) | 37 instruments + spans | ✅ same names/kinds/units (`telemetry.conformance.test.ts`) and attributes, recorded via the OpenTelemetry API (`gatecast_proxy::telemetry`, `tests/telemetry.rs`); the embedding application's binary installs the SDK + OTLP (`tests/telemetry_export.rs`). `transcode*` via `TranscodeTelemetry` (a `Transcoder` observer), `reconfigurations` by the `config` endpoint, HTTP/3 server requests through the pipeline (see "Beyond messaging" below) |
| The cluster (`cluster`, `$gatecast.cluster` hellos, pod-addressed control URLs) | `cluster-route.ts`, `getCluster` | ✅ `gatecast_core::cluster`, `gatecast_proxy::cluster::Cluster`; held to `test/fixtures/cluster.json`, mixed fleet in `test/cross-runtime/cluster.parity.test.ts` |
| Topic leadership: who leads, terms, grace, the subscribe reply's `leader` and `leader` pushes; Redis (one Lua script), transport-only (`members`) or memory | `leadership.ts`, `leadership-rules.ts` | ✅ `gatecast_proxy::leadership::Leadership`, `gatecast_core::leadership` (`leadership.lua` is the one script both load); held to `test/fixtures/leadership.json`; a mixed fleet agrees and hands over in `test/cross-runtime/leadership.parity.test.ts` |
| Topic state: `action: 'state'` (fenced by term), the upload POST (200/409/413/400), joining with state then replay then held live messages, waiting (`state: null` or `gap: true`) and `stateWanted` | `handleSetState`, `handleStateUpload`, `joinWithState`, `joinWaits`, `stateWantedFrame` | ✅ `ControlPlane::{state_action, state_upload}`, `serve_state_upload`, `join_with_state`, `join_waits`, `state_wanted_frame`; held to the fixture's `stateBoards`, `joins`, `wanted`, `held`, `joinWaits`; across runtimes with Redis and transport-only |
| Topic state moved without Redis: `state.request`, the signed answer POST, the 2 s wait, the kept copy | `TransferBook`, `transferWanted`, `replyUrlAllowed`, `handleTransferAnswer` | ✅ `TransferBook`, `transfer_wanted`, `reply_url_allowed`, `serve_transfer_answer`; held to the fixture's `transfer`; a joiner on each runtime gets the other's state |
| Frames by reference (`messaging.byReference`): kept frames, the `byRef` frame in place (naming the kept frame's `topic`), the single-use ref GET (200/404), `ttlMs`, `maxHeldBytes` | `by-reference-rules.ts` (`byRefFrame`, `frameTopic`), `by-reference.ts` (`byReferencePush`, `takeRef`) | ✅ `gatecast_core::by_reference` (`by_ref_frame`, `frame_topic`), `ControlPlane::{egress, take_ref}`; held to `test/fixtures/by-reference.json` (its `frames` and `topics`); a ref fetched through the other runtime's pod |
| Presence (`presence`): members of exact topics, the list before the subscribe reply, `join`/`update`/`leave` pushes, setting data (`not_member`, `too_large`, `invalid`, the writers' publish decision), across instances as `{ op: 'presence' }` with the lease | `presence-rules.ts`, `presence.ts`, `handlePresenceSet` | ✅ `gatecast_core::presence`, `gatecast_proxy::presence::Presence`, `ControlPlane::presence_action`; held to `test/fixtures/presence.json`; the same session frame for frame, and a mixed fleet over Redis, in `test/cross-runtime/presence.parity.test.ts` |
| Ephemeral publishes (`ephemeral: true`): delivered, never recorded, no `id` | `isEphemeral`, `recordForReplay` | ✅ `gatecast_core::replay::is_ephemeral`, `Replay::record`; held to `test/fixtures/ephemeral.json`; `test/cross-runtime/replay.parity.test.ts` |
| 🔒 Only the gateway's frames carry `"$gatecast": true`: added last to `leader`, `state`, `stateWanted`, `presence` and `byRef` frames; removed from every topic message (socket publish, message POST, publish endpoint, server publish and webhooks, transport deliveries, so replay and `byRef` GETs too) and from every backend body pushed (callbacks, backend replies, the publish endpoint's per-subscriber output, `caller().push`); the browser client reads those frames only with it, and a `byRef` only for its own `messageUrl` | `frames.ts` (`gatecastFrame`, `contentMessage` in `recordForReplay`, `contentPush` in `formatResponseForPush`), `browser/frames.ts` (`isGatecastFrame`) | ✅ `gatecast_core::frames` (`gatecast_frame`, `content_message` in `ControlPlane::record`, `content_push` in `rpc::format_for_push`, `Caller::push`); held to `test/fixtures/frames.json`; `test/cross-runtime/frame-forgery.parity.test.ts` tries every forgery by every path against both (was: every one of those frames could be forged by publishing its shape, the same in both runtimes) |
| 🔒 `revoked`, `expired` and peer-mesh `signal` frames are the gateway's own too; the greeting says so (`frames: 1`); a publisher's `_ref` reaches no other subscriber | `frames.ts` (`greetingFrame`, `revokedFrame`, `expiredFrame`, `signalFrame` on a callback, `echoCopy`; `contentMessage` drops `_ref`), `peer-mesh.ts` (`emitSignal`, `deliverSignal` mark where they push), `browser/frames.ts` (`framesMarked`, `ownFrame`: the field required for those three only after `frames: 1`), `ws.ts` (the graphql bridge's `revoked` needs the field) | ✅ `gatecast_core::frames` (`greeting_frame`, `revoked_frame`, `expired_frame`, `signal_frame` in `serve_callback` and `deliver_callback`, `echo_copy`, `gatecast_text` in `deliver_signal`, which the publish endpoint's signals now use too; `content_message` drops `_ref`), `websocket.rs` (the graphql bridge); held to the fixture's `greeting`, `built`, `echoes` and `signals`; `frame-forgery.parity.test.ts` (revoked, expired and signal forgeries by every path; `_ref` and the greeting against both), `messaging.parity.test.ts` (signals marked, including one at a callback), `graphql-ws.parity.test.ts` (a forged `revoked` does not end a subscription) (was: a publisher could drop a subscription, report a credential expired, feed a mesh a signal, end a graphql subscription, and hand every subscriber its `_ref`, the same in both runtimes; Rust's publish-endpoint signals skipped `deliver_signal`) |
| 🔒 A client publish's message id (`mid`) kept only when it names the publishing connection (socket and message POST); trusted paths keep theirs | `frames.ts` (`stampMid`, `publishMid`, `parseMid`), `pubsub-handler.ts` | ✅ `gatecast_core::frames::{stamp_mid, publish_mid, parse_mid}`, `control.rs` `publish_action`; held to the fixture's `mids` and `stamped`; `test/cross-runtime/mid.parity.test.ts` |
| Peer-mesh candidate policies (`all`, `private`, `lan`, `none`) enforced on signals | `signalWithinCandidates` (`browser/ice-candidates.ts`), `handleSignal` | ✅ `gatecast_core::peer_mesh::{CandidatePolicy, signal_within_candidates}`, `ControlPlane::signal`; held to `test/fixtures/peer-mesh-candidates.json`; `test/cross-runtime/messaging.parity.test.ts`. An unknown policy refuses to start in both; Rust's `PeerMeshConfig::policy()` reads one built in code without that check as `none` |
| The peer transport (`pubsub: 'peer'`): discovery (`dns` re-resolved, `urls`, `hello` bases), one WebSocket per pair (`gatecast.peer.v1` at `{prefix}/peer` on the callback surface, smaller tag's dial kept), the HMAC challenge/auth/accept handshake (4401/4000/4009), the network gate (403/404/400), interest deltas and chunked full lists, recorded and cluster messages to every peer, bounded queues dropping the oldest with `lost`, replay holes, 10 instruments | `peer-rules.ts` (pure rules), `peer.ts` (`PeerTransport`), `interest.ts` | ✅ `gatecast_core::peer` (same names, held to `test/fixtures/peer.json`, every constant included), `gatecast_proxy::pubsub::peer::PeerTransport`; `tests/peer.rs` live; mixed fleet in `test/cross-runtime/peer.parity.test.ts` |
| Gossip (`gossip`): SWIM membership and failure detection over unicast UDP (probe, `ping-req` through k = 3, suspect, dead, refutation by incarnation, piggybacked changes, paged `sync`, `leave`), the signed datagram and its checks (networks, size, signature, timestamp window, sequence numbers), the amplification bound, the registry fed instead of `hello`, the peer transport's digests and `sync` frame, 7 instruments | `gossip-rules.ts` (pure rules and `GossipMachine`), `gossip.ts` (`Gossip`), `cluster.ts`, `peer.ts` | ✅ `gatecast_core::gossip` (same names, held to `test/fixtures/gossip.json` step by step), `gatecast_proxy::gossip::Gossip`, `Cluster::enable_gossip`, `PeerHandle`'s gossip methods; `crates/gatecast-proxy/tests/gossip.rs` live; mixed fleet in `test/cross-runtime/gossip.parity.test.ts` |
| Replay across instances without Redis: `replay.request` on `$gatecast.cluster`, the signed answer POST (`gatecast-replay` header; 200/403/404/413/400), the 1 s wait, memory answering only while whole (`wholeFrom`) | `replay-remote.ts` (`ReplayRemote`), `replay.ts` (`replayResume`, `replayMemorySince`, `noteReplayHole`), `ReplayAskBook` | ✅ `Replay::{ask_others, accept_answer, note_hole, memory_since}`, `ControlPlane::{replay_since, answer_replay_request}`, `ReplayAskBook`; `serve_replay_answer` |
| The browser client's side: `client.leadership(topic)` (`setState` over the socket or by POST, `whileLeader`), `byRef` frames resolved in order (a dropped one's topic joined again), `client.collab(topic, adapter)` (payload compression and codec), `client.presence(topic)`, ephemeral publishes, the mesh's candidate filters, delivering each `mid` once (`direct` publishes, the tab channel), the peer mesh on the shared connection (one member per browser, run in a tab) and the embedded Yjs loader | `browser/leadership.ts`, `browser/client.ts`, `browser/collab.ts`, `browser/presence.ts`, `browser/ice-candidates.ts`, `browser/dedupe.ts`, `browser/tab-channel.ts`, `browser/yjs-loader.ts`, the shared connection's hub (`shared/hub.ts`, `shared/shared-mesh.ts`) | n/a: one client for both runtimes (each serves the same bundle). Its wire is the rows above; `test/cross-runtime/leadership.parity.test.ts` runs it against both (a leader's POST on one, the joiner's by-reference state on the other) |

## Built in for 0.6.0 — pieces deployments had built themselves

| Behaviour | TS | Rust |
|---|---|---|
| SigV4 signing (path normalised as the AWS SDK does, values as given, `host`/`content-type`/`x-amz-*` signed), region from a host, the credential chain (static, web identity, container, IMDSv2) and its answers | `gatecast/aws` (`sigv4.ts`, `credentials.ts`) | ✅ `gatecast_core::aws` + `gatecast_proxy::aws::CredentialProvider` (feature `aws`); both held to `test/fixtures/aws.json`, generated from `@smithy/signature-v4` (`tests/aws.rs` ⇄ `test/aws.test.ts`) |
| `signAws` on a route: the forwarded request signed, the caller's `Authorization`/`x-amz-*` dropped, 502 without credentials | `signForAws` in `forwardStage` | ✅ `SignAwsModule` before `ForwardModule` (`Refuse502` without the feature) |
| KMS Ed25519 session signer (`TrentService.Sign`, `ED25519_SHA_512`, `RAW`); a failed signer answers the mint 503 | `kmsEd25519Signer`; `session.ts` | ✅ `KmsEd25519Signer` (same bytes as `LocalEd25519Signer`, `tests/aws_registry.rs`); `gatecast-server` `session.mint.kms` |
| OTLP settings from the environment (endpoints, headers, interval, service name) and the SDK setup (providers, resource attributes, flush on shutdown) | `gatecast/otel` `otlpSettings` / `setupTelemetry` | ✅ `gatecast_proxy::otel::{otlp_settings, setup}` (feature `otel`), which `gatecast-server` uses; both held to `test/fixtures/otel-env.json` (`test/otel.test.ts` ⇄ `crates/gatecast-proxy/tests/otel.rs`). Rust registers no context manager (none exists) and has no `debug` option; TypeScript's `shutdown()` is async, Rust's blocks and also runs on drop |
| `version` (start-up log, `service.version`) and `versionHeader` | `startServer({ version, versionHeader })` | ✅ `gatecast-server` config `version`, `versionHeader`, `responseHeaders`; `site.parity.test.ts` |
| `allowPaths`/`allowMethods` on a route (`=exact`, 404, `path_denied`/`method_denied`) | `routeAllow`, `allowStage` | ✅ `RouteAllow`, `AllowModule`; `test/route-allow.test.ts` (both listeners), `site.parity.test.ts` |
| `connectionRegistry` (SADD+EXPIRE / SREM+SCARD+DEL / SMEMBERS, key `<base>:<id>`) | `ConnectionRegistry`, `withRegistry`, `connectionsOf` | ✅ `gatecast_proxy::registry::ConnectionRegistry`, `ControlPlane::connections_of`; the command sequence in `tests/aws_registry.rs` ⇄ `test/registry.test.ts` |
| `site`, the shared session, `signed` derived from `session.accept`, the presets `browser`/`sessionMint`/`mount`, the `match` list | `site.ts` `expandRoutePresets`, `withDerivedOptions` | ✅ `gatecast_core::site::expand_route_presets`, `gatecast-server` `prepare_config`; held to `test/fixtures/site.json`; `test/cross-runtime/site.parity.test.ts` (same transcript and backend view) |
| Served browser bundles found and wrapped | `browser-bundle.ts` | ✅ `gatecast_proxy::served::{find, load, wrap, attach}`; `gatecast-server` `control.served` |

**Still different here:** on the native listener, a route with `signAws` or
`connectionRegistry` is handed to JavaScript (the signing and the registry
run in TypeScript there). The presets are not applied to TypeScript's
programmatic `hooks` option (handler files and JSON only).

## Beyond messaging — whole-proxy parity (closed 2026-10-04)

The whole-proxy tracker (`PARITY.md`) is retired: mTLS, runtime
reconfiguration, HTTP/3 through the pipeline (streamed, RFC 9220 WebSockets),
the not-found route, TLS reload, any number of surfaces, transcoding, all eleven
pub-sub transports and console → OpenTelemetry logs are in both runtimes, each
pinned by a `test/conformance/*` or `test/cross-runtime/*` suite. What remains
worth knowing:

**Deliberate differences**

| Where | TypeScript | Rust | Why |
|---|---|---|---|
| 🔒 Failed authentication on a required route (HTTP request) | **401** no valid credential, **503** could not be checked (a method threw — e.g. JWKS unreachable), **403** only when the route's own `onAuthorize` refuses an authenticated caller | ✅ `AuthModule`: 401 / 503 | aligned 2026-11-24 (was 403 in TypeScript, Ryan's decision); pinned by `test/auth-status.test.ts` ⇄ `authenticated.rs` |
| 🔒 JSON nested deeper than 256 arrays or objects | `JSON.parse` reads it (a `JSON.stringify` deep enough to overflow throws, and the frame is dropped with an error log) | refused as not JSON (`gatecast_core::json::MAX_DEPTH`) | the Rust reader recurses per level: a client's 4 KB frame 2,000 levels deep overflowed a worker thread's stack and aborted the server (found 2026-12-31). So does a body `contentPush` parses: a JSON body Rust cannot parse that could spell `$gatecast`, including one with a lone surrogate escape (`\ud800`, which a Rust string cannot hold), is pushed as `{ contentType, data }` where TypeScript strips it (the fixture's `rustPushed`) |
| Kafka consumption | a consumer group per pod | every partition read directly from LATEST | same delivery; no disposable group left behind per pod |
| SNS with verification OFF | delivery published, startup warning | still needs internal provenance | fail-closed: an unverified envelope proves nothing |
| SNS verified delivery | publish endpoint ungated | the verified signature counts as provenance | SNS posts from AWS's public address space |
| Connectionless publish, no surface auth | served, startup warning | refused without provenance | fail-closed |
| Console → OpenTelemetry | `initTelemetry({ overrideConsole })` patches `console.*` on the global provider | `gatecast_proxy::log::override_console(&provider, …)` — the Rust API has no global logger provider, so the host passes one; lines go through `gatecast_core::dp_info!/dp_warn!/dp_error!` | API-only library; the host picks the SDK and exporter |
| Optional transports | optional npm peer dependencies, loaded on demand | cargo features `transport-*`, OFF by default and never in the MAIN napi addon | a native addon cannot grow by a broker client. A TypeScript server can run a transport in Rust (`engine: { pubsub: 'native' }`, `pubsub/native-plugin.ts`): redis and elasticsearch from the main addon, and each broker client from its own optional package — `@gatecast/native-<transport>` for all nine others (Ryan, 2026-11-27: option C). Proven live in a mixed fleet: redis, kafka, amqp, postgres, nats, mqtt, multicast, kinesis (LocalStack), gcp-pubsub (emulator); sns built, not provable on LocalStack without weakening its https-only subscription and confirmation checks |
| `google.api.http` annotations in a compiled descriptor set | `annotateHttpRules` | ✅ `gatecast_codec::annotate::annotate_http_rules` — byte-identical (`annotate.conformance.test.ts`); vendored `google/*` descriptors from one generated binary |
| Rejection codes only one runtime can produce | `authorize_denied` (a route's `onAuthorize`; Rust's `AuthModule` has none), `claim_invalid` (jose's claim validation), `credential_rejected` from a custom plugin | Rust only reaches `credential_rejected` for a method its pipeline cannot run | the rejecting code exists on one side only |
| Rejection reason for an HMAC token naming a `kid` the key set does not hold | `algorithm_not_allowed` (jose refuses the algorithm before looking for a key) | `unknown_key` (no key first; its own `SymmetricKeyInJwks` refusal stays for an `oct` key that IS in the set, which its tests pin) | the verdict is the same; recorded in `rejection-log.json` as `{ typescript, rust }` |
| Rejection line `route` on a route-scoped path refusal and on an SSE client's message | left out | left out (`Decision::Refused` and the control plane do not carry the route's name) | kept identical rather than richer on one side |
| Debug lines (`NODE_DEBUG=gatecast`) | 65 `debug(…)` lines | ✅ 59 as `gatecast_core::dp_debug!`, same text (`test/cross-runtime/debug-lines.parity.test.ts` compares a proxied request, a path refusal and a socket session line for line). Not in Rust, for want of the machinery: the native-forwarder line, the thrown-error catch-all, "http3 requested but … unavailable", "surface server listening", and the plugin-discovery lines. Text that differs by nature: `[ws] protocol error` (Rust's `ProtocolError`, not Node `ws` codes), STUN `io::Error` text, topic denials (Rust decisions carry no custom reason), the `[pipeline] … rejected` reason (Rust's refusal text). An SSE request's `completed` comes when the stream closes in Rust, when it opens in TypeScript | the machinery is one runtime's |
| Startup policy summary (`effective policy:`) | `describePolicy` = `describePolicyData(summaryData(…))`; its runtime lines come from the engine resolution, `describeTls`, the OpenTelemetry probes and the native addon | `gatecast-server` prints it (`gatecast-server: <line>`) through the same renderer, `gatecast_core::policy_summary::describe_policy`, held to `test/fixtures/policy-summary.json`. Its runtime lines are its own: `engine: native (gatecast-server)`, a TLS line, and a telemetry line that says which providers `gatecast_proxy::otel::setup` installed (`telemetry: NO SDK REGISTERED` without an `OTEL_EXPORTER_OTLP_*ENDPOINT`); no trace-headers line. A route's row shows its name; no programmatic hooks, transport hooks or `matchPrincipal` rows | the runtimes are built differently; the rendering is one function |
| Whether compiled pipelines time their modules (`docs/MODULES.md`) | `pipelineMetricsEnabled()`: on when a MeterProvider is registered (the API says so), or as `setPipelineMetrics` says | `telemetry::pipeline_metrics_enabled`: on with the listener's own override (the napi bridge), else as `set_pipeline_metrics` says, ON by default; `gatecast-server` turns it on only when it exports metrics (`TelemetryGuard::metrics`) | the Rust OpenTelemetry API cannot say whether the global provider is the no-op one |
| Modules only one runtime has in the compiled array | `ipList` and `pathFilter` are modules; `hooks` always has a response phase | the IP lists and the path filter run in the shared prefix before the array; `hooks` has a response phase only when the handler's mask has `RESPONSE` | where each runtime already did the work; the order of what both run is the same |
| `engine: { modules: 'js' }` | every module runs in JavaScript; the native listeners still listen, and the native TCP listener hands every route over | no such setting: `gatecast-server` has no JavaScript to run modules in; under it the native listener simply receives every route as `jsOnly` | a Node-host choice of where modules run; the Rust side needs nothing new to honour it |
| The engine rule's refusal | the TypeScript server never refuses: it runs `node` modules and warns once per module per route | `gatecast-server` refuses to start on a `node` module (or a `jsOnly` route); the `gatecast-proxy` library keeps handing such a route over (native listener) or answering it 501 | only Node can run them; the text is one, held to `test/fixtures/module-hosts.json` |
| Peer transport TLS (an `https` peer base) | the certificate checked against Node's CAs (`NODE_EXTRA_CA_CERTS` adds more) | against the webpki roots | each runtime's usual client roots; peers normally connect over plain HTTP on the internal network |
| Gossip's socket | Node `dgram` (`udp4`, unref'd) | tokio `UdpSocket`; a send the socket cannot take at once is sent when it drains | each runtime's own UDP socket; both bind `0.0.0.0:port` and fail startup when they cannot |
| Peer transport in the TypeScript native engine | always the TypeScript transport (`engine: { pubsub: 'native' }` does not move it) | — | the napi addon has no peer listener; the transport is mostly I/O |
| Plugins from the plugins folder (`docs/PLUGINS.md`) | WebAssembly components through jco (instances in worker threads), and JavaScript plugins (`.js`, in-process, no sandbox) | WebAssembly components through wasmtime; a JavaScript plugin refuses the start, naming `gatecast compile` | only Node can run JavaScript; the components, their results and the refusal text are one (`test/cross-runtime/plugins.parity.test.ts`, `plugin-values.json`, `plugin-http-allow.json`) |
| A plugin's time limit | the worker running the instance is terminated at `timeoutMs` | epoch interruption (2 ms tick) and a wall timeout at `timeoutMs` | the same limit, each host's way of stopping a guest; both answer 500 and discard the instance |
| Plugins folder on a reconfigure | read again when its files changed; a folder that does not load keeps the set in force | read at startup only (`gatecast-server` has no route reconfigure) | the Rust server reconfigures no routes |
| A principal a plugin hands back changed | `via` is the plugin's name | Rust's `Principal` has no `via` | the field is TypeScript's; an unchanged principal is kept as it was in both, token included |
| `mtls` field split | `field()` splits an ESCAPED comma (`CN=Smith\, John` → `Smith\`) | the same | shared quirk, kept identical rather than fixed in one |

**Closed 2026-12-31 (a Node-only and a Rust-only deployment of one gateway):**

| Where | Before | Now |
|---|---|---|
| A callback posted with a Host no route matches (`callbackBaseUrl`'s `<pod IP>:<port>`) | TypeScript resolved the route by Host: 404 from the fallback route; Rust served it | both serve it with the connection's route (`control-hosts.json`) |
| `publish` when a transport is chosen by automatic selection | TypeScript derived no `publish` | both derive it whenever a transport runs |
| `POST /_/publish` on the public port, the internal surface hosting it | TypeScript 401 (passed to the routes), Rust 404 | 404 in both (`control-hosts.json`) |
| HTTP/3 bind port | TypeScript bound `http3BindPort`, else the TCP port; `gatecast-server` bound `H3_PORT` | both bind `http3BindPort`, else `http3Port`, else the TCP port (`docs/HTTP3.md`) |
| Embedded Rust `start_server` | no HTTP/3, `strip_prefix` or STUN | `ServerOptions.{http3, strip_prefix, stun}` |
| Subscribing from a connection hook | TypeScript `info.subscribe(pattern)`; Rust had none | `ConnectionInfo::{subscribe, unsubscribe}` |
| Metrics from the standalone Rust server | none exported (no MeterProvider) | `gatecast-server` exports OTLP/HTTP when `OTEL_EXPORTER_OTLP_*ENDPOINT` is set |

**Exercised against real services (2026-11-24):** Kafka 3.9, RabbitMQ 3.13 and
Postgres 16 — each runtime on its own (`tests/transports.rs` `*_LIVE_*`) and as a
MIXED fleet, a TypeScript pod and a Rust pod on one broker
(`test/cross-runtime/pubsub.parity.test.ts`, live cases). Behind
`KAFKA_TEST_BROKERS`, `AMQP_TEST_URL`, `POSTGRES_TEST_URL`; see CLAUDE.md. Kafka:
both runtimes create a missing topic with the broker's defaults (the first live
run found Rust dropped every message on a fresh broker). **Still not exercised:**
SNS's own AWS calls (subscribe, publish).

**Rules learned the hard way** — a conformance matrix must assert its VALID
cases are accepted (the first transcoding run had both engines refusing
everything); any build linking the AWS SDK carries two rustls providers, so
`gatecast_proxy::ensure_crypto_provider()` runs before TLS.

## Unreleased

| Behaviour | TS | Rust |
|---|---|---|
| The messaging control plane as modules, in the order `frames · mesh · leadership · state · presence · byReference`, compiled per route (at startup and on reconfigure), each present only when the route uses its feature; phases `action`, `subscribe`, `subscribed`, `unsubscribe`, `connect`, timed on `proxy.pipeline.module.duration` (`docs/MODULES.md` "Messaging modules") | `messaging-pipeline.ts`, `messaging-modules.ts` | ✅ `gatecast_proxy::control::messaging`; both held to `test/fixtures/messaging-modules.json` (`test/messaging-pipeline.test.ts` ⇄ `crates/gatecast-proxy/tests/messaging_modules.rs`, which also pin the recorded points) |
| A topic state with an empty `covers` (it holds nothing yet): the joiner is sent everything replay still holds, a gap only once older messages were trimmed (`docs/LEADERSHIP.md` "Joining", `docs/REPLAY.md`) | `replayAfterCovers`, `ReplayStore.held` | ✅ `gatecast_core::replay::replay_after_covers`, `Replay::{held, after_covers}`; both held to `test/fixtures/leadership.json` `afterCovers`; `test/cross-runtime/leadership.parity.test.ts` ("a state whose covers is empty") |
| `Alt-Svc` with HTTP/3 on: every answer of a route's module array carries it (forwarded, a hook's or plugin's answer, a refusal, a 502/503/504, the no-route 404), and a response that names its own keeps it. Before, Rust added it to forwarded responses only, overwriting a backend's own (`docs/HTTP3.md`) | `createProxyHandler` | ✅ `with_alt_svc` in `gatecast-proxy/src/lib.rs`; `test/cross-runtime/alt-svc.parity.test.ts`, `tests/forwarding.rs` |
