# Performance

What each engine setup adds to a request, measured — not inferred from microbenchmarks of its parts.

## Method

`scripts/bench-gateways.mjs` drives the same open-loop HTTP load (`packages/gatecast/load/driver.ts`) through four setups, each in front of a zero-delay echo backend (`load/echo-backend.ts`, no jitter, no slow tail), and through no gateway at all as the baseline:

| Setup | What runs |
|---|---|
| `direct` | the driver against the echo backend — the baseline |
| `ts-js` | TypeScript gateway, every stage in JavaScript (`fallback: false`: a plain forwarder) |
| `ts-rust` | TypeScript gateway with the forwarder in the native addon (`engine: { forwarder: 'native' }`) |
| `rust` | `gatecast-server`, the Rust standalone, no routes (a plain forwarder) |
| `ts-native` | TypeScript gateway with the native listener (`listener: { engine: 'native' }`) and one plain route — served in Rust |
| `ts-native-handover` | the same listener with no route Rust may serve — every request handed to JavaScript as data |

Latency is **in-flight** — from the moment a request is sent to the moment its response completes. The driver also reports latency from when a request was *due*, but on one machine the driver's own scheduling lateness is the same size as the overhead being measured, so it is not the comparison. **Overhead** is a setup's percentile minus the `direct` percentile at the same rate. Release builds throughout. Reproduce with:

```bash
npm run build -w gatecast && npm run build -w @gatecast/native && cargo build --release -p gatecast-server
node scripts/bench-gateways.mjs --rates 500,2000 --duration 30
```

## Results — 2026-11-24

**Machine:** Apple M4 Pro (12 cores), 48 GiB, macOS (Darwin 24.6.0, arm64), Node 22.23.4. Driver, gateway and backend share the machine and talk over loopback; HTTP/1.1, no TLS, tiny bodies, 30 s per rate after a 3 s warmup. Every request in every run returned 200. Two runs, both shown — the tail moves between runs on a shared laptop, so read the ranges, not single values.

In-flight latency in milliseconds, overhead over `direct` in brackets:

| Setup | Rate | p50 run 1 | p50 run 2 | p99 run 1 | p99 run 2 |
|---|---|---|---|---|---|
| direct | 500/s | 0.20 | 0.22 | 2.22 | 2.24 |
| direct | 2000/s | 0.16 | 0.15 | 2.08 | 1.92 |
| ts-js | 500/s | 0.39 (+0.19) | 0.41 (+0.19) | 3.69 (+1.47) | 3.21 (+0.97) |
| ts-js | 2000/s | 0.32 (+0.16) | 0.33 (+0.18) | 5.75 (+3.67) | 4.35 (+2.43) |
| ts-rust | 500/s | 0.46 (+0.25) | 0.47 (+0.25) | 5.63 (+3.41) | 4.97 (+2.72) |
| ts-rust | 2000/s | 0.45 (+0.29) | 0.40 (+0.25) | 36.62 (+34.54) | 5.81 (+3.89) |
| rust | 500/s | 0.28 (+0.08) | 0.33 (+0.11) | 3.33 (+1.11) | 3.06 (+0.82) |
| rust | 2000/s | 0.30 (+0.14) | 0.38 (+0.23) | 2.50 (+0.42) | 2.12 (+0.20) |

## What it says

- **The gateway costs a fraction of a millisecond at the median** in every setup: about 0.2 ms for the TypeScript gateway, 0.1–0.2 ms for the Rust standalone.
- **The Rust standalone has the tightest tail:** at 2,000 requests/s its p99 overhead was 0.2–0.4 ms, against 2.4–3.7 ms for the TypeScript gateway.
- **The native forwarder under the TypeScript gateway does not pay for itself at these rates.** It was slightly slower than all-JavaScript at the median in both runs, and its tail was worse; run 1's 36.6 ms p99 at 2,000/s did not repeat (5.8 ms in run 2), so treat it as a sign of variance under load rather than a fixed cost. This matches the earlier microbenchmarks: crossing the JavaScript ↔ Rust boundary per request costs about what the Rust code saves. The addon's value is in the stages it accelerates in bulk, not per-request forwarding.

## The native listener — 2026-11-24

Same machine and method, two runs, with the two native-listener setups added. ⚠ The machine was busier than for the table above (other work running): the `direct` baseline itself was 0.44–0.52 ms at the median, against 0.15–0.22 ms there, so compare rows within this table, not across tables.

In-flight latency in milliseconds, overhead over `direct` in brackets:

| Setup | Rate | p50 run 1 | p50 run 2 | p99 run 1 | p99 run 2 |
|---|---|---|---|---|---|
| direct | 500/s | 0.50 | 0.52 | 1.50 | 1.46 |
| direct | 2000/s | 0.50 | 0.44 | 2.43 | 1.99 |
| ts-js | 500/s | 0.84 (+0.33) | 0.86 (+0.34) | 2.37 (+0.87) | 2.67 (+1.21) |
| ts-js | 2000/s | 0.59 (+0.09) | 0.57 (+0.13) | 3.01 (+0.58) | 2.44 (+0.45) |
| ts-rust | 500/s | 0.92 (+0.42) | 0.82 (+0.30) | 3.25 (+1.75) | 2.95 (+1.48) |
| ts-rust | 2000/s | 0.62 (+0.12) | 0.63 (+0.19) | 2.67 (+0.24) | 2.80 (+0.81) |
| ts-native | 500/s | 0.80 (+0.29) | 0.81 (+0.28) | 2.26 (+0.76) | 2.51 (+1.05) |
| ts-native | 2000/s | 0.57 (+0.07) | 0.66 (+0.22) | 2.69 (+0.27) | 2.03 (+0.03) |
| ts-native-handover | 500/s | 0.92 (+0.42) | 1.23 (+0.70) | 3.08 (+1.58) | 2.42 (+0.95) |
| ts-native-handover | 2000/s | 0.77 (+0.28) | 0.80 (+0.36) | 2.73 (+0.30) | 2.32 (+0.33) |
| rust | 500/s | 0.77 (+0.27) | 0.78 (+0.26) | 2.08 (+0.58) | 1.83 (+0.37) |
| rust | 2000/s | 0.56 (+0.06) | 0.69 (+0.26) | 2.64 (+0.22) | 1.59 (−0.41) |

- **A route served by the native listener costs what the Rust standalone costs**, within run-to-run noise, and is level with or slightly faster than all-JavaScript at the median. On an otherwise idle loopback the latency gain is small; what it buys is that those requests never enter the JavaScript event loop, which matters when that loop is also running hooks, messaging and telemetry.
- **Handing a request over costs about 0.2–0.4 ms at the median** on top of all-JavaScript — the head and body crossing as data, and the response coming back. Routes with hooks pay it; plain routes do not. A deployment whose traffic is mostly hooked or messaging gains nothing from the native listener and should leave it off.

## The module pipeline — 2026-12-31

What one routed request costs in each runtime's own code when routes are compiled once (`docs/MODULES.md`), against the same code building the array per request (gatecast main `9442f74`). There is no network: a hook answers. Same machine, Node 22.23.4, release builds. Each figure is the median of five runs (TypeScript 200,000 requests per run, Rust 300,000).

```bash
npm run build -w gatecast
node packages/gatecast/bench/request-path-loop.mjs
GATECAST_BENCH_METRICS=1 node packages/gatecast/bench/request-path-loop.mjs
GATECAST_BENCH_METRICS=1 GATECAST_BENCH_UNTIMED=1 node packages/gatecast/bench/request-path-loop.mjs
cargo bench -p gatecast-proxy --bench request_path
GATECAST_BENCH_UNTIMED=1 cargo bench -p gatecast-proxy --bench request_path
GATECAST_BENCH_METRICS=1 cargo bench -p gatecast-proxy --bench request_path
```

ns per request:

| Runtime · route | Per request (before) | Compiled, no meter | Compiled, meter, module timing off | Compiled, meter, module timing on |
|---|---|---|---|---|
| TypeScript · authorize·hooks·forward | 1,496 (2,422 with a meter) | 1,154–1,170 | 1,565–1,614 | 4,262–4,314 |
| TypeScript · cors·authorize·hooks·forward | 2,208 (2,978 with a meter) | 1,582–1,616 | 2,084–2,102 | 5,840–5,920 |
| Rust · hooks·forward | 2,698 (2,859 with a meter) | 2,367 (untimed), 2,501 (timed, no-op meter) | — | 2,985 |
| Rust · cors·hooks·forward | 3,862 (4,100 with a meter) | 3,217 (untimed), 3,346 (timed, no-op meter) | — | 3,982 |

- **Compiling once is faster in both runtimes.** With no meter, TypeScript is 22–28% faster and Rust 12–17% faster. Nothing regressed.
- **Rust module timing is cheap.** The pair of `Instant::now()` calls and the precomputed records add about 130 ns against a no-op meter and about 600–750 ns against an SDK meter, for 4–6 records a request.
- **TypeScript module timing costs what the OpenTelemetry JS SDK costs.** Each `record` takes about 460 ns in SDK 1.30 (attribute hashing and a timestamp); our part is a `performance.now()` pair, about 25 ns each. A request through five or six modules records five to seven points, about 2.7–3.8 µs. An operator who wants the other instruments without the per-module ones calls `setPipelineMetrics(false)`.
- **The controller itself did not change** (`cargo bench --bench pipeline`, untimed): 5.4 ns per module on the sync path (5.9 before) and 24.7 ns on the async path (22.7 before). Timed against a no-op meter, it is about 33 and 48 ns per module.

## Plugins — 2027-01-01

What a WebAssembly plugin costs (`docs/PLUGINS.md`), against a module doing nothing natively. Same machine (M4 Pro), Node 22.23.4, release build of the Rust host. Each plugin is called through the module a route compiles (`plugin:<name>`, marshal and unmarshal included) on a request with four headers; the plugin continues without changing anything. One run each: 20,000 calls after 1,000 to warm (JavaScript and native: 200,000 and 1,000,000).

```bash
gatecast compile packages/gatecast/test/fixtures/plugins/noop.ts -o /tmp/noop.wasm
GATECAST_NOOP_WASM=/tmp/noop.wasm cargo test --release -p gatecast-proxy --features components --test plugin_cost -- --ignored --nocapture
```

The Node figures were taken with the same plugins through `pluginHookStage` over the built package.

Per call:

| What runs the hook | Rust host (gatecast-server) | Node host (startServer) |
|---|---|---|
| a module in the runtime's own language, doing nothing | 0.20 µs (a native module; includes building the context) | ≈0.003 µs (a JavaScript module) |
| a JavaScript plugin in-process (`noop.mjs`) | — (refused) | 2.3 µs |
| a Rust-authored component (`sandbox.wasm`, `/noop`) | **1.9 µs** | **15 µs** |
| a TypeScript plugin compiled with ComponentizeJS (`noop.wasm`) | **58 µs** | **87 µs** |

Load (once per plugin, at startup or a reconfigure that reloads the folder):

| Component | Size | Rust: compile + link, first instance | Node: transpile + compile, first instance |
|---|---|---|---|
| Rust-authored (`sandbox.wasm`) | 110 KB | 13 ms, ≈1 ms | 164 ms, 30 ms |
| ComponentizeJS (`noop.wasm`, the example is the same size) | 11.5 MB | 774 ms, ≈2 ms | 529 ms, 40 ms |

- **The component boundary costs about 1.7 µs in Rust.** Lifting and lowering the context record and the handle resource, plus taking an instance from the pool. A Rust-authored plugin is within 10× of a native module and far below a network hop.
- **A plugin written in TypeScript pays for its JavaScript engine.** ComponentizeJS embeds StarlingMonkey (SpiderMonkey, interpreted in WebAssembly), which makes the component 11.5 MB, its compile about 0.8 s, and each call about 58 µs in Rust. Write a plugin that is on every request in a language that compiles to WebAssembly directly (Rust, C, Go via TinyGo), or keep it as a JavaScript plugin under Node.
- **Under Node a call crosses to a worker thread.** The worker is what lets a runaway loop be stopped (the worker is terminated) and lets a host call block without blocking the event loop. It costs about 12 µs per call: calling the same component on the main thread measured ≈3.4 µs in a spike, but then nothing could stop a loop.
- **Memory:** each idle instance holds its linear memory. A ComponentizeJS instance starts at a few MB. `pluginLimits.instances` bounds how many exist per plugin.

## Limits

One machine, everything colocated, loopback, no TLS, small responses, no hooks or authentication, two runs. It ranks the setups; it does not predict production latency, where the network and the backend dominate. Numbers from a dedicated load host, with TLS and realistic bodies, should replace these before anyone sizes capacity on them.
