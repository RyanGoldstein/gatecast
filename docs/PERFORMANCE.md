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

## Limits

One machine, everything colocated, loopback, no TLS, small responses, no hooks or authentication, two runs. It ranks the setups; it does not predict production latency, where the network and the backend dominate. Numbers from a dedicated load host, with TLS and realistic bodies, should replace these before anyone sizes capacity on them.
