# gatecast

A realtime edge gateway: HTTP routing, authentication, pub/sub messaging over SSE and WebSocket (across instances through a broker, or directly with the peer transport), topic authorization, WebRTC peer mesh with a STUN listener, gRPC transcoding and HTTP/3 — in one process, in **TypeScript or Rust**, held to the same behaviour by shared conformance tests.

| Package | Registry | What |
|---|---|---|
| `gatecast` | npm | the TypeScript library (`startServer`, browser client, React bindings) |
| `@gatecast/native` | npm | optional Rust accelerators for the TypeScript library (one `@gatecast/native-<platform>` per target) |
| `gatecast-core`, `gatecast-codec`, `gatecast-http3`, `gatecast-proxy` | crates.io | the Rust implementation |
| `gatecast-server` | crates.io | standalone binary |
| `gatecast-h3`, `gatecast-h3-quinn` | crates.io | h3 with RFC 9220 WebSocket support, and its QUIC glue (until upstream has it) |

HTTP/3 is the Rust crates' `http3` feature, on by default; `default-features = false` drops QUIC entirely.

Status: **0.1.0, pre-release.** The API may change before 1.0.

Documentation: `packages/gatecast/README.md` (the full reference), `PARITY.md` (how the two implementations are kept in step), `CLAUDE.md` (contributing).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.
