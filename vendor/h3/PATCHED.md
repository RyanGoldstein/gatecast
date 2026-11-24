# Vendored h3 0.0.8 — one patch

`hyperium/h3` 0.0.8 (MIT, see LICENSE), unchanged except `src/ext.rs` (and a
`[lints.rust] warnings = "allow"` in `Cargo.toml` — its warnings are upstream's):
`Protocol::WEBSOCKET` / `"websocket"` added to the `:protocol` pseudo-header
(RFC 9220, WebSockets over HTTP/3). Without it a WebSocket extended CONNECT is a
header parse error.

Wired by `[patch.crates-io]` in the workspace `Cargo.toml`.

⚠ A `[patch]` binds only the workspace that declares it. Every OTHER workspace
that depends on gatecast-proxy or gatecast-http3 (an application's own Rust workspace) must repeat it,
pointing here — otherwise gatecast-proxy fails to compile (`no associated item named
WEBSOCKET`). A direct path dependency is not an alternative: h3-quinn depends on
h3 too, and two h3 crates do not share types.

To drop: when a
released h3 accepts `:protocol: websocket`, bump `h3` in `crates/gatecast-http3`,
delete this directory and the patch entries (here and in each consumer), and run `cargo test -p gatecast-http3`.
