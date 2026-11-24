# gatecast-h3 — hyperium/h3 0.0.8 with one patch

`hyperium/h3` 0.0.8 (MIT, see LICENSE), published as **`gatecast-h3`** with its
library still named `h3`. Unchanged except:

- `src/ext.rs`: `Protocol::WEBSOCKET` / `"websocket"` added to the `:protocol`
  pseudo-header (RFC 9220, WebSockets over HTTP/3). Without it a WebSocket
  extended CONNECT is a header parse error.
- `Cargo.toml`: renamed; upstream's integration tests, dev-dependencies and
  doc tests dropped (they need upstream's repository layout); lints set to
  allow, since upstream's warnings are upstream's. Its in-module unit tests still
  run with the workspace.

`vendor/h3-quinn` is **`gatecast-h3-quinn`**: hyperium/h3-quinn 0.0.10 unchanged
except that it depends on `gatecast-h3` (two h3 crates do not share types, so the
QUIC glue has to be built against the fork too) and drops the `datagram` feature
(`h3-datagram` depends on upstream h3).

Dependents name the forks directly —
`h3 = { package = "gatecast-h3", version = "0.0.8" }` — so code keeps writing
`h3::…` and nobody downstream needs a `[patch]`.

**To retire both forks:** once a released `h3` accepts `:protocol: websocket`,
point `gatecast-http3` and `gatecast-proxy` back at upstream `h3` and `h3-quinn`,
delete `vendor/`, and run `cargo test --workspace`. The upstream change is one
enum variant plus its string mapping.
