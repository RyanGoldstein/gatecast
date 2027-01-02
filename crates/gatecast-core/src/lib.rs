//! Engine-neutral logic shared by the native addon.
//!
//! Everything here is a pure function over `&str`. That is what makes these
//! stages "Class A" on the JavaScript side: the N-API call is synchronous, no
//! event-loop crossing is involved, and the result can be compared byte-for-byte
//! against the TypeScript implementation by the conformance suite.
//!
//! No napi types appear in this crate on purpose — it builds and tests as plain
//! Rust (`cargo test`), with the binding shim kept separately in `gatecast-napi`.

pub mod log;
pub mod broadcast;
pub mod by_reference;
pub mod client_address;
pub mod cluster;
pub mod leadership;
pub mod altsvc;
pub mod forwarded;
pub mod h3eligible;
pub mod auth;
#[cfg(feature = "aws")]
pub mod aws;
pub mod base64;
pub mod binary_frame;
pub mod config;
pub mod connections;
pub mod cors;
pub mod fanout;
pub mod frames;
pub mod glob;
pub mod gossip;
pub mod graphql;
pub mod graphql_ws;
pub mod session;
pub mod host;
pub mod ip_list;
pub mod json;
pub mod jwks;
pub mod messaging;
pub mod messaging_rules;
pub mod module_host;
pub mod mtls;
pub mod net;
/// JWT verification. ⚠ Excluded from the WASM build — `jsonwebtoken` depends on
/// `ring`, whose C sources have no wasm32 target. Nothing else here does.
#[cfg(feature = "oidc")]
pub mod oidc;
pub mod origins;
pub mod paths;
pub mod policy_summary;
pub mod reconfigure;
pub mod registry;
pub mod rejection_log;
pub mod replay;
pub mod webhooks;
pub mod pipeline;
pub mod plugin_values;
pub mod rate_limit;
pub mod retry;
pub mod route;
pub mod site;
pub mod upstream_log;
pub mod rpc;
pub mod peer;
pub mod peer_mesh;
pub mod presence;
pub mod stun;
pub mod surfaces;
pub mod telemetry;
pub mod token;
pub mod ws;

/// ABI major this build satisfies.
///
/// Checked by the loader in `gatecast/src/native.ts`, which REFUSES a
/// mismatch rather than warning: a differing major means these signatures have
/// been through a breaking change, so loading would corrupt rather than error.
/// It must track `gatecast`'s major version.
pub const ABI_VERSION: u32 = 3;
