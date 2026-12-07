//! Connection callbacks — the signed token and the control paths.
//!
//! ## What the signature is actually for
//!
//! A backend pushes a message to ONE browser connection by POSTing to
//! `{prefix}/callback/{connectionId}/{signature}`. Connection ids are UUIDs, but
//! they are not secrets — they travel to the browser, appear in logs, and are
//! handed to any backend that wants to push. Without the signature, guessing or
//! observing an id would be enough to write into somebody else's socket.
//!
//! So the signature is the authorisation, and it is HMAC-SHA256 over the
//! connection id under a per-process secret. Two properties follow and both are
//! load-bearing:
//!
//!   * **Per-process.** The secret is generated at boot and never leaves. A
//!     callback URL is therefore only valid on the pod that issued it, which is
//!     also why `callbackBaseUrl` must name the pod rather than a load-balanced
//!     address — the connection state lives there too.
//!   * **Constant-time comparison.** A byte-by-byte early return leaks the
//!     expected value one character at a time; with hex output and a few
//!     thousand requests that is a practical forgery, not a theoretical one.
//!
//! `sha2`/`hmac` rather than a hand-rolled SHA-256: the crate's discipline is
//! "no napi types", not "no dependencies", and hand-rolling a primitive whose
//! failure mode is silent forgery would be the wrong place to save a crate.

use hmac::{Hmac, Mac};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

/// The per-process signing secret.
///
/// Generated once at boot by the caller and passed in. Deliberately NOT a
/// module-level static: a test that wants determinism, and a process that wants
/// isolation between servers, both need to supply their own.
#[derive(Clone)]
pub struct SigningKey(Vec<u8>);

impl SigningKey {
    pub fn new(secret: impl Into<Vec<u8>>) -> Self {
        SigningKey(secret.into())
    }

    /// Sign a connection id, hex-encoded — matching `createHmac(...).digest('hex')`.
    pub fn sign(&self, connection_id: &str) -> String {
        let mut mac = HmacSha256::new_from_slice(&self.0)
            .expect("HMAC accepts a key of any length");
        mac.update(connection_id.as_bytes());
        hex(&mac.finalize().into_bytes())
    }

    /// Verify a presented signature.
    ///
    /// ⚠ Constant-time over the digest. The length check short-circuits, which
    /// is fine and matches the TypeScript: a wrong LENGTH reveals nothing about
    /// the expected value, whereas a wrong byte at a known position would.
    pub fn verify(&self, connection_id: &str, signature: &str) -> bool {
        let expected = self.sign(connection_id);
        if expected.len() != signature.len() {
            return false;
        }
        constant_time_eq(expected.as_bytes(), signature.as_bytes())
    }
}

/// Compare without an early return.
///
/// Accumulating differences means the loop runs the same number of iterations
/// whatever the input, so timing reveals nothing about WHERE two values first
/// differ — which is the whole attack this defends against.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(char::from_digit((byte >> 4) as u32, 16).unwrap_or('0'));
        out.push(char::from_digit((byte & 0x0f) as u32, 16).unwrap_or('0'));
    }
    out
}

pub const DEFAULT_PREFIX: &str = "/_";

/// gatecast messaging's WebSocket subprotocol: JSON envelopes in text frames
/// (`docs/TYPED-STREAMS.md`). A socket's protocol is what the client offers
/// and the route serves, never guessed from its frames. ⇄ TypeScript
/// `GATECAST_JSON`.
pub const GATECAST_JSON: &str = "gatecast.json.v1";

/// gatecast messaging with payloads as bytes: binary frames, a JSON header
/// then the payload (`binary_frame`). ⇄ TypeScript `GATECAST_BINARY`.
pub const GATECAST_BINARY: &str = "gatecast.binary.v1";

/// A route's messaging protocols, by name, from its `protocols` option
/// (`["json"]` when absent). ⇄ TypeScript `messagingProtocols`.
pub fn messaging_protocols(protocols: Option<&[String]>) -> Vec<&'static str> {
    let has = |kind: &str| protocols.map_or(kind == "json", |p| p.iter().any(|k| k == kind));
    let mut out = Vec::new();
    if has("json") {
        out.push(GATECAST_JSON);
    }
    if has("binary") {
        out.push(GATECAST_BINARY);
    }
    out
}

/// The protocol a socket speaks: `graphql-transport-ws` on a route serving
/// GraphQL, else a messaging protocol the route serves — whichever was
/// offered. `None`: refused, there is no default. ⇄ TypeScript `agreedProtocol`.
pub fn agreed_protocol(offered: &[&str], graphql: bool, protocols: Option<&[String]>) -> Option<&'static str> {
    if graphql && offered.contains(&crate::graphql_ws::SUBPROTOCOL) {
        return Some(crate::graphql_ws::SUBPROTOCOL);
    }
    messaging_protocols(protocols).into_iter().find(|p| offered.contains(p))
}

/// What a route's sockets may offer, for the refusal. ⇄ TypeScript `servedProtocols`.
pub fn served_protocols(graphql: bool, protocols: Option<&[String]>) -> Vec<&'static str> {
    let mut out = messaging_protocols(protocols);
    if graphql {
        out.push(crate::graphql_ws::SUBPROTOCOL);
    }
    out
}

/// Build the callback URL a backend pushes to.
pub fn callback_url(base_url: &str, prefix: &str, connection_id: &str, key: &SigningKey) -> String {
    format!(
        "{}{}/callback/{}/{}",
        base_url.trim_end_matches('/'),
        prefix,
        connection_id,
        key.sign(connection_id)
    )
}

/// What a control path names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlPath {
    Callback { connection_id: String, signature: String },
    Message { connection_id: String },
}

/// Parse a control URL, or `None` when it is not one.
///
/// Mirrors `parseProxyPath`. Segments stop at `/` and `?` exactly as the
/// TypeScript regexes do — a trailing path or query must not be swallowed into
/// the id, or two different URLs would name the same connection.
pub fn parse_control_path(url: &str, prefix: &str) -> Option<ControlPath> {
    let rest = url.strip_prefix(prefix)?;
    if !rest.starts_with('/') {
        return None;
    }

    if let Some(tail) = rest.strip_prefix("/callback/") {
        let mut parts = tail.splitn(2, '/');
        let connection_id = parts.next().filter(|s| !s.is_empty())?;
        let signature = parts
            .next()
            .map(|s| s.split(['/', '?']).next().unwrap_or(""))
            .filter(|s| !s.is_empty())?;
        return Some(ControlPath::Callback {
            connection_id: connection_id.to_string(),
            signature: signature.to_string(),
        });
    }

    if let Some(tail) = rest.strip_prefix("/message/") {
        let connection_id = tail.split(['/', '?']).next().filter(|s| !s.is_empty())?;
        return Some(ControlPath::Message {
            connection_id: connection_id.to_string(),
        });
    }

    None
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;

    fn key() -> SigningKey {
        SigningKey::new(*b"test-secret")
    }

    #[test]
    fn a_signature_verifies_against_its_own_id() {
        let k = key();
        let sig = k.sign("conn-1");
        assert!(k.verify("conn-1", &sig));
    }

    #[test]
    fn a_signature_does_NOT_verify_against_another_id() {
        // The whole point: knowing someone else's connection id must not be
        // enough to write into their socket.
        let k = key();
        let sig = k.sign("conn-1");
        assert!(!k.verify("conn-2", &sig));
    }

    #[test]
    fn a_signature_from_another_secret_is_refused() {
        // Per-process secret: a callback URL is only valid on the pod that
        // issued it, which is why callbackBaseUrl must name the pod.
        let sig = SigningKey::new(*b"other-secret").sign("conn-1");
        assert!(!key().verify("conn-1", &sig));
    }

    #[test]
    fn a_signature_is_stable_for_the_same_input() {
        let k = key();
        assert_eq!(k.sign("conn-1"), k.sign("conn-1"));
    }

    #[test]
    fn a_signature_is_lowercase_hex_of_the_right_length() {
        // SHA-256 is 32 bytes → 64 hex characters. A truncated digest would
        // still "work" while being far easier to forge.
        let sig = key().sign("conn-1");
        assert_eq!(sig.len(), 64);
        assert!(sig.chars().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));
    }

    #[test]
    fn a_wrong_length_signature_is_refused_without_panicking() {
        let k = key();
        assert!(!k.verify("conn-1", ""));
        assert!(!k.verify("conn-1", "abc"));
        assert!(!k.verify("conn-1", &"a".repeat(128)));
    }

    #[test]
    fn constant_time_eq_is_correct_as_well_as_constant_time() {
        // Being constant-time is worthless if it is also wrong.
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"ab"));
        assert!(constant_time_eq(b"", b""));
    }

    #[test]
    fn a_callback_url_carries_a_verifying_signature() {
        let k = key();
        let url = callback_url("http://10.0.0.1:3000", DEFAULT_PREFIX, "conn-1", &k);
        let parsed = parse_control_path(
            url.strip_prefix("http://10.0.0.1:3000").unwrap(),
            DEFAULT_PREFIX,
        )
        .unwrap();
        match parsed {
            ControlPath::Callback { connection_id, signature } => {
                assert_eq!(connection_id, "conn-1");
                assert!(k.verify(&connection_id, &signature));
            }
            other => panic!("expected a callback, got {other:?}"),
        }
    }

    #[test]
    fn a_trailing_slash_on_the_base_url_does_not_double_up() {
        let url = callback_url("http://host/", DEFAULT_PREFIX, "c", &key());
        assert!(url.starts_with("http://host/_/callback/"), "{url}");
    }

    #[test]
    fn a_message_path_is_parsed() {
        assert_eq!(
            parse_control_path("/_/message/conn-1", DEFAULT_PREFIX),
            Some(ControlPath::Message { connection_id: "conn-1".into() })
        );
    }

    #[test]
    fn a_query_string_is_not_part_of_the_id() {
        // Two URLs differing only by query must name the SAME connection.
        assert_eq!(
            parse_control_path("/_/message/conn-1?x=1", DEFAULT_PREFIX),
            Some(ControlPath::Message { connection_id: "conn-1".into() })
        );
        assert_eq!(
            parse_control_path("/_/callback/c/sig?x=1", DEFAULT_PREFIX),
            Some(ControlPath::Callback { connection_id: "c".into(), signature: "sig".into() })
        );
    }

    #[test]
    fn a_trailing_segment_is_not_part_of_the_signature() {
        assert_eq!(
            parse_control_path("/_/callback/c/sig/extra", DEFAULT_PREFIX),
            Some(ControlPath::Callback { connection_id: "c".into(), signature: "sig".into() })
        );
    }

    #[test]
    fn an_incomplete_callback_path_is_not_a_callback() {
        // No signature at all must not parse as a callback with an empty one,
        // which an allow-empty check would then have to remember to refuse.
        assert_eq!(parse_control_path("/_/callback/c", DEFAULT_PREFIX), None);
        assert_eq!(parse_control_path("/_/callback/c/", DEFAULT_PREFIX), None);
        assert_eq!(parse_control_path("/_/callback//sig", DEFAULT_PREFIX), None);
        assert_eq!(parse_control_path("/_/message/", DEFAULT_PREFIX), None);
    }

    #[test]
    fn a_non_control_path_is_not_parsed() {
        assert_eq!(parse_control_path("/api/users", DEFAULT_PREFIX), None);
        assert_eq!(parse_control_path("/_foo/message/c", DEFAULT_PREFIX), None);
        assert_eq!(parse_control_path("/_", DEFAULT_PREFIX), None);
    }

    #[test]
    fn a_custom_prefix_is_honoured() {
        assert_eq!(
            parse_control_path("/ctl/message/c", "/ctl"),
            Some(ControlPath::Message { connection_id: "c".into() })
        );
        assert_eq!(parse_control_path("/_/message/c", "/ctl"), None);
    }
}

// ── Randomness — the twin of `crypto.randomUUID()` / `randomBytes(32)` ──
//
// ⚠ Both were time-derived before: the signing secret was the hex of the
// start-up nanoseconds and connection ids a time-seeded xorshift. A secret an
// attacker can bracket to a few seconds is a callback URL they can forge for
// any connection id they can guess — and the ids were guessable too.

/// `N` bytes from the operating system's CSPRNG.
///
/// Panics if the OS cannot supply randomness: failing closed is the only safe
/// answer for a signing key, and a process that cannot read `getrandom(2)` has
/// bigger problems than this one.
pub fn random_bytes<const N: usize>() -> [u8; N] {
    let mut out = [0u8; N];
    getrandom::getrandom(&mut out).expect("the OS random number generator is unavailable");
    out
}

/// A per-process callback-signing secret: 32 random bytes, as TypeScript's
/// `randomBytes(32)`.
pub fn random_secret() -> [u8; 32] {
    random_bytes::<32>()
}

/// An RFC 4122 version-4 UUID, the format `crypto.randomUUID()` produces —
/// so a connection id looks the same whichever runtime issued it.
pub fn random_connection_id() -> String {
    let mut b = random_bytes::<16>();
    b[6] = (b[6] & 0x0f) | 0x40; // version 4
    b[8] = (b[8] & 0x3f) | 0x80; // RFC 4122 variant
    let hex: String = b.iter().map(|x| format!("{x:02x}")).collect();
    format!("{}-{}-{}-{}-{}", &hex[0..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..32])
}

#[cfg(test)]
mod randomness_tests {
    use super::*;

    #[test]
    fn connection_ids_are_v4_uuids_and_do_not_repeat() {
        let re_ok = |id: &str| {
            id.len() == 36
                && id.as_bytes()[14] == b'4'
                && matches!(id.as_bytes()[19], b'8' | b'9' | b'a' | b'b')
                && id.chars().enumerate().all(|(i, c)| if [8, 13, 18, 23].contains(&i) { c == '-' } else { c.is_ascii_hexdigit() })
        };
        let ids: std::collections::HashSet<String> = (0..10_000).map(|_| random_connection_id()).collect();
        assert_eq!(ids.len(), 10_000);
        assert!(ids.iter().all(|id| re_ok(id)));
    }

    #[test]
    fn two_secrets_differ() {
        assert_ne!(random_secret(), random_secret());
    }
}

