//! Telling a backend where a request came from — both spellings.
//!
//! ⚠ A port of `gatecast/src/forwarded.ts`, closing a real parity gap: the
//! native forwarder emitted NO forwarding headers at all. A backend behind
//! `ENGINE_LISTENER=native` saw no client address — so anything doing rate
//! limiting, geo lookup or audit on the caller silently saw the proxy instead,
//! and the same deployment behaved differently depending on which listener was
//! configured.
//!
//! ⚠ Not to be confused with READING these headers, which this proxy refuses to
//! do for auth (see the provenance note in `lib.rs`). Emitting a record of the
//! hop we know about is safe; trusting one a caller sent is not.
//!
//! `X-Forwarded-*` is the de-facto original — widely understood, never
//! specified, three headers that can disagree because nothing binds them.
//! `Forwarded` (RFC 7239) carries the same facts as ONE header whose elements
//! stay associated per hop, which is the point: with the `X-` trio you can tell
//! that *a* hop used https and *a* hop was 192.0.2.1, not that they were the
//! same hop.

use http::{HeaderMap, HeaderValue};

/// Which spellings to emit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ForwardedMode {
    /// Both — the default, because emitting only `Forwarded` would be correct
    /// and would break the backends that read the `X-` trio.
    #[default]
    Both,
    /// RFC 7239 only.
    Standard,
    /// `X-Forwarded-*` only.
    Legacy,
    None,
}

impl ForwardedMode {
    /// Parse a configured value, falling back to the default.
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "both" => Some(ForwardedMode::Both),
            "standard" => Some(ForwardedMode::Standard),
            "legacy" => Some(ForwardedMode::Legacy),
            "none" => Some(ForwardedMode::None),
            _ => None,
        }
    }
}

/// What the inbound connection tells us.
pub struct Facts<'a> {
    pub client_address: Option<&'a str>,
    /// `http` or `https`, as the CLIENT reached this proxy.
    pub proto: &'a str,
    /// The `Host` the client asked for, before any rewrite.
    pub host: Option<&'a str>,
}

/// Format one node for RFC 7239.
///
/// ⚠ IPv6 must be bracketed AND quoted. `for=2001:db8::1` is not merely ugly,
/// it is unparseable — the colons make it an invalid token, so a receiver may
/// reject the whole header and lose every hop in it, including the well-formed
/// ones.
pub fn node(address: Option<&str>) -> String {
    let Some(address) = address.filter(|a| !a.is_empty()) else {
        // RFC 7239 §6.3's obfuscated identifier. Better than omitting `for=`,
        // which would silently SHORTEN the chain — one fewer proxy rather than
        // one unidentified one.
        return "unknown".to_string();
    };

    // An IPv4-mapped IPv6 address is how a dual-stack socket reports an IPv4
    // client. Unwrapping keeps it readable and matches what the `X-` header has
    // always carried for the same client.
    let unmapped = address
        .strip_prefix("::ffff:")
        .filter(|rest| rest.contains('.'))
        .unwrap_or(address);

    if unmapped.contains(':') {
        format!("\"[{unmapped}]\"")
    } else {
        unmapped.to_string()
    }
}

/// Quote a value unless RFC 7230 would accept it as a bare token.
fn quoted(value: &str) -> String {
    let is_token = !value.is_empty()
        && value.bytes().all(|b| {
            b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b)
        });
    if is_token {
        value.to_string()
    } else {
        format!("\"{}\"", value.replace('\\', "\\\\").replace('"', "\\\""))
    }
}

/// Add this hop's forwarding headers, appending to any chain already present.
///
/// ⚠ APPENDS rather than replaces, for both spellings. The chain records every
/// proxy a request passed through; overwriting makes this proxy look like the
/// origin and hides whatever is in front of it — which is exactly what an
/// operator reading these headers is trying to see.
pub fn apply(headers: &mut HeaderMap, facts: &Facts<'_>, mode: ForwardedMode) {
    if mode == ForwardedMode::None {
        return;
    }

    if matches!(mode, ForwardedMode::Both | ForwardedMode::Legacy) {
        let address = facts.client_address.unwrap_or("");
        let existing = headers
            .get("x-forwarded-for")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let value = match existing {
            Some(chain) => format!("{chain}, {address}"),
            None => address.to_string(),
        };
        if let Ok(value) = HeaderValue::from_str(&value) {
            headers.insert("x-forwarded-for", value);
        }

        // ⚠ Only if ABSENT. These describe the ORIGINAL client's connection, so
        // a value already present came from a proxy closer to that client and
        // is more accurate than ours.
        if !headers.contains_key("x-forwarded-proto") {
            if let Ok(value) = HeaderValue::from_str(facts.proto) {
                headers.insert("x-forwarded-proto", value);
            }
        }
        if !headers.contains_key("x-forwarded-host") {
            if let Some(Ok(value)) = facts.host.map(HeaderValue::from_str) {
                headers.insert("x-forwarded-host", value);
            }
        }
    }

    if matches!(mode, ForwardedMode::Both | ForwardedMode::Standard) {
        let mut element = format!("for={};proto={}", node(facts.client_address), facts.proto);
        if let Some(host) = facts.host {
            element.push_str(&format!(";host={}", quoted(host)));
        }

        let existing = headers
            .get("forwarded")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        // ⚠ Comma-separated, oldest first — RFC 7239 §4. A receiver reading the
        // LAST element to find the nearest proxy depends on that order.
        let value = match existing {
            Some(chain) => format!("{chain}, {element}"),
            None => element,
        };
        if let Ok(value) = HeaderValue::from_str(&value) {
            headers.insert("forwarded", value);
        }
    }
}
