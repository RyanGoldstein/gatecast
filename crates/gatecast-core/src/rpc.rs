//! Request/response over a persistent connection.
//!
//! Byte-compatible with `rpc.ts`. Two things live here and both are about
//! keeping one client from becoming everyone's problem:
//!
//! **Envelope recognition.** A message is an RPC only if it carries BOTH a
//! non-empty string `_ref` and an object `request`. A pub-sub message also
//! carries `_ref`, so keying on that alone would capture messages belonging to a
//! different pipeline. Pub-sub is checked first in any case, which makes the
//! narrow test a second line of defence rather than the only one.
//!
//! **The in-flight cap.** Without it a client opens one socket and queues
//! unbounded work against a backend — the connection is cheap, the work behind
//! it is not. Beyond the cap the proxy answers 429 on that `_ref` rather than
//! queueing, so the refusal reaches the caller that caused it instead of
//! degrading everyone sharing the upstream.

use std::collections::HashMap;

/// Limits applied per connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RpcLimits {
    /// Requests in flight on ONE connection. Not a global budget: a global one
    /// would let a single noisy client exhaust everyone else's headroom.
    pub max_in_flight: u32,
    /// Milliseconds before a forwarded call is abandoned. The backend socket is
    /// DESTROYED on timeout, not merely ignored — otherwise a slow upstream
    /// accumulates sockets behind a cap that appears to be holding.
    pub timeout_ms: u32,
}

pub const RPC_DEFAULTS: RpcLimits = RpcLimits { max_in_flight: 32, timeout_ms: 30_000 };

impl Default for RpcLimits {
    fn default() -> Self {
        RPC_DEFAULTS
    }
}

impl RpcLimits {
    /// Options first, then the defaults. `None` means "not configured", which is
    /// why an unset value cannot accidentally mean zero.
    pub fn resolve(max_in_flight: Option<u32>, timeout_ms: Option<u32>) -> Self {
        RpcLimits {
            max_in_flight: max_in_flight.unwrap_or(RPC_DEFAULTS.max_in_flight),
            timeout_ms: timeout_ms.unwrap_or(RPC_DEFAULTS.timeout_ms),
        }
    }
}

/// A recognised envelope. The `request` body is left as raw JSON — routing it is
/// someone else's job, and parsing it here would duplicate that work.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RpcEnvelope {
    pub reference: String,
    pub request: String,
}

/// Recognise an RPC envelope, or `None` if this message is not one.
///
/// Deliberately strict. Every rejection below is a message that would otherwise
/// be answered on the wrong pipeline:
///   * not JSON, or not a JSON object;
///   * `_ref` absent, not a string, or empty;
///   * `request` absent, not an object, or an ARRAY (which is an object in
///     JavaScript and would pass a naive `typeof` check).
pub fn parse_envelope(body: &[u8]) -> Option<RpcEnvelope> {
    let text = std::str::from_utf8(body).ok()?;
    let value = crate::json::parse(text)?;
    let object = value.as_object()?;

    let reference = match object.get("_ref") {
        Some(crate::json::Value::String(s)) if !s.is_empty() => s.clone(),
        _ => return None,
    };
    let request = match object.get("request") {
        // An array is an object in JavaScript; excluding it here is what keeps
        // the two implementations agreeing about `{"_ref":"x","request":[]}`.
        Some(value @ crate::json::Value::Object(_)) => value.to_string(),
        _ => return None,
    };

    Some(RpcEnvelope { reference, request })
}

/// Per-connection in-flight counters.
///
/// Keyed by connection id. The TypeScript uses a `WeakMap` keyed on the
/// connection object so a closed connection's counter is collected with it;
/// Rust has no equivalent, so [`release`] removes a counter that reaches zero
/// and [`forget`] drops one outright on close. A counter left behind is a slot
/// permanently unavailable to a reconnecting client.
/// The failure frame — `rpcErrorFrame`: `{"_ref","error":{"status","message"}}`.
pub fn error_frame(reference: &str, status: u16, message: &str) -> String {
    use crate::json::Value;
    let mut error = crate::json::Map::new();
    error.insert("status".to_string(), Value::Number(status.to_string()));
    error.insert("message".to_string(), Value::String(message.to_string()));
    let mut frame = crate::json::Map::new();
    frame.insert("_ref".to_string(), Value::String(reference.to_string()));
    frame.insert("error".to_string(), Value::Object(error));
    Value::Object(frame).to_string()
}

fn content_type(headers: &crate::json::Value) -> &str {
    match headers.as_object().and_then(|h| h.get("content-type")) {
        Some(crate::json::Value::String(ct)) => ct,
        _ => "",
    }
}

/// The success frame — `rpcResponseFrame`. `headers` is the response's header
/// object as Node presents it (lower-case names; `set-cookie` an array). A
/// JSON body is embedded as a value; text (or no content type) as a string;
/// anything else base64'd under its content type.
pub fn response_frame(reference: &str, status: u16, headers: &crate::json::Value, body: &[u8]) -> String {
    use crate::json::Value;
    let ct = content_type(headers);
    let text = || String::from_utf8_lossy(body).into_owned();
    let payload = if ct.contains("application/json") {
        if body.is_empty() {
            Value::Null
        } else {
            // A backend that declares JSON and sends something else: keep the text.
            crate::json::parse(&text()).unwrap_or_else(|| Value::String(text()))
        }
    } else if ct.starts_with("text/") || ct.is_empty() {
        Value::String(text())
    } else {
        let mut wrapped = crate::json::Map::new();
        wrapped.insert("contentType".to_string(), Value::String(ct.to_string()));
        wrapped.insert("data".to_string(), Value::String(crate::base64::encode(body)));
        Value::Object(wrapped)
    };
    let mut response = crate::json::Map::new();
    response.insert("status".to_string(), Value::Number(status.to_string()));
    response.insert("headers".to_string(), headers.clone());
    response.insert("body".to_string(), payload);
    let mut frame = crate::json::Map::new();
    frame.insert("_ref".to_string(), Value::String(reference.to_string()));
    frame.insert("response".to_string(), Value::Object(response));
    Value::Object(frame).to_string()
}

/// A bare (non-RPC) reply pushed to a connection — `formatResponseForPush`:
/// a JSON body as-is, anything else `{"contentType","data":base64}`.
pub fn format_for_push(content_type: Option<&str>, body: &[u8]) -> String {
    use crate::json::Value;
    match content_type {
        // Nothing a backend sends may carry gatecast's own field.
        Some(ct) if ct.contains("application/json") => crate::frames::content_push(&String::from_utf8_lossy(body)),
        _ => {
            let mut wrapped = crate::json::Map::new();
            wrapped.insert("contentType".to_string(), Value::String(content_type.unwrap_or("application/octet-stream").to_string()));
            wrapped.insert("data".to_string(), Value::String(crate::base64::encode(body)));
            Value::Object(wrapped).to_string()
        }
    }
}

#[derive(Debug, Default)]
pub struct InFlight {
    counts: HashMap<String, u32>,
}

impl InFlight {
    pub fn new() -> Self {
        Self::default()
    }

    /// Reserve a slot, or `false` when this connection is already at its cap.
    pub fn reserve(&mut self, connection_id: &str, limits: RpcLimits) -> bool {
        let current = self.counts.get(connection_id).copied().unwrap_or(0);
        if current >= limits.max_in_flight {
            return false;
        }
        self.counts.insert(connection_id.to_string(), current + 1);
        true
    }

    /// Release a slot. Removing the entry at zero keeps the map from growing
    /// with one key per connection that ever spoke.
    pub fn release(&mut self, connection_id: &str) {
        match self.counts.get(connection_id).copied().unwrap_or(0) {
            0 | 1 => {
                self.counts.remove(connection_id);
            }
            current => {
                self.counts.insert(connection_id.to_string(), current - 1);
            }
        }
    }

    /// Drop a connection's counter outright, on close.
    pub fn forget(&mut self, connection_id: &str) {
        self.counts.remove(connection_id);
    }

    pub fn count(&self, connection_id: &str) -> u32 {
        self.counts.get(connection_id).copied().unwrap_or(0)
    }

    /// Connections currently holding at least one slot.
    pub fn tracked(&self) -> usize {
        self.counts.len()
    }
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;

    #[test]
    fn a_complete_envelope_is_recognised() {
        let env = parse_envelope(br#"{"_ref":"r1","request":{"method":"GET"}}"#).unwrap();
        assert_eq!(env.reference, "r1");
        assert!(env.request.contains("GET"));
    }

    #[test]
    fn BOTH_fields_are_required() {
        // A pub-sub message also carries `_ref`; keying on it alone would
        // capture messages belonging to a different pipeline.
        assert!(parse_envelope(br#"{"_ref":"r1"}"#).is_none());
        assert!(parse_envelope(br#"{"request":{}}"#).is_none());
    }

    #[test]
    fn an_empty_ref_is_not_a_ref() {
        assert!(parse_envelope(br#"{"_ref":"","request":{}}"#).is_none());
    }

    #[test]
    fn a_non_string_ref_is_refused() {
        assert!(parse_envelope(br#"{"_ref":1,"request":{}}"#).is_none());
        assert!(parse_envelope(br#"{"_ref":null,"request":{}}"#).is_none());
    }

    #[test]
    fn an_ARRAY_request_is_refused() {
        // `typeof [] === 'object'` in JavaScript, so this is the case a naive
        // check lets through.
        assert!(parse_envelope(br#"{"_ref":"r1","request":[]}"#).is_none());
    }

    #[test]
    fn malformed_json_is_refused_rather_than_guessed_at() {
        for body in [
            &b"not json"[..],
            b"{",
            b"[]",
            b"null",
            b"\"string\"",
            b"",
            br#"{"_ref":"r1","request":{}} trailing"#,
        ] {
            assert!(parse_envelope(body).is_none(), "{:?}", std::str::from_utf8(body));
        }
    }

    #[test]
    fn the_cap_refuses_the_request_past_it() {
        let mut flight = InFlight::new();
        let limits = RpcLimits { max_in_flight: 2, timeout_ms: 1000 };
        assert!(flight.reserve("c1", limits));
        assert!(flight.reserve("c1", limits));
        // The third is refused — answered 429 rather than queued, so the
        // refusal reaches the caller that caused it.
        assert!(!flight.reserve("c1", limits));
        assert_eq!(flight.count("c1"), 2);
    }

    #[test]
    fn the_cap_is_PER_CONNECTION_not_global() {
        // A global budget would let one noisy client exhaust everyone's headroom.
        let mut flight = InFlight::new();
        let limits = RpcLimits { max_in_flight: 1, timeout_ms: 1000 };
        assert!(flight.reserve("c1", limits));
        assert!(flight.reserve("c2", limits), "a different connection is unaffected");
    }

    #[test]
    fn releasing_frees_a_slot() {
        let mut flight = InFlight::new();
        let limits = RpcLimits { max_in_flight: 1, timeout_ms: 1000 };
        assert!(flight.reserve("c1", limits));
        assert!(!flight.reserve("c1", limits));
        flight.release("c1");
        assert!(flight.reserve("c1", limits));
    }

    #[test]
    fn a_counter_at_zero_is_removed_rather_than_kept() {
        // Otherwise the map grows with one key per connection that ever spoke.
        let mut flight = InFlight::new();
        flight.reserve("c1", RPC_DEFAULTS);
        flight.release("c1");
        assert_eq!(flight.tracked(), 0);
    }

    #[test]
    fn releasing_more_than_reserved_does_not_underflow() {
        let mut flight = InFlight::new();
        flight.release("never-seen");
        assert_eq!(flight.count("never-seen"), 0);
        assert_eq!(flight.tracked(), 0);
    }

    #[test]
    fn closing_a_connection_frees_every_slot_it_held() {
        // A counter left behind is a slot permanently unavailable to a
        // reconnecting client.
        let mut flight = InFlight::new();
        for _ in 0..5 {
            flight.reserve("c1", RPC_DEFAULTS);
        }
        flight.forget("c1");
        assert_eq!(flight.count("c1"), 0);
        assert_eq!(flight.tracked(), 0);
    }

    #[test]
    fn unset_limits_take_the_defaults_not_zero() {
        // Zero would refuse every request while looking like configuration.
        let limits = RpcLimits::resolve(None, None);
        assert_eq!(limits, RPC_DEFAULTS);
        assert_eq!(RpcLimits::resolve(Some(4), None).timeout_ms, RPC_DEFAULTS.timeout_ms);
        assert_eq!(RpcLimits::resolve(None, Some(5)).max_in_flight, RPC_DEFAULTS.max_in_flight);
    }

    #[test]
    fn a_zero_cap_refuses_everything_because_it_says_so() {
        let mut flight = InFlight::new();
        assert!(!flight.reserve("c1", RpcLimits { max_in_flight: 0, timeout_ms: 1 }));
    }
}
