//! Whether a request may be forwarded over HTTP/3.
//!
//! ⚠ A port of `gatecast/src/http3-eligible.ts`, and it guards a
//! CORRECTNESS bug rather than tuning anything.
//!
//! The HTTP/3 client is UNARY: it sends a whole request body, waits for a whole
//! response body, and hands both over. The HTTP/1.1 forwarder PIPES. For an
//! ordinary REST call those are equivalent; for a stream they are not, and the
//! failure is silent in the worst way — a backend returning Server-Sent Events
//! never finishes its response, so the client waits for a body that is not
//! coming and the request dies on a timeout. The endpoint does not degrade, it
//! stops working.
//!
//! Discovery is per BACKEND, so a backend that earned the upgrade with its REST
//! endpoints would have its streaming ones broken by it. Eligibility is
//! therefore decided per REQUEST.
//!
//! ⚠ Conservative by construction: every check answers "might this stream?",
//! not "does it stream?". A false negative costs a request the HTTP/3 path —
//! invisible. A false positive breaks an endpoint. The doubt goes one way.

use http::HeaderMap;

/// Largest request body worth buffering to cross to the HTTP/3 client.
///
/// ⚠ A limit on MEMORY. The body is held whole on both sides of the call, so a
/// concurrent burst at this size is what a pod's memory limit absorbs. 1 MiB
/// covers API payloads and excludes file uploads, which is the line that
/// matters.
pub const MAX_BODY_BYTES: u64 = 1024 * 1024;

/// Why this request must not be upgraded, or `None` if it may be.
///
/// Returns a REASON rather than a bool so the decision is loggable and can be a
/// metric dimension: "not upgraded" with no explanation is undebuggable.
pub fn ineligible(method: &http::Method, headers: &HeaderMap, messaging: bool) -> Option<&'static str> {
    // A realtime route holds a long-lived connection by definition.
    if messaging {
        return Some("realtime route");
    }

    // ⚠ The SSE case, and the one this exists for. A client asking for an event
    // stream is asking for a response that never ends.
    if joined(headers, http::header::ACCEPT)
        .is_some_and(|value| value.to_ascii_lowercase().contains("text/event-stream"))
    {
        return Some("client asked for an event stream");
    }

    // An upgrade is not a request/response exchange at all.
    if headers.contains_key(http::header::UPGRADE) {
        return Some("connection upgrade");
    }

    // ⚠ Chunked means the length is UNKNOWN, so it can be anything — and it is
    // how a client streams an upload, so buffering defeats the point.
    if joined(headers, http::header::TRANSFER_ENCODING)
        .is_some_and(|value| value.to_ascii_lowercase().contains("chunked"))
    {
        return Some("chunked request body");
    }

    // ⚠ A REPEATED Content-Length is refused outright, not resolved. Two
    // lengths for one body is a request-smuggling signature: the point is that
    // two parties disagree about where the body ends, and any rule for picking
    // one — first, last, largest — is a rule an attacker can aim at.
    let mut lengths = headers.get_all(http::header::CONTENT_LENGTH).iter();
    let first = lengths.next();
    if lengths.next().is_some() {
        return Some("repeated content-length");
    }

    if let Some(value) = first {
        let Ok(text) = value.to_str() else {
            return Some("unreadable content-length");
        };
        let text = text.trim();
        // ⚠ Emptiness checked BEFORE parsing. In the TypeScript twin
        // `Number('')` is 0, so an empty `Content-Length:` read as a
        // zero-length body and sailed through; the same coercion once made the
        // CIDR `10.0.0.0/` match every address in this codebase. Rust's parse
        // rejects it, but the check stays so both engines refuse for the same
        // stated reason rather than by accident of language.
        if text.is_empty() {
            return Some("empty content-length");
        }
        let Ok(length) = text.parse::<u64>() else {
            return Some("unreadable content-length");
        };
        if length > MAX_BODY_BYTES {
            return Some("body exceeds the buffer limit");
        }
    }

    let _ = method;
    None
}

/// Every value of a possibly-repeated header, joined.
///
/// ⚠ JOINED rather than first-wins. These are "does this request mention X?"
/// checks and a repeated header is a SET — so `Accept: application/json`
/// followed by `Accept: text/event-stream` is a request for an event stream,
/// and reading only the first would upgrade it and break it.
fn joined(headers: &HeaderMap, name: http::header::HeaderName) -> Option<String> {
    let values: Vec<&str> = headers
        .get_all(&name)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .collect();
    if values.is_empty() {
        None
    } else {
        Some(values.join(","))
    }
}
