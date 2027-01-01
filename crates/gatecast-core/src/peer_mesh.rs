//! Peer mesh decisions — the twin of `gatecast/src/peer-mesh.ts`.
//!
//! Browsers subscribed to the same topic open WebRTC data channels to each
//! other, with the proxy as signaling channel and fallback relay. A signal
//! carries SDP and ICE candidates — **IP addresses** — so the decisions here
//! are privacy decisions: who may join, which signals are well-formed, and
//! above all who may RECEIVE one. Each is pinned to its TypeScript twin by
//! `test/conformance/peer-mesh.conformance.test.ts`.
//!
//! Membership itself lives in `connections::Registry` beside the
//! subscriptions it depends on; the delivery (I/O) in `gatecast-proxy::control`.

/// Signal kinds a client may send. `bye` is also sent by the proxy itself.
pub const SIGNAL_TYPES: [&str; 6] = ["hello", "offer", "answer", "candidate", "relay", "bye"];

/// Default cap on a signal's `data`, in bytes of JSON — an SDP is a few KB.
pub const DEFAULT_MAX_SIGNAL_BYTES: usize = 64 * 1024;

/// Is this a well-formed signal? A concrete topic (no wildcard), a known
/// type, a string `to` when there is one, and data within the cap.
///
/// `to_is_valid` is false only when a `to` was given and is not a string.
pub fn validate_signal(
    topic: &str,
    signal_type: Option<&str>,
    to_is_valid: bool,
    data_bytes: usize,
    max_bytes: usize,
) -> bool {
    !topic.contains('*')
        && signal_type
            .map(|t| SIGNAL_TYPES.contains(&t))
            .unwrap_or(false)
        && to_is_valid
        && data_bytes <= max_bytes
}

/// What a `hello` becomes, given the join's PUBLISH decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinOutcome {
    /// Allowed to publish: may send to the mesh.
    Writer,
    /// Denied publish: joins to RECEIVE (a reviewer seeing an editor's cursor).
    Reader,
    /// The authorizer was unavailable: refused, so the client retries instead
    /// of settling for read-only.
    Refused,
}

impl JoinOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            JoinOutcome::Writer => "writer",
            JoinOutcome::Reader => "reader",
            JoinOutcome::Refused => "refused",
        }
    }
}

pub fn join_outcome(allowed: bool, unavailable: bool) -> JoinOutcome {
    if allowed {
        JoinOutcome::Writer
    } else if unavailable {
        JoinOutcome::Refused
    } else {
        JoinOutcome::Reader
    }
}

/// May `recipient` receive a signal `from` → `to`? A member of the topic's
/// mesh, not the author, and the addressee when it is addressed.
///
/// ⚠ EVERY delivery path must ask this — local fan-out, the publish endpoint,
/// the per-connection callback — or SDP (IP addresses) reaches non-members.
pub fn signal_eligible(recipient: &str, is_member: bool, from: &str, to: Option<&str>) -> bool {
    is_member && recipient != from && to.map(|t| t == recipient).unwrap_or(true)
}

/// May a member send this signal type? Readers set up channels (to receive)
/// but may not `relay` through the proxy.
pub fn may_send(signal_type: &str, writer: bool) -> bool {
    writer || signal_type != "relay"
}

/// Which ICE candidates members may exchange — `peerMesh.candidates`.
/// TypeScript's `CandidatePolicy` (src/browser/ice-candidates.ts); both held to
/// `packages/gatecast/test/fixtures/peer-mesh-candidates.json`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CandidatePolicy {
    /// Every candidate — STUN's server-reflexive ones disclose public addresses.
    All,
    /// Host candidates only.
    Lan,
    /// Host candidates, and server-reflexive ones whose address is private.
    Private,
    /// No direct connections: everything through the gateway.
    None,
}

impl CandidatePolicy {
    pub fn parse(value: &str) -> Option<CandidatePolicy> {
        match value {
            "all" => Some(CandidatePolicy::All),
            "lan" => Some(CandidatePolicy::Lan),
            "private" => Some(CandidatePolicy::Private),
            "none" => Some(CandidatePolicy::None),
            _ => Option::None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            CandidatePolicy::All => "all",
            CandidatePolicy::Lan => "lan",
            CandidatePolicy::Private => "private",
            CandidatePolicy::None => "none",
        }
    }
}

fn ipv4_private(address: &str) -> Option<bool> {
    let parts: Vec<&str> = address.split('.').collect();
    if parts.len() != 4 || parts.iter().any(|p| p.is_empty() || p.len() > 3 || !p.bytes().all(|b| b.is_ascii_digit())) {
        return Option::None;
    }
    let n: Vec<u32> = parts.iter().map(|p| p.parse().unwrap_or(0)).collect();
    if n.iter().any(|&v| v > 255) {
        return Some(false);
    }
    let (a, b) = (n[0], n[1]);
    Some(a == 10 || (a == 172 && (16..=31).contains(&b)) || (a == 192 && b == 168) || (a == 100 && (64..=127).contains(&b)))
}

/// Whether `address` (an IP literal) is private: RFC 1918, RFC 6598 shared
/// space, or IPv6 unique-local (fc00::/7). TypeScript's `isPrivateAddress`.
pub fn is_private_address(address: &str) -> bool {
    if let Some(v4) = ipv4_private(address) {
        return v4;
    }
    let v6 = address.strip_prefix('[').unwrap_or(address);
    let v6 = v6.strip_suffix(']').unwrap_or(v6).to_ascii_lowercase();
    if v6.is_empty() || !v6.contains(':') || !v6.bytes().all(|b| b.is_ascii_hexdigit() || b == b':') {
        return false;
    }
    let group = v6.split(':').next().unwrap_or("");
    if group.len() > 4 {
        return false;
    }
    let first = if group.is_empty() { 0 } else { u32::from_str_radix(group, 16).unwrap_or(0) };
    first & 0xfe00 == 0xfc00
}

/// May a candidate (`candidate:…`, with or without `a=`) be exchanged under
/// `policy`? The empty candidate (end of candidates) always may; one that does
/// not parse never may, except under `All`. TypeScript's `candidateAllowed`.
pub fn candidate_allowed(policy: CandidatePolicy, candidate: &str) -> bool {
    if policy == CandidatePolicy::All {
        return true;
    }
    let trimmed = candidate.trim();
    let line = trimmed.strip_prefix("a=").unwrap_or(trimmed);
    if line.is_empty() {
        return true;
    }
    // As TypeScript's split on whitespace: a leading space makes an empty first field.
    if policy == CandidatePolicy::None || line.starts_with(char::is_whitespace) {
        return false;
    }
    let fields: Vec<&str> = line.split_whitespace().collect();
    if !fields[0].starts_with("candidate:") || fields.len() < 8 || fields.iter().position(|f| *f == "typ") != Some(6) {
        return false;
    }
    match fields[7] {
        "host" => true,
        "srflx" => policy == CandidatePolicy::Private && is_private_address(fields[4]),
        _ => false,
    }
}

/// Does a signal keep to `policy`? Under `None` no offer, answer or candidate
/// is sent at all; otherwise a `candidate` signal's candidate, and every
/// candidate line in an offer's or answer's SDP, must be allowed. Other
/// signals always may. TypeScript's `signalWithinCandidates`.
pub fn signal_within_candidates(policy: CandidatePolicy, signal_type: &str, data: Option<&crate::json::Value>) -> bool {
    use crate::json::Value;
    if policy == CandidatePolicy::All || !matches!(signal_type, "offer" | "answer" | "candidate") {
        return true;
    }
    if policy == CandidatePolicy::None {
        return false;
    }
    let body = data.and_then(Value::as_object);
    let field = |name: &str| body.and_then(|b| b.get(name));
    if signal_type == "candidate" {
        // A candidate as `RTCIceCandidateInit` (`{ candidate }`) or as its string.
        let text = match field("candidate") {
            Some(Value::Object(init)) => init.get("candidate"),
            other => other,
        };
        return match text {
            Option::None | Some(Value::Null) => true,
            Some(Value::String(c)) => candidate_allowed(policy, c),
            Some(_) => false,
        };
    }
    match field("sdp") {
        Option::None | Some(Value::Null) => true,
        Some(Value::String(sdp)) => sdp.split('\n').map(|l| l.strip_suffix('\r').unwrap_or(l)).all(|l| !l.starts_with("a=candidate:") || candidate_allowed(policy, l)),
        Some(_) => false,
    }
}

#[cfg(test)]
#[allow(non_snake_case)]
mod tests {
    use super::*;

    #[test]
    fn validation() {
        let max = DEFAULT_MAX_SIGNAL_BYTES;
        assert!(validate_signal("doc.1", Some("hello"), true, 10, max));
        assert!(
            !validate_signal("doc.*", Some("hello"), true, 10, max),
            "wildcard topic"
        );
        assert!(
            !validate_signal("doc.1", Some("sabotage"), true, 10, max),
            "unknown type"
        );
        assert!(!validate_signal("doc.1", None, true, 10, max), "no type");
        assert!(
            !validate_signal("doc.1", Some("offer"), false, 10, max),
            "non-string to"
        );
        assert!(
            !validate_signal("doc.1", Some("relay"), true, max + 1, max),
            "oversize"
        );
        assert!(
            validate_signal("doc.1", Some("relay"), true, max, max),
            "the cap itself is allowed"
        );
    }

    #[test]
    fn the_publish_decision_makes_a_writer_or_a_reader_and_only_UNAVAILABLE_refuses() {
        assert_eq!(join_outcome(true, false), JoinOutcome::Writer);
        assert_eq!(join_outcome(false, false), JoinOutcome::Reader);
        assert_eq!(join_outcome(false, true), JoinOutcome::Refused);
    }

    #[test]
    fn eligibility() {
        assert!(signal_eligible("b", true, "a", None));
        assert!(signal_eligible("b", true, "a", Some("b")));
        assert!(
            !signal_eligible("b", true, "a", Some("c")),
            "addressed to someone else"
        );
        assert!(!signal_eligible("b", true, "b", None), "its own signal");
        assert!(
            !signal_eligible("b", false, "a", None),
            "⚠ a non-member sees nothing"
        );
    }

    #[test]
    fn a_READER_may_set_up_channels_but_not_relay() {
        for t in ["hello", "offer", "answer", "candidate", "bye"] {
            assert!(may_send(t, false), "{t}");
        }
        assert!(!may_send("relay", false));
        assert!(may_send("relay", true));
    }
}
