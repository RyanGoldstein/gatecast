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
