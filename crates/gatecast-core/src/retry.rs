//! Whether a failed forward may be tried again — the Rust half of
//! `gatecast/src/retry.ts`.
//!
//! ⚠ Same rule, same reasons, mirrored tests. A retry is safe only when the
//! request is IDEMPOTENT **and** provably NEVER ARRIVED: a refused connection
//! or a failed name lookup. A reset is excluded even for a GET — the request
//! may have reached the backend and done its work — and a timeout is excluded
//! because retrying a hung backend adds load to something already failing.

/// Methods RFC 9110 defines as idempotent.
const IDEMPOTENT: &[&str] = &["GET", "HEAD", "PUT", "DELETE", "OPTIONS", "TRACE"];

/// Failure classes that mean the request never left this process's TCP
/// stack. The TypeScript half keys on Node's `ECONNREFUSED` / `ENOTFOUND` /
/// `EAI_AGAIN`; these are the classes those codes map to on both sides.
const NEVER_ARRIVED: &[&str] = &["unavailable", "dns"];

/// The default attempt budget: one retry.
pub const MAX_ATTEMPTS: u32 = 2;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decision {
    pub retry: bool,
    /// Why not — for the `retries.skipped` counter and the log. `None` when retrying.
    pub reason: Option<String>,
}

pub fn is_idempotent(method: &str) -> bool {
    IDEMPOTENT.contains(&method.to_ascii_uppercase().as_str())
}

/// Decide whether attempt number `attempt` (1-based, the one that just
/// failed) should be followed by another.
pub fn should_retry(method: &str, class: &str, retryable: bool, attempt: u32, max_attempts: u32) -> Decision {
    let no = |reason: String| Decision { retry: false, reason: Some(reason) };
    if attempt >= max_attempts {
        return no("attempts exhausted".to_string());
    }
    if !retryable {
        return no(format!("not retryable: {class}"));
    }
    if !is_idempotent(method) {
        return no(format!("not idempotent: {method}"));
    }
    if !NEVER_ARRIVED.contains(&class) {
        return no(format!("may have reached the backend: {class}"));
    }
    Decision { retry: true, reason: None }
}

#[cfg(test)]
mod tests {
    //! ⚠ The SAME cases as `gatecast/test/retry.test.ts`, by name.
    use super::*;

    #[test]
    fn retries_an_idempotent_request_the_backend_never_received() {
        assert_eq!(should_retry("GET", "unavailable", true, 1, MAX_ATTEMPTS), Decision { retry: true, reason: None });
        assert!(should_retry("DELETE", "dns", true, 1, MAX_ATTEMPTS).retry);
    }

    #[test]
    fn refuses_a_post_even_when_the_request_never_arrived() {
        let d = should_retry("POST", "unavailable", true, 1, MAX_ATTEMPTS);
        assert!(!d.retry);
        assert!(d.reason.unwrap().contains("not idempotent"));
    }

    #[test]
    fn refuses_a_reset_even_for_an_idempotent_method() {
        let d = should_retry("GET", "reset", false, 1, MAX_ATTEMPTS);
        assert!(!d.retry);
    }

    #[test]
    fn refuses_a_timeout() {
        assert!(!should_retry("GET", "timeout", false, 1, MAX_ATTEMPTS).retry);
    }

    #[test]
    fn stops_after_the_attempt_budget() {
        assert!(should_retry("GET", "unavailable", true, 1, 2).retry);
        let d = should_retry("GET", "unavailable", true, 2, 2);
        assert!(!d.retry);
        assert!(d.reason.unwrap().contains("exhausted"));
    }

    #[test]
    fn refuses_an_unknown_class() {
        assert!(!should_retry("GET", "unknown", false, 1, MAX_ATTEMPTS).retry);
        // Retryable but not provably un-arrived: still no.
        assert!(!should_retry("GET", "tls", true, 1, MAX_ATTEMPTS).retry);
    }

    #[test]
    fn treats_the_method_case_insensitively() {
        assert!(should_retry("get", "unavailable", true, 1, MAX_ATTEMPTS).retry);
    }

    #[test]
    fn gives_a_reason_for_every_refusal() {
        for (method, class, retryable) in [("POST", "unavailable", true), ("GET", "reset", false), ("GET", "timeout", false)] {
            let d = should_retry(method, class, retryable, 1, MAX_ATTEMPTS);
            assert!(!d.retry && d.reason.is_some(), "{method} {class}");
        }
    }

    #[test]
    fn is_idempotent_matches_rfc_9110() {
        for m in ["GET", "HEAD", "PUT", "DELETE", "OPTIONS", "TRACE"] {
            assert!(is_idempotent(m), "{m}");
        }
        for m in ["POST", "PATCH", "CONNECT"] {
            assert!(!is_idempotent(m), "{m}");
        }
    }
}
