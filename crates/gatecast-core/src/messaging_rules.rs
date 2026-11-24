//! The pure rules of realtime messaging — the twin of
//! `gatecast/src/messaging-rules.ts`, name for name, held to it by
//! `test/conformance/messaging-rules.conformance.test.ts`.
//!
//! Who may subscribe, publish and join a mesh (`on_topic_auth`), how long an
//! answer is remembered, what a refusal says, whose name a message carries,
//! when a credential stops counting, who may refresh it and what a
//! revocation removes. No I/O, so the two runtimes can be compared directly.

use std::collections::{BTreeMap, HashMap};

use crate::json::Value;

/// The principal key for a connection with no verified identity.
pub const ANONYMOUS_PRINCIPAL: &str = "\u{0}anonymous";

/// Default bound on remembered decisions.
pub const MAX_CACHED_DECISIONS: usize = 10_000;

/// What is pushed when a credential reaches `exp`.
pub const EXPIRED_DATA: &str = "credential expired; re-authenticate to subscribe or publish";

/// `principal|action|topic` — what a decision is remembered under.
pub fn decision_key(principal_id: Option<&str>, action: &str, topic: &str) -> String {
    format!(
        "{}|{action}|{topic}",
        principal_id.unwrap_or(ANONYMOUS_PRINCIPAL)
    )
}

/// Remembered decisions.
///
/// - Kept only for a positive `ttl_ms` and never for `unavailable` — an outage
///   says nothing about the caller's rights.
/// - Expired entries are dropped when read.
/// - Bounded: storing into a full cache evicts the OLDEST insertion first.
///   Re-storing a present key keeps its place — JavaScript `Map` semantics,
///   reproduced deliberately so the two caches evict the same entries.
#[derive(Debug)]
pub struct TopicDecisionCache<D: Clone> {
    capacity: usize,
    entries: HashMap<String, (D, u64, u64)>, // decision, expires_at_ms, insertion seq
    order: BTreeMap<u64, String>,            // insertion seq → key
    next_seq: u64,
}

impl<D: Clone> TopicDecisionCache<D> {
    pub fn new(capacity: usize) -> Self {
        TopicDecisionCache {
            capacity,
            entries: HashMap::new(),
            order: BTreeMap::new(),
            next_seq: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn get(&mut self, key: &str, now_ms: u64) -> Option<D> {
        let (decision, expires_at, seq) = self.entries.get(key)?.clone();
        if expires_at > now_ms {
            return Some(decision);
        }
        self.entries.remove(key);
        self.order.remove(&seq);
        None
    }

    pub fn store(
        &mut self,
        key: &str,
        decision: D,
        ttl_ms: Option<u64>,
        unavailable: bool,
        now_ms: u64,
    ) {
        let Some(ttl) = ttl_ms.filter(|t| *t > 0) else {
            return;
        };
        if unavailable {
            return;
        }
        if self.entries.len() >= self.capacity {
            if let Some((&oldest_seq, _)) = self.order.iter().next() {
                if let Some(oldest_key) = self.order.remove(&oldest_seq) {
                    self.entries.remove(&oldest_key);
                }
            }
        }
        let seq = match self.entries.get(key) {
            Some((_, _, seq)) => *seq,
            None => {
                let seq = self.next_seq;
                self.next_seq += 1;
                self.order.insert(seq, key.to_string());
                seq
            }
        };
        self.entries
            .insert(key.to_string(), (decision, now_ms + ttl, seq));
    }

    /// Drop all decisions, or one principal's. Returns how many went.
    pub fn forget(&mut self, principal_id: Option<&str>) -> usize {
        let Some(id) = principal_id else {
            let n = self.entries.len();
            self.entries.clear();
            self.order.clear();
            return n;
        };
        let prefix = format!("{id}|");
        let doomed: Vec<(String, u64)> = self
            .entries
            .iter()
            .filter(|(key, _)| key.starts_with(&prefix))
            .map(|(key, (_, _, seq))| (key.clone(), *seq))
            .collect();
        for (key, seq) in &doomed {
            self.entries.remove(key);
            self.order.remove(seq);
        }
        doomed.len()
    }
}

/// The refusal a client is sent: `("Forbidden", None)` or
/// `("Unavailable", retry_after_ms)`.
pub fn refusal_data(unavailable: bool, retry_after_ms: Option<u64>) -> (&'static str, Option<u64>) {
    if unavailable {
        ("Unavailable", retry_after_ms)
    } else {
        ("Forbidden", None)
    }
}

/// The message subscribers receive for a publish: the routed topic, and the
/// VERIFIED principal as `sender`, overwriting the client's. With no principal
/// the client's `sender` is left as sent.
pub fn stamp_publish(
    message: &BTreeMap<String, Value>,
    topic: &str,
    principal_id: Option<&str>,
) -> BTreeMap<String, Value> {
    let mut out = message.clone();
    out.insert("topic".to_string(), Value::String(topic.to_string()));
    if let Some(id) = principal_id {
        out.insert("sender".to_string(), Value::String(id.to_string()));
    }
    out
}

/// May a connection re-present a credential for `new_id`? Not as somebody
/// else; a connection whose credential expired holds none and may be anyone.
pub fn reauth_allowed(current_id: Option<&str>, new_id: &str) -> bool {
    current_id.map(|id| id == new_id).unwrap_or(true)
}

/// Does revoking `patterns` remove the subscription `subscribed`? Equal, or
/// under one of them — a glob does not match its own prefix.
pub fn revokes_subscription(patterns: &[String], subscribed: &str) -> bool {
    patterns
        .iter()
        .any(|pattern| subscribed == pattern || crate::glob::topic_match(pattern, subscribed))
}

/// When a credential stops counting (ms since epoch), from its `exp` claim in
/// seconds — the claims as the JSON the verifier produced. ⚠ A negative `exp`
/// is already past: clamped to 0 (expired). Returning `None` for it would read
/// as "never expires" — failing open on a nonsense claim.
pub fn expires_at_ms(claims_json: &str) -> Option<u64> {
    let parsed = crate::json::parse(claims_json)?;
    let exp = parsed.as_object()?.get("exp")?;
    let Value::Number(n) = exp else { return None };
    let seconds: f64 = n.parse().ok()?;
    if !seconds.is_finite() {
        return None;
    }
    Some((seconds * 1000.0).max(0.0) as u64)
}

#[cfg(test)]
#[allow(non_snake_case)]
mod tests {
    use super::*;

    #[test]
    fn the_cache_keeps_only_positive_ttls_and_never_unavailable() {
        let mut c = TopicDecisionCache::new(10);
        c.store("k", "allow", None, false, 0);
        c.store("k", "allow", Some(0), false, 0);
        c.store("k", "unavailable", Some(500), true, 0);
        assert!(c.is_empty());
        c.store("k", "allow", Some(500), false, 0);
        assert_eq!(c.get("k", 499), Some("allow"));
        assert_eq!(c.get("k", 500), None, "expired at ttl");
        assert!(c.is_empty(), "an expired read drops the entry");
    }

    #[test]
    fn a_full_cache_evicts_the_OLDEST_and_a_restore_keeps_its_place() {
        let mut c = TopicDecisionCache::new(2);
        c.store("a", 1, Some(1000), false, 0);
        c.store("b", 2, Some(1000), false, 0);
        c.store("a", 3, Some(1000), false, 0); // full: evicts "a" (oldest)…, then re-adds it at the END
        assert_eq!(c.get("b", 1), Some(2));
        assert_eq!(c.get("a", 1), Some(3));
        c.store("c", 4, Some(1000), false, 0); // evicts "b"
        assert_eq!(c.get("b", 1), None);
    }

    #[test]
    fn forget_one_principal_or_all() {
        let mut c = TopicDecisionCache::new(10);
        c.store(
            &decision_key(Some("alice"), "subscribe", "t"),
            1,
            Some(1000),
            false,
            0,
        );
        c.store(
            &decision_key(Some("bob"), "subscribe", "t"),
            2,
            Some(1000),
            false,
            0,
        );
        c.store(
            &decision_key(None, "subscribe", "t"),
            3,
            Some(1000),
            false,
            0,
        );
        assert_eq!(c.forget(Some("alice")), 1);
        assert_eq!(c.forget(None), 2);
    }

    #[test]
    fn stamping_OVERWRITES_a_client_sender_only_when_there_is_a_principal() {
        let mut m = BTreeMap::new();
        m.insert("sender".to_string(), Value::String("mallory".into()));
        m.insert("topic".to_string(), Value::String("elsewhere".into()));
        let stamped = stamp_publish(&m, "doc.1", Some("alice"));
        assert_eq!(stamped.get("sender"), Some(&Value::String("alice".into())));
        assert_eq!(stamped.get("topic"), Some(&Value::String("doc.1".into())));
        assert_eq!(
            stamp_publish(&m, "doc.1", None).get("sender"),
            Some(&Value::String("mallory".into()))
        );
    }

    #[test]
    fn rules() {
        assert!(reauth_allowed(None, "x"));
        assert!(reauth_allowed(Some("x"), "x"));
        assert!(!reauth_allowed(Some("x"), "y"));
        let p = vec!["doc.1".to_string(), "doc.1.**".to_string()];
        assert!(revokes_subscription(&p, "doc.1"));
        assert!(revokes_subscription(&p, "doc.1.notes"));
        assert!(!revokes_subscription(&p, "doc.10"));
        assert_eq!(
            expires_at_ms(r#"{"exp":1700000000}"#),
            Some(1_700_000_000_000)
        );
        assert_eq!(expires_at_ms(r#"{"exp":"soon"}"#), None);
        assert_eq!(expires_at_ms(r#"{}"#), None);
        assert_eq!(
            expires_at_ms(r#"{"exp":-5}"#),
            Some(0),
            "already expired, never 'no expiry'"
        );
        assert_eq!(refusal_data(true, Some(5)), ("Unavailable", Some(5)));
        assert_eq!(refusal_data(false, Some(5)), ("Forbidden", None));
    }
}
