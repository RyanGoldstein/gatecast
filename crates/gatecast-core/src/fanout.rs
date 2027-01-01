//! Topic fan-out — the subscription index and echo suppression.
//!
//! ## The index, and why it is not a scan
//!
//! Resolving a topic to its subscribers used to be a linear walk of every
//! connection on the pod, on every publish. Measured properly, replacing it with
//! an index was **1542x** faster — the largest single win anywhere in this
//! codebase, and a JavaScript algorithmic fix rather than anything to do with
//! Rust.
//!
//! The shape is what makes it work: exact subscriptions go in a hash map keyed
//! by topic, so the common case is one lookup whatever the fleet size, and only
//! connections holding a WILDCARD subscription are walked. A deployment where
//! nobody uses wildcards therefore pays nothing per publish.
//!
//! ## Invariant 4: `_source` exclusion
//!
//! ⚠ **Local fan-out has already reached this pod's subscribers by the time a
//! transport publishes.** Broadcast transports (Redis, NATS, MQTT…) deliver to
//! every instance including the one that sent the message, so each tags the
//! envelope with its own instance id and drops its own echo on the way back in.
//!
//! Lose that and every message is delivered **twice** to every local subscriber —
//! which is not a crash, not an error, and not visible in any counter that only
//! counts publishes. It shows up as users seeing duplicates, which gets reported
//! as a UI bug.

use std::collections::{HashMap, HashSet};

use crate::glob::Pattern;

/// One subscription: a pattern and the matcher compiled from it.
#[derive(Debug, Clone)]
struct Subscription {
    pattern: String,
    /// `None` for an exact subscription — a pattern with no `*` is strict
    /// equality, not a glob, so `user.42` never matches `userX42`.
    matcher: Option<Pattern>,
}

/// Told when a pattern gains its first subscription (`true`) or loses its
/// last (`false`) — the peer transport's interest (docs/PEER-TRANSPORT.md).
pub type InterestHook = Box<dyn FnMut(&str, bool) + Send>;

/// Per pattern, how many subscriptions hold it, and who is told of changes.
struct Interest {
    counts: HashMap<String, usize>,
    hook: InterestHook,
}

impl std::fmt::Debug for Interest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Interest").field("patterns", &self.counts.len()).finish()
    }
}

impl Interest {
    fn add(&mut self, pattern: &str) {
        let count = self.counts.entry(pattern.to_string()).or_insert(0);
        *count += 1;
        if *count == 1 {
            (self.hook)(pattern, true);
        }
    }

    fn remove(&mut self, pattern: &str) {
        let Some(count) = self.counts.get_mut(pattern) else { return };
        *count -= 1;
        if *count == 0 {
            self.counts.remove(pattern);
            (self.hook)(pattern, false);
        }
    }
}

/// Subscriptions, indexed for fan-out.
#[derive(Debug, Default)]
pub struct SubscriptionIndex {
    /// Exact topic → connection ids. One hash lookup, whatever the fleet size.
    exact: HashMap<String, HashSet<String>>,
    /// Only connections holding a wildcard. Walked; everything else is not.
    patterns: HashMap<String, Vec<Subscription>>,
    /// The full list per connection, so removal can rebuild the index from the
    /// truth rather than trying to subtract from it.
    by_connection: HashMap<String, Vec<Subscription>>,
    /// Kept only once someone asks ([`set_interest_hook`](Self::set_interest_hook)):
    /// an index nobody watches pays nothing for it.
    interest: Option<Interest>,
}

impl SubscriptionIndex {
    pub fn new() -> Self {
        Self::default()
    }

    /// Subscribe a connection to a topic pattern.
    pub fn add(&mut self, connection_id: &str, pattern: &str) {
        let subscription = Subscription {
            pattern: pattern.to_string(),
            matcher: if pattern.contains('*') {
                Some(Pattern::compile_topic(pattern))
            } else {
                None
            },
        };

        self.by_connection
            .entry(connection_id.to_string())
            .or_default()
            .push(subscription.clone());

        self.reindex(connection_id);
        if let Some(interest) = self.interest.as_mut() {
            interest.add(pattern);
        }
    }

    /// Watch the set of patterns held: `hook` is told when one gains its
    /// first subscription or loses its last, from now on. Returns the
    /// patterns held now, sorted. Replaces any earlier hook.
    pub fn set_interest_hook(&mut self, hook: InterestHook) -> Vec<String> {
        let mut counts: HashMap<String, usize> = HashMap::new();
        for sub in self.by_connection.values().flatten() {
            *counts.entry(sub.pattern.clone()).or_insert(0) += 1;
        }
        let mut held: Vec<String> = counts.keys().cloned().collect();
        held.sort();
        self.interest = Some(Interest { counts, hook });
        held
    }

    /// Unsubscribe one pattern.
    ///
    /// The index is **derived** from the connection's subscription list rather
    /// than edited in place. A connection may hold the same pattern twice, and
    /// subtracting one occurrence from a set would remove both — so the set is
    /// rebuilt from what remains.
    pub fn remove(&mut self, connection_id: &str, pattern: &str) {
        let mut removed = false;
        if let Some(subs) = self.by_connection.get_mut(connection_id) {
            if let Some(i) = subs.iter().position(|s| s.pattern == pattern) {
                subs.remove(i);
                removed = true;
            }
        }
        self.reindex(connection_id);
        if let Some(interest) = self.interest.as_mut().filter(|_| removed) {
            interest.remove(pattern);
        }
    }

    /// Drop every subscription a connection holds. Called when it closes.
    pub fn remove_connection(&mut self, connection_id: &str) {
        let gone = self.by_connection.remove(connection_id);
        self.reindex(connection_id);
        if let (Some(interest), Some(gone)) = (self.interest.as_mut(), gone) {
            for sub in gone {
                interest.remove(&sub.pattern);
            }
        }
    }

    fn reindex(&mut self, connection_id: &str) {
        // Clear this connection out of both structures first.
        for ids in self.exact.values_mut() {
            ids.remove(connection_id);
        }
        self.exact.retain(|_, ids| !ids.is_empty());
        self.patterns.remove(connection_id);

        let Some(subs) = self.by_connection.get(connection_id) else { return };
        if subs.is_empty() {
            self.by_connection.remove(connection_id);
            return;
        }

        let mut wildcards = Vec::new();
        for sub in subs {
            match sub.matcher {
                None => {
                    self.exact
                        .entry(sub.pattern.clone())
                        .or_default()
                        .insert(connection_id.to_string());
                }
                Some(_) => wildcards.push(sub.clone()),
            }
        }
        if !wildcards.is_empty() {
            self.patterns.insert(connection_id.to_string(), wildcards);
        }
    }

    /// Connection ids subscribed to `topic`.
    ///
    /// Sorted, so fan-out order is deterministic — an undeterministic order
    /// makes a delivery bug reproduce only sometimes, which is the hardest kind
    /// to chase.
    pub fn subscribers(&self, topic: &str) -> Vec<String> {
        let mut ids: HashSet<&str> = HashSet::new();

        if let Some(exact) = self.exact.get(topic) {
            ids.extend(exact.iter().map(String::as_str));
        }
        for (connection_id, subs) in &self.patterns {
            if ids.contains(connection_id.as_str()) {
                continue;
            }
            if subs.iter().any(|s| s.matcher.as_ref().is_some_and(|m| m.matches(topic))) {
                ids.insert(connection_id);
            }
        }

        let mut out: Vec<String> = ids.into_iter().map(str::to_string).collect();
        out.sort();
        out
    }

    /// Connections holding at least one wildcard — the part of a lookup that
    /// is walked (TypeScript's `patternSubs.size`).
    pub fn wildcard_subscribers(&self) -> usize {
        self.patterns.len()
    }

    /// Total subscriptions held, for the startup summary and metrics.
    pub fn len(&self) -> usize {
        self.by_connection.values().map(Vec::len).sum()
    }

    /// One connection's subscription patterns, in the order they were added.
    pub fn patterns_of(&self, connection_id: &str) -> Vec<String> {
        self.by_connection
            .get(connection_id)
            .map(|subs| subs.iter().map(|s| s.pattern.clone()).collect())
            .unwrap_or_default()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Who a fan-out should skip.
///
/// The sender is excluded from its own publish — a client that publishes to a
/// topic it subscribes to should not receive its own message back.
pub fn recipients(index: &SubscriptionIndex, topic: &str, sender: Option<&str>) -> Vec<String> {
    index
        .subscribers(topic)
        .into_iter()
        .filter(|id| Some(id.as_str()) != sender)
        .collect()
}

/// Should a message arriving from a broadcast transport be delivered locally?
///
/// ⚠ **Invariant 4.** `false` for this instance's own echo. Local fan-out
/// already delivered it before the transport ever saw it, so delivering again
/// doubles every message — silently, with no error anywhere, surfacing only as
/// users reporting duplicates.
pub fn accept_broadcast(envelope_source: Option<&str>, instance_id: &str) -> bool {
    match envelope_source {
        Some(source) => source != instance_id,
        // No `_source` at all: not one of ours, so deliver it. A directed
        // transport that never tags messages relies on this.
        None => true,
    }
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;

    fn index(subs: &[(&str, &str)]) -> SubscriptionIndex {
        let mut index = SubscriptionIndex::new();
        for (connection, pattern) in subs {
            index.add(connection, pattern);
        }
        index
    }

    #[test]
    fn an_exact_subscription_is_found() {
        let index = index(&[("c1", "user.42")]);
        assert_eq!(index.subscribers("user.42"), vec!["c1"]);
        assert!(index.subscribers("user.43").is_empty());
    }

    #[test]
    fn a_pattern_without_a_star_is_strict_equality() {
        // `user.42` must never match `userX42`; `.` stays a literal.
        let index = index(&[("c1", "user.42")]);
        assert!(index.subscribers("userX42").is_empty());
    }

    #[test]
    fn a_wildcard_stops_at_a_separator() {
        // The privacy bug this prevents: `user.*` matching `user.42.private`
        // would over-deliver, silently.
        let index = index(&[("c1", "user.*")]);
        assert_eq!(index.subscribers("user.42"), vec!["c1"]);
        assert!(index.subscribers("user.42.private").is_empty());
    }

    #[test]
    fn a_double_star_spans_separators() {
        let index = index(&[("c1", "user.**")]);
        assert_eq!(index.subscribers("user.42.private"), vec!["c1"]);
    }

    #[test]
    fn a_connection_matching_both_ways_appears_once() {
        let index = index(&[("c1", "user.42"), ("c1", "user.*")]);
        assert_eq!(index.subscribers("user.42"), vec!["c1"]);
    }

    #[test]
    fn removing_a_duplicated_pattern_keeps_the_other() {
        // The index is DERIVED from the subscription list for exactly this case:
        // subtracting one occurrence from a set would drop both.
        let mut index = index(&[("c1", "user.42"), ("c1", "user.42")]);
        index.remove("c1", "user.42");
        assert_eq!(index.subscribers("user.42"), vec!["c1"], "one remains");
        index.remove("c1", "user.42");
        assert!(index.subscribers("user.42").is_empty(), "now none");
    }

    #[test]
    fn closing_a_connection_removes_everything_it_held() {
        let mut index = index(&[("c1", "a"), ("c1", "b.*"), ("c2", "a")]);
        index.remove_connection("c1");
        assert_eq!(index.subscribers("a"), vec!["c2"]);
        assert!(index.subscribers("b.x").is_empty());
        assert_eq!(index.len(), 1);
    }

    #[test]
    fn the_sender_does_not_receive_its_own_publish() {
        let index = index(&[("c1", "room"), ("c2", "room")]);
        assert_eq!(recipients(&index, "room", Some("c1")), vec!["c2"]);
        assert_eq!(recipients(&index, "room", None), vec!["c1", "c2"]);
    }

    #[test]
    fn fan_out_order_is_deterministic() {
        // An unstable order makes a delivery bug reproduce only sometimes.
        let index = index(&[("c3", "t"), ("c1", "t"), ("c2", "t")]);
        assert_eq!(index.subscribers("t"), vec!["c1", "c2", "c3"]);
    }

    #[test]
    fn an_instances_own_echo_is_DROPPED() {
        // ⚠ Invariant 4. Local fan-out already delivered this message before the
        // transport saw it; accepting the echo doubles every delivery, silently.
        assert!(!accept_broadcast(Some("pod-a"), "pod-a"));
        assert!(accept_broadcast(Some("pod-b"), "pod-a"));
    }

    #[test]
    fn an_untagged_message_is_delivered() {
        // A directed transport never tags; refusing untagged messages would
        // deliver nothing at all.
        assert!(accept_broadcast(None, "pod-a"));
    }

    #[test]
    fn an_empty_index_has_no_subscribers_and_no_length() {
        let index = SubscriptionIndex::new();
        assert!(index.is_empty());
        assert!(index.subscribers("anything").is_empty());
    }

    #[test]
    fn subscriptions_are_counted_across_connections() {
        let index = index(&[("c1", "a"), ("c1", "b"), ("c2", "a")]);
        assert_eq!(index.len(), 3);
    }

    #[test]
    fn removing_an_unheld_pattern_changes_nothing() {
        let mut index = index(&[("c1", "a")]);
        index.remove("c1", "never-subscribed");
        assert_eq!(index.subscribers("a"), vec!["c1"]);
    }

    #[test]
    fn the_interest_hook_hears_a_patterns_first_and_last_subscription_only() {
        let mut index = index(&[("c1", "a"), ("c2", "a")]);
        let heard = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, bool)>::new()));
        let sink = std::sync::Arc::clone(&heard);
        let held = index.set_interest_hook(Box::new(move |p, on| sink.lock().unwrap().push((p.to_string(), on))));
        assert_eq!(held, ["a"]);
        index.add("c3", "b.*");
        index.add("c3", "b.*"); // the same pattern twice: no second event
        index.remove("c1", "a");
        index.remove("c1", "never-subscribed");
        index.remove("c3", "b.*");
        index.remove_connection("c2");
        index.remove_connection("c3");
        let heard = heard.lock().unwrap().clone();
        assert_eq!(
            heard,
            [("b.*".to_string(), true), ("a".to_string(), false), ("b.*".to_string(), false)]
        );
    }
}
