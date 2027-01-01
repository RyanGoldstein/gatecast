//! The connection registry and the gates in front of it.
//!
//! Holds the live WebSocket/SSE connections and, more importantly, the two
//! decisions that protect them. Delivery itself is I/O and lives elsewhere;
//! **who may deliver, and to whom** is here, because that is the part that has
//! actually been wrong.
//!
//! ## The publish gate, and the hole it closes
//!
//! A publish must be attributable to somebody. Either the caller holds a live
//! connection (the id names one), or the request authenticated as **internal** —
//! a backend inside the VPC has no connection and needs none.
//!
//! ⚠ 2.x built a connection record out of the supplied id **without looking it
//! up**, reasoning that publish needs no subscription state. It does not — but
//! it does need an AUTHOR. Skipping the lookup meant an unauthenticated
//! `POST /_/message/<any-invented-uuid>` fanned a message out to every
//! subscriber of any topic, with the topic-auth hook unable to tell, because the
//! principal it was handed was always empty.
//!
//! ## The callback gate
//!
//! A callback URL carries an HMAC over the connection id. The signature is
//! checked **before** the connection is looked up and before any body is read:
//! a caller who cannot produce a valid signature learns nothing about whether
//! the id exists, and nothing they sent is processed.

use std::collections::HashMap;

use crate::fanout::SubscriptionIndex;
use crate::messaging::SigningKey;

/// How a connection is held open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    WebSocket,
    Sse,
}

impl Transport {
    pub fn as_str(self) -> &'static str {
        match self {
            Transport::WebSocket => "ws",
            Transport::Sse => "sse",
        }
    }
}

/// One live connection.
#[derive(Debug, Clone)]
pub struct Connection {
    pub id: String,
    pub transport: Transport,
    /// Who opened it, when authentication produced an identity. `None` is an
    /// anonymous connection, which is legitimate on an unauthenticated route.
    pub principal: Option<String>,
    /// The route that accepted it. A scoped rule names a route, and a
    /// connection outlives the request that created it.
    pub route: String,
}

/// The registry, with the subscription index it owns.
///
/// The two are kept together deliberately: subscriptions belong to connections,
/// and a connection removed without its subscriptions leaves the index pointing
/// at somebody who is gone. Owning both makes that unrepresentable rather than
/// a cleanup step somebody has to remember.
#[derive(Debug, Default)]
pub struct Registry {
    connections: HashMap<String, Connection>,
    subscriptions: SubscriptionIndex,
    /// Peer-mesh membership: connection → topic → may it send (writer)?
    /// Kept here for the same reason as the subscriptions: removing a
    /// connection must remove its memberships, or signals keep going to it.
    mesh: HashMap<String, HashMap<String, bool>>,
}

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, connection: Connection) {
        self.connections.insert(connection.id.clone(), connection);
    }

    pub fn get(&self, id: &str) -> Option<&Connection> {
        self.connections.get(id)
    }

    /// Remove a connection AND everything it was subscribed to.
    pub fn remove(&mut self, id: &str) -> Option<Connection> {
        self.subscriptions.remove_connection(id);
        self.mesh.remove(id);
        self.connections.remove(id)
    }

    pub fn len(&self) -> usize {
        self.connections.len()
    }

    pub fn is_empty(&self) -> bool {
        self.connections.is_empty()
    }

    /// Subscribe, but only a connection that actually exists.
    ///
    /// Returns false for an unknown id rather than creating an orphan entry —
    /// an index row with no connection behind it is a message delivered to
    /// nobody, counted as delivered.
    pub fn subscribe(&mut self, id: &str, pattern: &str) -> bool {
        if !self.connections.contains_key(id) {
            return false;
        }
        self.subscriptions.add(id, pattern);
        true
    }

    pub fn unsubscribe(&mut self, id: &str, pattern: &str) {
        self.subscriptions.remove(id, pattern);
    }

    /// Watch which patterns are subscribed at all — see
    /// [`SubscriptionIndex::set_interest_hook`]. Returns those held now.
    pub fn set_interest_hook(&mut self, hook: crate::fanout::InterestHook) -> Vec<String> {
        self.subscriptions.set_interest_hook(hook)
    }

    /// Who a publish reaches, excluding the sender.
    /// Connections holding a wildcard subscription.
    pub fn wildcard_subscribers(&self) -> usize {
        self.subscriptions.wildcard_subscribers()
    }

    pub fn recipients(&self, topic: &str, sender: Option<&str>) -> Vec<String> {
        crate::fanout::recipients(&self.subscriptions, topic, sender)
            .into_iter()
            // A connection can close between indexing and fan-out; skipping
            // beats handing the caller an id it cannot use.
            .filter(|id| self.connections.contains_key(id))
            .collect()
    }

    pub fn subscription_count(&self) -> usize {
        self.subscriptions.len()
    }

    /// One connection's subscription patterns — what a revocation inspects.
    pub fn subscriptions_of(&self, id: &str) -> Vec<String> {
        self.subscriptions.patterns_of(id)
    }

    /// Replace a connection's verified identity: dropped at `exp`, restored by
    /// a same-subject refresh. False for an unknown connection.
    pub fn set_principal(&mut self, id: &str, principal: Option<String>) -> bool {
        match self.connections.get_mut(id) {
            Some(connection) => {
                connection.principal = principal;
                true
            }
            None => false,
        }
    }

    /// Every live connection id — what a revocation walks.
    pub fn ids(&self) -> Vec<String> {
        self.connections.keys().cloned().collect()
    }

    // ── Peer mesh (see `peer_mesh`) ──────────────────────────────────────

    /// Does the connection hold a subscription covering `topic`? A mesh join
    /// needs one: the read was authorized there.
    pub fn is_subscribed_to(&self, id: &str, topic: &str) -> bool {
        self.subscriptions.subscribers(topic).iter().any(|s| s == id)
    }

    /// Join `topic`'s mesh — only a live, subscribed connection.
    pub fn join_mesh(&mut self, id: &str, topic: &str, writer: bool) -> bool {
        if !self.connections.contains_key(id) || !self.is_subscribed_to(id, topic) {
            return false;
        }
        self.mesh.entry(id.to_string()).or_default().insert(topic.to_string(), writer);
        true
    }

    /// Leave; true when the connection WAS a member (so peers must be told).
    pub fn leave_mesh(&mut self, id: &str, topic: &str) -> bool {
        self.mesh.get_mut(id).map(|topics| topics.remove(topic).is_some()).unwrap_or(false)
    }

    /// The member's writer status; `None` for a non-member.
    pub fn mesh_writer(&self, id: &str, topic: &str) -> Option<bool> {
        self.mesh.get(id).and_then(|topics| topics.get(topic).copied())
    }

    /// Topics whose mesh the connection belongs to.
    pub fn mesh_topics(&self, id: &str) -> Vec<String> {
        self.mesh.get(id).map(|topics| topics.keys().cloned().collect()).unwrap_or_default()
    }

    /// Meshes the connection belongs to but no longer reads — after an
    /// unsubscribe it must leave them, and their members be told.
    pub fn stale_meshes(&self, id: &str) -> Vec<String> {
        self.mesh_topics(id).into_iter().filter(|topic| !self.is_subscribed_to(id, topic)).collect()
    }

    /// Who a signal `from` → `to` on `topic` reaches: `peer_mesh::signal_eligible`
    /// over the topic's subscribers.
    pub fn signal_recipients(&self, topic: &str, from: &str, to: Option<&str>) -> Vec<String> {
        self.subscriptions
            .subscribers(topic)
            .into_iter()
            .filter(|id| self.connections.contains_key(id))
            .filter(|id| {
                crate::peer_mesh::signal_eligible(id, self.mesh_writer(id, topic).is_some(), from, to)
            })
            .collect()
    }
}

/// Why a callback was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallbackRefusal {
    /// The signature did not verify. 403.
    BadSignature,
    /// It verified, but the connection is gone. 404 — a different thing, and
    /// the caller can legitimately tell them apart because it proved it holds a
    /// signature we issued.
    UnknownConnection,
}

/// Authorise a callback delivery.
///
/// ⚠ Signature FIRST. Looking the connection up before verifying would let an
/// unauthenticated caller distinguish live ids from dead ones by response time
/// or status — and connection ids travel to the browser and appear in logs, so
/// "knows an id" must stay worth nothing on its own.
pub fn authorize_callback(
    registry: &Registry,
    key: &SigningKey,
    connection_id: &str,
    signature: &str,
) -> Result<(), CallbackRefusal> {
    if !key.verify(connection_id, signature) {
        return Err(CallbackRefusal::BadSignature);
    }
    if registry.get(connection_id).is_none() {
        return Err(CallbackRefusal::UnknownConnection);
    }
    Ok(())
}

/// Why a publish was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishRefusal {
    /// Neither a live connection nor an internal caller — nobody to attribute
    /// the message to.
    Unattributable,
}

/// Who a publish is attributed to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Author {
    /// A client publishing over its own connection.
    Connection { id: String, principal: Option<String> },
    /// A backend inside the VPC, authenticated by provenance rather than by
    /// holding a connection.
    Internal { principal: Option<String> },
}

/// Authorise a publish and name its author.
///
/// ⚠ The check 2.x skipped. A publish with an id naming no live connection is
/// refused **unless** the request authenticated as internal — otherwise anyone
/// could invent a UUID and fan out to every subscriber of any topic.
pub fn authorize_publish(
    registry: &Registry,
    connection_id: &str,
    internal_principal: Option<&str>,
    is_internal: bool,
) -> Result<Author, PublishRefusal> {
    if let Some(connection) = registry.get(connection_id) {
        return Ok(Author::Connection {
            id: connection.id.clone(),
            principal: connection.principal.clone(),
        });
    }
    if is_internal {
        return Ok(Author::Internal {
            principal: internal_principal.map(str::to_string),
        });
    }
    Err(PublishRefusal::Unattributable)
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;

    fn connection(id: &str) -> Connection {
        Connection {
            id: id.to_string(),
            transport: Transport::Sse,
            principal: Some(format!("user:{id}")),
            route: "messages".into(),
        }
    }

    fn registry_with(ids: &[&str]) -> Registry {
        let mut registry = Registry::new();
        for id in ids {
            registry.insert(connection(id));
        }
        registry
    }

    fn key() -> SigningKey {
        SigningKey::new(*b"test-secret")
    }

    #[test]
    fn a_mesh_join_needs_a_live_SUBSCRIBED_connection() {
        let mut r = registry_with(&["a"]);
        assert!(!r.join_mesh("a", "doc.1", true), "not subscribed");
        assert!(!r.join_mesh("ghost", "doc.1", true), "no such connection");
        r.subscribe("a", "doc.1");
        assert!(r.join_mesh("a", "doc.1", false));
        assert_eq!(r.mesh_writer("a", "doc.1"), Some(false));
    }

    #[test]
    fn signals_reach_MEMBERS_only_and_the_addressee_only() {
        let mut r = registry_with(&["a", "b", "c", "d"]);
        for id in ["a", "b", "c", "d"] {
            r.subscribe(id, "doc.1");
        }
        for id in ["a", "b", "c"] {
            r.join_mesh(id, "doc.1", true);
        }
        let mut all = r.signal_recipients("doc.1", "a", None);
        all.sort();
        assert_eq!(all, vec!["b", "c"], "d subscribed but never joined: it sees nothing");
        assert_eq!(r.signal_recipients("doc.1", "a", Some("c")), vec!["c"]);
        assert!(r.signal_recipients("doc.1", "a", Some("d")).is_empty(), "⚠ a non-member addressee");
    }

    #[test]
    fn an_unsubscribe_leaves_STALE_meshes_and_removal_forgets_membership() {
        let mut r = registry_with(&["a"]);
        r.subscribe("a", "doc.1");
        r.subscribe("a", "doc.2");
        r.join_mesh("a", "doc.1", true);
        r.join_mesh("a", "doc.2", true);
        r.unsubscribe("a", "doc.1");
        assert_eq!(r.stale_meshes("a"), vec!["doc.1".to_string()]);
        assert!(r.leave_mesh("a", "doc.1"));
        assert!(!r.leave_mesh("a", "doc.1"), "only a member leaves");
        r.remove("a");
        assert!(r.mesh_topics("a").is_empty());
    }

    #[test]
    fn a_valid_callback_for_a_live_connection_is_authorised() {
        let registry = registry_with(&["c1"]);
        let k = key();
        assert_eq!(authorize_callback(&registry, &k, "c1", &k.sign("c1")), Ok(()));
    }

    #[test]
    fn a_BAD_SIGNATURE_is_refused_before_the_connection_is_looked_up() {
        // An unauthenticated caller must not be able to distinguish a live id
        // from a dead one — ids travel to the browser and appear in logs, so
        // "knows an id" has to stay worth nothing on its own.
        let registry = registry_with(&["c1"]);
        let k = key();
        assert_eq!(
            authorize_callback(&registry, &k, "c1", "wrong"),
            Err(CallbackRefusal::BadSignature)
        );
        // Same refusal for an id that does not exist: indistinguishable.
        assert_eq!(
            authorize_callback(&registry, &k, "never-existed", "wrong"),
            Err(CallbackRefusal::BadSignature)
        );
    }

    #[test]
    fn a_signature_for_ANOTHER_connection_is_refused() {
        let registry = registry_with(&["c1", "c2"]);
        let k = key();
        assert_eq!(
            authorize_callback(&registry, &k, "c1", &k.sign("c2")),
            Err(CallbackRefusal::BadSignature)
        );
    }

    #[test]
    fn a_valid_signature_for_a_CLOSED_connection_is_a_different_refusal() {
        // The caller proved it holds a signature we issued, so it may legitimately
        // learn the connection is gone — that is not an information leak, and
        // conflating it with a bad signature would make a reconnect look like an
        // attack.
        let registry = registry_with(&[]);
        let k = key();
        assert_eq!(
            authorize_callback(&registry, &k, "c1", &k.sign("c1")),
            Err(CallbackRefusal::UnknownConnection)
        );
    }

    #[test]
    fn a_publish_over_a_LIVE_connection_is_attributed_to_it() {
        let registry = registry_with(&["c1"]);
        assert_eq!(
            authorize_publish(&registry, "c1", None, false),
            Ok(Author::Connection { id: "c1".into(), principal: Some("user:c1".into()) })
        );
    }

    #[test]
    fn an_INVENTED_connection_id_cannot_publish() {
        // ⚠ The 2.x hole: an unauthenticated POST with any invented UUID fanned
        // out to every subscriber of any topic.
        let registry = registry_with(&["c1"]);
        assert_eq!(
            authorize_publish(&registry, "550e8400-e29b-41d4-a716-446655440000", None, false),
            Err(PublishRefusal::Unattributable)
        );
    }

    #[test]
    fn an_INTERNAL_caller_may_publish_without_a_connection() {
        // A backend inside the VPC has no connection and needs none.
        let registry = registry_with(&[]);
        assert_eq!(
            authorize_publish(&registry, "anything", Some("svc:apm"), true),
            Ok(Author::Internal { principal: Some("svc:apm".into()) })
        );
    }

    #[test]
    fn a_live_connection_beats_the_internal_flag_for_attribution() {
        // The author is whoever actually holds the connection, so a topic-auth
        // hook sees the real principal rather than the service's.
        let registry = registry_with(&["c1"]);
        assert_eq!(
            authorize_publish(&registry, "c1", Some("svc:apm"), true),
            Ok(Author::Connection { id: "c1".into(), principal: Some("user:c1".into()) })
        );
    }

    #[test]
    fn subscribing_an_UNKNOWN_connection_does_nothing() {
        // An index row with no connection behind it is a message delivered to
        // nobody, counted as delivered.
        let mut registry = registry_with(&[]);
        assert!(!registry.subscribe("ghost", "topic"));
        assert!(registry.recipients("topic", None).is_empty());
        assert_eq!(registry.subscription_count(), 0);
    }

    #[test]
    fn removing_a_connection_removes_its_subscriptions() {
        let mut registry = registry_with(&["c1", "c2"]);
        registry.subscribe("c1", "room");
        registry.subscribe("c2", "room");
        assert_eq!(registry.recipients("room", None), vec!["c1", "c2"]);

        registry.remove("c1");
        assert_eq!(registry.recipients("room", None), vec!["c2"]);
        assert_eq!(registry.subscription_count(), 1);
        assert_eq!(registry.len(), 1);
    }

    #[test]
    fn the_sender_is_excluded_from_its_own_publish() {
        let mut registry = registry_with(&["c1", "c2"]);
        registry.subscribe("c1", "room");
        registry.subscribe("c2", "room");
        assert_eq!(registry.recipients("room", Some("c1")), vec!["c2"]);
    }

    #[test]
    fn recipients_never_names_a_connection_that_is_gone() {
        let mut registry = registry_with(&["c1"]);
        registry.subscribe("c1", "room");
        registry.connections.remove("c1"); // vanished without cleanup
        assert!(registry.recipients("room", None).is_empty());
    }

    #[test]
    fn unsubscribing_leaves_the_connection_open() {
        let mut registry = registry_with(&["c1"]);
        registry.subscribe("c1", "room");
        registry.unsubscribe("c1", "room");
        assert!(registry.recipients("room", None).is_empty());
        assert_eq!(registry.len(), 1, "the connection itself survives");
    }
}
