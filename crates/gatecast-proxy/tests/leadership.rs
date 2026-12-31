//! Topic leadership (docs/LEADERSHIP.md), as TypeScript's
//! `test/leadership.test.ts`: the subscribe reply's `leader`, the `leader`
//! push to exact subscribers only, `ControlPlane::leader` and
//! `leader_changes`, eligibility from the publish decision (lost on
//! revocation), grace by principal, and two instances agreeing over one
//! transport (transport-only) or one Redis (live; set LEADERSHIP_REDIS_URL).

#![allow(non_snake_case)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use bytes::Bytes;
use gatecast_core::cluster::CLUSTER_TOPIC;
use gatecast_core::connections::Transport;
use gatecast_core::json::Value;
use gatecast_core::leadership::LeadershipRules;
use gatecast_proxy::control::{Admission, ControlPlane};
use gatecast_proxy::handler::{RouteHandler, TopicAuthContext, TopicAuthDecision};
use gatecast_proxy::leadership::{Leadership, LeadershipMode, TopicLeader};
use gatecast_proxy::module::Principal;
use gatecast_proxy::pubsub::{PubSubTransport, TransportContext};
use tokio::sync::mpsc;

/// Writers (principals starting with `w`) may publish; everyone may subscribe.
struct Writers;

#[async_trait::async_trait]
impl RouteHandler for Writers {
    fn name(&self) -> &str {
        "docs"
    }
    fn should_handle(&self) -> gatecast_core::route::ShouldHandle {
        gatecast_core::route::ShouldHandle::path("/")
    }
    async fn on_topic_auth(&self, ctx: &TopicAuthContext<'_>) -> TopicAuthDecision {
        match ctx.action {
            "publish" => ctx.principal.is_some_and(|p| p.id.starts_with('w')).into(),
            _ => true.into(),
        }
    }
}

/// One transport per plane, joined into a fleet: a cluster message one sends
/// reaches the others. `cut` silences a plane both ways (a killed instance).
#[derive(Default)]
struct Fleet {
    planes: Mutex<Vec<(Weak<ControlPlane>, Arc<AtomicBool>)>>,
}

struct Link {
    fleet: Arc<Fleet>,
    me: usize,
}

#[async_trait::async_trait]
impl PubSubTransport for Link {
    fn name(&self) -> &str {
        "fleet"
    }
    async fn publish(&self, topic: &str, message: &gatecast_core::json::Map, _ctx: &TransportContext) {
        if topic != CLUSTER_TOPIC {
            return;
        }
        let planes: Vec<(Weak<ControlPlane>, Arc<AtomicBool>)> = self.fleet.planes.lock().unwrap().clone();
        if planes[self.me].1.load(Ordering::SeqCst) {
            return;
        }
        for (n, (plane, cut)) in planes.iter().enumerate() {
            if n == self.me || cut.load(Ordering::SeqCst) {
                continue;
            }
            if let Some(plane) = plane.upgrade() {
                plane.deliver_external(topic, message.clone());
            }
        }
    }
}

impl Fleet {
    fn join(self: &Arc<Self>) -> (Arc<ControlPlane>, Arc<AtomicBool>) {
        let plane = Arc::new(ControlPlane::new(*b"secret", "/_proxy"));
        let cut = Arc::new(AtomicBool::new(false));
        let me = {
            let mut planes = self.planes.lock().unwrap();
            planes.push((Arc::downgrade(&plane), Arc::clone(&cut)));
            planes.len() - 1
        };
        plane.attach_transport(Arc::new(Link { fleet: Arc::clone(self), me }) as Arc<dyn PubSubTransport>);
        (plane, cut)
    }
}

fn rules(option: &str) -> LeadershipRules {
    let mut route = gatecast_core::route::Route::new("docs", gatecast_core::route::ShouldHandle::path("/"));
    route.leadership = gatecast_core::json::parse(option);
    LeadershipRules::from_routes(&[route]).unwrap()
}

/// Leadership on `plane`, its cluster timed for tests.
async fn lead(plane: &Arc<ControlPlane>, option: &str, redis: Option<(&str, Option<&str>)>) -> Arc<Leadership> {
    let cluster = plane.enable_cluster(None, redis);
    cluster.set_timing(50, 500);
    cluster.start().await;
    let leadership = Leadership::new(plane, rules(option), cluster, redis);
    plane.set_leadership(Arc::clone(&leadership));
    leadership.start();
    leadership
}

fn connect(plane: &Arc<ControlPlane>, id: &str, who: Option<&str>) -> mpsc::UnboundedReceiver<Bytes> {
    plane.open_admitted(
        id.to_string(),
        Transport::WebSocket,
        Admission {
            route: "docs".into(),
            handler: Some(Arc::new(Writers)),
            principal: who.map(|w| Principal { id: w.into(), ..Principal::default() }),
            ..Admission::default()
        },
    )
}

fn parse(text: &str) -> Value {
    gatecast_core::json::parse(text).unwrap_or_else(|| panic!("not JSON: {text}"))
}

/// The subscribe reply's `leader`, as text.
fn reply_leader(reply: &str) -> String {
    parse(reply).as_object().unwrap().get("leader").unwrap_or_else(|| panic!("no leader in {reply}")).to_string()
}

/// The `leader` frames a connection has been pushed, as text.
fn pushed(rx: &mut mpsc::UnboundedReceiver<Bytes>) -> Vec<String> {
    let mut out = Vec::new();
    while let Ok(frame) = rx.try_recv() {
        let value = parse(std::str::from_utf8(&frame).unwrap());
        let o = value.as_object().unwrap();
        if matches!(o.get("action"), Some(Value::String(a)) if a == "leader") {
            out.push(value.to_string());
        }
    }
    out
}

fn frame(topic: &str, leader: &str) -> String {
    format!(r#"{{"topic":"{topic}","action":"leader","leader":{leader}}}"#)
}

fn leads(id: &str, term: u64) -> Option<TopicLeader> {
    Some(TopicLeader { connection_id: id.into(), principal: None, term })
}

async fn until<F: std::future::Future<Output = bool>>(what: &str, mut check: impl FnMut() -> F) {
    for _ in 0..400 {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out: {what}");
}

#[tokio::test]
async fn the_first_WRITER_leads_its_reply_says_so_and_a_change_is_PUSHED_to_exact_subscribers_only() {
    let plane = Arc::new(ControlPlane::new(*b"secret", "/_proxy"));
    let leadership = lead(&plane, r#"{"topics":{"doc.*":{}}}"#, None).await;
    assert_eq!(leadership.mode(), LeadershipMode::Memory);
    let mut changes = plane.leader_changes();

    let mut r1 = connect(&plane, "r1", Some("reader"));
    let mut w1 = connect(&plane, "w1", Some("writer1"));
    let mut w2 = connect(&plane, "w2", Some("writer2"));
    let mut p = connect(&plane, "p", Some("writer3"));

    // A reader never leads: nobody does yet.
    assert_eq!(reply_leader(&plane.subscribe_action("r1", "doc.1", Some("s1")).await), "null");
    // A pattern subscription is not a member, and has no `leader`.
    let pattern = plane.subscribe_action("p", "doc.*", None).await;
    assert!(!pattern.contains("leader"), "{pattern}");
    assert_eq!(
        reply_leader(&plane.subscribe_action("w1", "doc.1", None).await),
        r#"{"connectionId":"w1","principal":"writer1","term":1,"you":true}"#
    );
    assert_eq!(pushed(&mut r1), [frame("doc.1", r#"{"connectionId":"w1","principal":"writer1","term":1,"you":false}"#)]);
    assert_eq!(
        reply_leader(&plane.subscribe_action("w2", "doc.1", None).await),
        r#"{"connectionId":"w1","principal":"writer1","term":1,"you":false}"#
    );
    // A topic no rule leads has no `leader`.
    assert!(!plane.subscribe_action("w2", "chat", None).await.contains("leader"));
    assert_eq!(plane.leader("doc.1").await.map(|l| (l.connection_id, l.term)), Some(("w1".into(), 1)));
    assert_eq!(plane.leader("chat").await, None);

    // An orderly leave hands over at once.
    plane.unsubscribe_action("w1", "doc.1", None).await;
    let next = r#"{"connectionId":"w2","principal":"writer2","term":2,"you":"#;
    assert_eq!(pushed(&mut w2), [frame("doc.1", &format!("{next}true}}"))]);
    assert_eq!(pushed(&mut r1), [frame("doc.1", &format!("{next}false}}"))]);
    assert!(pushed(&mut w1).is_empty(), "w1 left");
    assert!(pushed(&mut p).is_empty(), "a pattern subscriber is not told");

    let first = changes.recv().await.unwrap();
    assert_eq!((first.topic.as_str(), first.leader.map(|l| l.connection_id), first.previous), ("doc.1", Some("w1".to_string()), None));
    let second = changes.recv().await.unwrap();
    assert_eq!(second.leader.map(|l| (l.connection_id, l.term)), Some(("w2".to_string(), 2)));
    assert_eq!(second.previous.map(|l| (l.connection_id, l.term)), Some(("w1".to_string(), 1)));

    // The last writer gone: nobody leads, and the term goes on.
    plane.close("w2");
    until("nobody leads", || async { plane.leader("doc.1").await.is_none() }).await;
    assert_eq!(pushed(&mut r1), [frame("doc.1", "null")]);
    leadership.stop().await;
}

#[tokio::test]
async fn eligibility_is_the_publish_decision_AT_SUBSCRIBE_and_revocation_ends_the_place() {
    let plane = Arc::new(ControlPlane::new(*b"secret", "/_proxy"));
    lead(&plane, r#"{"topics":{"doc.*":{},"room.*":{"eligible":"all"}}}"#, None).await;
    let _r = connect(&plane, "r", Some("reader"));
    let _w = connect(&plane, "w", Some("writer"));
    // `eligible: "all"`: a reader leads.
    assert!(reply_leader(&plane.subscribe_action("r", "room.1", None).await).contains(r#""connectionId":"r""#));
    plane.subscribe_action("w", "doc.1", None).await;
    plane.subscribe_action("r", "doc.1", None).await;
    assert_eq!(plane.leader("doc.1").await.map(|l| l.connection_id), Some("w".into()));
    // Revoked: its place goes, and nobody eligible is left.
    assert_eq!(plane.revoke(&["doc.1".to_string()], None, Some("w")), 1);
    until("the revoked writer no longer leads", || async { plane.leader("doc.1").await.is_none() }).await;
}

#[tokio::test]
async fn a_leader_that_DISCONNECTS_keeps_its_place_for_graceMs_and_its_principal_RECLAIMS_it() {
    let plane = Arc::new(ControlPlane::new(*b"secret", "/_proxy"));
    lead(&plane, r#"{"topics":{"doc.*":{"graceMs":400}}}"#, None).await;
    let _a = connect(&plane, "a", Some("writer1"));
    let mut b = connect(&plane, "b", Some("writer2"));
    plane.subscribe_action("a", "doc.1", None).await;
    plane.subscribe_action("b", "doc.1", None).await;
    plane.close("a");
    tokio::time::sleep(Duration::from_millis(50)).await;
    // Held: still the leader, and nothing was pushed.
    assert_eq!(plane.leader("doc.1").await.map(|l| l.connection_id), Some("a".into()));
    assert!(pushed(&mut b).is_empty());
    // Its principal, on a new connection, takes the place back.
    let _a2 = connect(&plane, "a2", Some("writer1"));
    assert!(reply_leader(&plane.subscribe_action("a2", "doc.1", None).await).contains(r#""connectionId":"a2""#));
    assert_eq!(plane.leader("doc.1").await.map(|l| (l.connection_id, l.term)), Some(("a2".into(), 2)));

    // Gone again, not reclaimed: when grace runs out, the next member leads.
    plane.close("a2");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(plane.leader("doc.1").await.map(|l| l.connection_id), Some("a2".into()), "still within grace");
    until("grace ran out", || async { plane.leader("doc.1").await.is_some_and(|l| l.connection_id == "b") }).await;
}

#[tokio::test]
async fn TRANSPORT_ONLY_two_instances_agree_hand_over_on_a_leave_and_drop_a_silent_instance_after_the_lease() {
    let fleet = Arc::new(Fleet::default());
    let (one, _) = fleet.join();
    let (two, two_cut) = fleet.join();
    let (three, _) = fleet.join();
    let option = r#"{"topics":{"doc.*":{}}}"#;
    let lead_one = lead(&one, option, None).await;
    let lead_two = lead(&two, option, None).await;
    let lead_three = lead(&three, option, None).await;
    assert_eq!(lead_one.mode(), LeadershipMode::Transport);

    let _a = connect(&one, "a", Some("writer1"));
    let _b = connect(&two, "b", Some("writer2"));
    let _c = connect(&three, "c", Some("writer3"));
    one.subscribe_action("a", "doc.1", None).await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    two.subscribe_action("b", "doc.1", None).await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    three.subscribe_action("c", "doc.1", None).await;
    let all = [&one, &two, &three];
    let agree = |id: &'static str| async move {
        for plane in all {
            if plane.leader("doc.1").await.map(|l| l.connection_id).as_deref() != Some(id) {
                return false;
            }
        }
        true
    };
    until("all agree on a", || agree("a")).await;

    // An orderly leave: b leads, everywhere.
    one.unsubscribe_action("a", "doc.1", None).await;
    until("all agree on b", || agree("b")).await;
    let term = one.leader("doc.1").await.unwrap().term;

    // Two goes silent (killed): within the lease nothing changes; after it, c leads.
    two_cut.store(true, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(one.leader("doc.1").await.map(|l| l.connection_id), Some("b".into()), "still within the lease");
    until("one and three agree on c", || async {
        one.leader("doc.1").await.map(|l| l.connection_id).as_deref() == Some("c")
            && three.leader("doc.1").await.map(|l| l.connection_id).as_deref() == Some("c")
    })
    .await;
    assert!(one.leader("doc.1").await.unwrap().term > term);
    for l in [lead_one, lead_two, lead_three] {
        l.stop().await;
    }
}

#[tokio::test]
async fn REDIS_two_instances_agree_hand_over_on_a_leave_and_reap_an_instance_whose_lease_is_gone() {
    let Ok(url) = std::env::var("LEADERSHIP_REDIS_URL") else { return };
    let prefix = format!("gctest-{}:", gatecast_core::messaging::random_connection_id());
    let fleet = Arc::new(Fleet::default());
    let (one, _) = fleet.join();
    let (two, two_cut) = fleet.join();
    let option = r#"{"topics":{"doc.*":{}}}"#;
    let redis = Some((url.as_str(), Some(prefix.as_str())));
    let lead_one = lead(&one, option, redis).await;
    let lead_two = lead(&two, option, redis).await;
    assert_eq!(lead_one.mode(), LeadershipMode::Redis);

    let _a = connect(&one, "a", Some("writer1"));
    let mut b = connect(&two, "b", Some("writer2"));
    let _c = connect(&one, "c", Some("writer3"));
    assert!(reply_leader(&one.subscribe_action("a", "doc.1", None).await).contains(r#""connectionId":"a","principal":"writer1","term":1,"you":true"#));
    assert!(reply_leader(&two.subscribe_action("b", "doc.1", None).await).contains(r#""connectionId":"a","principal":"writer1","term":1,"you":false"#));
    one.subscribe_action("c", "doc.1", None).await;
    one.unsubscribe_action("a", "doc.1", None).await;
    // Two was told by the notice; its subscriber leads.
    until("b is told it leads", || {
        let got = pushed(&mut b);
        async move { got.contains(&frame("doc.1", r#"{"connectionId":"b","principal":"writer2","term":2,"you":true}"#)) }
    })
    .await;
    assert_eq!(one.leader("doc.1").await, leads("b", 2).map(|l| TopicLeader { principal: Some("writer2".into()), ..l }));

    // Two dies: its lease goes (as when it runs out), and one's sweep reaps b.
    two_cut.store(true, Ordering::SeqCst);
    two.cluster().unwrap().stop().await;
    until("c leads", || async { one.leader("doc.1").await.is_some_and(|l| l.connection_id == "c") }).await;
    assert_eq!(one.leader("doc.1").await.unwrap().term, 3);
    lead_one.stop().await;
    drop(lead_two);
}
