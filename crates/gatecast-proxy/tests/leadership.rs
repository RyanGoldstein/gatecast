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
    /// Every cluster message sent, in order.
    sent: Mutex<Vec<gatecast_core::json::Map>>,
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
        self.fleet.sent.lock().unwrap().push(message.clone());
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

fn route(option: &str) -> gatecast_core::route::Route {
    let mut route = gatecast_core::route::Route::new("docs", gatecast_core::route::ShouldHandle::path("/"));
    route.leadership = gatecast_core::json::parse(option);
    route
}

/// Replay on `plane`'s `docs` route, in memory.
fn replay_on(plane: &Arc<ControlPlane>, option: &str) {
    let mut route = route("{}");
    route.replay = gatecast_core::json::parse(option);
    plane.set_replay(gatecast_proxy::replay::Replay::from_routes(&[route], "test", None).unwrap());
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

// ── The topic state (docs/LEADERSHIP.md), as TypeScript's "a server with topic state" ──

fn map(text: &str) -> gatecast_core::json::Map {
    parse(text).as_object().unwrap().clone()
}

/// Every frame a connection has been pushed, as text.
fn frames(rx: &mut mpsc::UnboundedReceiver<Bytes>) -> Vec<String> {
    let mut out = Vec::new();
    while let Ok(frame) = rx.try_recv() {
        out.push(parse(std::str::from_utf8(&frame).unwrap()).to_string());
    }
    out
}

fn of_action<'a>(frames: &'a [String], action: &str) -> Vec<&'a String> {
    let needle = format!(r#""action":"{action}""#);
    frames.iter().filter(|f| f.contains(&needle)).collect()
}

/// A reply's `data`, as text.
fn data(reply: &str) -> String {
    parse(reply).as_object().unwrap().get("data").unwrap_or_else(|| panic!("no data in {reply}")).to_string()
}

fn published_id(reply: &str) -> String {
    match parse(reply).as_object().unwrap().get("data").and_then(|d| d.as_object()).and_then(|d| d.get("id")) {
        Some(Value::String(id)) => id.clone(),
        _ => panic!("no id in {reply}"),
    }
}

#[tokio::test]
async fn STATE_the_publish_ack_carries_the_replay_id_a_joiner_gets_the_state_then_the_replay_after_it_then_live() {
    let plane = Arc::new(ControlPlane::new(*b"secret", "/_proxy"));
    replay_on(&plane, r#"{"maxMessages":3}"#);
    lead(&plane, r#"{"topics":{"doc.*":{"state":{"maxBytes":16}}}}"#, None).await;
    let mut a = connect(&plane, "a", Some("w1"));
    assert!(reply_leader(&plane.subscribe_action("a", "doc.1", Some("s")).await).contains(r#""connectionId":"a""#));
    let pushed_a = frames(&mut a);
    assert_eq!(of_action(&pushed_a, "state"), [r#"{"topic":"doc.1","action":"state","state":null}"#]);
    let p1 = plane.publish_action("a", "doc.1", Some("p1"), &map(r#"{"topic":"doc.1","n":1}"#)).await;
    assert!(data(&p1).starts_with(r#"{"recipients":0,"id":""#), "{p1}");
    let id1 = published_id(&p1);
    let set = map(&format!(r#"{{"topic":"doc.1","action":"state","dataBase64":"AQID","covers":"{id1}","term":1}}"#));
    assert_eq!(plane.state_action("a", "doc.1", Some("st"), &set).await.as_deref(), Some(r#"{"topic":"doc.1","action":"state","_ref":"st","ok":true}"#));
    plane.publish_action("a", "doc.1", Some("p2"), &map(r#"{"topic":"doc.1","n":2}"#)).await;

    let mut b = connect(&plane, "b", Some("w2"));
    let reply = plane.subscribe_action("b", "doc.1", Some("s")).await;
    assert_eq!(data(&reply), r#"{"replayed":1}"#);
    assert!(reply_leader(&reply).contains(r#""connectionId":"a""#));
    plane.publish_action("a", "doc.1", Some("p3"), &map(r#"{"topic":"doc.1","n":3}"#)).await;
    let got = frames(&mut b);
    assert_eq!(got.len(), 3, "{got:?}");
    assert_eq!(got[0], format!(r#"{{"topic":"doc.1","action":"state","state":{{"dataBase64":"AQID","covers":"{id1}","term":1}}}}"#));
    assert!(got[1].contains(r#""n":2"#) && got[2].contains(r#""n":3"#), "{got:?}");
    let state = plane.topic_state("doc.1").await.unwrap();
    assert_eq!((state.bytes, state.covers.as_str(), state.term), (vec![1, 2, 3], id1.as_str(), 1));

    // Only the leader; too large; malformed.
    let from_b = map(&format!(r#"{{"dataBase64":"AQ==","covers":"{id1}","term":1}}"#));
    assert_eq!(
        plane.state_action("b", "doc.1", Some("x"), &from_b).await.as_deref(),
        Some(r#"{"topic":"doc.1","action":"error","_ref":"x","error":"not_leader","leader":{"connectionId":"a","principal":"w1","term":1,"you":false}}"#)
    );
    let big = map(&format!(r#"{{"dataBase64":"{}","covers":"{id1}","term":1}}"#, gatecast_core::base64::encode(&[0u8; 17])));
    assert_eq!(plane.state_action("a", "doc.1", Some("y"), &big).await.as_deref(), Some(r#"{"topic":"doc.1","action":"error","_ref":"y","error":"too_large"}"#));
    let bad = map(&format!(r#"{{"dataBase64":"not base64!","covers":"{id1}","term":1}}"#));
    assert_eq!(plane.state_action("a", "doc.1", Some("z"), &bad).await.as_deref(), Some(r#"{"topic":"doc.1","action":"error","_ref":"z","error":"invalid"}"#));
    // A topic with no state: `action: "state"` is an ordinary publish, as before.
    assert_eq!(plane.state_action("a", "chat.1", Some("c"), &from_b).await, None);

    // Covers trimmed from replay (it keeps 3): the state, then a gap.
    let mut last = String::new();
    for n in [4, 5, 6] {
        last = published_id(&plane.publish_action("a", "doc.1", None, &map(&format!(r#"{{"topic":"doc.1","n":{n}}}"#))).await);
    }
    let mut c = connect(&plane, "c", Some("w3"));
    assert_eq!(data(&plane.subscribe_action("c", "doc.1", Some("s")).await), r#"{"replayed":0,"gap":true}"#);
    let got = frames(&mut c);
    assert!(got[0].contains(r#""action":"state""#) && got[0].contains(&id1), "{got:?}");
    // A resume that is exact gets no state.
    let mut d = connect(&plane, "d", Some("w4"));
    assert_eq!(data(&plane.subscribe_action_since("d", "doc.1", Some("s"), Some(&last)).await), r#"{"replayed":0}"#);
    assert!(of_action(&frames(&mut d), "state").is_empty());
}

#[tokio::test]
async fn STATE_the_binary_upload_is_capped_fenced_and_sent_to_the_waiting_and_the_leader_is_asked_once() {
    let plane = Arc::new(ControlPlane::new(*b"secret", "/_proxy"));
    lead(&plane, r#"{"topics":{"doc.*":{"state":{"maxBytes":16}}}}"#, None).await;
    let mut a = connect(&plane, "a", Some("w1"));
    let mut b = connect(&plane, "b", Some("w2"));
    let mut c = connect(&plane, "c", Some("w3"));
    plane.subscribe_action("a", "doc.2", None).await;
    plane.subscribe_action("b", "doc.2", None).await;
    // b waits; a, the leader, is asked for its state, once per term.
    let mut wanted = Vec::new();
    until("stateWanted", || {
        wanted.extend(of_action(&frames(&mut a), "stateWanted").into_iter().cloned());
        let done = !wanted.is_empty();
        async move { done }
    })
    .await;
    plane.subscribe_action("c", "doc.2", None).await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    wanted.extend(of_action(&frames(&mut a), "stateWanted").into_iter().cloned());
    assert_eq!(wanted, [r#"{"topic":"doc.2","action":"stateWanted","stateWanted":true}"#]);

    assert_eq!(plane.state_upload("a", "doc.2", 1, "x", &[0u8; 17]).await, (413, r#"{"topic":"doc.2","action":"error","error":"too_large"}"#.to_string()));
    assert_eq!(
        plane.state_upload("b", "doc.2", 1, "x", &[9]).await,
        (409, r#"{"topic":"doc.2","action":"error","error":"not_leader","leader":{"connectionId":"a","principal":"w1","term":1,"you":false}}"#.to_string())
    );
    assert_eq!(plane.state_upload("a", "doc.2", 1, "id-x", &[0, 255, 7]).await, (200, r#"{"topic":"doc.2","action":"state","ok":true}"#.to_string()));
    let sent = r#"{"topic":"doc.2","action":"state","state":{"dataBase64":"AP8H","covers":"id-x","term":1}}"#;
    for (who, rx) in [("b", &mut b), ("c", &mut c)] {
        let got = frames(rx);
        assert_eq!(of_action(&got, "state"), [r#"{"topic":"doc.2","action":"state","state":null}"#, sent], "{who}");
    }
}

#[tokio::test]
async fn STATE_keepMs_keeps_the_state_after_the_last_leave_for_that_long_and_without_it_the_state_goes_with_the_last_member() {
    let plane = Arc::new(ControlPlane::new(*b"secret", "/_proxy"));
    lead(&plane, r#"{"topics":{"doc.*":{"state":{"keepMs":200}},"room.*":{"state":true}}}"#, None).await;
    let _a = connect(&plane, "a", Some("w1"));
    let set = map(r#"{"dataBase64":"AQ==","covers":"","term":1}"#);
    for topic in ["doc.3", "room.3"] {
        plane.subscribe_action("a", topic, None).await;
        assert!(plane.state_action("a", topic, None, &set).await.unwrap().contains(r#""ok":true"#));
        plane.unsubscribe_action("a", topic, None).await;
    }
    assert!(plane.topic_state("room.3").await.is_none(), "keepMs 0: gone with the last member");
    let left = std::time::Instant::now();
    assert!(plane.topic_state("doc.3").await.is_some(), "kept");
    // A member within keepMs finds it, and the countdown stops while it stays.
    let mut b = connect(&plane, "b", Some("w2"));
    plane.subscribe_action("b", "doc.3", None).await;
    assert!(frames(&mut b).iter().any(|f| f.contains(r#""dataBase64":"AQ==""#)));
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(plane.topic_state("doc.3").await.is_some(), "a member is there");
    plane.unsubscribe_action("b", "doc.3", None).await;
    let again = std::time::Instant::now();
    until("kept no longer", || async { plane.topic_state("doc.3").await.is_none() }).await;
    assert!(again.elapsed() >= Duration::from_millis(150), "kept for keepMs after the last leave ({:?})", left.elapsed());
}

#[tokio::test]
async fn TRANSPORT_ONLY_member_lists_go_in_parts_of_at_most_6000_bytes_and_the_others_put_them_back_together() {
    let fleet = Arc::new(Fleet::default());
    let (one, _) = fleet.join();
    let (two, _) = fleet.join();
    let option = r#"{"topics":{"doc.*":{}}}"#;
    let lead_one = lead(&one, option, None).await;
    let lead_two = lead(&two, option, None).await;
    let mut ids = Vec::new();
    let mut _rx = Vec::new();
    for i in 0..120 {
        let id = format!("c{i}");
        _rx.push(connect(&one, &id, Some(&format!("w-{i}-{}", "x".repeat(60)))));
        one.subscribe_action(&id, "doc.big", None).await;
        ids.push(id);
    }
    tokio::time::sleep(Duration::from_millis(150)).await;
    let members: Vec<String> = fleet
        .sent
        .lock()
        .unwrap()
        .iter()
        .filter(|m| matches!(m.get("op"), Some(Value::String(op)) if op == "members"))
        .map(|m| Value::Object(m.clone()).to_string())
        .collect();
    assert!(members.iter().any(|m| m.contains(r#""parts":"#)), "a full list went in parts");
    for m in &members {
        assert!(m.len() <= 6000, "{} bytes", m.len());
    }
    // Two knows every member: as leaders leave, it agrees with one on the next.
    for _ in 0..3 {
        let leader = one.leader("doc.big").await.unwrap().connection_id;
        until("two agrees", || {
            let leader = leader.clone();
            let two = Arc::clone(&two);
            async move { two.leader("doc.big").await.map(|l| l.connection_id) == Some(leader) }
        })
        .await;
        one.unsubscribe_action(&leader, "doc.big", None).await;
    }
    lead_one.stop().await;
    lead_two.stop().await;
}

#[tokio::test]
async fn TRANSPORT_ONLY_a_joiner_on_an_instance_without_a_copy_gets_state_null_and_the_leader_elsewhere_is_asked() {
    let fleet = Arc::new(Fleet::default());
    let (one, _) = fleet.join();
    let (two, _) = fleet.join();
    let option = r#"{"topics":{"doc.*":{"state":{}}}}"#;
    let lead_one = lead(&one, option, None).await;
    let lead_two = lead(&two, option, None).await;
    let mut a = connect(&one, "a", Some("w1"));
    let mut b = connect(&two, "b", Some("w2"));
    let _c = connect(&two, "c", Some("w3"));
    one.subscribe_action("a", "doc.5", None).await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    until("two knows a leads", || async { two.leader("doc.5").await.is_some_and(|l| l.connection_id == "a") }).await;
    two.subscribe_action("b", "doc.5", None).await;
    assert_eq!(of_action(&frames(&mut b), "state"), [r#"{"topic":"doc.5","action":"state","state":null}"#]);
    let mut wanted = Vec::new();
    until("stateWanted", || {
        wanted.extend(of_action(&frames(&mut a), "stateWanted").into_iter().cloned());
        let done = !wanted.is_empty();
        async move { done }
    })
    .await;
    // Asked once per term.
    two.subscribe_action("c", "doc.5", None).await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    wanted.extend(of_action(&frames(&mut a), "stateWanted").into_iter().cloned());
    assert_eq!(wanted, [r#"{"topic":"doc.5","action":"stateWanted","stateWanted":true}"#]);
    let set = map(r#"{"dataBase64":"AQ==","covers":"id-1","term":1}"#);
    assert_eq!(one.state_action("a", "doc.5", None, &set).await.as_deref(), Some(r#"{"topic":"doc.5","action":"state","ok":true}"#));
    assert_eq!(one.topic_state("doc.5").await.map(|s| (s.bytes, s.covers, s.term)), Some((vec![1], "id-1".to_string(), 1)));
    assert!(two.topic_state("doc.5").await.is_none(), "no copy on two: moving it is a later step");
    until("state.changed is sent", || {
        let sent = fleet.sent.lock().unwrap().iter().any(|m| {
            let text = Value::Object(m.clone()).to_string();
            text.contains(r#""op":"state.changed""#) && text.contains(r#""topic":"doc.5""#) && text.contains(r#""term":1"#)
        });
        async move { sent }
    })
    .await;
    lead_one.stop().await;
    lead_two.stop().await;
}

/// One Redis command over RESP, its reply as text: an integer, a bulk string,
/// or an array of them joined by `\n`.
async fn redis_command(url: &str, args: &[&str]) -> String {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    let address = url.trim_start_matches("redis://").trim_end_matches('/');
    let mut stream = BufReader::new(tokio::net::TcpStream::connect(address).await.unwrap());
    let mut call = format!("*{}\r\n", args.len());
    for a in args {
        call.push_str(&format!("${}\r\n{a}\r\n", a.len()));
    }
    stream.get_mut().write_all(call.as_bytes()).await.unwrap();
    async fn one(stream: &mut BufReader<tokio::net::TcpStream>) -> String {
        let mut line = String::new();
        stream.read_line(&mut line).await.unwrap();
        let (kind, rest) = line.trim_end().split_at(1);
        match kind {
            ":" | "+" => rest.to_string(),
            "$" => {
                let n: i64 = rest.parse().unwrap();
                if n < 0 {
                    return String::new();
                }
                let mut buf = vec![0u8; n as usize + 2];
                stream.read_exact(&mut buf).await.unwrap();
                String::from_utf8_lossy(&buf[..n as usize]).into_owned()
            }
            "*" => {
                let n: usize = rest.parse().unwrap();
                let mut items = Vec::new();
                for _ in 0..n {
                    items.push(Box::pin(one(stream)).await);
                }
                items.join("\n")
            }
            _ => panic!("redis: {line}"),
        }
    }
    one(&mut stream).await
}

#[tokio::test]
async fn REDIS_the_leader_on_one_instance_sets_the_state_a_joiner_on_the_other_reads_it_and_keepMs_is_the_keys_expiry() {
    let Ok(url) = std::env::var("LEADERSHIP_REDIS_URL") else { return };
    let prefix = format!("gctest-{}:", gatecast_core::messaging::random_connection_id());
    let fleet = Arc::new(Fleet::default());
    let (one, _) = fleet.join();
    let (two, _) = fleet.join();
    let option = r#"{"topics":{"doc.*":{"state":{"keepMs":60000}}}}"#;
    let redis = Some((url.as_str(), Some(prefix.as_str())));
    let lead_one = lead(&one, option, redis).await;
    let lead_two = lead(&two, option, redis).await;
    let [_, _, _, state_key] = gatecast_core::leadership::redis_keys(&gatecast_core::broadcast::redis_key_base(Some(&prefix)), "doc.7");

    let mut a = connect(&one, "a", Some("w1"));
    let mut b = connect(&two, "b", Some("w2"));
    let mut c = connect(&two, "c", Some("w3"));
    one.subscribe_action("a", "doc.7", None).await;
    // b, on two, finds no state anywhere: it waits, and a — on one — is asked.
    two.subscribe_action("b", "doc.7", None).await;
    let mut wanted = Vec::new();
    until("stateWanted", || {
        wanted.extend(of_action(&frames(&mut a), "stateWanted").into_iter().cloned());
        let done = !wanted.is_empty();
        async move { done }
    })
    .await;
    assert_eq!(wanted, [r#"{"topic":"doc.7","action":"stateWanted","stateWanted":true}"#]);
    let fenced = two.state_action("b", "doc.7", None, &map(r#"{"dataBase64":"AQ==","covers":"id-0","term":1}"#)).await.unwrap();
    assert!(fenced.contains(r#""error":"not_leader","leader":{"connectionId":"a","principal":"w1","term":1"#), "fenced in Redis: {fenced}");
    let set = map(r#"{"dataBase64":"AQID","covers":"id-1","term":1}"#);
    assert_eq!(one.state_action("a", "doc.7", None, &set).await.as_deref(), Some(r#"{"topic":"doc.7","action":"state","ok":true}"#));
    // In Redis, under the topic's hash tag.
    let mut fields: Vec<String> = redis_command(&url, &["HGETALL", &state_key]).await.split('\n').map(str::to_string).collect::<Vec<_>>().chunks(2).map(|p| p.join("=")).collect();
    fields.sort();
    assert_eq!(fields, ["covers=id-1", "data=AQID", "keep=60000", "term=1"]);
    let sent = r#"{"topic":"doc.7","action":"state","state":{"dataBase64":"AQID","covers":"id-1","term":1}}"#;
    let mut got = Vec::new();
    until("the waiting subscriber on two is sent it", || {
        got.extend(of_action(&frames(&mut b), "state").into_iter().cloned());
        let done = got.iter().any(|f| f == sent);
        async move { done }
    })
    .await;
    assert_eq!(got, [r#"{"topic":"doc.7","action":"state","state":null}"#, sent]);
    // A joiner on two reads it from Redis; so does the server API.
    two.subscribe_action("c", "doc.7", None).await;
    assert_eq!(of_action(&frames(&mut c), "state"), [sent]);
    assert_eq!(two.topic_state("doc.7").await.map(|s| (s.bytes, s.covers, s.term)), Some((vec![1, 2, 3], "id-1".to_string(), 1)));
    // While members remain, the key does not run out; after the last leaves, it lives keepMs.
    let ttl: i64 = redis_command(&url, &["PTTL", &state_key]).await.parse().unwrap();
    assert!(ttl > gatecast_core::leadership::LEADERSHIP_KEY_TTL_MS as i64 - 5_000, "{ttl}");
    one.unsubscribe_action("a", "doc.7", None).await;
    two.unsubscribe_action("b", "doc.7", None).await;
    two.unsubscribe_action("c", "doc.7", None).await;
    let ttl: i64 = redis_command(&url, &["PTTL", &state_key]).await.parse().unwrap();
    assert!(ttl > 55_000 && ttl <= 60_000, "{ttl}");
    assert_eq!(one.topic_state("doc.7").await.map(|s| s.covers), Some("id-1".to_string()), "kept for whoever comes next");
    lead_one.stop().await;
    lead_two.stop().await;
}

/// Writers, and a gate: a joiner's eligibility (its publish decision, after
/// it is subscribed and before its state is read) waits until opened, so a
/// test can publish in between.
#[derive(Default)]
struct Gated {
    who: Mutex<Option<String>>,
    reached: tokio::sync::Notify,
    open: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl RouteHandler for Gated {
    fn name(&self) -> &str {
        "docs"
    }
    fn should_handle(&self) -> gatecast_core::route::ShouldHandle {
        gatecast_core::route::ShouldHandle::path("/")
    }
    async fn on_topic_auth(&self, ctx: &TopicAuthContext<'_>) -> TopicAuthDecision {
        if ctx.action == "publish" && ctx.message.is_none() {
            let mine = self.who.lock().unwrap().as_deref() == Some(ctx.connection_id);
            if mine {
                *self.who.lock().unwrap() = None;
                self.reached.notify_one();
                self.open.notified().await;
            }
        }
        match ctx.action {
            "publish" => ctx.principal.is_some_and(|p| p.id.starts_with('w')).into(),
            _ => true.into(),
        }
    }
}

fn connect_gated(plane: &Arc<ControlPlane>, id: &str, who: &str, gate: &Arc<Gated>) -> mpsc::UnboundedReceiver<Bytes> {
    plane.open_admitted(
        id.to_string(),
        Transport::WebSocket,
        Admission {
            route: "docs".into(),
            handler: Some(Arc::clone(gate) as Arc<dyn RouteHandler>),
            principal: Some(Principal { id: who.into(), ..Principal::default() }),
            ..Admission::default()
        },
    )
}

fn order(frames: &[String]) -> Vec<String> {
    frames
        .iter()
        .map(|f| {
            let o = parse(f).as_object().unwrap().clone();
            match (o.get("action"), o.get("n")) {
                (Some(Value::String(a)), _) => a.clone(),
                (None, Some(n)) => format!("n{}", n.to_string()),
                _ => f.clone(),
            }
        })
        .collect()
}

#[tokio::test]
async fn STATE_a_live_message_published_while_a_joiners_state_is_prepared_waits_and_is_sent_once_after_the_state_and_replay() {
    let plane = Arc::new(ControlPlane::new(*b"secret", "/_proxy"));
    replay_on(&plane, r#"{"maxMessages":3}"#);
    lead(&plane, r#"{"topics":{"doc.*":{"state":{}}}}"#, None).await;
    let gate = Arc::new(Gated::default());
    let _a = connect_gated(&plane, "a", "w1", &gate);
    let mut b = connect_gated(&plane, "b", "w2", &gate);
    plane.subscribe_action("a", "doc.r", None).await;
    let id1 = published_id(&plane.publish_action("a", "doc.r", None, &map(r#"{"topic":"doc.r","n":1}"#)).await);
    plane.state_action("a", "doc.r", None, &map(&format!(r#"{{"dataBase64":"AQ==","covers":"{id1}","term":1}}"#))).await.unwrap();

    *gate.who.lock().unwrap() = Some("b".into());
    let joining = {
        let plane = Arc::clone(&plane);
        tokio::spawn(async move { plane.subscribe_action("b", "doc.r", Some("s")).await })
    };
    gate.reached.notified().await;
    // b is subscribed, its state not yet read: n2 goes live now.
    plane.publish_action("a", "doc.r", None, &map(r#"{"topic":"doc.r","n":2}"#)).await;
    assert!(frames(&mut b).is_empty(), "held, not sent ahead of the state");
    gate.open.notify_one();
    let reply = joining.await.unwrap();
    assert_eq!(data(&reply), r#"{"replayed":1}"#);
    plane.publish_action("a", "doc.r", None, &map(r#"{"topic":"doc.r","n":3}"#)).await;
    // n2 was recorded before the replay was read: it comes in the replay, once.
    assert_eq!(order(&frames(&mut b)), ["state", "n2", "n3"]);
}

#[tokio::test]
async fn STATE_more_live_messages_than_replay_keeps_while_a_joiner_waits_a_gap_and_live_from_where_the_queue_was_cut() {
    let plane = Arc::new(ControlPlane::new(*b"secret", "/_proxy"));
    replay_on(&plane, r#"{"maxMessages":3}"#);
    lead(&plane, r#"{"topics":{"doc.*":{"state":{}}}}"#, None).await;
    let gate = Arc::new(Gated::default());
    let _a = connect_gated(&plane, "a", "w1", &gate);
    let mut b = connect_gated(&plane, "b", "w2", &gate);
    plane.subscribe_action("a", "doc.o", None).await;
    let c = published_id(&plane.publish_action("a", "doc.o", None, &map(r#"{"topic":"doc.o","n":0}"#)).await);
    plane.state_action("a", "doc.o", None, &map(&format!(r#"{{"dataBase64":"AQ==","covers":"{c}","term":1}}"#))).await.unwrap();

    *gate.who.lock().unwrap() = Some("b".into());
    let joining = {
        let plane = Arc::clone(&plane);
        tokio::spawn(async move { plane.subscribe_action("b", "doc.o", Some("s")).await })
    };
    gate.reached.notified().await;
    // Replay keeps 3: the fourth overflows the joiner's queue too.
    for n in 1..=4 {
        plane.publish_action("a", "doc.o", None, &map(&format!(r#"{{"topic":"doc.o","n":{n}}}"#))).await;
    }
    gate.open.notify_one();
    assert_eq!(data(&joining.await.unwrap()), r#"{"replayed":0,"gap":true}"#);
    assert_eq!(order(&frames(&mut b)), ["state", "n4"]);
}
