//! Presence (docs/PRESENCE.md), as TypeScript's `test/presence.test.ts`: the
//! full list on subscribe, changes to the other members, data set by writers
//! (or anyone, `data: "all"`), capped, leaves on unsubscribe, revocation and
//! close, `ControlPlane::presence`, and two instances sharing members over one
//! transport (in parts; a silent instance dropped after the lease).

#![allow(non_snake_case)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use bytes::Bytes;
use gatecast_core::cluster::CLUSTER_TOPIC;
use gatecast_core::connections::Transport;
use gatecast_core::json::{Map, Value};
use gatecast_proxy::control::{Admission, ControlPlane};
use gatecast_proxy::handler::{RouteHandler, TopicAuthContext, TopicAuthDecision};
use gatecast_proxy::module::Principal;
use gatecast_proxy::presence::{Presence, PresenceMode};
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

fn rules(option: &str) -> Vec<gatecast_core::presence::PresenceRule> {
    gatecast_core::presence::presence_rules(gatecast_core::json::parse(option).as_ref()).unwrap()
}

/// Presence on `plane`, its cluster timed for tests.
async fn present(plane: &Arc<ControlPlane>, option: &str) -> Arc<Presence> {
    let cluster = plane.enable_cluster(None, None);
    cluster.set_timing(50, 300);
    cluster.start().await;
    let presence = Presence::new(plane, rules(option), cluster);
    plane.set_presence(Arc::clone(&presence));
    presence.start();
    presence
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

/// The `presence` frames a connection has been pushed, `since` as `S`.
fn pushed(rx: &mut mpsc::UnboundedReceiver<Bytes>) -> Vec<String> {
    let mut out = Vec::new();
    while let Ok(frame) = rx.try_recv() {
        let text = std::str::from_utf8(&frame).unwrap().to_string();
        if text.contains(r#""action":"presence""#) {
            let mut normalized = String::new();
            let mut rest = text.as_str();
            while let Some(at) = rest.find(r#""since":"#) {
                normalized.push_str(&rest[..at + 8]);
                rest = &rest[at + 8..];
                let digits = rest.find(|c: char| !c.is_ascii_digit()).unwrap_or(rest.len());
                normalized.push('S');
                rest = &rest[digits..];
            }
            normalized.push_str(rest);
            out.push(normalized);
        }
    }
    out
}

fn map(text: &str) -> Map {
    gatecast_core::json::parse(text).unwrap().as_object().unwrap().clone()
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
async fn the_LIST_on_subscribe_CHANGES_to_the_others_data_by_WRITERS_capped_and_LEAVES() {
    let plane = Arc::new(ControlPlane::new(*b"secret", "/_proxy"));
    let presence = present(&plane, r#"{"topics":{"doc.*":{"maxDataBytes":32},"room.*":{"data":"all"}}}"#).await;
    assert_eq!(presence.mode(), PresenceMode::Memory);
    let mut a = connect(&plane, "a", Some("writer1"));
    let mut r = connect(&plane, "r", Some("reader"));
    plane.subscribe_action("a", "doc.1", None).await;
    assert_eq!(pushed(&mut a), vec![r#"{"topic":"doc.1","action":"presence","members":[{"connectionId":"a","principal":"writer1","since":S}],"$gatecast":true}"#]);
    tokio::time::sleep(Duration::from_millis(5)).await;
    plane.subscribe_action("r", "doc.1", None).await;
    assert_eq!(
        pushed(&mut r),
        vec![r#"{"topic":"doc.1","action":"presence","members":[{"connectionId":"a","principal":"writer1","since":S},{"connectionId":"r","principal":"reader","since":S}],"$gatecast":true}"#]
    );
    assert_eq!(pushed(&mut a), vec![r#"{"topic":"doc.1","action":"presence","join":[{"connectionId":"r","principal":"reader","since":S}],"$gatecast":true}"#]);

    let set = |data: &str| map(&format!(r#"{{"topic":"doc.1","action":"presence","data":{data}}}"#));
    assert_eq!(plane.presence_action("a", "doc.1", Some("p"), &set(r#"{"cursor":7}"#)).await.as_deref(), Some(r#"{"topic":"doc.1","action":"presence","_ref":"p","ok":true}"#));
    let update = r#"{"topic":"doc.1","action":"presence","update":[{"connectionId":"a","principal":"writer1","since":S,"data":{"cursor":7}}],"$gatecast":true}"#;
    assert_eq!(pushed(&mut r), vec![update]);
    assert_eq!(pushed(&mut a), vec![update], "the setter too");
    assert_eq!(plane.presence("doc.1").iter().map(|m| m.connection_id.clone()).collect::<Vec<_>>(), vec!["a", "r"]);
    assert_eq!(plane.presence("doc.1")[0].data.as_ref().map(Value::to_string).as_deref(), Some(r#"{"cursor":7}"#));

    let too_big = format!(r#""{}""#, "x".repeat(40));
    assert_eq!(plane.presence_action("a", "doc.1", Some("p"), &set(&too_big)).await.as_deref(), Some(r#"{"topic":"doc.1","action":"error","_ref":"p","error":"too_large"}"#));
    assert_eq!(plane.presence_action("a", "doc.1", Some("p"), &map(r#"{"topic":"doc.1","action":"presence"}"#)).await.as_deref(), Some(r#"{"topic":"doc.1","action":"error","_ref":"p","error":"invalid"}"#));
    assert_eq!(plane.presence_action("a", "doc.2", Some("p"), &set("1")).await.as_deref(), Some(r#"{"topic":"doc.2","action":"error","_ref":"p","error":"not_member"}"#));
    // A reader may not set data on doc.*; on room.* (data: all) it may.
    assert!(plane.presence_action("r", "doc.1", Some("p"), &set("1")).await.unwrap().contains(r#""data":"Forbidden""#));
    plane.subscribe_action("r", "room.1", None).await;
    assert_eq!(plane.presence_action("r", "room.1", Some("q"), &map(r#"{"data":1}"#)).await.as_deref(), Some(r#"{"topic":"room.1","action":"presence","_ref":"q","ok":true}"#));
    // No presence on the topic: not this action (the caller publishes).
    assert_eq!(plane.presence_action("a", "chat.1", None, &set("1")).await, None);
    assert!(plane.presence("doc.*").is_empty());
    let _ = pushed(&mut r);
    let _ = pushed(&mut a);

    plane.unsubscribe_action("r", "doc.1", None).await;
    assert_eq!(pushed(&mut a), vec![r#"{"topic":"doc.1","action":"presence","leave":["r"],"$gatecast":true}"#]);
    let mut c = connect(&plane, "c", None);
    plane.subscribe_action("c", "doc.1", None).await;
    let _ = pushed(&mut c);
    let _ = pushed(&mut a);
    plane.revoke(&["doc.1".to_string()], None, Some("c"));
    assert_eq!(pushed(&mut a), vec![r#"{"topic":"doc.1","action":"presence","leave":["c"],"$gatecast":true}"#]);
    let _d = connect(&plane, "d", None);
    plane.subscribe_action("d", "doc.1", None).await;
    let _ = pushed(&mut a);
    plane.close("d");
    assert_eq!(pushed(&mut a), vec![r#"{"topic":"doc.1","action":"presence","leave":["d"],"$gatecast":true}"#]);
    presence.stop().await;
}

#[tokio::test]
async fn TRANSPORT_ONLY_members_and_data_cross_instances_in_parts_and_a_silent_instance_leaves_after_the_lease() {
    let fleet = Arc::new(Fleet::default());
    let (one, one_cut) = fleet.join();
    let (two, _) = fleet.join();
    let option = r#"{"topics":{"doc.*":{}}}"#;
    let p_one = present(&one, option).await;
    let p_two = present(&two, option).await;
    assert_eq!(p_one.mode(), PresenceMode::Transport);
    let mut many = Vec::new();
    for i in 0..60 {
        let id = format!("a{i:02}");
        many.push(connect(&one, &id, Some(&format!("writer-{i}-{}", "x".repeat(40)))));
        one.subscribe_action(&id, "doc.big", None).await;
        one.presence_action(&id, "doc.big", None, &map(&format!(r#"{{"data":{{"n":{i},"pad":"{}"}}}}"#, "y".repeat(30)))).await;
    }
    let mut b = connect(&two, "b", Some("writer-b"));
    two.subscribe_action("b", "doc.big", None).await;
    until("two knows all 61", || async { two.presence("doc.big").len() == 61 }).await;
    assert!(fleet.sent.lock().unwrap().iter().any(|m| m.get("op") == Some(&Value::String("presence".into())) && m.contains_key("parts")), "a list went in parts");
    for m in fleet.sent.lock().unwrap().iter() {
        assert!(Value::Object(m.clone()).to_string().len() <= 6000);
    }
    until("one knows b", || async { one.presence("doc.big").len() == 61 }).await;
    let _ = pushed(&mut b);
    one_cut.store(true, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(two.presence("doc.big").len(), 61, "still within the lease");
    until("one's members left", || async { two.presence("doc.big").len() == 1 }).await;
    let leaves = pushed(&mut b);
    assert!(leaves.iter().any(|f| f.contains(r#""leave":["a00""#)), "{leaves:?}");
    p_one.stop().await;
    p_two.stop().await;
}
