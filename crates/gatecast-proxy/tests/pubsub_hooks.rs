//! The control plane drives a pub-sub transport exactly where TypeScript's
//! server does: client publishes and mesh signals go out, client subscribes
//! and unsubscribes (and REVOCATIONS) are registered, closes are announced,
//! and what arrives from elsewhere is delivered locally — once, never
//! forwarded again. The wire format against TypeScript is pinned separately
//! by gatecast's `test/cross-runtime/pubsub.parity.test.ts`.

#![allow(non_snake_case)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use gatecast_core::connections::Transport;
use gatecast_core::json::Value;
use gatecast_proxy::control::{Admission, ControlPlane, PeerMeshConfig};
use gatecast_proxy::pubsub::{PubSubTransport, SubscriberRef, TransportContext};

#[derive(Default)]
struct Recorder {
    events: Mutex<Vec<String>>,
    subscribers: Mutex<Vec<SubscriberRef>>,
}

#[async_trait::async_trait]
impl PubSubTransport for Recorder {
    fn name(&self) -> &str {
        "recorder"
    }
    async fn publish(
        &self,
        topic: &str,
        message: &BTreeMap<String, Value>,
        _ctx: &TransportContext,
    ) {
        self.events.lock().unwrap().push(format!(
            "publish {topic} {}",
            Value::Object(message.clone()).to_string()
        ));
    }
    async fn on_subscribe(&self, topic: &str, s: &SubscriberRef, _ctx: &TransportContext) {
        self.events
            .lock()
            .unwrap()
            .push(format!("subscribe {topic} {}", s.connection_id));
        self.subscribers.lock().unwrap().push(s.clone());
    }
    async fn on_unsubscribe(&self, topic: &str, s: &SubscriberRef, _ctx: &TransportContext) {
        self.events
            .lock()
            .unwrap()
            .push(format!("unsubscribe {topic} {}", s.connection_id));
    }
    async fn on_connection_closed(&self, s: &SubscriberRef, _ctx: &TransportContext) {
        self.events
            .lock()
            .unwrap()
            .push(format!("closed {}", s.connection_id));
    }
}

fn plane() -> (Arc<ControlPlane>, Arc<Recorder>) {
    let mesh = PeerMeshConfig {
        ice_servers: Value::Array(vec![]),
        candidates: "lan".into(),
        max_signal_bytes: 16_384,
    };
    let plane = Arc::new(ControlPlane::new(*b"secret", "/_proxy").with_peer_mesh(mesh));
    let recorder = Arc::new(Recorder::default());
    plane.attach_transport(Arc::clone(&recorder) as Arc<dyn PubSubTransport>);
    (plane, recorder)
}

fn open(plane: &Arc<ControlPlane>, id: &str) -> tokio::sync::mpsc::UnboundedReceiver<bytes::Bytes> {
    plane.open_admitted(
        id.into(),
        Transport::WebSocket,
        Admission {
            route: "all".into(),
            callback_base: "http://10.0.0.7:3000".into(),
            ..Admission::default()
        },
    )
}

async fn events(recorder: &Recorder, n: usize) -> Vec<String> {
    for _ in 0..200 {
        if recorder.events.lock().unwrap().len() >= n {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    let mut got = recorder.events.lock().unwrap().clone();
    got.sort();
    got
}

fn object(json: &str) -> BTreeMap<String, Value> {
    gatecast_core::json::parse(json)
        .unwrap()
        .as_object()
        .unwrap()
        .clone()
}

#[tokio::test]
async fn subscribes_unsubscribes_and_REVOCATIONS_reach_the_transport_with_this_pods_callback() {
    let (plane, recorder) = plane();
    let _a = open(&plane, "a");
    plane.subscribe_action("a", "doc.1", None).await;
    plane.subscribe_action("a", "doc.2", None).await;
    plane.unsubscribe_action("a", "doc.2", None).await;
    assert_eq!(plane.revoke(&["doc.1".into()], None, None), 1);
    assert_eq!(
        events(&recorder, 4).await,
        vec![
            "subscribe doc.1 a",
            "subscribe doc.2 a",
            "unsubscribe doc.1 a",
            "unsubscribe doc.2 a"
        ]
    );
    let subscriber = recorder.subscribers.lock().unwrap()[0].clone();
    assert!(
        subscriber
            .callback_url
            .starts_with("http://10.0.0.7:3000/_proxy/callback/a/"),
        "{}",
        subscriber.callback_url
    );
    assert_eq!(subscriber.instance_id, plane.instance_id());
    // The URL handed to other pods really is accepted here.
    let signature = subscriber
        .callback_url
        .rsplit('/')
        .next()
        .unwrap()
        .to_string();
    assert_eq!(
        plane.deliver_callback("a", &signature, b"{}"),
        gatecast_proxy::control::Delivery::Delivered(1)
    );
}

#[tokio::test]
async fn a_client_PUBLISH_and_mesh_SIGNALS_go_out_and_a_close_is_announced() {
    let (plane, recorder) = plane();
    let _a = open(&plane, "a");
    let _b = open(&plane, "b");
    for id in ["a", "b"] {
        plane.subscribe_action(id, "doc.1", None).await;
    }
    plane
        .publish_action("a", "doc.1", None, &object(r#"{"topic":"doc.1","data":1}"#))
        .await;
    let hello = Value::Object(object(r#"{"type":"hello","peer":"pa"}"#));
    plane.signal("a", "doc.1", None, Some(&hello)).await;
    plane.close("a");
    let got = events(&recorder, 6).await;
    assert!(
        got.contains(&r#"publish doc.1 {"data":1,"topic":"doc.1"}"#.to_string()),
        "{got:?}"
    );
    assert!(
        got.iter().any(|e| e.starts_with("publish doc.1 ")
            && e.contains(r#""type":"hello""#)
            && e.contains(r#""from":"a""#)),
        "{got:?}"
    );
    // Leaving on close is a `bye` the other pods' members must hear.
    assert!(
        got.iter()
            .any(|e| e.contains(r#""type":"bye""#) && e.contains(r#""reason":"disconnected""#)),
        "{got:?}"
    );
    assert!(got.contains(&"closed a".to_string()), "{got:?}");
}

#[tokio::test]
async fn what_ARRIVES_from_elsewhere_is_delivered_locally_and_never_forwarded_again() {
    let (plane, recorder) = plane();
    let mut a = open(&plane, "a");
    plane.subscribe_action("a", "doc.1", None).await;
    let delivered = plane.deliver_external("doc.1", object(r#"{"data":2}"#));
    assert_eq!(delivered, 1);
    let frame = String::from_utf8(a.recv().await.unwrap().to_vec()).unwrap();
    assert_eq!(frame, r#"{"data":2,"topic":"doc.1"}"#);
    // A remote mesh signal reaches members only — `a` never joined.
    let signal = object(r#"{"action":"signal","from":"zz","data":{"type":"offer"}}"#);
    assert_eq!(plane.deliver_external("doc.1", signal), 0);
    let got = events(&recorder, 1).await;
    assert!(
        got.iter().all(|e| !e.starts_with("publish")),
        "re-forwarded: {got:?}"
    );
}
