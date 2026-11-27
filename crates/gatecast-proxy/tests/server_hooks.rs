//! Server-wide pub-sub hooks — TypeScript's `onClientSubscribe`,
//! `onClientUnsubscribe`, `onClientPublish` and `onPublish`. `on_publish`
//! WRAPS the transport (it decides whether a client publish leaves this pod);
//! mesh signals never reach it.

#![allow(non_snake_case)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use gatecast_core::connections::Transport;
use gatecast_core::json::Value;
use gatecast_proxy::control::{Admission, ControlPlane, PeerMeshConfig};
use gatecast_proxy::handler::{ConnectionInfo, PublishNext, ServerHooks};
use gatecast_proxy::pubsub::{PubSubTransport, TransportContext};

type Log = Arc<Mutex<Vec<String>>>;

struct Hooks(Log);

#[async_trait::async_trait]
impl ServerHooks for Hooks {
    async fn on_client_connect(&self, info: &ConnectionInfo) {
        self.0.lock().unwrap().push(format!("connect {}", info.connection_id));
    }
    async fn on_client_disconnect(&self, info: &ConnectionInfo) {
        self.0.lock().unwrap().push(format!("disconnect {}", info.connection_id));
    }
    async fn on_client_subscribe(&self, topic: &str, info: &ConnectionInfo) {
        self.0
            .lock()
            .unwrap()
            .push(format!("subscribe {topic} {}", info.connection_id));
    }
    async fn on_client_unsubscribe(&self, topic: &str, info: &ConnectionInfo) {
        self.0
            .lock()
            .unwrap()
            .push(format!("unsubscribe {topic} {}", info.connection_id));
    }
    async fn on_client_publish(&self, message: &gatecast_core::json::Map, info: &ConnectionInfo) {
        self.0.lock().unwrap().push(format!(
            "client-publish {} {}",
            Value::Object(message.clone()).to_string(),
            info.connection_id
        ));
    }
    async fn on_publish(&self, topic: &str, _message: &gatecast_core::json::Map, next: PublishNext) {
        self.0.lock().unwrap().push(format!("on-publish {topic}"));
        if !topic.starts_with("private.") {
            next.run().await;
        }
    }
}

struct Recording(Log);

#[async_trait::async_trait]
impl PubSubTransport for Recording {
    fn name(&self) -> &str {
        "recorder"
    }
    async fn publish(&self, topic: &str, _m: &gatecast_core::json::Map, _c: &TransportContext) {
        self.0.lock().unwrap().push(format!("transport {topic}"));
    }
}

async fn settle(log: &Log) -> Vec<String> {
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut got = log.lock().unwrap().clone();
    got.sort();
    got
}

#[tokio::test]
async fn hooks_fire_and_ON_PUBLISH_decides_what_leaves_the_pod_but_never_sees_signals() {
    let log: Log = Arc::default();
    let mesh = PeerMeshConfig {
        ice_servers: Value::Array(vec![]),
        candidates: "lan".into(),
        max_signal_bytes: 16_384,
    };
    let plane = Arc::new(ControlPlane::new(*b"secret", "/_proxy").with_peer_mesh(mesh));
    plane.set_server_hooks(Arc::new(Hooks(Arc::clone(&log))));
    plane.attach_transport(Arc::new(Recording(Arc::clone(&log))));
    let _a = plane.open_admitted(
        "a".into(),
        Transport::WebSocket,
        Admission {
            route: "all".into(),
            ..Admission::default()
        },
    );

    for topic in ["doc.1", "private.1"] {
        plane.subscribe_action("a", topic, None).await;
    }
    let message = |t: &str| {
        gatecast_core::json::parse(&format!(r#"{{"topic":"{t}","data":1}}"#))
            .unwrap()
            .as_object()
            .unwrap()
            .clone()
    };
    plane
        .publish_action("a", "doc.1", None, &message("doc.1"))
        .await;
    plane
        .publish_action("a", "private.1", None, &message("private.1"))
        .await;
    let hello = gatecast_core::json::parse(r#"{"type":"hello","peer":"p"}"#).unwrap();
    plane.signal("a", "doc.1", None, Some(&hello)).await;
    plane.unsubscribe_action("a", "private.1", None).await;

    let got = settle(&log).await;
    assert_eq!(
        got,
        vec![
            r#"client-publish {"topic":"doc.1","data":1} a"#,
            r#"client-publish {"topic":"private.1","data":1} a"#,
            "on-publish doc.1",
            "on-publish private.1",
            "subscribe doc.1 a",
            "subscribe private.1 a",
            // the publish on-publish let through, and the signal — which bypassed it
            "transport doc.1",
            "transport doc.1",
            "unsubscribe private.1 a",
        ]
    );
}

/// TypeScript's `onClientConnect` / `onClientDisconnect`: every connection, on
/// any route — including one with no Rust handler.
#[tokio::test]
async fn CONNECT_and_DISCONNECT_fire_for_every_connection() {
    let log: Log = Arc::default();
    let plane = Arc::new(ControlPlane::new(*b"secret", "/_proxy"));
    plane.set_server_hooks(Arc::new(Hooks(Arc::clone(&log))));
    let _c = plane.open_admitted("c".into(), Transport::Sse, Admission { route: "any".into(), ..Admission::default() });
    plane.connected("c");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(log.lock().unwrap().clone(), vec!["connect c".to_string()]);
    plane.close("c");
    assert_eq!(settle(&log).await, vec!["connect c", "disconnect c"]);
}
