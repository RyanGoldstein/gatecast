//! The cluster (docs/CLUSTER.md), as TypeScript's `test/cluster.test.ts`:
//! announcing over the transport (and, directed, subscribing to it), pod-
//! addressed callback URLs, cluster messages kept from subscribers, gatecast's
//! own topics refused to clients, and a routed URL served here, forwarded to
//! the instance it names as one hop, or refused.

#![allow(non_snake_case)]

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use gatecast_core::cluster::CLUSTER_TOPIC;
use gatecast_core::connections::Transport;
use gatecast_core::json::Value;
use gatecast_core::paths::{AuthPathPolicy, PathFilter};
use gatecast_core::pipeline::PolicySet;
use gatecast_core::route::{Route, Router, ShouldHandle};
use gatecast_proxy::control::{Admission, ControlPlane, Delivery};
use gatecast_proxy::pubsub::{PubSubTransport, SubscriberRef, TransportContext};
use gatecast_proxy::{Backend, HttpServer, ProxyConfig};
use http::{Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::TokioExecutor;

#[derive(Default)]
struct Recorder {
    directed: bool,
    events: Mutex<Vec<String>>,
    subscribers: Mutex<Vec<SubscriberRef>>,
}

#[async_trait::async_trait]
impl PubSubTransport for Recorder {
    fn name(&self) -> &str {
        "recorder"
    }
    fn directed(&self) -> bool {
        self.directed
    }
    async fn publish(&self, topic: &str, message: &gatecast_core::json::Map, _ctx: &TransportContext) {
        self.events.lock().unwrap().push(format!("publish {topic} {}", Value::Object(message.clone()).to_string()));
    }
    async fn on_subscribe(&self, topic: &str, s: &SubscriberRef, _ctx: &TransportContext) {
        self.events.lock().unwrap().push(format!("subscribe {topic} {}", s.connection_id));
        self.subscribers.lock().unwrap().push(s.clone());
    }
}

fn object(json: &str) -> gatecast_core::json::Map {
    gatecast_core::json::parse(json).unwrap().as_object().unwrap().clone()
}

async fn until(check: impl Fn() -> bool) {
    for _ in 0..300 {
        if check() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(check(), "timed out");
}

fn plane(directed: bool) -> (Arc<ControlPlane>, Arc<Recorder>) {
    let plane = Arc::new(ControlPlane::new(*b"secret", "/_proxy"));
    let recorder = Arc::new(Recorder { directed, ..Recorder::default() });
    plane.attach_transport(Arc::clone(&recorder) as Arc<dyn PubSubTransport>);
    (plane, recorder)
}

#[tokio::test]
async fn it_ANNOUNCES_itself_with_where_it_is_reached_and_hands_out_pod_addressed_callbacks() {
    let (plane, recorder) = plane(false);
    let cluster = plane.enable_cluster(Some("http://10.0.0.7:3000/"), None);
    cluster.start().await;
    let hello = format!(r#"publish $gatecast.cluster {{"op":"hello","from":"{}","base":"http://10.0.0.7:3000"}}"#, cluster.tag());
    until(|| recorder.events.lock().unwrap().contains(&hello)).await;

    let _a = plane.open_admitted(
        "a".into(),
        Transport::WebSocket,
        Admission { route: "all".into(), callback_base: "http://10.0.0.7:3000".into(), ..Admission::default() },
    );
    let url = plane.callback_url("http://10.0.0.7:3000", "a");
    assert!(url.starts_with(&format!("http://10.0.0.7:3000/_proxy/i/{}/callback/a/", cluster.tag())), "{url}");
    // The message URL too, on the base the client reached.
    assert_eq!(plane.message_url("https://app.example", "a"), format!("https://app.example/_proxy/i/{}/message/a", cluster.tag()));
    cluster.stop().await;
}

#[tokio::test]
async fn without_a_base_callbacks_keep_their_plain_form() {
    let (plane, _) = plane(false);
    plane.enable_cluster(None, None);
    assert!(plane.callback_url("http://h", "a").starts_with("http://h/_proxy/callback/a/"));
    assert_eq!(plane.message_url("http://h", "a"), "http://h/_proxy/message/a");
}

#[tokio::test]
async fn a_cluster_message_reaches_the_REGISTRY_never_a_subscriber() {
    let (plane, _) = plane(false);
    let cluster = plane.enable_cluster(Some("http://10.0.0.7:3000"), None);
    let mut a = plane.open_admitted("a".into(), Transport::WebSocket, Admission { route: "all".into(), ..Admission::default() });
    plane.subscribe_action("a", "room", None).await;
    while a.try_recv().is_ok() {}
    let delivered = plane.deliver_external(CLUSTER_TOPIC, object(r#"{"op":"hello","from":"peer1","base":"http://10.0.0.8:3000"}"#));
    assert_eq!(delivered, 0);
    assert_eq!(cluster.base_known("peer1").as_deref(), Some("http://10.0.0.8:3000"));
    // Its own echo changes nothing.
    plane.deliver_external(CLUSTER_TOPIC, object(&format!(r#"{{"op":"hello","from":"{}","base":"http://elsewhere:1"}}"#, cluster.tag())));
    assert_eq!(cluster.base_known(cluster.tag()).as_deref(), Some("http://10.0.0.7:3000"));
    assert!(a.try_recv().is_err(), "a cluster message reached a subscriber");
}

#[tokio::test]
async fn a_DIRECTED_transport_gets_this_instances_subscription_and_its_signed_callback_works() {
    let (plane, recorder) = plane(true);
    let cluster = plane.enable_cluster(Some("http://10.0.0.7:3000"), None);
    cluster.start().await;
    until(|| recorder.subscribers.lock().unwrap().iter().any(|s| s.connection_id == cluster.connection_id())).await;
    let subscriber = recorder.subscribers.lock().unwrap().iter().find(|s| s.connection_id == cluster.connection_id()).cloned().unwrap();
    assert!(subscriber.callback_url.starts_with("http://10.0.0.7:3000/_proxy/callback/cluster:"), "{}", subscriber.callback_url);
    let signature = subscriber.callback_url.rsplit('/').next().unwrap().to_string();
    let body = br#"{"op":"hello","from":"peerd","base":"http://10.0.0.9:4000","topic":"$gatecast.cluster"}"#;
    assert_eq!(plane.cluster_callback(&signature, body), Delivery::Delivered(0));
    assert_eq!(cluster.base_known("peerd").as_deref(), Some("http://10.0.0.9:4000"));
    assert_eq!(plane.cluster_callback("forged", body), Delivery::BadSignature);
    cluster.stop().await;
}

#[tokio::test]
async fn gatecasts_own_topics_are_REFUSED_to_clients() {
    let (plane, recorder) = plane(false);
    plane.enable_cluster(None, None);
    let _a = plane.open_admitted("a".into(), Transport::WebSocket, Admission { route: "all".into(), ..Admission::default() });
    let reply = plane.subscribe_action("a", CLUSTER_TOPIC, Some("s")).await;
    assert!(reply.contains(r#""action":"error""#), "{reply}");
    let published = plane.publish_action("a", "$gatecast.x", Some("p"), &object(r#"{"topic":"$gatecast.x","data":{"op":"hello","from":"evil"}}"#)).await;
    assert!(published.contains(r#""action":"error""#), "{published}");
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(recorder.events.lock().unwrap().iter().all(|e| !e.contains("evil")));
}

// ── Over HTTP ────────────────────────────────────────────────────────────

async fn gateway(base_port: u16) -> (SocketAddr, Arc<ControlPlane>) {
    let (addr, plane, _) = gateway_with(base_port, true).await;
    (addr, plane)
}

/// A gateway with a transport and a `callback_base_url`, its cluster on or off.
async fn gateway_with(base_port: u16, cluster: bool) -> (SocketAddr, Arc<ControlPlane>, Arc<Recorder>) {
    let mut route = Route::new("all", ShouldHandle::path("/"));
    route.messaging = true;
    let policy = PolicySet {
        filter: PathFilter::default(),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![route]),
        surfaces: vec![gatecast_core::surfaces::ResolvedSurface::main(
            "/_proxy",
            vec!["publish".into(), "callback".into(), "message".into()],
        )],
        default_method: None,
    };
    let mut config = ProxyConfig::new(Backend::http("127.0.0.1:1"));
    config.policy = Some(Arc::new(policy));
    let plane = Arc::new(ControlPlane::new(gatecast_core::messaging::random_secret(), "/_proxy"));
    config.control = Some(Arc::clone(&plane));
    config.internal_cidrs = vec!["loopback".into()];
    config.callback_base_url = Some(format!("http://127.0.0.1:{base_port}"));
    let recorder = Arc::new(Recorder::default());
    plane.attach_transport(Arc::clone(&recorder) as Arc<dyn PubSubTransport>);
    if cluster {
        plane.enable_cluster(gatecast_proxy::cluster_base(&config).as_deref(), None);
    }
    let server = HttpServer::bind(format!("127.0.0.1:{base_port}").parse().unwrap(), config).await.unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    (addr, plane, recorder)
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

async fn send(url: String, headers: &[(&str, &str)], body: &'static str) -> (StatusCode, String) {
    let mut request = Request::builder().method("POST").uri(url);
    for (k, v) in headers {
        request = request.header(*k, *v);
    }
    let client: Client<HttpConnector, Full<Bytes>> = Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let answer = client.request(request.body(Full::new(Bytes::from(body))).unwrap()).await.unwrap();
    let status = answer.status();
    let text = String::from_utf8(answer.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap();
    (status, text)
}

#[tokio::test]
async fn a_routed_callback_is_served_HERE_FORWARDED_to_its_instance_as_one_hop_or_refused() {
    let (here, here_plane) = gateway(free_port()).await;
    let (there, there_plane) = gateway(free_port()).await;
    let here_cluster = here_plane.cluster().unwrap().clone();
    let there_cluster = there_plane.cluster().unwrap().clone();
    // `there` announced itself to `here`, as its hello would.
    here_plane.deliver_external(
        CLUSTER_TOPIC,
        object(&format!(r#"{{"op":"hello","from":"{}","base":"http://{there}"}}"#, there_cluster.tag())),
    );

    // A connection on `there`, reached through `here`.
    let mut c = there_plane.open_admitted("c1".into(), Transport::WebSocket, Admission { route: "all".into(), ..Admission::default() });
    let url = there_plane.callback_url(&format!("http://{there}"), "c1");
    let through_here = url.replace(&there.to_string(), &here.to_string());
    let (status, _) = send(through_here.clone(), &[("content-type", "application/json")], r#"{"hi":1}"#).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(c.recv().await.unwrap(), Bytes::from_static(br#"{"hi":1}"#));

    // Its own: served here.
    let own = here_plane.callback_url(&format!("http://{here}"), "nobody");
    assert!(own.contains(&format!("/i/{}/", here_cluster.tag())));
    assert_eq!(send(own, &[], "{}").await.0, StatusCode::NOT_FOUND); // signed, but no such connection

    // Unknown instance, a second hop, a dead instance.
    assert_eq!(send(format!("http://{here}/_proxy/i/stranger/callback/c1/sig"), &[], "{}").await.0, StatusCode::NOT_FOUND);
    assert_eq!(send(through_here, &[("gatecast-hop", "1")], "{}").await.0, StatusCode::LOOP_DETECTED);
    here_plane.deliver_external(CLUSTER_TOPIC, object(&format!(r#"{{"op":"hello","from":"gone","base":"http://127.0.0.1:{}"}}"#, free_port())));
    assert_eq!(send(format!("http://{here}/_proxy/i/gone/callback/c1/sig"), &[], "{}").await.0, StatusCode::BAD_GATEWAY);
}

#[tokio::test]
async fn the_publish_endpoint_REFUSES_gatecasts_own_topics() {
    let (here, plane) = gateway(free_port()).await;
    let (status, _) = send(
        format!("http://{here}/_proxy/publish/%24gatecast.cluster"),
        &[],
        r#"{"op":"hello","from":"evil","base":"http://evil:1"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(plane.cluster().unwrap().base_known("evil").is_none());
}

#[tokio::test]
async fn with_the_cluster_OFF_callbacks_are_plain_nothing_is_announced_and_only_our_own_tag_is_served() {
    let (here, plane, recorder) = gateway_with(free_port(), false).await;
    assert!(plane.cluster().is_none());
    let mut c = plane.open_admitted("c1".into(), Transport::WebSocket, Admission { route: "all".into(), ..Admission::default() });
    let plain = plane.callback_url(&format!("http://{here}"), "c1");
    assert!(plain.starts_with(&format!("http://{here}/_proxy/callback/c1/")), "{plain}");
    assert_eq!(plane.message_url(&format!("http://{here}"), "c1"), format!("http://{here}/_proxy/message/c1"));

    // A pod-addressed URL naming this instance is still served here.
    let tag = gatecast_core::cluster::instance_tag(plane.instance_id());
    let routed = plain.replace("/_proxy/callback/", &format!("/_proxy/i/{tag}/callback/"));
    let (status, _) = send(routed, &[("content-type", "application/json")], r#"{"hi":1}"#).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(c.recv().await.unwrap(), Bytes::from_static(br#"{"hi":1}"#));

    // Any other instance is unknown.
    let elsewhere = plain.replace("/_proxy/callback/", "/_proxy/i/other1/callback/");
    assert_eq!(send(elsewhere, &[], "{}").await.0, StatusCode::NOT_FOUND);
    assert!(recorder.events.lock().unwrap().iter().all(|e| !e.contains(CLUSTER_TOPIC)));
}
