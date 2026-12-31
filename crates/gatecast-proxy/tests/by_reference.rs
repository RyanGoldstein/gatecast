//! Large messages fetched by GET (docs/BY-REFERENCE.md), as TypeScript's
//! `test/by-reference.test.ts`: a frame larger than the route's
//! `messaging.byReference.minBytes` is kept and replaced, in place, by a
//! `byRef` frame naming the connection's message URL; the frame is taken once,
//! by that connection only, within `ttlMs`; past `maxHeldBytes` the oldest go;
//! closing the connection drops them. (The GET over HTTP, through either
//! pod, is the cross-runtime suite's.)

#![allow(non_snake_case)]

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use gatecast_core::by_reference::ByReferenceRule;
use gatecast_core::connections::Transport;
use gatecast_core::json::Value;
use gatecast_proxy::control::{Admission, ControlPlane};

fn open(plane: &Arc<ControlPlane>, id: &str, rule: Option<ByReferenceRule>) {
    // `egress` is what the writer does to each frame; the channel is not needed.
    drop(plane.open_admitted(id.to_string(), Transport::Sse, Admission { route: "r".into(), by_reference: rule, ..Admission::default() }));
    plane.set_message_url(id, &format!("http://pod/_/i/abc/message/{id}"));
}

const RULE: ByReferenceRule = ByReferenceRule { min_bytes: 100, ttl_ms: 200, max_held_bytes: 1000 };

/// The `byRef` frame's url and bytes, or `None` for any other frame.
fn by_ref(frame: &Bytes) -> Option<(String, u64)> {
    let value = gatecast_core::json::parse(std::str::from_utf8(frame).ok()?)?;
    let Some(Value::Object(inner)) = value.as_object()?.get("byRef").cloned() else { return None };
    let Some(Value::String(url)) = inner.get("url").cloned() else { return None };
    let Some(Value::Number(bytes)) = inner.get("bytes").cloned() else { return None };
    assert_eq!(inner.get("contentType"), Some(&Value::String("application/json".into())));
    Some((url, bytes.parse().unwrap()))
}

fn ref_of(url: &str) -> String {
    gatecast_core::by_reference::ref_query(&url[url.find('?').unwrap()..]).unwrap()
}

fn big(n: usize) -> Bytes {
    Bytes::from(format!(r#"{{"topic":"t","data":"{}"}}"#, "x".repeat(n)))
}

#[tokio::test]
async fn a_large_frame_is_replaced_by_a_byRef_frame_and_taken_once_by_its_own_connection() {
    let plane = Arc::new(ControlPlane::new(*b"secret", "/_"));
    open(&plane, "c1", Some(RULE));
    open(&plane, "c2", Some(RULE));
    let small = Bytes::from(r#"{"topic":"t","n":1}"#);
    assert_eq!(plane.egress("c1", small.clone()), small, "small frames go as they are");
    let frame = big(200);
    let out = plane.egress("c1", frame.clone());
    let (url, bytes) = by_ref(&out).expect("a byRef frame");
    assert!(url.starts_with("http://pod/_/i/abc/message/c1?ref="), "{url}");
    assert_eq!(bytes, frame.len() as u64);
    let id = ref_of(&url);
    assert_eq!(plane.held_ref_bytes("c1"), frame.len() as u64);
    assert_eq!(plane.take_ref("c2", &id), None, "another connection's");
    assert_eq!(plane.take_ref("c1", &id), Some(frame), "its own, once");
    assert_eq!(plane.take_ref("c1", &id), None, "single use");
    assert_eq!(plane.held_ref_bytes("c1"), 0);
}

#[tokio::test]
async fn a_route_without_the_option_sends_everything_as_it_is() {
    let plane = Arc::new(ControlPlane::new(*b"secret", "/_"));
    open(&plane, "c1", None);
    let frame = big(5000);
    assert_eq!(plane.egress("c1", frame.clone()), frame);
}

#[tokio::test]
async fn gone_after_ttlMs_the_oldest_dropped_past_maxHeldBytes_and_all_dropped_on_close() {
    let plane = Arc::new(ControlPlane::new(*b"secret", "/_"));
    open(&plane, "c1", Some(RULE));
    let first = ref_of(&by_ref(&plane.egress("c1", big(150))).unwrap().0);
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(plane.held_ref_bytes("c1"), 0, "swept when it expired");
    assert_eq!(plane.take_ref("c1", &first), None, "expired");
    // ~370 bytes each against a 1000-byte budget: the oldest goes.
    let ids: Vec<String> = (0..3).map(|_| ref_of(&by_ref(&plane.egress("c1", big(350))).unwrap().0)).collect();
    assert_eq!(plane.take_ref("c1", &ids[0]), None, "dropped for room");
    assert!(plane.take_ref("c1", &ids[1]).is_some());
    let last = ref_of(&by_ref(&plane.egress("c1", big(350))).unwrap().0);
    plane.close("c1");
    assert_eq!(plane.take_ref("c1", &last), None, "closed");
    assert_eq!(plane.take_ref("c1", &ids[2]), None, "closed");
}
