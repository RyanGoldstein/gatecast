//! Replay's record step and ephemeral messages (docs/REPLAY.md), held to
//! `packages/gatecast/test/fixtures/ephemeral.json` (TypeScript's
//! `test/ephemeral.test.ts` holds `recordForReplay` to the same file):
//! the others are recorded; an ephemeral one never is, and leaves without an id.

use gatecast_core::json::{parse, Map, Value};
use gatecast_core::route::{Route, ShouldHandle};
use gatecast_proxy::replay::Replay;

#[tokio::test]
async fn record_skips_ephemeral_messages() {
    let mut route = Route::new("chat", ShouldHandle::path("/"));
    route.replay = parse(r#"{"maxMessages":100,"maxAgeMs":60000}"#);
    let replay = Replay::from_routes(&[route], "test", None).unwrap();

    let mut first = Map::new();
    first.insert("topic".into(), Value::String("chat.1".into()));
    first.insert("data".into(), Value::Number("0".into()));
    let Some(Value::String(first_id)) = replay.record("chat.1", first).get("id").cloned() else { panic!("recorded with an id") };

    let fixture = parse(include_str!("../../../packages/gatecast/test/fixtures/ephemeral.json")).unwrap();
    let Some(Value::Array(cases)) = fixture.as_object().and_then(|f| f.get("cases")).cloned() else { panic!("cases") };
    let mut recorded = Vec::new();
    for case in cases {
        let case = case.as_object().expect("a case");
        let Some(Value::Object(message)) = case.get("message").cloned() else { panic!("message") };
        let out = replay.record("chat.1", message.clone());
        if matches!(case.get("ephemeral"), Some(Value::Bool(true))) {
            let mut expected = message;
            expected.shift_remove("id");
            assert_eq!(out, expected, "an ephemeral message leaves as it came, without an id");
        } else {
            let Some(Value::String(id)) = out.get("id").cloned() else { panic!("recorded with an id") };
            recorded.push(id);
        }
    }
    let frames = replay.since("chat.1", &first_id, false).await.expect("answered");
    let ids: Vec<String> = frames
        .iter()
        .map(|f| match parse(f).and_then(|v| v.as_object().and_then(|o| o.get("id")).cloned()) {
            Some(Value::String(id)) => id,
            _ => panic!("frame id"),
        })
        .collect();
    assert_eq!(ids, recorded);
}
