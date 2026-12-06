//! The graphql-transport-ws session against the shared corpus
//! (`packages/gatecast/test/fixtures/graphql/ws.json`), which TypeScript's
//! `test/graphql-ws.test.ts` runs too: every step's actions must come out the
//! same here.
use gatecast_core::graphql::GuardPolicy;
use gatecast_core::graphql_ws::{Action, Session};
use serde_json::{json, Value};

const CORPUS: &str = include_str!("../../../packages/gatecast/test/fixtures/graphql/ws.json");

fn as_json(actions: Vec<Action>) -> Value {
    Value::Array(
        actions
            .into_iter()
            .map(|a| match a {
                Action::Send(text) => json!({ "send": text }),
                Action::Close(code, reason) => json!({ "close": [code, reason] }),
                Action::Subscribe { id, topic } => json!({ "subscribe": [id, topic] }),
                Action::Unsubscribe(topic) => json!({ "unsubscribe": topic }),
                Action::Execute { id, kind, body } => json!({ "execute": [id, kind, body] }),
            })
            .collect(),
    )
}

#[test]
fn every_session_in_the_shared_corpus() {
    let corpus: Value = serde_json::from_str(CORPUS).expect("corpus");
    let sessions = corpus["sessions"].as_array().expect("sessions");
    assert!(sessions.len() > 40, "the corpus went missing");
    let mut failures = Vec::new();
    for case in sessions {
        let policy = GuardPolicy::from_json(&case["policy"]).expect("policy");
        let mut session = Session::new();
        let got: Vec<Value> = case["steps"]
            .as_array()
            .expect("steps")
            .iter()
            .map(|step| {
                as_json(if let Some(frame) = step.get("frame") {
                    session.frame(frame.as_str().expect("frame"), &policy)
                } else if let Some(s) = step.get("subscribed") {
                    session.subscribed(s[0].as_str().expect("id"), s[1].as_bool().expect("allowed"))
                } else if let Some(p) = step.get("publish") {
                    session.publish(p[0].as_str().expect("topic"), p[1].as_str().expect("data"))
                } else if let Some(topic) = step.get("revoked") {
                    session.revoked(topic.as_str().expect("topic"))
                } else if let Some(e) = step.get("executed") {
                    session.executed(e[0].as_str().expect("id"), e[1].as_u64().expect("status") as u16, e[2].as_str())
                } else if let Some(f) = step.get("failed") {
                    session.failed(f[0].as_str().expect("id"), f[1].as_str().expect("message"), f[2].as_str().expect("code"))
                } else {
                    session.timeout()
                })
            })
            .collect();
        if Value::Array(got.clone()) != case["expect"] {
            failures.push(format!("{}\n   want {}\n    got {}", case["name"], case["expect"], Value::Array(got)));
        }
    }
    assert!(failures.is_empty(), "{} of {} sessions differ from TypeScript:\n{}", failures.len(), sessions.len(), failures.join("\n"));
}
