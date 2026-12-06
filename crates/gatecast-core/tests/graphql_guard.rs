//! The GraphQL guard against the shared corpus
//! (`packages/gatecast/test/fixtures/graphql/guard.json`), which TypeScript's
//! `test/graphql-guard.test.ts` runs too: every `expect` must come out the
//! same here — status, body and all.
use gatecast_core::graphql::{guard, needs_auth, GuardPolicy};
use serde_json::{json, Value};

const CORPUS: &str = include_str!("../../../packages/gatecast/test/fixtures/graphql/guard.json");

fn run(case: &Value) -> Value {
    let policy = GuardPolicy::from_json(&case["policy"]).expect("policy");
    let text = |k: &str| case[k].as_str().unwrap_or_default().to_string();
    let content_type = case.get("contentType").and_then(Value::as_str);
    match guard(&text("method"), content_type, &text("queryString"), text("body").as_bytes(), &policy) {
        Ok(None) => json!({ "notGraphql": true }),
        Ok(Some(passed)) => json!({
            "passed": {
                "operations": passed.operations.iter().map(|(k, n)| json!([k, n])).collect::<Vec<_>>(),
                "rewritten": passed.rewritten,
            },
            "needsAuth": needs_auth(&passed, &policy),
        }),
        Err(refusal) => json!({ "refused": { "status": refusal.status, "body": refusal.body() } }),
    }
}

#[test]
fn every_case_in_the_shared_corpus() {
    let corpus: Value = serde_json::from_str(CORPUS).expect("corpus");
    let cases = corpus["cases"].as_array().expect("cases");
    assert!(cases.len() > 80, "the corpus went missing");
    let mut failures = Vec::new();
    for case in cases {
        let got = run(case);
        if got != case["expect"] {
            failures.push(format!("{}\n   want {}\n    got {}", case["name"], case["expect"], got));
        }
    }
    assert!(failures.is_empty(), "{} of {} cases differ from TypeScript:\n{}", failures.len(), cases.len(), failures.join("\n"));
}

#[test]
fn the_option_is_checked() {
    assert!(GuardPolicy::from_json(&json!({ "maxDepht": 3 })).unwrap_err().contains("unknown field"));
    assert!(GuardPolicy::from_json(&json!({ "persisted": { "queries": { "abc": "{ a }" } } })).unwrap_err().contains("SHA-256"));
    assert!(GuardPolicy::from_json(&json!({ "maxDepth": 0 })).unwrap_err().contains("positive integer"));
}

#[test]
fn require_auth_is_checked() {
    let err = |v: Value| GuardPolicy::from_json(&json!({ "requireAuth": v })).unwrap_err();
    assert!(err(json!("mutation")).contains("must be a list of operation types"));
    assert!(err(json!(["delete"])).contains("\"delete\" is not an operation type"));
    let policy = GuardPolicy::from_json(&json!({ "requireAuth": ["mutation", "mutation", "subscription"] })).unwrap();
    assert_eq!(policy.require_auth, ["mutation", "subscription"]);
}
