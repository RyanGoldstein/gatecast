//! The session-handoff core against the shared corpus
//! (`packages/gatecast/test/fixtures/session.json`), which TypeScript's
//! `test/session-core.test.ts` runs too. Tokens are signed with a fixed
//! Ed25519 seed: deterministic, so they must match TypeScript's byte for byte.
use gatecast_core::session::{self, Route};
use serde_json::{json, Value};

const CORPUS: &str = include_str!("../../../packages/gatecast/test/fixtures/session.json");

fn strings(v: &Value) -> Vec<String> {
    v.as_array().expect("list").iter().map(|s| s.as_str().expect("string").to_string()).collect()
}

fn opt(v: &Value) -> Value {
    v.clone()
}

fn run(fun: &str, a: &[Value]) -> Value {
    let s = |i: usize| a[i].as_str().expect("string").to_string();
    match fun {
        "hostMatches" => json!(session::host_matches(&s(0), &s(1))),
        "route" => match session::route(&s(0), &s(1), &strings(&a[2]), &strings(&a[3])) {
            Route::Mint => json!({ "kind": "mint" }),
            Route::Accept => json!({ "kind": "accept" }),
            Route::Clear => json!({ "kind": "clear" }),
            Route::Preflight => json!({ "kind": "preflight" }),
            Route::NotServed => json!({ "kind": "not-served" }),
            Route::MethodNotAllowed(allow) => json!({ "kind": "method-not-allowed", "allow": allow }),
        },
        "originAllowed" => json!(session::origin_allowed(a[0].as_str(), &strings(&a[1]))),
        "cors" => json!(session::cors_headers(a[0].as_str(), a[1].as_bool().expect("bool"))
            .into_iter()
            .map(|(k, v)| json!([k, v]))
            .collect::<Vec<_>>()),
        "token" => {
            let input = session::signing_input(a[0].as_str(), &strings(&a[1]), &s(2), a[3].as_u64().expect("iat"), a[4].as_u64().expect("exp"));
            let seed: Vec<u8> = (0..32).map(|i| u8::from_str_radix(&s(5)[2 * i..2 * i + 2], 16).expect("hex")).collect();
            let key = ring::signature::Ed25519KeyPair::from_seed_unchecked(&seed).expect("seed");
            let token = session::assemble(&input, key.sign(input.as_bytes()).as_ref());
            json!({ "signingInput": input, "token": token })
        }
        "mintBody" => json!(session::mint_body(&s(0), a[1].as_u64().expect("exp"))),
        "setCookie" => json!(session::set_cookie(&s(0), &s(1), a[2].as_u64().expect("age"))),
        "clearCookie" => json!(session::clear_cookie(&s(0))),
        "tokenFromBody" => opt(&json!(session::token_from_body(s(0).as_bytes()))),
        "cookieValue" => json!(session::cookie_value(&s(0), &s(1))),
        "stripCookie" => json!(session::strip_cookie(&s(0), &s(1))),
        other => panic!("unknown fn {other}"),
    }
}

#[test]
fn every_case_in_the_shared_corpus() {
    let corpus: Value = serde_json::from_str(CORPUS).expect("corpus");
    let cases = corpus["cases"].as_array().expect("cases");
    let mut failures = Vec::new();
    for (i, case) in cases.iter().enumerate() {
        let got = run(case["fn"].as_str().expect("fn"), case["args"].as_array().expect("args"));
        if got != case["expect"] {
            failures.push(format!("{i} {}\n   want {}\n    got {}", case["fn"], case["expect"], got));
        }
    }
    assert!(failures.is_empty(), "{} of {} differ from TypeScript:\n{}", failures.len(), cases.len(), failures.join("\n"));
}
