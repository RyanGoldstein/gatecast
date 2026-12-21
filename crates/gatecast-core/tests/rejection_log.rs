//! The rejection line, held to `packages/gatecast/test/fixtures/rejection-log.json`
//! (TypeScript: `test/rejection-log.test.ts`): the codes, the line byte for
//! byte, which refusal several methods report, and the reason each verifier
//! gives for every jose-minted fixture token.

use gatecast_core::oidc::{self, OidcPolicy, SignedPolicy};
use gatecast_core::rejection_log::{line, prefer, Kind, Reason, Refusal, Rejection};
use serde_json::Value;

const FIXTURE: &str = include_str!("../../../packages/gatecast/test/fixtures/rejection-log.json");
const OIDC: &str = include_str!("fixtures/oidc.json");
const SIGNED: &str = include_str!("fixtures/signed.json");

fn fixture() -> Value {
    serde_json::from_str(FIXTURE).unwrap()
}

fn kind(name: &str) -> Kind {
    match name {
        "http" => Kind::Http,
        "sse" => Kind::Sse,
        "ws" => Kind::Ws,
        "message" => Kind::Message,
        other => panic!("kind {other}"),
    }
}

fn refusal(v: &Value) -> Refusal {
    Refusal {
        reason: Reason::parse(v["reason"].as_str().unwrap()).unwrap(),
        expired_seconds_ago: v.get("expiredSecondsAgo").and_then(Value::as_u64),
    }
}

/// A verdict as the fixture writes it: null, a code, or `{ reason, expiredSecondsAgo }`.
fn verdict(result: Result<(), Refusal>) -> Value {
    match result {
        Ok(()) => Value::Null,
        Err(Refusal { reason, expired_seconds_ago: None }) => Value::String(reason.as_str().into()),
        Err(Refusal { reason, expired_seconds_ago: Some(ago) }) => {
            serde_json::json!({ "reason": reason.as_str(), "expiredSecondsAgo": ago })
        }
    }
}

fn refused(rejection: &oidc::Rejection, token: &str, now: u64) -> Refusal {
    let reason = rejection.reason();
    let expired_seconds_ago = (reason == Reason::TokenExpired).then(|| oidc::seconds_since_exp(token, now)).flatten();
    Refusal { reason, expired_seconds_ago }
}

#[test]
fn the_codes_are_typescripts_in_order() {
    let codes: Vec<&str> = Reason::ALL.iter().map(|r| r.as_str()).collect();
    let expected: Vec<String> = fixture()["reasons"].as_array().unwrap().iter().map(|v| v.as_str().unwrap().to_string()).collect();
    assert_eq!(codes, expected);
}

#[test]
fn the_line_is_typescripts_byte_for_byte() {
    for case in fixture()["lines"].as_array().unwrap() {
        let r = &case["rejection"];
        let got = line(&Rejection {
            prefix: r["prefix"].as_str().unwrap(),
            status: r["status"].as_u64().unwrap() as u16,
            reason: Reason::parse(r["reason"].as_str().unwrap()).unwrap(),
            kind: kind(r["kind"].as_str().unwrap()),
            method: r["method"].as_str().unwrap(),
            path: r["path"].as_str().unwrap(),
            route: r.get("route").and_then(Value::as_str),
            expired_seconds_ago: r.get("expiredSecondsAgo").and_then(Value::as_u64),
        });
        assert_eq!(got, case["line"].as_str().unwrap());
        assert!(!got.contains('?'), "{got}");
    }
}

#[test]
fn several_refusals_report_the_one_typescript_reports() {
    for case in fixture()["prefer"].as_array().unwrap() {
        let current = (!case["current"].is_null()).then(|| refusal(&case["current"]));
        assert_eq!(prefer(current, refusal(&case["next"])), refusal(&case["expect"]), "{case}");
    }
}

#[test]
fn oidc_tokens_are_refused_for_the_reason_jose_gives() {
    let f = fixture();
    let o: Value = serde_json::from_str(OIDC).unwrap();
    let now = o["now"].as_u64().unwrap();
    let jwks = serde_json::json!({ "keys": [o["rs256Jwk"].clone(), o["es256Jwk"].clone()] }).to_string();
    let mut checked = 0;
    for (label, options) in f["oidcPolicies"].as_object().unwrap() {
        let policy = OidcPolicy {
            issuer: options.get("issuer").and_then(Value::as_str).map(str::to_string),
            audience: options.get("audience").and_then(Value::as_str).map(str::to_string),
            leeway_secs: 60,
            ..OidcPolicy::default()
        };
        for (name, token) in o["tokens"].as_object().unwrap() {
            let token = token.as_str().unwrap();
            let got = verdict(oidc::verify(token, &jwks, &policy, now).map(|_| ()).map_err(|r| refused(&r, token, now)));
            let expected = &f["oidc"][label][name];
            // A recorded difference names each runtime's reason.
            let expected = expected.get("rust").unwrap_or(expected);
            assert_eq!(&got, expected, "{label}/{name}");
            checked += 1;
        }
    }
    assert!(checked > 40, "the sweep is not vacuous");
}

#[test]
fn signed_tokens_are_refused_for_the_reason_typescript_gives() {
    let f = fixture();
    let s: Value = serde_json::from_str(SIGNED).unwrap();
    let now = s["now"].as_u64().unwrap();
    let jwks = s["jwks"].to_string();
    let policy = SignedPolicy {
        audience: s["policy"]["audience"].as_str().unwrap().to_string(),
        max_lifetime_secs: s["policy"]["maxLifetimeSec"].as_u64().unwrap(),
        leeway_secs: s["policy"]["leewaySec"].as_u64().unwrap(),
        user_claim: None,
    };
    for (name, token) in s["tokens"].as_object().unwrap() {
        let token = token.as_str().unwrap();
        let got = verdict(oidc::verify_signed_any(token, &jwks, &policy, now).map(|_| ()).map_err(|r| refused(&r, token, now)));
        assert_eq!(got, f["signed"][name], "{name}");
    }
}
