//! Peer-mesh candidate policies, held to
//! `packages/gatecast/test/fixtures/peer-mesh-candidates.json` (TypeScript's
//! `test/peer-mesh-candidates.test.ts` reads the same file).

use gatecast_core::json::{parse, Value};
use gatecast_core::peer_mesh::{candidate_allowed, is_private_address, signal_within_candidates, CandidatePolicy};

const POLICIES: [CandidatePolicy; 4] = [CandidatePolicy::All, CandidatePolicy::Lan, CandidatePolicy::Private, CandidatePolicy::None];

fn fixture() -> gatecast_core::json::Map {
    parse(include_str!("../../../packages/gatecast/test/fixtures/peer-mesh-candidates.json")).unwrap().as_object().unwrap().clone()
}

fn list(name: &str) -> Vec<gatecast_core::json::Map> {
    match fixture().get(name) {
        Some(Value::Array(items)) => items.iter().map(|i| i.as_object().unwrap().clone()).collect(),
        _ => panic!("{name}"),
    }
}

fn string(map: &gatecast_core::json::Map, key: &str) -> String {
    match map.get(key) {
        Some(Value::String(s)) => s.clone(),
        _ => panic!("{key}"),
    }
}

fn allowed(case: &gatecast_core::json::Map, policy: CandidatePolicy) -> bool {
    matches!(case.get("allowed").and_then(Value::as_object).and_then(|a| a.get(policy.as_str())), Some(Value::Bool(true)))
}

#[test]
fn private_addresses_follow_the_fixture() {
    for case in list("addresses") {
        let address = string(&case, "address");
        assert_eq!(is_private_address(&address), matches!(case.get("private"), Some(Value::Bool(true))), "{address}");
    }
}

#[test]
fn candidates_follow_the_fixture() {
    let cases = list("candidates");
    assert!(cases.len() > 10);
    for case in cases {
        let candidate = string(&case, "candidate");
        for policy in POLICIES {
            assert_eq!(candidate_allowed(policy, &candidate), allowed(&case, policy), "{policy:?} {candidate}");
        }
    }
}

#[test]
fn signals_follow_the_fixture() {
    for case in list("signals") {
        let signal_type = string(&case, "type");
        for policy in POLICIES {
            assert_eq!(
                signal_within_candidates(policy, &signal_type, case.get("data")),
                allowed(&case, policy),
                "{policy:?} {}",
                case.get("data").map(Value::to_string).unwrap_or_default()
            );
        }
    }
}

#[test]
fn policies_parse_by_name() {
    for policy in POLICIES {
        assert_eq!(CandidatePolicy::parse(policy.as_str()), Some(policy));
    }
    assert_eq!(CandidatePolicy::parse("LAN"), None);
}
