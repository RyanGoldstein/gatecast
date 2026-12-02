//! The client's address from trusted proxies' forwarding headers — the shared
//! corpus `packages/gatecast/test/fixtures/client-address.json`, which
//! TypeScript's `test/client-address.test.ts` holds to as well.

use gatecast_core::client_address::{check_trusted_proxies, client_address, ClientHeader};
use gatecast_core::net::expand_rules;

const CORPUS: &str = include_str!("../../../packages/gatecast/test/fixtures/client-address.json");

fn strings(value: &serde_json::Value) -> Vec<String> {
    value.as_array().unwrap().iter().map(|v| v.as_str().unwrap().to_string()).collect()
}

#[test]
fn the_shared_corpus() {
    let corpus: serde_json::Value = serde_json::from_str(CORPUS).unwrap();
    let cases = corpus["cases"].as_array().unwrap();
    assert!(cases.len() >= 20);
    let mut failures = Vec::new();
    for case in cases {
        let header = ClientHeader::parse(case["header"].as_str().unwrap()).unwrap();
        let values = strings(&case["values"]);
        let values: Vec<&str> = values.iter().map(String::as_str).collect();
        let got = client_address(case["peer"].as_str(), &expand_rules(&strings(&case["trusted"])), header, &values);
        if got.as_deref() != case["expected"].as_str() {
            failures.push(format!("{}: got {got:?}, expected {}", case["name"], case["expected"]));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[test]
fn check_trusted_proxies_as_the_corpus() {
    let corpus: serde_json::Value = serde_json::from_str(CORPUS).unwrap();
    for rules in corpus["checkTrustedProxies"]["valid"].as_array().unwrap() {
        assert!(check_trusted_proxies(&strings(rules)).is_ok(), "{rules}");
    }
    for rules in corpus["checkTrustedProxies"]["invalid"].as_array().unwrap() {
        assert!(check_trusted_proxies(&strings(rules)).is_err(), "{rules}");
    }
}
