//! The CORS decisions against the shared corpus
//! `packages/gatecast/test/fixtures/cors.json` (TypeScript: `test/cors-core.test.ts`).

use gatecast_core::cors::{check_hostnames, origin_allowed, preflight_headers, response_headers, CorsPolicy};

const CORPUS: &str = include_str!("../../../packages/gatecast/test/fixtures/cors.json");

fn strings(v: &serde_json::Value) -> Vec<String> {
    v.as_array().unwrap().iter().map(|s| s.as_str().unwrap().to_string()).collect()
}

fn pairs(v: &serde_json::Value) -> Vec<(String, String)> {
    v.as_array().unwrap().iter().map(|p| (p[0].as_str().unwrap().to_string(), p[1].as_str().unwrap().to_string())).collect()
}

fn owned(headers: Vec<(&'static str, String)>) -> Vec<(String, String)> {
    headers.into_iter().map(|(k, v)| (k.to_string(), v)).collect()
}

#[test]
fn the_shared_corpus() {
    let corpus: serde_json::Value = serde_json::from_str(CORPUS).unwrap();
    for case in corpus["originAllowed"].as_array().unwrap() {
        assert_eq!(origin_allowed(case["origin"].as_str().unwrap(), &strings(&case["hostnames"])), case["expected"].as_bool().unwrap(), "{case}");
    }
    for hosts in corpus["checkHostnames"]["valid"].as_array().unwrap() {
        assert!(check_hostnames(&strings(hosts)).is_ok(), "{hosts}");
    }
    for hosts in corpus["checkHostnames"]["invalid"].as_array().unwrap() {
        assert!(check_hostnames(&strings(hosts)).is_err(), "{hosts}");
    }
    for case in corpus["preflight"].as_array().unwrap() {
        let policy = CorsPolicy::from_json(&case["policy"]).unwrap();
        assert_eq!(owned(preflight_headers(&policy, case["origin"].as_str().unwrap(), case["requested"].as_str())), pairs(&case["expected"]), "{case}");
    }
    for case in corpus["response"].as_array().unwrap() {
        let policy = CorsPolicy::from_json(&case["policy"]).unwrap();
        assert_eq!(owned(response_headers(&policy, case["origin"].as_str().unwrap())), pairs(&case["expected"]), "{case}");
    }
}
