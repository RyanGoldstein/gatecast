//! `logUpstream`, held to `packages/gatecast/test/fixtures/upstream-log.json`
//! (TypeScript: `test/upstream-log.test.ts`, which generated it).

use gatecast_core::upstream_log::{line, Capture, UpstreamLog};
use serde_json::Value;

const FIXTURE: &str = include_str!("../../../packages/gatecast/test/fixtures/upstream-log.json");

fn pairs(headers: &Value) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for (name, value) in headers.as_object().unwrap() {
        match value {
            Value::String(s) => out.push((name.clone(), s.clone())),
            Value::Array(list) => out.extend(list.iter().map(|v| (name.clone(), v.as_str().unwrap().to_string()))),
            _ => panic!("header {name}"),
        }
    }
    out
}

#[test]
fn the_option_is_checked_as_typescript_checks_it() {
    let fixture: Value = serde_json::from_str(FIXTURE).unwrap();
    let probe: Vec<u16> = fixture["probe"].as_array().unwrap().iter().map(|v| v.as_u64().unwrap() as u16).collect();
    for case in fixture["compile"].as_array().unwrap() {
        let compiled = UpstreamLog::from_json(&case["option"]);
        match case.get("error") {
            Some(Value::String(why)) => assert_eq!(compiled.err().as_deref(), Some(why.as_str()), "{}", case["option"]),
            _ => {
                let log = compiled.unwrap_or_else(|why| panic!("{}: {why}", case["option"]));
                let logs: Vec<u64> = probe.iter().filter(|s| log.logs(**s)).map(|s| u64::from(*s)).collect();
                let expected: Vec<u64> = case["logs"].as_array().unwrap().iter().map(|v| v.as_u64().unwrap()).collect();
                assert_eq!(logs, expected, "{}", case["option"]);
                assert_eq!(log.body_bytes as u64, case["bodyBytes"].as_u64().unwrap(), "{}", case["option"]);
            }
        }
    }
}

#[test]
fn the_line_is_typescripts_byte_for_byte() {
    let fixture: Value = serde_json::from_str(FIXTURE).unwrap();
    for case in fixture["lines"].as_array().unwrap() {
        let c = &case["capture"];
        let body: Vec<u8> = c["bodyBytes"].as_array().unwrap().iter().map(|v| v.as_u64().unwrap() as u8).collect();
        let request = pairs(&c["requestHeaders"]);
        let response = pairs(&c["responseHeaders"]);
        let got = line(&Capture {
            prefix: c["prefix"].as_str().unwrap(),
            at: c["at"].as_u64().unwrap(),
            route: c["route"].as_str().unwrap(),
            method: c["method"].as_str().unwrap(),
            path: c["path"].as_str().unwrap(),
            status: c["status"].as_u64().unwrap() as u16,
            upstream: c.get("upstream").and_then(Value::as_str),
            request_headers: &request,
            response_headers: &response,
            body: &body,
            body_length: c["bodyLength"].as_u64().unwrap(),
        });
        assert_eq!(got, case["line"].as_str().unwrap(), "{}", case["name"]);
    }
}
