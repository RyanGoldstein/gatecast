//! The frame page and its policy, held to the TypeScript's output:
//! `packages/gatecast/test/fixtures/frame.json` (TypeScript:
//! `test/frame.test.ts`).
#![allow(non_snake_case)]

use gatecast_core::surfaces::{bundle_path, frame_csp, frame_html, frame_origin};

const FIXTURE: &str = include_str!("../../../packages/gatecast/test/fixtures/frame.json");

#[test]
fn the_html_and_csp_are_the_TypeScripts_byte_for_byte() {
    let fixture: serde_json::Value = serde_json::from_str(FIXTURE).unwrap();
    assert_eq!(frame_html(fixture["workerFile"].as_str().unwrap()), fixture["html"].as_str().unwrap());
    for case in fixture["csp"].as_array().unwrap() {
        let origins: Vec<String> = case["origins"].as_array().unwrap().iter().map(|o| o.as_str().unwrap().to_string()).collect();
        assert_eq!(frame_csp(&origins).as_deref(), case["expect"].as_str(), "{origins:?}");
    }
}

#[test]
fn the_frame_is_the_workers_by_path() {
    for path in ["/_/frame.html", "/_/frame", "/_/frame.html?origin=x"] {
        let bundle = bundle_path(path, "/_").unwrap_or_else(|| panic!("{path}"));
        assert!(bundle.frame && bundle.endpoint == "worker" && !bundle.types, "{path}");
    }
    assert!(bundle_path("/_/framed", "/_").is_none());
    assert!(!bundle_path("/_/worker.js", "/_").unwrap().frame);
}

#[test]
fn the_origin_is_read_as_URLSearchParams_reads_it() {
    assert_eq!(frame_origin("/_/frame.html?origin=https%3A%2F%2Fapp.example.com").as_deref(), Some("https://app.example.com"));
    assert_eq!(frame_origin("/_/frame.html?x=1&origin=https://a.example").as_deref(), Some("https://a.example"));
    assert_eq!(frame_origin("/_/frame.html"), None);
}
