//! The transcoding golden corpus (`packages/gatecast/test/fixtures/transcode-golden/`):
//! inputs and the exact bytes expected for them, checked in. This engine must
//! reproduce every expectation on its own; the TypeScript twin is
//! `packages/gatecast/test/transcode-golden.test.ts`. A change that moved both
//! engines at once fails in both — regenerate with
//! `scripts/gen-transcode-golden.mjs` only for an intended wire change.

use gatecast_codec::openapi::{compile_openapi, CompileOptions};
use gatecast_codec::transcode::Transcoder;
use serde_json::{Map, Value};

const SPEC: &str = include_str!("../../../packages/gatecast/test/fixtures/transcode-golden/spec.json");
const CORPUS: &str = include_str!("../../../packages/gatecast/test/fixtures/transcode-golden/corpus.json");

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len()).step_by(2).map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap()).collect()
}

fn setup() -> (Transcoder, Value) {
    let corpus: Value = serde_json::from_str(CORPUS).unwrap();
    let options = CompileOptions {
        package_name: corpus["options"]["packageName"].as_str().map(str::to_string),
        service_name: corpus["options"]["serviceName"].as_str().map(str::to_string),
        strict: false,
    };
    let compiled = compile_openapi(SPEC, &options).unwrap();
    assert!(compiled.ok, "{:?}", compiled.diagnostics);
    (Transcoder::from(&compiled.descriptor_set, &compiled.http_rules).unwrap(), corpus)
}

fn cases<'a>(corpus: &'a Value, key: &str) -> &'a Vec<Value> {
    let list = corpus[key].as_array().unwrap();
    assert!(!list.is_empty(), "{key} has cases");
    list
}

#[test]
fn rest_to_grpc() {
    let (t, corpus) = setup();
    for c in cases(&corpus, "restToGrpc") {
        let matched = t.match_route(c["method"].as_str().unwrap(), c["path"].as_str().unwrap()).unwrap().expect("route");
        let query: Map<String, Value> = c["query"].as_object().cloned().unwrap_or_default();
        let (path, frame) = t.rest_to_grpc(&matched, &query, c.get("body")).unwrap();
        assert_eq!(path, c["expect"]["grpcPath"].as_str().unwrap(), "{}", c["name"]);
        assert_eq!(hex(&frame), c["expect"]["frame"].as_str().unwrap(), "{}", c["name"]);
    }
}

#[test]
fn grpc_to_rest_request() {
    let (t, corpus) = setup();
    for c in cases(&corpus, "grpcToRestRequest") {
        let (method, path, body) = t.grpc_to_rest_request(c["rpc"].as_str().unwrap(), &unhex(c["frame"].as_str().unwrap())).unwrap();
        assert_eq!(method, c["expect"]["method"].as_str().unwrap(), "{}", c["name"]);
        assert_eq!(path, c["expect"]["path"].as_str().unwrap(), "{}", c["name"]);
        let body = body.unwrap_or(Value::Null);
        assert_eq!(body, c["expect"]["body"], "{}", c["name"]);
        // Key order too: the body is what a backend receives (Value equality ignores it).
        assert_eq!(body.to_string(), c["expect"]["body"].to_string(), "{}: key order", c["name"]);
    }
}

#[test]
fn rest_to_grpc_response() {
    let (t, corpus) = setup();
    for c in cases(&corpus, "restToGrpcResponse") {
        let frame = t.rest_to_grpc_response(c["rpc"].as_str().unwrap(), &c["json"]).unwrap();
        assert_eq!(hex(&frame), c["expect"]["frame"].as_str().unwrap(), "{}", c["name"]);
    }
}

#[test]
fn grpc_to_rest() {
    let (t, corpus) = setup();
    for c in cases(&corpus, "grpcToRest") {
        let json = t.grpc_to_rest(c["rpc"].as_str().unwrap(), &unhex(c["frame"].as_str().unwrap())).unwrap();
        assert_eq!(json, c["expect"]["json"], "{}", c["name"]);
        assert_eq!(json.to_string(), c["expect"]["json"].to_string(), "{}: key order", c["name"]);
    }
}
