//! The browser bundles' paths and hashes against the shared corpus
//! `packages/gatecast/test/fixtures/bundle-paths.json` (TypeScript:
//! `test/versioned-client.test.ts`).

use gatecast_core::surfaces::{bundle_hash, bundle_path, wrap_served, wrap_served_client};

const CORPUS: &str = include_str!("../../../packages/gatecast/test/fixtures/bundle-paths.json");

#[test]
fn the_shared_corpus() {
    let corpus: serde_json::Value = serde_json::from_str(CORPUS).unwrap();
    for case in corpus["cases"].as_array().unwrap() {
        let got = bundle_path(case["path"].as_str().unwrap(), "/_").map(|b| {
            let mut v = serde_json::json!({ "endpoint": b.endpoint, "types": b.types });
            if b.yjs {
                v["yjs"] = serde_json::Value::Bool(true);
            }
            if let Some(hash) = b.hash {
                v["hash"] = serde_json::Value::String(hash);
            }
            v
        });
        assert_eq!(got.unwrap_or(serde_json::Value::Null), case["expect"], "{case}");
    }
}

#[test]
fn bundle_hash_is_typescripts() {
    // TypeScript: bundleHash('abc').
    assert_eq!(bundle_hash(b"abc"), "ba7816bf8f01cfea");
}

#[test]
fn wrap_served_client_names_the_worker_as_typescript_does() {
    // ⚠ The same literals as `wrapServed` in test/client-served.test.ts.
    assert_eq!(wrap_served("X", "/_gc", "/_"), "(function (__gatecastServed) {\nX\n})({\"controlPrefix\":\"/_gc\",\"connectionPath\":\"/_\"});\n");
    assert_eq!(
        wrap_served_client("X", "/_gc", "/_", Some("0123456789abcdef")),
        "(function (__gatecastServed) {\nX\n})({\"controlPrefix\":\"/_gc\",\"connectionPath\":\"/_\",\"workerHash\":\"0123456789abcdef\"});\n"
    );
}
