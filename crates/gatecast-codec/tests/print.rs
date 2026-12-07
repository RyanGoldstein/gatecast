//! `.proto` printing against the shared corpus
//! (`packages/gatecast/test/fixtures/proto-print.json`): each descriptor set's
//! files, byte for byte as TypeScript's `descriptorSetToProto` prints them
//! (`packages/gatecast/test/proto-print.test.ts`, which also parses them back).

use base64::Engine;
use gatecast_codec::print::descriptor_set_to_proto;
use serde_json::Value;

const CORPUS: &str = include_str!("../../../packages/gatecast/test/fixtures/proto-print.json");

#[test]
fn prints_the_shared_corpus_byte_for_byte() {
    let corpus: Value = serde_json::from_str(CORPUS).unwrap();
    for case in corpus["cases"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let bytes = base64::engine::general_purpose::STANDARD.decode(case["descriptorSetBase64"].as_str().unwrap()).unwrap();
        let printed = descriptor_set_to_proto(&bytes).unwrap();
        let expected: Vec<(String, String)> = case["files"].as_object().unwrap().iter().map(|(k, v)| (k.clone(), v.as_str().unwrap().to_string())).collect();
        assert_eq!(printed.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(), expected.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(), "{name}: files");
        for ((file, text), (_, want)) in printed.iter().zip(&expected) {
            assert_eq!(text, want, "{name}: {file}");
        }
    }
}

#[test]
fn a_malformed_set_is_an_error_not_a_panic() {
    assert!(descriptor_set_to_proto(&[0x0a, 0xff]).is_err());
}
