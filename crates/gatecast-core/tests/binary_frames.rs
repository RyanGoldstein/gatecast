//! `gatecast.binary.v1` frames against the shared corpus
//! (`packages/gatecast/test/fixtures/binary-frames.json`), which TypeScript's
//! `test/binary-frames.test.ts` runs too: every `expect` byte for byte.
use gatecast_core::binary_frame::{binary_to_message, decode_binary_frame, encode_binary_frame, message_to_binary};
use gatecast_core::json::{self, Map, Value};

const CORPUS: &str = include_str!("../../../packages/gatecast/test/fixtures/binary-frames.json");

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn bytes(text: &str) -> Vec<u8> {
    (0..text.len()).step_by(2).map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap()).collect()
}

fn object(v: &Value) -> Map {
    v.as_object().expect("object").clone()
}

fn string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => panic!("not a string: {other:?}"),
    }
}

/// The result, as JSON text in the corpus's key order.
fn run(fun: &str, a: &[Value]) -> String {
    let wrap = |key: &str, value: Value| {
        let mut m = Map::new();
        m.insert(key.into(), value);
        json::stringify_js(&Value::Object(m))
    };
    match fun {
        "encode" => json::stringify_js(&Value::String(hex(&encode_binary_frame(&object(&a[0]), &bytes(&string(&a[1])))))),
        "decode" => match decode_binary_frame(&bytes(&string(&a[0]))) {
            Ok((header, payload)) => {
                let mut m = Map::new();
                m.insert("header".into(), Value::Object(header));
                m.insert("payload".into(), Value::String(hex(payload)));
                json::stringify_js(&Value::Object(m))
            }
            Err(why) => wrap("error", Value::String(why.into())),
        },
        "toMessage" => match binary_to_message(&object(&a[0]), &bytes(&string(&a[1]))) {
            Ok(message) => wrap("message", Value::Object(message)),
            Err(why) => wrap("error", Value::String(why)),
        },
        "toBinary" => json::stringify_js(&Value::String(hex(&message_to_binary(&object(&a[0]))))),
        other => panic!("unknown fn {other}"),
    }
}

#[test]
fn every_case_in_the_shared_corpus() {
    let corpus = json::parse(CORPUS).expect("corpus");
    let Some(Value::Array(cases)) = corpus.as_object().and_then(|o| o.get("cases")).cloned() else { panic!("cases") };
    let mut failures = Vec::new();
    for (i, case) in cases.iter().enumerate() {
        let case = case.as_object().unwrap();
        let fun = string(case.get("fn").unwrap());
        let Some(Value::Array(args)) = case.get("args") else { panic!("args") };
        let got = run(&fun, args);
        let want = json::stringify_js(case.get("expect").expect("expect"));
        if got != want {
            failures.push(format!("{i} {fun}\n   want {want}\n    got {got}"));
        }
    }
    assert!(failures.is_empty(), "{} of {} differ from TypeScript:\n{}", failures.len(), cases.len(), failures.join("\n"));
}

#[test]
fn base64_decode_is_strict_as_typescript() {
    use gatecast_core::base64::{decode, encode};
    for input in [&b""[..], b"f", b"fo", b"foo", b"foob", b"\x00\xff\x10"] {
        assert_eq!(decode(&encode(input)).as_deref(), Some(input));
    }
    for bad in ["A", "A===", "AB=C", "AB!=", "not base64!"] {
        assert_eq!(decode(bad), None, "{bad}");
    }
}
