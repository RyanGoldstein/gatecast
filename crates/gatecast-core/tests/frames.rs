//! gatecast's own frames (docs/LEADERSHIP.md "The wire"): the field only the
//! gateway sets, held to `packages/gatecast/test/fixtures/frames.json`
//! (TypeScript's `test/frames.test.ts` reads the same file).
#![allow(non_snake_case)]

use gatecast_core::frames::{content_message, content_push, gatecast_frame, parse_mid, publish_mid, signal_frame, stamp_mid, GATECAST_FRAME};
use gatecast_core::json::{parse, stringify_js, Map, Value};

fn fixture() -> Map {
    parse(include_str!("../../../packages/gatecast/test/fixtures/frames.json")).unwrap().as_object().unwrap().clone()
}

fn cases(name: &str) -> Vec<Map> {
    match fixture().get(name) {
        Some(Value::Array(items)) => items.iter().map(|v| v.as_object().unwrap().clone()).collect(),
        _ => panic!("{name}"),
    }
}

fn text<'a>(case: &'a Map, key: &str) -> &'a str {
    match case.get(key) {
        Some(Value::String(s)) => s,
        other => panic!("{key}: {other:?}"),
    }
}

fn object(case: &Map, key: &str) -> Map {
    case.get(key).and_then(Value::as_object).unwrap_or_else(|| panic!("{key}")).clone()
}

#[test]
fn the_field_is_named_as_the_fixture_names_it() {
    assert_eq!(fixture().get("field"), Some(&Value::String(GATECAST_FRAME.to_string())));
    assert_eq!(GATECAST_FRAME, "$gatecast");
}

#[test]
fn a_gateway_frame_carries_the_field_LAST() {
    let all = cases("frames");
    assert!(all.len() >= 4);
    for case in all {
        let made = gatecast_frame(object(&case, "frame"));
        assert_eq!(made, text(&case, "text"));
        let parsed = parse(&made).unwrap();
        assert_eq!(parsed.as_object().unwrap().keys().last().map(String::as_str), Some(GATECAST_FRAME), "{made}");
    }
}

#[test]
fn a_published_message_loses_the_field_at_its_top_level_only() {
    let all = cases("messages");
    assert!(all.len() >= 6);
    for case in all {
        let message = object(&case, "message");
        let got = stringify_js(&Value::Object(content_message(message.clone())));
        assert_eq!(got, stringify_js(&Value::Object(object(&case, "content"))), "{}", stringify_js(&Value::Object(message)));
    }
}

#[test]
fn a_message_id_is_read_and_kept_only_by_its_own_connection() {
    let all = cases("mids");
    assert!(all.len() >= 20);
    for case in all {
        let mid = case.get("mid").cloned().unwrap_or(Value::Null);
        let connection = text(&case, "connectionId");
        let want = match case.get("parsed") {
            Some(Value::Object(p)) => Some((text(p, "sender").to_string(), match p.get("seq") { Some(Value::Number(n)) => n.parse::<u64>().unwrap(), other => panic!("{other:?}") })),
            _ => None,
        };
        assert_eq!(parse_mid(&mid).map(|(s, n)| (s.to_string(), n)), want, "{}", stringify_js(&mid));
        let kept = match case.get("kept") { Some(Value::String(s)) => Some(s.as_str()), _ => None };
        assert_eq!(publish_mid(&mid, connection), kept, "{}", stringify_js(&mid));
    }
}

#[test]
fn a_publish_keeps_its_own_mid_last() {
    let all = cases("stamped");
    assert!(all.len() >= 4);
    for case in all {
        let got = stamp_mid(object(&case, "message"), text(&case, "connectionId"));
        assert_eq!(stringify_js(&Value::Object(got)), stringify_js(&Value::Object(object(&case, "stamped"))));
    }
}

#[test]
fn a_pushed_body_loses_the_field_at_its_top_level_only() {
    let all = cases("pushes");
    assert!(all.len() >= 20);
    for case in all {
        let input = text(&case, "text");
        // Rust cannot hold a lone surrogate: that body goes as one it cannot parse (PARITY.md).
        let want = case.get("rustPushed").map(|_| text(&case, "rustPushed")).unwrap_or_else(|| text(&case, "pushed"));
        let got = content_push(input);
        assert_eq!(got, want, "{input}");
        if let Some(Value::Object(o)) = parse(&got) {
            assert!(!o.contains_key(GATECAST_FRAME), "{got}");
        }
    }
}

#[test]
fn a_body_that_cannot_spell_the_field_is_returned_unparsed_even_when_deep() {
    // Deeper than the reader would take: returned as it is, since it cannot carry the field.
    let deep = format!("{{\"x\": {}{}}}", "[".repeat(5000), "]".repeat(5000));
    assert_eq!(content_push(&deep), deep);
}

#[test]
fn format_for_push_removes_the_field_from_a_JSON_body_and_wraps_any_other() {
    let body = br#"{"topic":"t","action":"leader","leader":null,"$gatecast":true}"#;
    assert_eq!(gatecast_core::rpc::format_for_push(Some("application/json; charset=utf-8"), body), r#"{"topic":"t","action":"leader","leader":null}"#);
    let wrapped = gatecast_core::rpc::format_for_push(Some("text/plain"), body);
    assert_eq!(wrapped, format!(r#"{{"contentType":"text/plain","data":"{}"}}"#, gatecast_core::base64::encode(body)));
}

#[test]
fn the_greeting_says_the_gateway_marks_its_frames() {
    let greeting = fixture().get("greeting").and_then(Value::as_object).unwrap().clone();
    let made = gatecast_core::frames::greeting_frame(text(&greeting, "connectionId"), text(&greeting, "callbackUrl"), text(&greeting, "messageUrl"));
    assert_eq!(made, text(&greeting, "text"));
    assert_eq!(greeting.get("frames"), Some(&Value::Number(gatecast_core::frames::FRAMES_MARKED.to_string())));
}

#[test]
fn revoked_and_expired_are_the_gateways_own() {
    for case in cases("built") {
        let made = match text(&case, "kind") {
            "revoked" => gatecast_core::frames::revoked_frame(text(&case, "topic")),
            "expired" => gatecast_core::frames::expired_frame(),
            other => panic!("{other}"),
        };
        assert_eq!(made, text(&case, "text"));
    }
}

#[test]
fn a_publishers_echo_carries_its_ref_last() {
    let all = cases("echoes");
    assert_eq!(all.len(), 2);
    for case in all {
        let reference = match case.get("ref") {
            Some(Value::String(r)) => Some(r.as_str()),
            _ => None,
        };
        let got = gatecast_core::frames::echo_copy(object(&case, "message"), reference);
        assert_eq!(stringify_js(&Value::Object(got)), stringify_js(&Value::Object(object(&case, "echo"))));
    }
}

#[test]
fn a_signal_is_marked_where_it_is_pushed() {
    assert_eq!(
        gatecast_core::frames::gatecast_text(r#"{"topic":"t","action":"signal","from":"a","data":{"type":"bye"},"$gatecast":false}"#),
        r#"{"topic":"t","action":"signal","from":"a","data":{"type":"bye"},"$gatecast":true}"#
    );
    assert_eq!(gatecast_core::frames::gatecast_text("not json"), "not json");
}

#[test]
fn a_signal_delivered_to_a_callback_is_the_gateways_own() {
    let all = cases("signals");
    assert!(all.len() >= 8);
    for case in all {
        let expected = match case.get("framed") {
            Some(Value::String(s)) => Some(s.clone()),
            _ => None,
        };
        assert_eq!(signal_frame(text(&case, "text")), expected, "{}", text(&case, "text"));
    }
}
