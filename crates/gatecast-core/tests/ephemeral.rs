//! Ephemeral messages (docs/REPLAY.md), held to
//! `packages/gatecast/test/fixtures/ephemeral.json` (TypeScript's
//! `test/ephemeral.test.ts` reads the same file).

use gatecast_core::json::{parse, Value};
use gatecast_core::replay::is_ephemeral;

#[test]
fn is_ephemeral_follows_the_fixture() {
    let fixture = parse(include_str!("../../../packages/gatecast/test/fixtures/ephemeral.json")).unwrap();
    let Some(Value::Array(cases)) = fixture.as_object().and_then(|f| f.get("cases")).cloned() else { panic!("cases") };
    assert!(!cases.is_empty());
    for case in cases {
        let case = case.as_object().expect("a case");
        let Some(Value::Object(message)) = case.get("message").cloned() else { panic!("message") };
        let expected = matches!(case.get("ephemeral"), Some(Value::Bool(true)));
        assert_eq!(is_ephemeral(&message), expected, "{}", Value::Object(message.clone()).to_string());
    }
}
