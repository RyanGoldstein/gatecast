//! Presence's pure rules, held to `packages/gatecast/test/fixtures/presence.json`
//! (TypeScript's `test/presence-rules.test.ts` reads the same file).

use gatecast_core::json::{parse, stringify_js, Map, Value};
use gatecast_core::presence::{
    presence_change_frame, presence_changes, presence_data_error, presence_list_frame, presence_member_from_wire, presence_rule_for, presence_rules, sort_presence,
    PresenceData, PresenceMember, PresenceRule,
};

fn fixture() -> Map {
    parse(include_str!("../../../packages/gatecast/test/fixtures/presence.json")).unwrap().as_object().unwrap().clone()
}

fn list(f: &Map, name: &str) -> Vec<Value> {
    match f.get(name) {
        Some(Value::Array(items)) => items.clone(),
        _ => panic!("{name}"),
    }
}

fn get<'a>(v: &'a Value, key: &str) -> Option<&'a Value> {
    v.as_object().and_then(|o| o.get(key))
}

fn rule_json(rule: &PresenceRule) -> String {
    format!(
        r#"{{"pattern":{},"maxDataBytes":{},"data":"{}"}}"#,
        Value::String(rule.pattern.clone()).to_string(),
        rule.max_data_bytes,
        if rule.data == PresenceData::All { "all" } else { "writers" }
    )
}

fn members(v: Option<&Value>) -> Vec<PresenceMember> {
    match v {
        Some(Value::Array(items)) => items.iter().map(|m| presence_member_from_wire(m).expect("a member")).collect(),
        _ => panic!("members"),
    }
}

#[test]
fn the_route_option_follows_the_fixture() {
    for case in list(&fixture(), "options") {
        let option = get(&case, "presence");
        let got = presence_rules(option);
        match get(&case, "error") {
            Some(Value::String(error)) => assert_eq!(got.as_ref().err(), Some(error), "{}", option.map(Value::to_string).unwrap_or_default()),
            _ => {
                let rules = got.unwrap_or_else(|e| panic!("{e}"));
                let want = get(&case, "rules").map(stringify_js).unwrap();
                assert_eq!(format!("[{}]", rules.iter().map(rule_json).collect::<Vec<_>>().join(",")), want);
            }
        }
    }
}

#[test]
fn the_rule_for_a_topic_and_data_errors_follow_the_fixture() {
    let f = fixture();
    let rules = presence_rules(Some(&parse(r#"{"topics":{"doc.*":{"maxDataBytes":16},"chat.**":{"data":"all"}}}"#).unwrap())).unwrap();
    for case in list(&f, "ruleFor") {
        let Some(Value::String(topic)) = get(&case, "topic") else { panic!() };
        let want = match get(&case, "pattern") {
            Some(Value::String(p)) => Some(p.clone()),
            _ => None,
        };
        assert_eq!(presence_rule_for(&rules, topic).map(|r| r.pattern.clone()), want, "{topic}");
    }
    for case in list(&f, "dataErrors") {
        let max = match get(&case, "maxBytes") {
            Some(Value::Number(n)) => n.parse::<usize>().unwrap(),
            _ => panic!(),
        };
        let want = match get(&case, "error") {
            Some(Value::String(e)) => Some(e.as_str()),
            _ => None,
        };
        assert_eq!(presence_data_error(get(&case, "data"), max), want, "{}", stringify_js(&case));
    }
    assert_eq!(presence_data_error(None, 16), Some("invalid"));
}

#[test]
fn changes_and_frames_follow_the_fixture() {
    let f = fixture();
    for case in list(&f, "changes") {
        let (before, after) = (members(get(&case, "before")), members(get(&case, "after")));
        let changes = presence_changes(&before, &after);
        let want = get(&case, "changes").unwrap();
        let ids = |v: Option<&Value>| match v {
            Some(Value::Array(items)) => items.iter().map(|m| match m {
                Value::String(s) => s.clone(),
                other => match get(other, "connectionId") { Some(Value::String(s)) => s.clone(), _ => panic!() },
            }).collect::<Vec<_>>(),
            _ => panic!(),
        };
        assert_eq!(changes.join.iter().map(|m| m.connection_id.clone()).collect::<Vec<_>>(), ids(get(want, "join")));
        assert_eq!(changes.update.iter().map(|m| m.connection_id.clone()).collect::<Vec<_>>(), ids(get(want, "update")));
        assert_eq!(changes.leave, ids(get(want, "leave")));
        let frame = match get(&case, "frame") {
            Some(Value::String(s)) => Some(s.clone()),
            _ => None,
        };
        assert_eq!(presence_change_frame("doc.1", &changes), frame, "{}", stringify_js(&case));
    }
    for case in list(&f, "lists") {
        let Some(Value::String(frame)) = get(&case, "frame") else { panic!() };
        assert_eq!(&presence_list_frame("doc.1", &members(get(&case, "members"))), frame);
    }
    let sorted = f.get("sorted").unwrap();
    let mut m = members(get(sorted, "members"));
    sort_presence(&mut m);
    let want: Vec<String> = match get(sorted, "sorted") {
        Some(Value::Array(items)) => items.iter().map(|v| match v { Value::String(s) => s.clone(), _ => panic!() }).collect(),
        _ => panic!(),
    };
    assert_eq!(m.iter().map(|x| x.connection_id.clone()).collect::<Vec<_>>(), want);
    for case in list(&f, "fromWire") {
        let got = presence_member_from_wire(get(&case, "value").unwrap()).map(|m| stringify_js(&m.to_value()));
        let want = match get(&case, "member") {
            Some(Value::Null) | None => None,
            Some(v) => Some(stringify_js(v)),
        };
        assert_eq!(got, want, "{}", stringify_js(&case));
    }
}
