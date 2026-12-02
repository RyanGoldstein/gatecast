//! Rate-limit core against the shared corpus
//! `packages/gatecast/test/fixtures/rate-limit.json` (TypeScript:
//! `test/rate-limit-core.test.ts`).

use gatecast_core::rate_limit::{decide, key_for, parse_rate, retry_after_secs, Caller, Decision, KeyKind};

const CORPUS: &str = include_str!("../../../packages/gatecast/test/fixtures/rate-limit.json");

fn corpus() -> serde_json::Value {
    serde_json::from_str(CORPUS).unwrap()
}

#[test]
fn rates() {
    for case in corpus()["rates"].as_array().unwrap() {
        let got = parse_rate(case["rate"].as_str().unwrap()).ok();
        assert_eq!(got, case["intervalUs"].as_u64(), "{}", case["rate"]);
    }
}

#[test]
fn gcra_sequences() {
    for seq in corpus()["sequences"].as_array().unwrap() {
        let (interval, burst) = (seq["intervalUs"].as_u64().unwrap(), seq["burst"].as_u64().unwrap() as u32);
        let mut tat = None;
        for (i, event) in seq["events"].as_array().unwrap().iter().enumerate() {
            let got = decide(tat, event["t"].as_u64().unwrap(), interval, burst);
            match got {
                Decision::Allow { tat: next } => {
                    assert!(event["allow"].as_bool().unwrap(), "{} #{i}: allowed, expected refused", seq["name"]);
                    assert_eq!(Some(next), event["tat"].as_u64(), "{} #{i}", seq["name"]);
                    tat = Some(next);
                }
                Decision::Refuse { retry_after_us } => {
                    assert!(!event["allow"].as_bool().unwrap(), "{} #{i}: refused, expected allowed", seq["name"]);
                    assert_eq!(Some(retry_after_us), event["retryAfterUs"].as_u64(), "{} #{i}", seq["name"]);
                    assert_eq!(Some(retry_after_secs(retry_after_us)), event["retryAfterSecs"].as_u64());
                }
            }
        }
    }
}

#[test]
fn keys() {
    for case in corpus()["keys"].as_array().unwrap() {
        let kind = KeyKind::parse(case["kind"].as_str().unwrap()).unwrap();
        let headers = case["headers"].clone();
        let header = move |name: &str| headers.get(name).and_then(|v| v.as_str()).map(str::to_string);
        let caller = Caller { address: case["address"].as_str(), user: case["user"].as_str(), route: case["route"].as_str().unwrap(), header: &header };
        assert_eq!(key_for(&kind, &caller).as_deref(), case["expected"].as_str(), "{case}");
    }
    for bad in corpus()["badKinds"].as_array().unwrap() {
        assert!(KeyKind::parse(bad.as_str().unwrap()).is_none(), "{bad}");
    }
}
