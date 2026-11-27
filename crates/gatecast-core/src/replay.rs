//! Replay's policy (docs/REPLAY.md): which topics are recorded, and how long.
//! TypeScript's `replayRules` — the storage is `gatecast_proxy::replay`.

use crate::json::Value;

/// How a topic's messages are kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplayLimits {
    pub max_messages: usize,
    pub max_age_ms: u64,
}

/// 1,000 messages or 5 minutes per topic.
pub const DEFAULT_REPLAY_LIMITS: ReplayLimits = ReplayLimits { max_messages: 1000, max_age_ms: 300_000 };

/// A topic pattern and how it is kept (`None`: never recorded).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayRule {
    pub pattern: String,
    pub limits: Option<ReplayLimits>,
}

fn limits_from(object: &crate::json::Map, base: ReplayLimits) -> ReplayLimits {
    let number = |key: &str| match object.get(key) {
        Some(Value::Number(n)) => n.parse::<f64>().ok().filter(|v| v.is_finite() && *v >= 0.0).map(|v| v as u64),
        _ => None,
    };
    ReplayLimits {
        max_messages: number("maxMessages").map(|v| v as usize).unwrap_or(base.max_messages),
        max_age_ms: number("maxAgeMs").unwrap_or(base.max_age_ms),
    }
}

/// A route's `replay` (JSON: `true`, limits, or `{ topics: { pattern: true | false | limits } }`)
/// as rules, in order. Absent, `false` or anything else: none.
pub fn replay_rules(option: Option<&Value>) -> Vec<ReplayRule> {
    let base = match option {
        Some(Value::Bool(true)) => return vec![ReplayRule { pattern: "**".into(), limits: Some(DEFAULT_REPLAY_LIMITS) }],
        Some(Value::Object(object)) => (object, limits_from(object, DEFAULT_REPLAY_LIMITS)),
        _ => return Vec::new(),
    };
    let (object, base) = base;
    match object.get("topics") {
        Some(Value::Object(topics)) => topics
            .iter()
            .map(|(pattern, value)| ReplayRule {
                pattern: pattern.clone(),
                limits: match value {
                    Value::Bool(false) => None,
                    Value::Object(limits) => Some(limits_from(limits, base)),
                    _ => Some(base),
                },
            })
            .collect(),
        _ => vec![ReplayRule { pattern: "**".into(), limits: Some(base) }],
    }
}

/// A topic that is a pattern cannot be resumed.
pub fn is_topic_pattern(topic: &str) -> bool {
    topic.contains('*')
}

/// The limits `topic` is recorded with under `rules` (first match wins; a
/// `false` rule stops the search), or `None`.
pub fn limits_for(rules: &[ReplayRule], topic: &str) -> Option<ReplayLimits> {
    if is_topic_pattern(topic) {
        return None;
    }
    rules.iter().find(|rule| crate::glob::topic_match(&rule.pattern, topic)).and_then(|rule| rule.limits)
}

#[cfg(test)]
#[allow(non_snake_case)]
mod tests {
    use super::*;

    fn rules(json: &str) -> Vec<ReplayRule> {
        replay_rules(Some(&crate::json::parse(json).unwrap()))
    }

    #[test]
    fn true_is_every_topic_with_the_defaults() {
        assert_eq!(rules("true"), vec![ReplayRule { pattern: "**".into(), limits: Some(DEFAULT_REPLAY_LIMITS) }]);
    }

    #[test]
    fn limits_and_topics_in_order_FALSE_never_records() {
        let r = rules(r#"{"maxMessages":10,"topics":{"chat.*":{"maxAgeMs":5},"presence.*":false,"**":true}}"#);
        assert_eq!(r, vec![
            ReplayRule { pattern: "chat.*".into(), limits: Some(ReplayLimits { max_messages: 10, max_age_ms: 5 }) },
            ReplayRule { pattern: "presence.*".into(), limits: None },
            ReplayRule { pattern: "**".into(), limits: Some(ReplayLimits { max_messages: 10, max_age_ms: 300_000 }) },
        ]);
        assert_eq!(limits_for(&r, "presence.1"), None);
        assert_eq!(limits_for(&r, "chat.1").map(|l| l.max_age_ms), Some(5));
        assert_eq!(limits_for(&r, "chat.*"), None, "a pattern is never resumed");
    }

    #[test]
    fn off() {
        assert!(replay_rules(None).is_empty());
        assert!(rules("false").is_empty());
    }
}
