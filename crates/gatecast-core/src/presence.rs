//! Presence's pure rules (docs/PRESENCE.md): the route option, what a member's
//! data may be, and what changed between two member lists — the frames a
//! client receives. TypeScript's `presence-rules.ts`; both held to
//! `packages/gatecast/test/fixtures/presence.json`. The runtime is
//! `gatecast_proxy::presence`.

use crate::json::{stringify_js, Map, Value};

/// A member's data, at most this many bytes of JSON unless the rule says otherwise.
pub const DEFAULT_PRESENCE_MAX_DATA_BYTES: usize = 1024;

/// The most a rule may allow: the cluster carries every member's data.
pub const MAX_PRESENCE_DATA_BYTES: usize = 4096;

/// Who may set data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PresenceData {
    /// Members whose `publish` is allowed (the default).
    Writers,
    /// Every member.
    All,
}

/// One rule. ⇄ TypeScript `PresenceRule`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PresenceRule {
    pub pattern: String,
    pub max_data_bytes: usize,
    pub data: PresenceData,
}

fn field<'a>(object: &'a Map, key: &str) -> Option<&'a Value> {
    object.get(key).filter(|v| !matches!(v, Value::Null))
}

/// A route's `presence` as rules, in order; absent (or `null`, `false`) is
/// none. A malformed option is an error naming the field. ⇄ TypeScript `presenceRules`.
pub fn presence_rules(option: Option<&Value>) -> Result<Vec<PresenceRule>, String> {
    let option = match option {
        None | Some(Value::Null) | Some(Value::Bool(false)) => return Ok(Vec::new()),
        Some(Value::Bool(true)) => {
            return Ok(vec![PresenceRule { pattern: "**".into(), max_data_bytes: DEFAULT_PRESENCE_MAX_DATA_BYTES, data: PresenceData::Writers }])
        }
        Some(Value::Object(object)) => object,
        Some(_) => return Err("presence must be true or an object: { topics: { \"<glob>\": { … } } }".into()),
    };
    if let Some(key) = option.keys().find(|k| *k != "topics") {
        return Err(format!("presence: unknown field \"{key}\""));
    }
    let Some(Value::Object(topics)) = option.get("topics") else {
        return Err("presence.topics must be an object of topic globs".into());
    };
    let mut rules = Vec::new();
    for (pattern, value) in topics {
        let at = format!("presence.topics[{}]", Value::String(pattern.clone()).to_string());
        if pattern.is_empty() {
            return Err(format!("{at}: a topic glob cannot be empty"));
        }
        let empty = Map::new();
        let settings = match value {
            Value::Bool(true) => &empty,
            Value::Object(object) => object,
            _ => return Err(format!("{at} must be an object or true")),
        };
        if let Some(key) = settings.keys().find(|k| !matches!(k.as_str(), "maxDataBytes" | "data")) {
            return Err(format!("{at}: unknown field \"{key}\""));
        }
        let max_data_bytes = match field(settings, "maxDataBytes") {
            None => DEFAULT_PRESENCE_MAX_DATA_BYTES,
            Some(Value::Number(n)) => match n.parse::<f64>() {
                Ok(v) if v.fract() == 0.0 && v > 0.0 && v <= MAX_PRESENCE_DATA_BYTES as f64 => v as usize,
                _ => return Err(format!("{at}.maxDataBytes must be a whole number of bytes, 1 to {MAX_PRESENCE_DATA_BYTES}")),
            },
            Some(_) => return Err(format!("{at}.maxDataBytes must be a whole number of bytes, 1 to {MAX_PRESENCE_DATA_BYTES}")),
        };
        let data = match field(settings, "data") {
            None => PresenceData::Writers,
            Some(Value::String(s)) if s == "writers" => PresenceData::Writers,
            Some(Value::String(s)) if s == "all" => PresenceData::All,
            Some(_) => return Err(format!("{at}.data must be \"writers\" or \"all\"")),
        };
        rules.push(PresenceRule { pattern: pattern.clone(), max_data_bytes, data });
    }
    Ok(rules)
}

/// The rule for an exact topic (a pattern has no presence). ⇄ TypeScript `presenceRuleFor`.
pub fn presence_rule_for<'a>(rules: &'a [PresenceRule], topic: &str) -> Option<&'a PresenceRule> {
    if topic.contains('*') {
        return None;
    }
    rules.iter().find(|rule| crate::glob::topic_match(&rule.pattern, topic))
}

/// Why `data` may not be set, as an error code: absent is `invalid` (`null`
/// clears it); more than `max_bytes` bytes of JSON is `too_large`. ⇄ TypeScript `presenceDataError`.
pub fn presence_data_error(data: Option<&Value>, max_bytes: usize) -> Option<&'static str> {
    match data {
        None => Some("invalid"),
        Some(data) => (stringify_js(data).len() > max_bytes).then_some("too_large"),
    }
}

/// A member as clients and the cluster see it. ⇄ TypeScript `PresenceMember`.
#[derive(Debug, Clone, PartialEq)]
pub struct PresenceMember {
    pub connection_id: String,
    /// Its verified principal's id, when it has one.
    pub principal: Option<String>,
    /// When it joined, in ms since the epoch, on its own instance's clock.
    pub since: f64,
    /// What it set; `None` until it sets some (`null` clears it).
    pub data: Option<Value>,
}

impl PresenceMember {
    /// On the wire: `{ connectionId, principal?, since, data? }`.
    pub fn to_value(&self) -> Value {
        let mut m = Map::new();
        m.insert("connectionId".into(), Value::String(self.connection_id.clone()));
        if let Some(p) = &self.principal {
            m.insert("principal".into(), Value::String(p.clone()));
        }
        m.insert("since".into(), Value::Number(crate::json::js_number(self.since)));
        if let Some(d) = self.data.as_ref().filter(|d| !matches!(d, Value::Null)) {
            m.insert("data".into(), d.clone());
        }
        Value::Object(m)
    }
}

/// Members in order: by `since`, then connection id. ⇄ TypeScript `sortPresence`.
pub fn sort_presence(members: &mut [PresenceMember]) {
    members.sort_by(|a, b| a.since.partial_cmp(&b.since).unwrap_or(std::cmp::Ordering::Equal).then_with(|| a.connection_id.cmp(&b.connection_id)));
}

/// JSON equality as JavaScript sees parsed values: object keys in any order,
/// numbers by value (`1.0` is `1`).
fn same_json(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => x == y || matches!((x.parse::<f64>(), y.parse::<f64>()), (Ok(p), Ok(q)) if p == q),
        (Value::Array(x), Value::Array(y)) => x.len() == y.len() && x.iter().zip(y).all(|(p, q)| same_json(p, q)),
        (Value::Object(x), Value::Object(y)) => x.len() == y.len() && x.iter().all(|(k, v)| y.get(k).is_some_and(|w| same_json(v, w))),
        _ => a == b,
    }
}

/// What changed from one list to another. ⇄ TypeScript `PresenceChanges`.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct PresenceChanges {
    /// Members in the new list only, in its order.
    pub join: Vec<PresenceMember>,
    /// Members in both whose data or principal changed, in the new list's order.
    pub update: Vec<PresenceMember>,
    /// Connection ids in the old list only, in its order.
    pub leave: Vec<String>,
}

impl PresenceChanges {
    pub fn is_empty(&self) -> bool {
        self.join.is_empty() && self.update.is_empty() && self.leave.is_empty()
    }
}

/// The changes from `before` to `after`, members keyed by connection id. ⇄ TypeScript `presenceChanges`.
pub fn presence_changes(before: &[PresenceMember], after: &[PresenceMember]) -> PresenceChanges {
    let mut changes = PresenceChanges::default();
    for member in after {
        match before.iter().find(|m| m.connection_id == member.connection_id) {
            None => changes.join.push(member.clone()),
            Some(old) => {
                let data_same = match (&old.data, &member.data) {
                    (None, None) => true,
                    (Some(a), Some(b)) => same_json(a, b),
                    _ => false,
                };
                if old.principal != member.principal || !data_same {
                    changes.update.push(member.clone());
                }
            }
        }
    }
    changes.leave = before.iter().filter(|m| !after.iter().any(|n| n.connection_id == m.connection_id)).map(|m| m.connection_id.clone()).collect();
    changes
}

fn frame_head(topic: &str) -> Map {
    let mut frame = Map::new();
    frame.insert("topic".into(), Value::String(topic.to_string()));
    frame.insert("action".into(), Value::String("presence".into()));
    frame
}

/// The full list a member receives when it joins. ⇄ TypeScript `presenceListFrame`.
pub fn presence_list_frame(topic: &str, members: &[PresenceMember]) -> String {
    let mut frame = frame_head(topic);
    frame.insert("members".into(), Value::Array(members.iter().map(PresenceMember::to_value).collect()));
    crate::frames::gatecast_frame(frame)
}

/// The changes as one frame, or `None` when nothing changed. ⇄ TypeScript `presenceChangeFrame`.
pub fn presence_change_frame(topic: &str, changes: &PresenceChanges) -> Option<String> {
    if changes.is_empty() {
        return None;
    }
    let mut frame = frame_head(topic);
    if !changes.join.is_empty() {
        frame.insert("join".into(), Value::Array(changes.join.iter().map(PresenceMember::to_value).collect()));
    }
    if !changes.update.is_empty() {
        frame.insert("update".into(), Value::Array(changes.update.iter().map(PresenceMember::to_value).collect()));
    }
    if !changes.leave.is_empty() {
        frame.insert("leave".into(), Value::Array(changes.leave.iter().map(|c| Value::String(c.clone())).collect()));
    }
    Some(crate::frames::gatecast_frame(frame))
}

/// A member as another instance sent it, or `None` when malformed. ⇄ TypeScript `presenceMemberFromWire`.
pub fn presence_member_from_wire(value: &Value) -> Option<PresenceMember> {
    let object = value.as_object()?;
    let Some(Value::String(connection_id)) = object.get("connectionId") else { return None };
    if connection_id.is_empty() {
        return None;
    }
    let principal = match object.get("principal") {
        None => None,
        Some(Value::String(p)) => Some(p.clone()),
        Some(_) => return None,
    };
    let since = match object.get("since") {
        Some(Value::Number(n)) => n.parse::<f64>().ok().filter(|v| v.is_finite())?,
        _ => return None,
    };
    let data = object.get("data").filter(|d| !matches!(d, Value::Null)).cloned();
    Some(PresenceMember { connection_id: connection_id.clone(), principal, since, data })
}

/// Whether any route asks for presence. ⇄ TypeScript `routesUsePresence`.
pub fn routes_use_presence(routes: &[crate::route::Route]) -> bool {
    routes.iter().any(|route| !matches!(route.presence, None | Some(Value::Null) | Some(Value::Bool(false))))
}

/// Every route's rules, in the router's precedence. ⇄ TypeScript's start-up check.
pub fn presence_rules_from_routes(routes: &[crate::route::Route]) -> Result<Vec<PresenceRule>, String> {
    let mut rules = Vec::new();
    for route in routes {
        rules.extend(presence_rules(route.presence.as_ref()).map_err(|why| format!("route \"{}\": {why}", route.name))?);
    }
    Ok(rules)
}
