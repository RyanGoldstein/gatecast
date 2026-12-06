//! GraphQL subscriptions over gatecast messaging: the `graphql-transport-ws`
//! protocol (the `graphql-ws` library's), as a pure state machine
//! (`docs/GRAPHQL.md`). Frames and events go in; frames to send, a close, and
//! topics to subscribe to or leave come out. The runtime's WebSocket handler
//! carries them out — subscribing through gatecast's own topic authorization —
//! and reports back.
//!
//! ⚠ The SAME machine as TypeScript's `src/graphql/ws-session.ts`, held to the
//! shared corpus `packages/gatecast/test/fixtures/graphql/ws.json`.
//!
//! A subscription's one root field names a topic through its template
//! (`messages(room: "a")` with `{ messages: { topic: "room.{room}" } }` →
//! `room.a`); each message published there is projected onto the selection
//! and sent as `next`. Queries and mutations are sent over HTTP.

use crate::graphql::{check, resolve_query, GuardPolicy, Refusal, Request, Selection, Value};
use crate::json::{self, Value as Json};

/// The subprotocol a client offers.
pub const SUBPROTOCOL: &str = "graphql-transport-ws";

/// What the runtime does next.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    Send(String),
    Close(u16, String),
    /// Subscribe this connection to `topic` (authorized as any subscription),
    /// then report with [`Session::subscribed`].
    Subscribe { id: String, topic: String },
    /// Leave `topic`: no subscription on this connection uses it any more.
    Unsubscribe(String),
    /// Run a query or mutation: POST `body` (a GraphQL request, JSON) to the
    /// route's backend, then report with [`Session::executed`] — or
    /// [`Session::failed`]. ⇄ TypeScript `{ execute: [id, kind, body] }`.
    Execute { id: String, kind: String, body: String },
}

/// What a `subscribe` message starts: a subscription, or an operation to run.
enum Started {
    Subscription(Subscription),
    Execute { kind: String, body: String },
}

#[derive(Debug, Clone)]
struct Subscription {
    id: String,
    topic: String,
    /// The response key: the alias, or the field name.
    key: String,
    selections: Vec<Selection>,
    fragments: Vec<(String, Vec<Selection>)>,
}

/// One connection's protocol state.
#[derive(Debug, Clone, Default)]
pub struct Session {
    init: bool,
    subscriptions: Vec<Subscription>,
    /// Queries and mutations sent to the backend and not yet answered or completed.
    operations: std::collections::HashSet<String>,
}

fn error_frame(id: &str, message: &str, code: &str) -> String {
    format!(
        r#"{{"type":"error","id":{},"payload":[{{"message":{},"extensions":{{"code":"{code}"}}}}]}}"#,
        Json::String(id.into()).to_string(),
        Json::String(message.into()).to_string()
    )
}

fn invalid_message() -> Vec<Action> {
    vec![Action::Close(4400, "Invalid message received".into())]
}

/// A plain topic segment: what a template's placeholder may become, so an
/// argument can never reach a different topic (`a.b`, `*`, `>`).
fn plain_segment(s: &str) -> bool {
    !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

/// An argument's text for a topic, from the document or the variables.
fn argument_text(value: &Value, variables: Option<&json::Map>) -> Option<String> {
    match value {
        Value::String(s) => Some(s.clone()),
        Value::Int(t) | Value::Enum(t) => Some(t.clone()),
        Value::Boolean(b) => Some(b.to_string()),
        Value::Variable(name) => match variables?.get(name)? {
            Json::String(s) => Some(s.clone()),
            Json::Number(n) => Some(n.parse::<f64>().map(json::js_number).unwrap_or_else(|_| n.clone())),
            Json::Bool(b) => Some(b.to_string()),
            _ => None,
        },
        _ => None,
    }
}

/// The root fields an operation selects, fragments flattened.
fn root_fields<'a>(selections: &'a [Selection], fragments: &'a [(String, Vec<Selection>)], depth: usize, out: &mut Vec<&'a Selection>) {
    if depth > crate::graphql::MAX_NESTING {
        return;
    }
    for selection in selections {
        match selection {
            Selection::Field { .. } => out.push(selection),
            Selection::Inline(inner) => root_fields(inner, fragments, depth + 1, out),
            Selection::Spread(name) => {
                if let Some((_, inner)) = fragments.iter().find(|(n, _)| n == name) {
                    root_fields(inner, fragments, depth + 1, out);
                }
            }
        }
    }
}

/// `data` shaped to `selections` (GraphQL response shape): fields in order,
/// keyed by alias, missing ones `null`, lists projected element by element, a
/// repeated key merged into its first place.
fn project(data: &Json, selections: &[Selection], fragments: &[(String, Vec<Selection>)], depth: usize) -> Json {
    if selections.is_empty() || depth > crate::graphql::MAX_NESTING {
        return data.clone();
    }
    match data {
        Json::Array(items) => Json::Array(items.iter().map(|item| project(item, selections, fragments, depth + 1)).collect()),
        Json::Object(source) => {
            let mut out = json::Map::new();
            collect(source, selections, fragments, depth, &mut out);
            Json::Object(out)
        }
        other => other.clone(),
    }
}

fn collect(source: &json::Map, selections: &[Selection], fragments: &[(String, Vec<Selection>)], depth: usize, out: &mut json::Map) {
    if depth > crate::graphql::MAX_NESTING {
        return;
    }
    for selection in selections {
        match selection {
            Selection::Field { name, alias, selections, .. } => {
                let key = alias.clone().unwrap_or_else(|| name.clone());
                let value = match source.get(name) {
                    Some(v) => project(v, selections, fragments, depth + 1),
                    None => Json::Null,
                };
                match (out.get_mut(&key), value) {
                    (Some(Json::Object(existing)), Json::Object(more)) => {
                        for (k, v) in more {
                            existing.entry(k).or_insert(v);
                        }
                    }
                    (Some(_), _) => {}
                    (None, value) => {
                        out.insert(key, value);
                    }
                }
            }
            Selection::Inline(inner) => collect(source, inner, fragments, depth + 1, out),
            Selection::Spread(name) => {
                if let Some((_, inner)) = fragments.iter().find(|(n, _)| n == name) {
                    collect(source, inner, fragments, depth + 1, out);
                }
            }
        }
    }
}

impl Session {
    pub fn new() -> Session {
        Session::default()
    }

    /// The topics this connection's subscriptions use, for cleanup.
    pub fn topics(&self) -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        for s in &self.subscriptions {
            if !out.contains(&s.topic) {
                out.push(s.topic.clone());
            }
        }
        out
    }

    /// `connection_init` did not arrive in time.
    pub fn timeout(&mut self) -> Vec<Action> {
        if self.init {
            return Vec::new();
        }
        vec![Action::Close(4408, "Connection initialisation timeout".into())]
    }

    /// A text frame from the client.
    pub fn frame(&mut self, text: &str, policy: &GuardPolicy) -> Vec<Action> {
        let Some(Json::Object(message)) = json::parse(text) else { return invalid_message() };
        let Some(Json::String(kind)) = message.get("type") else { return invalid_message() };
        match kind.as_str() {
            "connection_init" => {
                if self.init {
                    return vec![Action::Close(4429, "Too many initialisation requests".into())];
                }
                self.init = true;
                vec![Action::Send(r#"{"type":"connection_ack"}"#.into())]
            }
            "ping" => match message.get("payload") {
                None | Some(Json::Null) => vec![Action::Send(r#"{"type":"pong"}"#.into())],
                Some(payload @ Json::Object(_)) => vec![Action::Send(format!(r#"{{"type":"pong","payload":{}}}"#, json::stringify_js(payload)))],
                Some(_) => invalid_message(),
            },
            "pong" => Vec::new(),
            "subscribe" => {
                if !self.init {
                    return vec![Action::Close(4401, "Unauthorized".into())];
                }
                let (Some(Json::String(id)), Some(Json::Object(payload))) = (message.get("id"), message.get("payload")) else {
                    return invalid_message();
                };
                if id.is_empty() {
                    return invalid_message();
                }
                if self.subscriptions.iter().any(|s| &s.id == id) || self.operations.contains(id) {
                    return vec![Action::Close(4409, format!("Subscriber for {id} already exists"))];
                }
                match self.subscribe(id, payload, policy) {
                    Ok(Started::Subscription(subscription)) => {
                        let topic = subscription.topic.clone();
                        self.subscriptions.push(subscription);
                        vec![Action::Subscribe { id: id.clone(), topic }]
                    }
                    Ok(Started::Execute { kind, body }) => {
                        self.operations.insert(id.clone());
                        vec![Action::Execute { id: id.clone(), kind, body }]
                    }
                    Err(refusal) => vec![Action::Send(error_frame(id, &refusal.message, refusal.code))],
                }
            }
            "complete" => {
                let Some(Json::String(id)) = message.get("id") else { return invalid_message() };
                self.end(id)
            }
            _ => invalid_message(),
        }
    }

    fn subscribe(&self, id: &str, payload: &json::Map, policy: &GuardPolicy) -> Result<Started, Refusal> {
        let not_a_request = || Refusal { status: 400, code: "GRAPHQL_BAD_REQUEST", message: "the subscribe payload is not a GraphQL request".into() };
        let text = |key: &str| -> Result<Option<String>, Refusal> {
            match payload.get(key) {
                None | Some(Json::Null) => Ok(None),
                Some(Json::String(s)) => Ok(Some(s.clone())),
                Some(_) => Err(not_a_request()),
            }
        };
        let hash = match payload.get("extensions") {
            None | Some(Json::Null) => None,
            Some(Json::Object(ext)) => match ext.get("persistedQuery") {
                None | Some(Json::Null) => None,
                Some(Json::Object(pq)) => match pq.get("sha256Hash") {
                    Some(Json::String(h)) => Some(h.to_ascii_lowercase()),
                    _ => return Err(not_a_request()),
                },
                Some(_) => return Err(not_a_request()),
            },
            Some(_) => return Err(not_a_request()),
        };
        let variables = match payload.get("variables") {
            None | Some(Json::Null) => None,
            Some(Json::Object(v)) => Some(v),
            Some(_) => return Err(not_a_request()),
        };
        let req = Request { query: text("query")?, operation_name: text("operationName")?.filter(|n| !n.is_empty()), hash };
        // A hash with no list here cannot be checked, and over a socket there
        // is no backend to forward it to: refused.
        let Some((query, _)) = resolve_query(&req, policy)? else {
            return Err(Refusal { status: 200, code: "PERSISTED_QUERY_NOT_FOUND", message: "PersistedQueryNotFound".into() });
        };
        let checked = check(&query, req.operation_name.as_deref(), false, policy)?;
        let operation = checked.operation();
        if operation.kind != "subscription" {
            // A query or mutation: the backend runs it, as over HTTP. The query
            // is sent in full (a persisted one filled in), with the variables.
            let mut body = json::Map::new();
            body.insert("query".into(), Json::String(query.clone()));
            if let Some(name) = &req.operation_name {
                body.insert("operationName".into(), Json::String(name.clone()));
            }
            if let Some(variables) = variables {
                body.insert("variables".into(), Json::Object(variables.clone()));
            }
            return Ok(Started::Execute { kind: operation.kind.clone(), body: json::stringify_js(&Json::Object(body)) });
        }
        let mut roots = Vec::new();
        root_fields(&operation.selections, &checked.doc.fragments, 0, &mut roots);
        let [Selection::Field { name, alias, arguments, selections }] = roots.as_slice() else {
            return Err(Refusal { status: 400, code: "GRAPHQL_INVALID", message: "a subscription selects exactly one field".into() });
        };
        let Some((_, template)) = policy.subscriptions.iter().find(|(field, _)| field == name) else {
            return Err(Refusal { status: 400, code: "GRAPHQL_INVALID", message: "the subscription field is not served here".into() });
        };
        let mut topic = String::new();
        let mut rest = template.as_str();
        while let Some(open) = rest.find('{') {
            let close = rest[open..].find('}').expect("templates are checked") + open;
            let arg = &rest[open + 1..close];
            let value = arguments
                .iter()
                .find(|(n, _)| n == arg)
                .and_then(|(_, v)| argument_text(v, variables))
                .ok_or_else(|| Refusal { status: 400, code: "GRAPHQL_BAD_REQUEST", message: format!("the subscription needs the argument {arg}") })?;
            if !plain_segment(&value) {
                return Err(Refusal { status: 400, code: "GRAPHQL_BAD_REQUEST", message: format!("the argument {arg} is not a plain topic segment") });
            }
            topic.push_str(&rest[..open]);
            topic.push_str(&value);
            rest = &rest[close + 1..];
        }
        topic.push_str(rest);
        Ok(Started::Subscription(Subscription {
            id: id.to_string(),
            topic,
            key: alias.clone().unwrap_or_else(|| name.clone()),
            selections: selections.clone(),
            fragments: checked.doc.fragments.clone(),
        }))
    }

    /// The backend's answer to [`Action::Execute`]: its status and body (JSON
    /// text, or `None` when it was not JSON). A GraphQL response (an object
    /// with `data` or `errors`) is the operation's one result, then it
    /// completes; anything else is an error. Ignored once the client completed
    /// it. ⇄ TypeScript `executed`.
    pub fn executed(&mut self, id: &str, status: u16, body: Option<&str>) -> Vec<Action> {
        if !self.operations.remove(id) {
            return Vec::new();
        }
        match body.and_then(json::parse) {
            Some(value @ Json::Object(_)) if value.as_object().is_some_and(|o| o.contains_key("data") || o.contains_key("errors")) => vec![
                Action::Send(format!(r#"{{"type":"next","id":{},"payload":{}}}"#, Json::String(id.into()).to_string(), json::stringify_js(&value))),
                Action::Send(format!(r#"{{"type":"complete","id":{}}}"#, Json::String(id.into()).to_string())),
            ],
            _ => vec![Action::Send(error_frame(id, &format!("the backend answered {status} without a GraphQL response"), "BACKEND_ERROR"))],
        }
    }

    /// An [`Action::Execute`] that could not be carried out (refused,
    /// unreachable, timed out). ⇄ TypeScript `failed`.
    pub fn failed(&mut self, id: &str, message: &str, code: &str) -> Vec<Action> {
        if !self.operations.remove(id) {
            return Vec::new();
        }
        vec![Action::Send(error_frame(id, message, code))]
    }

    /// The runtime's answer to [`Action::Subscribe`].
    pub fn subscribed(&mut self, id: &str, allowed: bool) -> Vec<Action> {
        if allowed {
            return Vec::new();
        }
        let Some(at) = self.subscriptions.iter().position(|s| s.id == id) else { return Vec::new() };
        let gone = self.subscriptions.remove(at);
        let mut out = vec![Action::Send(error_frame(id, "Forbidden", "FORBIDDEN"))];
        if !self.subscriptions.iter().any(|s| s.topic == gone.topic) {
            out.push(Action::Unsubscribe(gone.topic));
        }
        out
    }

    /// A message published on `topic` (its `data`, JSON).
    pub fn publish(&self, topic: &str, data: &str) -> Vec<Action> {
        let Some(data) = json::parse(data) else { return Vec::new() };
        self.subscriptions
            .iter()
            .filter(|s| s.topic == topic)
            .map(|s| {
                let mut root = json::Map::new();
                root.insert(s.key.clone(), project(&data, &s.selections, &s.fragments, 0));
                let mut payload = json::Map::new();
                payload.insert("data".into(), Json::Object(root));
                Action::Send(format!(
                    r#"{{"type":"next","id":{},"payload":{}}}"#,
                    Json::String(s.id.clone()).to_string(),
                    json::stringify_js(&Json::Object(payload))
                ))
            })
            .collect()
    }

    /// gatecast dropped `topic` from this connection (the principal lost it):
    /// each subscription on it ends with an error.
    pub fn revoked(&mut self, topic: &str) -> Vec<Action> {
        let mut out = Vec::new();
        self.subscriptions.retain(|s| {
            if s.topic == topic {
                out.push(Action::Send(error_frame(&s.id, "Forbidden", "FORBIDDEN")));
                false
            } else {
                true
            }
        });
        out
    }

    fn end(&mut self, id: &str) -> Vec<Action> {
        // A query or mutation in flight: its answer is dropped when it arrives.
        if self.operations.remove(id) {
            return Vec::new();
        }
        let Some(at) = self.subscriptions.iter().position(|s| s.id == id) else { return Vec::new() };
        let gone = self.subscriptions.remove(at);
        if self.subscriptions.iter().any(|s| s.topic == gone.topic) {
            return Vec::new();
        }
        vec![Action::Unsubscribe(gone.topic)]
    }
}
