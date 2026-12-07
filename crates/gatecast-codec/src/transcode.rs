//! REST ↔ gRPC transcoding — TypeScript's `Transcoder`
//! (`src/schema/transcode.ts`), driven by the compiled descriptor set and its
//! HTTP rules.

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::grpc::{frame_grpc_message, unframe_grpc_message};
use crate::uri::{decode_uri_component, encode_uri_component, form_urlencode, js_string};
use crate::Codec;

/// How an rpc is reached over HTTP — TypeScript's `HttpRule`, same JSON shape.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HttpRule {
    pub rpc: String,
    pub service: String,
    pub method: String,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    pub path_params: Vec<String>,
    pub query_params: Vec<String>,
    pub request_type: String,
    pub response_type: String,
    /// `none` | `server` | `client` | `bidi`.
    pub streaming: String,
}

/// Records one transcoding operation — `proxy.transcode.operations` and
/// `proxy.transcode.duration` (gatecast-proxy supplies one).
pub trait TranscodeObserver: Send + Sync {
    fn record(&self, direction: &str, rpc: &str, ok: bool, elapsed_ms: f64);
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Part {
    Literal(String),
    Param(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MatchedRoute {
    pub rule: HttpRule,
    /// Values from the path template, decoded, in template order.
    pub path_params: Vec<(String, String)>,
}

/// `/v1/documents/{id}` → parts. A placeholder matches ONE segment — it stops
/// at `/`, so `{id}` cannot swallow `42/versions/3`.
fn compile_template(path: &str) -> Vec<Part> {
    let mut parts = Vec::new();
    let mut rest = path;
    while let Some(open) = rest.find('{') {
        let Some(close) = rest[open..].find('}').map(|c| open + c) else { break };
        if close == open + 1 {
            // `{}` is literal text in TypeScript's `\{[^}]+\}`.
            parts.push(Part::Literal(rest[..close + 1].to_string()));
            rest = &rest[close + 1..];
            continue;
        }
        if open > 0 {
            parts.push(Part::Literal(rest[..open].to_string()));
        }
        parts.push(Part::Param(rest[open + 1..close].to_string()));
        rest = &rest[close + 1..];
    }
    if !rest.is_empty() {
        parts.push(Part::Literal(rest.to_string()));
    }
    parts
}

/// Anchored match with the regex's greedy-then-backtrack semantics.
fn match_parts<'a>(parts: &[Part], path: &'a str, out: &mut Vec<&'a str>) -> bool {
    let Some((first, tail)) = parts.split_first() else { return path.is_empty() };
    match first {
        Part::Literal(lit) => path.strip_prefix(lit.as_str()).is_some_and(|rest| match_parts(tail, rest, out)),
        Part::Param(_) => {
            let segment = path.find('/').unwrap_or(path.len());
            // Greedy: longest capture first, at least one character.
            for end in (1..=segment).rev() {
                if !path.is_char_boundary(end) {
                    continue;
                }
                out.push(&path[..end]);
                if match_parts(tail, &path[end..], out) {
                    return true;
                }
                out.pop();
            }
            false
        }
    }
}

pub struct Transcoder {
    codec: Codec,
    rules: Vec<(HttpRule, Vec<Part>)>,
    observer: Option<Arc<dyn TranscodeObserver>>,
}

impl Transcoder {
    pub fn from(descriptor_set: &[u8], rules: &[HttpRule]) -> Result<Self, String> {
        Ok(Transcoder {
            codec: Codec::from_descriptor_set(descriptor_set).map_err(|e| e.to_string())?,
            rules: rules.iter().map(|r| (r.clone(), compile_template(&r.path))).collect(),
            observer: None,
        })
    }

    pub fn with_observer(mut self, observer: Arc<dyn TranscodeObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    fn by_rpc(&self, rpc: &str) -> Result<&HttpRule, String> {
        // TypeScript's `Map` keeps the LAST rule per rpc.
        self.rules.iter().rev().map(|(r, _)| r).find(|r| r.rpc == rpc).ok_or_else(|| format!("unknown rpc \"{rpc}\""))
    }

    /// The rpc a REST request addresses. `Err` where TypeScript throws (a
    /// malformed escape in a path parameter).
    pub fn match_route(&self, method: &str, path: &str) -> Result<Option<MatchedRoute>, String> {
        let pathname = path.split('?').next().unwrap_or("");
        let method = method.to_uppercase();
        for (rule, parts) in &self.rules {
            if rule.method != method {
                continue;
            }
            let mut captured = Vec::new();
            if !match_parts(parts, pathname, &mut captured) {
                continue;
            }
            let names = parts.iter().filter_map(|p| match p {
                Part::Param(n) => Some(n.clone()),
                Part::Literal(_) => None,
            });
            let mut path_params: Vec<(String, String)> = Vec::new();
            for (name, raw) in names.zip(captured) {
                let value = decode_uri_component(raw)?;
                // A repeated name keeps the last, as a JS object does.
                match path_params.iter_mut().find(|(n, _)| *n == name) {
                    Some(slot) => slot.1 = value,
                    None => path_params.push((name, value)),
                }
            }
            return Ok(Some(MatchedRoute { rule: rule.clone(), path_params }));
        }
        Ok(None)
    }

    /// `/package.Service/Method`.
    pub fn grpc_path(rule: &HttpRule) -> String {
        format!("/{}/{}", rule.service, rule.rpc)
    }

    fn timed<T>(&self, direction: &str, rpc: &str, work: impl FnOnce() -> Result<T, String>) -> Result<T, String> {
        let started = std::time::Instant::now();
        let result = work();
        if let Some(observer) = &self.observer {
            observer.record(direction, rpc, result.is_ok(), started.elapsed().as_secs_f64() * 1000.0);
        }
        result
    }

    /// Assemble a gRPC request from a REST one: body, then query, then path
    /// parameters into ONE message (gRPC-Gateway's `body: "*"`) — the URL wins.
    /// A query value — text, or several texts for a repeated key — shaped for
    /// the field it names, as gRPC-Gateway does: `true`/`false` become
    /// booleans, and a repeated field takes one value or several. Numbers,
    /// enums and strings pass as text; the codec judges them. (⇄ TypeScript
    /// `Transcoder.queryValue`.)
    fn query_value(&self, type_name: &str, name: &str, raw: &Value) -> Value {
        let Some((bool_field, repeated)) = self.codec.field_shape(type_name, name) else { return raw.clone() };
        let one = |v: &Value| match (bool_field, v.as_str()) {
            (true, Some("true")) => Value::Bool(true),
            (true, Some("false")) => Value::Bool(false),
            _ => v.clone(),
        };
        match (repeated, raw) {
            (true, Value::Array(items)) => Value::Array(items.iter().map(one).collect()),
            (true, single) => Value::Array(vec![one(single)]),
            (false, Value::Array(_)) => raw.clone(),
            (false, single) => one(single),
        }
    }

    pub fn rest_to_grpc(
        &self,
        matched: &MatchedRoute,
        query: &Map<String, Value>,
        body: Option<&Value>,
    ) -> Result<(String, Vec<u8>), String> {
        let rule = &matched.rule;
        let mut message = Map::new();
        // An OBJECT body under `*` flattens into the message; any other body
        // (an array, a scalar, `null`) keeps the field the rule names.
        match (rule.body.as_deref().filter(|b| !b.is_empty()), body) {
            (Some("*"), Some(Value::Object(fields))) => message.extend(fields.clone()),
            (Some(field), Some(value)) => {
                message.insert(field.to_string(), value.clone());
            }
            _ => {}
        }
        for name in &rule.query_params {
            if let Some(value) = query.get(name) {
                message.insert(name.clone(), self.query_value(&rule.request_type, name, value));
            }
        }
        for (name, value) in &matched.path_params {
            message.insert(name.clone(), Value::String(value.clone()));
        }
        let json = Value::Object(message).to_string();
        let encoded = self.timed("rest_to_grpc", &rule.rpc, || {
            self.codec.encode(&rule.request_type, &json).map_err(|e| e.to_string())
        })?;
        Ok((Self::grpc_path(rule), frame_grpc_message(&encoded)))
    }

    /// Decode a gRPC response frame into the JSON a REST client expects.
    pub fn grpc_to_rest(&self, rpc: &str, frame: &[u8]) -> Result<Value, String> {
        let rule = self.by_rpc(rpc)?;
        let un = unframe_grpc_message(frame)?;
        if un.compressed {
            return Err("compressed gRPC frames are not supported yet".to_string());
        }
        self.timed("grpc_to_rest", &rule.rpc, || {
            let text = self.codec.decode(&rule.response_type, un.message).map_err(|e| e.to_string())?;
            serde_json::from_str(&text).map_err(|e| e.to_string())
        })
    }

    /// Rebuild a REST request from an inbound gRPC call: `(method, path, body)`.
    pub fn grpc_to_rest_request(&self, rpc: &str, frame: &[u8]) -> Result<(String, String, Option<Value>), String> {
        let rule = self.by_rpc(rpc)?;
        let un = unframe_grpc_message(frame)?;
        let text = self.codec.decode(&rule.request_type, un.message).map_err(|e| e.to_string())?;
        let decoded: Map<String, Value> = match serde_json::from_str(&text).map_err(|e| e.to_string())? {
            Value::Object(m) => m,
            _ => Map::new(),
        };
        let mut body = decoded.clone();
        let mut path = rule.path.clone();
        for name in &rule.path_params {
            let value = decoded.get(name).filter(|v| !v.is_null()).map(js_string).unwrap_or_default();
            // `String.replace` with a string pattern: the FIRST occurrence.
            path = path.replacen(&format!("{{{name}}}"), &encode_uri_component(&value), 1);
            // `shift_remove`: `remove` SWAPS the last key into the hole, which
            // reordered every body that had a path parameter.
            body.shift_remove(name);
        }
        let mut query: Vec<(String, String)> = Vec::new();
        for name in &rule.query_params {
            if let Some(value) = body.shift_remove(name) {
                // A repeated field is one parameter per element: `tags=a&tags=b`.
                match value {
                    Value::Array(items) => query.extend(items.iter().map(|one| (name.clone(), js_string(one)))),
                    one => query.push((name.clone(), js_string(&one))),
                }
            }
        }
        let query = form_urlencode(&query);
        let path = if query.is_empty() { path } else { format!("{path}?{query}") };
        Ok((rule.method.clone(), path, (!body.is_empty()).then_some(Value::Object(body))))
    }

    /// The rule of an rpc, if the service has it. ⇄ TypeScript `Transcoder.rule`.
    pub fn rule(&self, rpc: &str) -> Option<&HttpRule> {
        self.by_rpc(rpc).ok()
    }

    /// `rpc`'s request message as JSON, from its bytes (unframed). ⇄ TypeScript `decodeRequest`.
    pub fn decode_request(&self, rpc: &str, message: &[u8]) -> Result<Value, String> {
        let rule = self.by_rpc(rpc)?;
        let text = self.codec.decode(&rule.request_type, message).map_err(|e| e.to_string())?;
        serde_json::from_str(&text).map_err(|e| e.to_string())
    }

    /// `rpc`'s request message as bytes (unframed), from JSON — validated. ⇄ TypeScript `encodeRequest`.
    pub fn encode_request(&self, rpc: &str, json: &Value) -> Result<Vec<u8>, String> {
        let rule = self.by_rpc(rpc)?;
        self.codec.encode(&rule.request_type, &json.to_string()).map_err(|e| e.to_string())
    }

    /// Frame a REST response as a gRPC one.
    pub fn rest_to_grpc_response(&self, rpc: &str, json: &Value) -> Result<Vec<u8>, String> {
        let rule = self.by_rpc(rpc)?;
        let encoded = self.codec.encode(&rule.response_type, &json.to_string()).map_err(|e| e.to_string())?;
        Ok(frame_grpc_message(&encoded))
    }
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;

    fn parts(p: &str) -> Vec<Part> {
        compile_template(p)
    }

    fn captures(template: &str, path: &str) -> Option<Vec<String>> {
        let mut out = Vec::new();
        match_parts(&parts(template), path, &mut out).then(|| out.into_iter().map(str::to_string).collect())
    }

    #[test]
    fn a_placeholder_takes_ONE_segment() {
        assert_eq!(captures("/v1/docs/{id}", "/v1/docs/42"), Some(vec!["42".into()]));
        assert_eq!(captures("/v1/docs/{id}", "/v1/docs/42/versions/3"), None);
        assert_eq!(captures("/v1/docs/{id}", "/v1/docs/"), None);
    }

    #[test]
    fn a_placeholder_backtracks_like_the_regex() {
        assert_eq!(captures("/f/{name}.json", "/f/a.b.json"), Some(vec!["a.b".into()]));
        assert_eq!(captures("/{a}-{b}", "/x-y-z"), Some(vec!["x-y".into(), "z".into()]));
        assert_eq!(captures("/x{}", "/x{}"), Some(vec![]));
    }

    #[test]
    fn every_operation_is_OBSERVED_with_its_outcome() {
        struct Log(std::sync::Mutex<Vec<(String, String, bool)>>);
        impl TranscodeObserver for Log {
            fn record(&self, direction: &str, rpc: &str, ok: bool, _ms: f64) {
                self.0.lock().unwrap().push((direction.into(), rpc.into(), ok));
            }
        }
        let doc = r##"{"paths":{"/d/{id}":{"get":{"operationId":"getDoc","parameters":[{"name":"id","in":"path"},{"name":"n","in":"query","schema":{"type":"integer"}}],
            "responses":{"200":{"content":{"application/json":{"schema":{"type":"object","properties":{"id":{"type":"string"}}}}}}}}}}}"##;
        let compiled = crate::openapi::compile_openapi(doc, &Default::default()).unwrap();
        let log = Arc::new(Log(Default::default()));
        let t = Transcoder::from(&compiled.descriptor_set, &compiled.http_rules).unwrap().with_observer(log.clone());
        let matched = t.match_route("get", "/d/x%2Fy?n=1").unwrap().unwrap();
        assert_eq!(matched.path_params, vec![("id".to_string(), "x/y".to_string())]);
        let mut query = Map::new();
        query.insert("n".into(), Value::String("5".into()));
        let (path, _) = t.rest_to_grpc(&matched, &query, None).unwrap();
        assert_eq!(path, "/openapi.Api/GetDoc");
        query.insert("n".into(), Value::String("five".into()));
        assert!(t.rest_to_grpc(&matched, &query, None).is_err());
        assert_eq!(
            *log.0.lock().unwrap(),
            vec![("rest_to_grpc".into(), "GetDoc".into(), true), ("rest_to_grpc".into(), "GetDoc".into(), false)]
        );
    }
}
