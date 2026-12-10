//! `logUpstream` on a route: one log line for each backend answer with a
//! chosen status, carrying what the backend sent back — for a backend that
//! refuses requests without logging why. ⇄ TypeScript `upstream-log.ts`; both
//! are held to `test/fixtures/upstream-log.json`.
//!
//! The line never carries the request body, a request header other than
//! `content-type`, `content-encoding` and `content-length`, the query string,
//! or the response's `set-cookie`.

use serde_json::Value;

/// Default for `bodyBytes`.
pub const DEFAULT_BODY_BYTES: usize = 1024;
/// Largest `bodyBytes`.
pub const MAX_BODY_BYTES: usize = 65_536;

/// A route's `logUpstream`, checked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpstreamLog {
    exact: Vec<u16>,
    classes: Vec<u16>,
    /// How much of the response body a line carries.
    pub body_bytes: usize,
}

impl UpstreamLog {
    /// Check and compile the option (`true`, or `{ statuses, bodyBytes }`).
    pub fn from_json(option: &Value) -> Result<Self, String> {
        let empty = serde_json::Map::new();
        let given = match option {
            Value::Bool(true) => &empty,
            Value::Object(map) => map,
            _ => return Err("logUpstream: true or { statuses, bodyBytes }".into()),
        };
        if let Some(key) = given.keys().find(|k| *k != "statuses" && *k != "bodyBytes") {
            return Err(format!("logUpstream: unknown field {}", Value::String(key.clone())));
        }
        let default_statuses = Value::Array(vec![Value::String("5xx".into())]);
        let statuses = match given.get("statuses").unwrap_or(&default_statuses) {
            Value::Array(list) if !list.is_empty() => list,
            _ => return Err("logUpstream.statuses: a non-empty list".into()),
        };
        let (mut exact, mut classes) = (Vec::new(), Vec::new());
        for status in statuses {
            match status {
                Value::Number(n) if n.as_u64().is_some_and(|v| (100..=599).contains(&v)) => exact.push(n.as_u64().unwrap_or(0) as u16),
                Value::String(s) if s.len() == 3 && s.ends_with("xx") && matches!(s.as_bytes()[0], b'1'..=b'5') => classes.push(u16::from(s.as_bytes()[0] - b'0')),
                other => return Err(format!("logUpstream.statuses: {other} is neither a status (100–599) nor a class (\"1xx\"–\"5xx\")")),
            }
        }
        let body_bytes = match given.get("bodyBytes") {
            None => DEFAULT_BODY_BYTES,
            Some(Value::Number(n)) if n.as_u64().is_some_and(|v| v as usize <= MAX_BODY_BYTES) => n.as_u64().unwrap_or(0) as usize,
            Some(_) => return Err(format!("logUpstream.bodyBytes: an integer from 0 to {MAX_BODY_BYTES}")),
        };
        Ok(UpstreamLog { exact, classes, body_bytes })
    }

    /// Whether an answer with this status is logged.
    pub fn logs(&self, status: u16) -> bool {
        self.exact.contains(&status) || self.classes.contains(&(status / 100))
    }
}

/// What one logged answer is made of.
pub struct Capture<'a> {
    pub prefix: &'a str,
    /// Milliseconds since the epoch.
    pub at: u64,
    pub route: &'a str,
    pub method: &'a str,
    /// Path and query, as sent; the query is left out of the line.
    pub path: &'a str,
    pub status: u16,
    /// The backend's host, and the connection's address when it differs.
    pub upstream: Option<&'a str>,
    pub request_headers: &'a [(String, String)],
    pub response_headers: &'a [(String, String)],
    /// The first bytes of the body.
    pub body: &'a [u8],
    /// The body's whole length, as it passed.
    pub body_length: u64,
}

const REQUEST_HEADERS: [&str; 3] = ["content-type", "content-encoding", "content-length"];

fn json_string(s: &str) -> String {
    Value::String(s.to_string()).to_string()
}

fn json_object(pairs: &[(String, String)]) -> String {
    let inner: Vec<String> = pairs.iter().map(|(k, v)| format!("{}:{}", json_string(k), json_string(v))).collect();
    format!("{{{}}}", inner.join(","))
}

/// Lower-cased names, a repeated header's values joined with `, `, first-seen order.
fn lowered(headers: &[(String, String)]) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    for (name, value) in headers {
        let name = name.to_ascii_lowercase();
        match out.iter_mut().find(|(n, _)| *n == name) {
            Some((_, existing)) => {
                existing.push_str(", ");
                existing.push_str(value);
            }
            None => out.push((name, value.clone())),
        }
    }
    out
}

/// The line. ⇄ TypeScript `upstreamLogLine`.
pub fn line(c: &Capture<'_>) -> String {
    let path = c.path.split_once('?').map_or(c.path, |(p, _)| p);
    let request = lowered(c.request_headers);
    let request_pairs: Vec<(String, String)> = REQUEST_HEADERS
        .iter()
        .filter_map(|name| request.iter().find(|(n, _)| n == name).cloned())
        .collect();
    let mut response_pairs: Vec<(String, String)> = lowered(c.response_headers).into_iter().filter(|(n, _)| n != "set-cookie").collect();
    response_pairs.sort_by(|a, b| a.0.cmp(&b.0));
    format!(
        "{}: upstream answered {} at={} route={} {} {} upstream={} request={} response={} bodyLength={} body={}",
        c.prefix,
        c.status,
        crate::log::iso_utc(c.at),
        c.route,
        c.method,
        path,
        c.upstream.unwrap_or("-"),
        json_object(&request_pairs),
        json_object(&response_pairs),
        c.body_length,
        json_string(&String::from_utf8_lossy(c.body)),
    )
}
