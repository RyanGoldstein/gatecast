//! Webhook intake — the twin of TypeScript's `webhooks.ts`: third-party POSTs
//! under a gateway-owned path, answered at once and published to a topic with
//! the raw body intact (base64), for an app that subscribes — with replay. The
//! wire behaviour is held to TypeScript's by
//! `test/cross-runtime/webhooks.parity.test.ts`.
//!
//! The gateway verifies no signature; the app does, from the exact bytes.

use crate::json::Value;

/// The common providers' signature and event headers, plus the content type.
pub const DEFAULT_WEBHOOK_HEADERS: &[&str] = &[
    "content-type", "user-agent",
    "x-hub-signature", "x-hub-signature-256", "x-github-event", "x-github-delivery",
    "x-event-key", "x-hook-uuid", "x-request-uuid",
    "x-gitlab-token", "x-gitlab-event", "x-gitlab-event-uuid",
    "x-atlassian-webhook-identifier",
];

pub const DEFAULT_WEBHOOK_MAX_BODY_BYTES: usize = 1024 * 1024;

/// Resolved webhook options (TypeScript's `WebhookIntake`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebhookIntake {
    /// `/hooks` — no trailing slash.
    pub prefix: String,
    /// Kept request headers, lowercased.
    pub headers: Vec<String>,
    pub max_body_bytes: usize,
    /// Only these peers (CIDRs or addresses); empty: any.
    pub allow_cidrs: Vec<String>,
    /// `hooks.{1}` — `{n}` is the n-th path segment after the prefix.
    pub topic: Option<String>,
}

impl WebhookIntake {
    /// From the JSON TypeScript takes as `webhooks`:
    /// `{ path, headers?, maxBodyBytes?, allowCidrs?, topic? }`.
    pub fn from_json(value: &Value) -> Result<Self, String> {
        let Some(object) = value.as_object() else { return Err("webhooks must be an object".into()) };
        let Some(Value::String(path)) = object.get("path") else { return Err("webhooks.path is required".into()) };
        let prefix = format!("/{}", path.trim_matches('/'));
        if prefix == "/" {
            return Err("webhooks.path must name a path, not \"/\"".into());
        }
        let strings = |key: &str| -> Result<Option<Vec<String>>, String> {
            match object.get(key) {
                None => Ok(None),
                Some(Value::Array(items)) => items
                    .iter()
                    .map(|item| match item {
                        Value::String(s) => Ok(s.clone()),
                        _ => Err(format!("webhooks.{key} must be a list of strings")),
                    })
                    .collect::<Result<Vec<_>, _>>()
                    .map(Some),
                Some(_) => Err(format!("webhooks.{key} must be a list of strings")),
            }
        };
        let headers = strings("headers")?
            .unwrap_or_else(|| DEFAULT_WEBHOOK_HEADERS.iter().map(|h| h.to_string()).collect())
            .into_iter()
            .map(|h| h.to_ascii_lowercase())
            .collect();
        let max_body_bytes = match object.get("maxBodyBytes") {
            None => DEFAULT_WEBHOOK_MAX_BODY_BYTES,
            Some(Value::Number(n)) => match n.parse::<usize>() {
                Ok(n) if n > 0 => n,
                _ => return Err("webhooks.maxBodyBytes must be a positive integer".into()),
            },
            Some(_) => return Err("webhooks.maxBodyBytes must be a positive integer".into()),
        };
        let topic = match object.get("topic") {
            None => None,
            Some(Value::String(t)) => Some(t.clone()),
            Some(_) => return Err("webhooks.topic must be a string".into()),
        };
        Ok(WebhookIntake { prefix, headers, max_body_bytes, allow_cidrs: strings("allowCidrs")?.unwrap_or_default(), topic })
    }

    /// The path after the prefix (`/ryan/github`), or `None` when `url` is not under it.
    pub fn path_of(&self, url: &str) -> Option<String> {
        let path = url.split(['?', '#']).next().unwrap_or("");
        if path == self.prefix {
            return Some("/".into());
        }
        path.strip_prefix(&self.prefix).filter(|rest| rest.starts_with('/')).map(str::to_string)
    }
}

/// The topic for this webhook path, or `None` when a needed segment is missing
/// or not a plain name (letters, digits, `_`, `-`) — a dot or a wildcard must
/// never reach another topic.
pub fn webhook_topic(template: &str, path: &str) -> Option<String> {
    let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    let plain = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    let mut out = String::new();
    let mut rest = template;
    while let Some(open) = rest.find('{') {
        let after = &rest[open + 1..];
        let close = after.find('}');
        let digits = close.map(|c| &after[..c]).filter(|d| !d.is_empty() && d.bytes().all(|b| b.is_ascii_digit()));
        match (close, digits) {
            (Some(close), Some(digits)) => {
                out.push_str(&rest[..open]);
                let index: usize = digits.parse().ok()?;
                let segment = segments.get(index.checked_sub(1)?)?;
                if !plain(segment) {
                    return None;
                }
                out.push_str(segment);
                rest = &after[close + 1..];
            }
            _ => {
                out.push_str(&rest[..=open]);
                rest = after;
            }
        }
    }
    out.push_str(rest);
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn intake(json: &str) -> Result<WebhookIntake, String> {
        WebhookIntake::from_json(&crate::json::parse(json).unwrap())
    }

    #[test]
    fn paths_under_the_prefix_only() {
        let i = intake(r#"{"path":"/hooks/","topic":"hooks.{1}"}"#).unwrap();
        assert_eq!(i.path_of("/hooks/ryan/github?x=1").as_deref(), Some("/ryan/github"));
        assert_eq!(i.path_of("/hooks").as_deref(), Some("/"));
        assert_eq!(i.path_of("/hooksy/ryan"), None);
        assert_eq!(i.path_of("/other"), None);
        assert_eq!(i.max_body_bytes, DEFAULT_WEBHOOK_MAX_BODY_BYTES);
        assert!(i.headers.contains(&"x-hub-signature".to_string()));
    }

    #[test]
    fn topics_from_plain_segments_only() {
        assert_eq!(webhook_topic("hooks.{1}", "/ryan/github").as_deref(), Some("hooks.ryan"));
        assert_eq!(webhook_topic("hooks.{1}.{2}", "/ryan/github").as_deref(), Some("hooks.ryan.github"));
        assert_eq!(webhook_topic("hooks.{1}", "/"), None);
        assert_eq!(webhook_topic("hooks.{1}", "/a.b"), None);
        assert_eq!(webhook_topic("hooks.{1}", "/*"), None);
        assert_eq!(webhook_topic("hooks.{1}", "/%2A"), None);
        assert_eq!(webhook_topic("hooks.{0}", "/a"), None);
        assert_eq!(webhook_topic("plain", "/a").as_deref(), Some("plain"));
    }

    #[test]
    fn refuses_what_cannot_mean_anything() {
        assert!(intake(r#"{"path":"/"}"#).unwrap_err().contains("path"));
        assert!(intake(r#"{"path":"/h","maxBodyBytes":0}"#).unwrap_err().contains("maxBodyBytes"));
        assert!(intake(r#"{"path":"/h","headers":"x"}"#).unwrap_err().contains("headers"));
        assert!(intake(r#"{}"#).unwrap_err().contains("path"));
    }
}
