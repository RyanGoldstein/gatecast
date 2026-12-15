//! The connection origin allowlist — the twin of `gatecast/src/origins.ts`,
//! pinned by `test/conformance/origins.conformance.test.ts`.
//!
//! Checked on every NON-HTTP request — a realtime connection (SSE, WebSocket)
//! and an SSE client's message — because those are what a cross-site page can
//! open with the user's cookies. A refusal looks exactly like an
//! authentication failure (403). An empty rule list is inactive: any origin.
//! `required` decides an ABSENT Origin header (a non-browser caller).

/// Does `rule` admit `origin`? `*`, an exact case-insensitive match, or a glob.
pub fn matches_origin(rule: &str, origin: &str) -> bool {
    if rule == "*" {
        return true;
    }
    let rule = rule.to_lowercase();
    let origin = origin.to_lowercase();
    rule == origin || (rule.contains('*') && crate::glob::glob_match(&rule, &origin))
}

/// Is `origin` the request's own origin — the host it was sent to, over the
/// scheme it arrived on? A page served by this gateway (the shared
/// connection's frame and worker) connecting back to it; never refused. A
/// cross-site page cannot pass: a browser sets `Origin` to the page and `Host`
/// to the target. Hosts compare case-insensitively with default ports dropped.
/// ⇄ TypeScript `sameOrigin`; held to `test/fixtures/same-origin.json`.
pub fn same_origin(origin: Option<&str>, host: Option<&str>, scheme: &str) -> bool {
    let (Some(origin), Some(host)) = (origin.map(str::trim).filter(|o| !o.is_empty()), host.filter(|h| !h.is_empty())) else {
        return false;
    };
    // Exactly scheme://host[:port]: no path, query, fragment or credentials.
    let Some((origin_scheme, authority)) = origin.split_once("://") else {
        return false;
    };
    let scheme_ok = origin_scheme
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic())
        && origin_scheme.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '.' | '-'));
    if !scheme_ok || authority.is_empty() || authority.contains(['/', '?', '#', '@']) || authority.chars().any(char::is_whitespace) {
        return false;
    }
    let want = scheme.to_ascii_lowercase();
    if origin_scheme.to_ascii_lowercase() != want {
        return false;
    }
    let default_port = match want.as_str() {
        "https" => "443",
        "http" => "80",
        _ => "",
    };
    let bare = |h: &str| -> String {
        let lower = h.trim().to_ascii_lowercase();
        let (name, port) = if lower.starts_with('[') {
            match lower.find(']') {
                Some(end) => match lower[end + 1..].strip_prefix(':') {
                    Some(port) => (lower[..=end].to_string(), Some(port.to_string())),
                    None if end + 1 == lower.len() => (lower[..=end].to_string(), None),
                    None => return lower,
                },
                None => return lower,
            }
        } else {
            match lower.split_once(':') {
                Some((name, port)) => (name.to_string(), Some(port.to_string())),
                None => (lower.clone(), None),
            }
        };
        match port {
            Some(port) if !port.is_empty() && port.chars().all(|c| c.is_ascii_digit()) => {
                if port == default_port {
                    name
                } else {
                    format!("{name}:{port}")
                }
            }
            None => name,
            Some(_) => lower,
        }
    };
    bare(authority) == bare(host)
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OriginPolicy {
    rules: Vec<String>,
    required: bool,
}

impl OriginPolicy {
    /// From a rule list (blank entries dropped) and the `required` flag.
    pub fn new(rules: &[String], required: bool) -> Self {
        OriginPolicy {
            rules: rules
                .iter()
                .map(|r| r.trim().to_string())
                .filter(|r| !r.is_empty())
                .collect(),
            required,
        }
    }

    pub fn active(&self) -> bool {
        !self.rules.is_empty()
    }

    pub fn rules(&self) -> &[String] {
        &self.rules
    }

    pub fn allows(&self, origin: Option<&str>) -> bool {
        if !self.active() {
            return true;
        }
        match origin.filter(|o| !o.is_empty()) {
            None => !self.required,
            Some(origin) => self.rules.iter().any(|rule| matches_origin(rule, origin)),
        }
    }

    pub fn describe(&self) -> String {
        if !self.active() {
            return "none — any origin may connect".to_string();
        }
        format!(
            "allow=[{}]{}",
            self.rules.join(", "),
            if self.required {
                " (Origin required)"
            } else {
                ""
            }
        )
    }
}

#[cfg(test)]
#[allow(non_snake_case)]
mod tests {
    use super::*;

    fn policy(rules: &[&str], required: bool) -> OriginPolicy {
        OriginPolicy::new(
            &rules.iter().map(|r| r.to_string()).collect::<Vec<_>>(),
            required,
        )
    }

    #[test]
    fn an_EMPTY_list_admits_anyone() {
        assert!(policy(&[], true).allows(None));
        assert!(policy(&["", "  "], true).allows(Some("https://evil.example")));
    }

    #[test]
    fn exact_case_insensitive_glob_and_star() {
        let p = policy(&["https://app.example.com", "https://*.example.org"], false);
        assert!(p.allows(Some("HTTPS://APP.example.com")));
        assert!(p.allows(Some("https://dev.example.org")));
        assert!(!p.allows(Some("https://example.org.evil.com")));
        assert!(policy(&["*"], true).allows(Some("https://anything")));
    }

    #[test]
    fn REQUIRED_decides_an_absent_origin() {
        assert!(policy(&["https://a"], false).allows(None));
        assert!(!policy(&["https://a"], true).allows(None));
        assert!(!policy(&["https://a"], true).allows(Some("")));
    }
}
