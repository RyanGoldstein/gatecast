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
