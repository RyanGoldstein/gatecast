//! Host matching for the Rust pipeline.
//!
//! ## Why this is a pattern type and not a regex
//!
//! On 2026-09-22 a production authentication bypass was reported against
//! the host application. The cause was one missing `^`:
//!
//! ```text
//! shouldHandle: { host: /apm\.(\w+\.)?example\.com/ }   // auth: false
//! ```
//!
//! Unanchored, so any Host *containing* the string matched —
//! `apm.example.com.evil.com`, `evilapm.example.com`,
//! `apm.example.com:443`. Those routes carried `auth: false`, so the
//! gate was bypassed. The second bug in the same pattern is `\w`, which excludes
//! the hyphen in regional names like `apm.us-west-2.cloud.…` — those only ever
//! matched *because* the pattern was unanchored, which is what made the bypass
//! reachable in the first place.
//!
//! Porting `RegExp` into Rust would carry both hazards across: anchoring would
//! remain the author's job, and every new route would be one forgotten `^` away
//! from the same incident. So the Rust pipeline does not accept a host regex at
//! all. A `HostPattern` is:
//!
//!   * **anchored by construction** — [`crate::glob::Pattern`] matches whole
//!     strings, so there is no unanchored spelling to forget;
//!   * **label-aware** — `*` stops at `.`, so `apm.*.cloud.example.com` matches
//!     exactly one label, hyphens included, and `\w` never enters the picture;
//!   * **port-tolerant** — `:443` is stripped before matching, because a client
//!     chooses whether to send it and a pattern should not have to.
//!
//! The classes of bypass this removes are not "unlikely": they are the exact
//! strings that were used against production.

use crate::glob::Pattern;

/// A compiled host matcher.
#[derive(Debug, Clone)]
pub struct HostPattern {
    pattern: Pattern,
    /// Kept for diagnostics — the startup summary prints what it compiled.
    source: String,
}

impl HostPattern {
    /// Compile a host pattern.
    ///
    /// `*` matches one label (any run without a `.`), `**` matches any number.
    /// Everything else is literal. Matching is case-insensitive and anchored.
    pub fn compile(pattern: &str) -> Self {
        // Lowercased at COMPILE time as well as match time: hostnames are
        // case-insensitive per RFC 4343, and a pattern written `APM.example.com`
        // that silently matched nothing would be a very quiet outage.
        HostPattern {
            pattern: Pattern::compile_with_separators(&pattern.to_ascii_lowercase(), HOST_SEPARATORS),
            source: pattern.to_string(),
        }
    }

    /// True when `host` — a raw `Host` header value — matches.
    pub fn matches(&self, host: &str) -> bool {
        self.pattern.matches(&normalise_host(host))
    }

    /// The pattern as written, for the startup summary.
    pub fn source(&self) -> &str {
        &self.source
    }
}

/// Labels are dot-separated. `/` is NOT a separator here: it cannot appear in a
/// host, and including it would only create a way for `*` to stop early.
const HOST_SEPARATORS: &str = ".";

/// Lowercase, strip the port, and unwrap an IPv6 literal.
///
/// The port is the interesting one. `Host: apm.example.com:443` is a legitimate
/// spelling that a pattern author should not have to anticipate — and a matcher
/// that required them to would push people back towards unanchored patterns,
/// which is how the bypass happened.
fn normalise_host(host: &str) -> String {
    let host = host.trim().to_ascii_lowercase();

    // `[::1]:8080` — the colons inside the brackets are part of the address, so
    // the port can only be looked for after the closing bracket. Splitting on
    // the first colon would truncate every IPv6 host to `[`.
    if let Some(rest) = host.strip_prefix('[') {
        return match rest.split_once(']') {
            Some((addr, _)) => addr.to_string(),
            None => rest.to_string(),
        };
    }

    match host.split_once(':') {
        Some((name, _port)) => name.to_string(),
        None => host,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_an_exact_host() {
        let p = HostPattern::compile("apm.example.com");
        assert!(p.matches("apm.example.com"));
    }

    #[test]
    fn rejects_the_production_bypass_strings() {
        // These are the exact Host values that reached an `auth: false` route in
        // production. Each must now fail to match.
        let p = HostPattern::compile("apm.example.com");
        assert!(!p.matches("apm.example.com.evil.com"), "suffix");
        assert!(!p.matches("evilapm.example.com"), "prefix");
        assert!(!p.matches("x.apm.example.com"), "subdomain prefix");
    }

    #[test]
    fn a_port_is_not_a_bypass_and_not_a_mismatch() {
        // `:443` used to be a bypass because the pattern was unanchored. It must
        // now be neither a bypass nor a reason to fail an honest client.
        let p = HostPattern::compile("apm.example.com");
        assert!(p.matches("apm.example.com:443"));
        assert!(p.matches("apm.example.com:8080"));
        assert!(!p.matches("apm.example.com.evil.com:443"));
    }

    #[test]
    fn one_star_is_exactly_one_label_and_allows_hyphens() {
        // The `\w` bug: regional hostnames contain hyphens. A label wildcard has
        // no character class to get wrong.
        let p = HostPattern::compile("apm.*.example.com");
        assert!(p.matches("apm.us-west-2.example.com"));
        assert!(p.matches("apm.dev.example.com"));
        // Exactly one: neither zero labels nor two.
        assert!(!p.matches("apm.example.com"));
        assert!(!p.matches("apm.a.b.example.com"));
    }

    #[test]
    fn double_star_spans_labels() {
        let p = HostPattern::compile("apm.**.example.com");
        assert!(p.matches("apm.a.b.example.com"));
        assert!(p.matches("apm.us-west-2.example.com"));
        // Still anchored — a suffix cannot be bolted on.
        assert!(!p.matches("apm.a.example.com.evil.com"));
    }

    #[test]
    fn matching_is_case_insensitive_both_ways() {
        assert!(HostPattern::compile("APM.Cloud.Example.COM").matches("apm.cloud.example.com"));
        assert!(HostPattern::compile("apm.cloud.example.com").matches("APM.CLOUD.EXAMPLE.COM"));
    }

    #[test]
    fn a_dot_is_a_literal_not_a_wildcard() {
        // The third production pattern had an UNESCAPED dot (`messages(\w+.)?`).
        // Here `.` has no special meaning at all, so there is nothing to escape.
        let p = HostPattern::compile("messages.example.com");
        assert!(!p.matches("messagesXexample.com"));
    }

    #[test]
    fn ipv6_literals_keep_their_address() {
        assert!(HostPattern::compile("::1").matches("[::1]:8080"));
        assert!(HostPattern::compile("::1").matches("[::1]"));
    }

    #[test]
    fn surrounding_whitespace_does_not_defeat_the_match() {
        assert!(HostPattern::compile("apm.example.com").matches("  apm.example.com  "));
    }
}
