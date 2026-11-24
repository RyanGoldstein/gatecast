//! Minimal CIDR matching for provenance checks.
//!
//! Deliberately small, and byte-compatible with `auth/net.ts`. This answers "did
//! this connection come from inside" for a cluster, not "parse arbitrary network
//! configuration" — IPv4 CIDRs, bare IPv4 and IPv6 literals, and IPv4-mapped
//! IPv6 (`::ffff:10.0.0.1`, which is what a dual-stack socket reports for an
//! IPv4 peer) are what that needs.
//!
//! ⚠ Every function here decides whether a caller is *internal*, and an internal
//! caller may assert any identity. A rule that matches too widely is not a
//! networking bug, it is an authentication bypass — which is why the parsing is
//! strict about things that look harmless: a rule with a non-numeric octet, an
//! out-of-range prefix length, or a stray space is REFUSED rather than
//! interpreted generously.

/// Strip the IPv4-mapped IPv6 prefix a dual-stack socket reports, and any zone.
pub fn normalize_address(address: &str) -> String {
    let lower = address.to_ascii_lowercase();
    if let Some(mapped) = lower.strip_prefix("::ffff:") {
        if is_dotted_quad(mapped) {
            return mapped.to_string();
        }
    }
    // Trim a zone index (`fe80::1%eth0`).
    match lower.find('%') {
        Some(i) => lower[..i].to_string(),
        None => lower,
    }
}

fn is_dotted_quad(value: &str) -> bool {
    let parts: Vec<&str> = value.split('.').collect();
    parts.len() == 4
        && parts
            .iter()
            .all(|p| !p.is_empty() && p.len() <= 3 && p.bytes().all(|b| b.is_ascii_digit()))
}

/// Parse dotted-quad IPv4 to a 32-bit integer, or `None` if it is not IPv4.
fn to_ipv4(address: &str) -> Option<u32> {
    let parts: Vec<&str> = address.split('.').collect();
    if parts.len() != 4 {
        return None;
    }
    let mut value: u32 = 0;
    for part in parts {
        // Strict on purpose: `10.0.0.01` and `10.0.0.1 ` are not addresses, and
        // accepting them would widen a rule in a way nobody reviewed.
        if part.is_empty() || part.len() > 3 || !part.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let octet: u32 = part.parse().ok()?;
        if octet > 255 {
            return None;
        }
        value = (value << 8) | octet;
    }
    Some(value)
}

/// Test an address against one rule: an IPv4 CIDR (`10.0.0.0/8`), a bare
/// address (exact, after normalisation), or `*` for any.
pub fn matches_rule(address: &str, rule: &str) -> bool {
    let trimmed = rule.trim();
    if trimmed.is_empty() {
        return false;
    }
    // `*` trusts anything. Documented as test-only; it is here because the
    // TypeScript accepts it and a Rust pipeline that silently ignored it would
    // be MORE permissive in effect — the deployment would believe a rule was in
    // force that did nothing.
    if trimmed == "*" {
        return true;
    }

    let normalized = normalize_address(address);

    let Some(slash) = trimmed.find('/') else {
        return normalize_address(trimmed) == normalized;
    };

    let base = to_ipv4(&normalize_address(&trimmed[..slash]));
    let target = to_ipv4(&normalized);
    let (Some(base), Some(target)) = (base, target) else {
        return false;
    };

    // A malformed prefix length must NOT fall back to something permissive.
    let Ok(bits) = trimmed[slash + 1..].parse::<u32>() else {
        return false;
    };
    if bits > 32 {
        return false;
    }
    if bits == 0 {
        return true;
    }

    let mask: u32 = u32::MAX << (32 - bits);
    (base & mask) == (target & mask)
}

/// Test an address against a rule list.
pub fn matches_any(address: Option<&str>, rules: &[String]) -> bool {
    let Some(address) = address else { return false };
    if address.is_empty() {
        return false;
    }
    rules.iter().any(|rule| matches_rule(address, rule))
}

/// Split a comma-separated rule list, dropping blanks.
pub fn parse_rules(raw: Option<&str>) -> Vec<String> {
    let Some(raw) = raw else { return Vec::new() };
    raw.split(',')
        .map(|p| p.trim())
        .filter(|p| !p.is_empty())
        .map(|p| p.to_string())
        .collect()
}

/// Loopback plus the RFC1918 ranges — the default notion of "inside".
pub const PRIVATE_RANGES: [&str; 5] = [
    "127.0.0.0/8",
    "10.0.0.0/8",
    "172.16.0.0/12",
    "192.168.0.0/16",
    "::1",
];

/// Expand the `private` shorthand into the ranges everyone means by "inside".
pub fn expand_rules(rules: &[String]) -> Vec<String> {
    let mut out = Vec::with_capacity(rules.len());
    for rule in rules {
        if rule == "private" {
            out.extend(PRIVATE_RANGES.iter().map(|r| r.to_string()));
        } else {
            out.push(rule.clone());
        }
    }
    out
}

/// Why a caller was considered internal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Provenance {
    /// The surface it arrived on is declared unreachable from outside.
    Surface,
    /// The peer address matched a configured range.
    Network,
}

/// Decide whether a request is internal.
///
/// ⚠ **Provenance is decided FIRST and decides everything.** The `internal`
/// plugin reads a principal header — a backend pushing to someone's topic knows
/// whose it is — and that header is trusted ONLY because the request already
/// proved it came from inside. Nothing may read it before this returns `Some`.
///
/// The corollary is the thing to keep true: whatever can reach an internal
/// listener can assert any identity. Terminate that listener somewhere the
/// public cannot reach, and never put it behind a proxy that forwards arbitrary
/// client headers.
pub fn internal_provenance(
    trusted_surface: bool,
    remote_address: Option<&str>,
    cidrs: &[String],
) -> Option<Provenance> {
    if trusted_surface {
        return Some(Provenance::Surface);
    }
    if !cidrs.is_empty() && matches_any(remote_address, cidrs) {
        return Some(Provenance::Network);
    }
    // Nothing is internal by default. Installing the plugin on a single-surface
    // deployment grants nothing until a surface is deliberately declared
    // trusted or a range configured.
    None
}

/// TypeScript's `internal` plugin default header names.
pub const DEFAULT_INTERNAL_PRINCIPAL_HEADER: &str = "x-internal-principal";
pub const DEFAULT_INTERNAL_CLAIMS_HEADER: &str = "x-internal-claims";

/// What the `internal` method concluded about a caller that proved provenance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InternalPrincipal {
    pub id: String,
    /// Claims as JSON: any declared claims, then `surface`, `remoteAddress`,
    /// `matchedBy` and (when an identity was asserted) `onBehalfOf`.
    pub claims: String,
    /// Set when the claims header was present but not a JSON object. It is
    /// ignored rather than failing the request: provenance already
    /// authenticated it.
    pub ignored_claims: bool,
}

/// The `internal` auth method, as TypeScript's `src/auth/plugins/internal.ts`.
///
/// Provenance is decided FIRST and decides everything: nothing below reads a
/// header until the surface is trusted or the peer matches `cidrs`. The
/// headers are trusted ONLY because the request already proved it came from
/// inside, so they are unreachable (and unspoofable) from outside.
///
/// Header values follow the TypeScript reading exactly: a non-empty value is
/// trimmed; the claims header counts only when that leaves something.
pub fn internal_principal(
    surface: &str,
    trusted_surface: bool,
    remote_address: Option<&str>,
    cidrs: &[String],
    principal_header: Option<&str>,
    claims_header: Option<&str>,
) -> Option<InternalPrincipal> {
    use crate::json::{parse, Value};
    let cidrs = expand_rules(cidrs);
    let matched_by = match internal_provenance(trusted_surface, remote_address, &cidrs)? {
        Provenance::Surface => "surface",
        Provenance::Network => "network",
    };
    fn read(v: Option<&str>) -> Option<&str> {
        v.filter(|v| !v.is_empty()).map(str::trim)
    }
    let declared = read(principal_header);

    let mut claims = std::collections::BTreeMap::new();
    let mut ignored_claims = false;
    if let Some(raw) = read(claims_header).filter(|v| !v.is_empty()) {
        match parse(raw) {
            Some(Value::Object(object)) => claims = object,
            _ => ignored_claims = true,
        }
    }
    claims.insert("surface".into(), Value::String(surface.into()));
    if let Some(remote) = remote_address {
        claims.insert("remoteAddress".into(), Value::String(remote.into()));
    }
    claims.insert("matchedBy".into(), Value::String(matched_by.into()));
    if let Some(on_behalf_of) = declared.filter(|d| !d.is_empty()) {
        claims.insert("onBehalfOf".into(), Value::String(on_behalf_of.into()));
    }
    Some(InternalPrincipal {
        // The service identity when acting for itself; the user's when acting for them.
        id: declared
            .map(str::to_string)
            .unwrap_or_else(|| format!("internal:{surface}")),
        claims: Value::Object(claims).to_string(),
        ignored_claims,
    })
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;

    fn rules(list: &[&str]) -> Vec<String> {
        list.iter().map(|r| r.to_string()).collect()
    }

    #[test]
    fn the_INTERNAL_method_reads_no_header_until_provenance_is_proved() {
        let outside = internal_principal(
            "main",
            false,
            Some("8.8.8.8"),
            &rules(&["private"]),
            Some("alice"),
            None,
        );
        assert_eq!(outside, None);
        let surface =
            internal_principal("internal", true, Some("8.8.8.8"), &[], None, None).unwrap();
        assert_eq!(surface.id, "internal:internal");
        assert_eq!(
            surface.claims,
            r#"{"matchedBy":"surface","remoteAddress":"8.8.8.8","surface":"internal"}"#
        );
        let network = internal_principal(
            "main",
            false,
            Some("10.1.2.3"),
            &rules(&["private"]),
            Some(" alice "),
            Some(r#"{"role":"svc","surface":"forged"}"#),
        )
        .unwrap();
        assert_eq!(network.id, "alice");
        // Declared claims first; the provenance facts overwrite them.
        assert_eq!(
            network.claims,
            r#"{"matchedBy":"network","onBehalfOf":"alice","remoteAddress":"10.1.2.3","role":"svc","surface":"main"}"#
        );
        let bad = internal_principal("main", true, None, &[], None, Some("[1]")).unwrap();
        assert!(bad.ignored_claims);
    }

    #[test]
    fn matches_inside_a_cidr_and_not_outside() {
        assert!(matches_rule("10.1.2.3", "10.0.0.0/8"));
        assert!(!matches_rule("11.1.2.3", "10.0.0.0/8"));
        assert!(matches_rule("172.16.5.1", "172.16.0.0/12"));
        assert!(!matches_rule("172.32.5.1", "172.16.0.0/12"));
    }

    #[test]
    fn handles_the_ipv4_mapped_form_a_dual_stack_socket_reports() {
        // What Node actually hands over for an IPv4 peer on a dual-stack socket.
        // Failing to unwrap it would silently stop every internal caller from
        // matching — which fails closed, but looks like a broken deployment.
        assert!(matches_rule("::ffff:10.1.2.3", "10.0.0.0/8"));
        assert_eq!(normalize_address("::FFFF:10.1.2.3"), "10.1.2.3");
    }

    #[test]
    fn a_zone_index_does_not_defeat_an_exact_match() {
        assert!(matches_rule("fe80::1%eth0", "fe80::1"));
    }

    #[test]
    fn a_bare_address_is_exact() {
        assert!(matches_rule("::1", "::1"));
        assert!(!matches_rule("::2", "::1"));
        assert!(matches_rule("10.0.0.1", "10.0.0.1"));
        assert!(!matches_rule("10.0.0.2", "10.0.0.1"));
    }

    #[test]
    fn a_malformed_rule_matches_NOTHING_rather_than_everything() {
        // The failure mode that matters: a typo must not widen a rule. Each of
        // these would be an authentication bypass if interpreted generously.
        for rule in [
            "10.0.0.0/33",
            "10.0.0.0/abc",
            "10.0.0.0/",
            "notanaddress/8",
            "10.0.0.256/8",
        ] {
            assert!(!matches_rule("10.1.2.3", rule), "{rule}");
        }
    }

    #[test]
    fn an_empty_rule_matches_nothing() {
        assert!(!matches_rule("10.1.2.3", ""));
        assert!(!matches_rule("10.1.2.3", "   "));
    }

    #[test]
    fn a_zero_prefix_matches_everything_because_it_says_so() {
        assert!(matches_rule("8.8.8.8", "0.0.0.0/0"));
    }

    #[test]
    fn star_trusts_anything() {
        assert!(matches_rule("8.8.8.8", "*"));
    }

    #[test]
    fn an_absent_address_is_never_internal() {
        assert!(!matches_any(None, &rules(&["*"])));
        assert!(!matches_any(Some(""), &rules(&["*"])));
    }

    #[test]
    fn private_expands_to_the_usual_ranges() {
        let expanded = expand_rules(&rules(&["private"]));
        assert_eq!(expanded.len(), PRIVATE_RANGES.len());
        assert!(matches_any(Some("10.1.2.3"), &expanded));
        assert!(matches_any(Some("127.0.0.1"), &expanded));
        assert!(!matches_any(Some("8.8.8.8"), &expanded));
    }

    #[test]
    fn parse_rules_drops_blanks_and_trims() {
        assert_eq!(parse_rules(Some("a, b ,, c")), vec!["a", "b", "c"]);
        assert!(parse_rules(None).is_empty());
        assert!(parse_rules(Some("  ")).is_empty());
    }

    #[test]
    fn nothing_is_internal_by_default() {
        // Installing the plugin grants nothing until a surface is declared
        // trusted or a range configured.
        assert_eq!(internal_provenance(false, Some("10.1.2.3"), &[]), None);
        assert_eq!(
            internal_provenance(false, None, &rules(&["10.0.0.0/8"])),
            None
        );
    }

    #[test]
    fn a_trusted_surface_is_internal_without_any_network_rule() {
        assert_eq!(
            internal_provenance(true, None, &[]),
            Some(Provenance::Surface)
        );
    }

    #[test]
    fn the_network_path_needs_a_matching_range() {
        let cidrs = rules(&["10.0.0.0/8"]);
        assert_eq!(
            internal_provenance(false, Some("10.1.2.3"), &cidrs),
            Some(Provenance::Network)
        );
        assert_eq!(internal_provenance(false, Some("8.8.8.8"), &cidrs), None);
    }

    #[test]
    fn surface_trust_wins_and_is_reported_as_such() {
        // Which one matched is recorded in the principal's claims, so an
        // operator can tell "the backend itself" from "someone on the network".
        let cidrs = rules(&["10.0.0.0/8"]);
        assert_eq!(
            internal_provenance(true, Some("10.1.2.3"), &cidrs),
            Some(Provenance::Surface)
        );
    }
}
