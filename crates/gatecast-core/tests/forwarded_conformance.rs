//! `Forwarded` and `X-Forwarded-*` must match the TypeScript emitter.
//!
//! ⚠ Every case is duplicated in `gatecast/test/forwarded.test.ts`. A
//! backend cannot tell which engine forwarded a request, so two spellings of
//! the client address means an audit trail that depends on which listener was
//! configured.
#![allow(non_snake_case)]

use gatecast_core::forwarded::{apply, node, Facts, ForwardedMode};
use http::{HeaderMap, HeaderValue};

fn facts<'a>() -> Facts<'a> {
    Facts { client_address: Some("192.0.2.1"), proto: "https", host: Some("api.example.com") }
}

fn get(headers: &HeaderMap, name: &str) -> Option<String> {
    headers.get(name).and_then(|v| v.to_str().ok()).map(str::to_string)
}

#[test]
fn leaves_an_IPv4_address_bare() {
    assert_eq!(node(Some("192.0.2.1")), "192.0.2.1");
}

#[test]
fn BRACKETS_and_quotes_IPv6() {
    // `for=2001:db8::1` is unparseable — the colons make it an invalid token,
    // so a receiver may reject the WHOLE header and lose every hop in it.
    assert_eq!(node(Some("2001:db8::1")), "\"[2001:db8::1]\"");
}

#[test]
fn unwraps_an_IPv4_mapped_IPv6_address() {
    assert_eq!(node(Some("::ffff:10.0.0.1")), "10.0.0.1");
}

#[test]
fn says_unknown_rather_than_OMITTING_the_node() {
    // Omitting `for=` would silently SHORTEN the chain.
    assert_eq!(node(None), "unknown");
    assert_eq!(node(Some("")), "unknown");
}

#[test]
fn emits_BOTH_spellings_by_default() {
    let mut headers = HeaderMap::new();
    apply(&mut headers, &facts(), ForwardedMode::default());
    // ⚠ `host` is NOT quoted: `api.example.com` is a valid RFC 7230 token, and
    // quoting a value that does not need it differs from what every other
    // implementation emits for the same host.
    assert_eq!(
        get(&headers, "forwarded").as_deref(),
        Some("for=192.0.2.1;proto=https;host=api.example.com"),
    );
    assert_eq!(get(&headers, "x-forwarded-for").as_deref(), Some("192.0.2.1"));
    assert_eq!(get(&headers, "x-forwarded-proto").as_deref(), Some("https"));
    assert_eq!(get(&headers, "x-forwarded-host").as_deref(), Some("api.example.com"));
}

#[test]
fn honours_each_mode() {
    let mut standard = HeaderMap::new();
    apply(&mut standard, &facts(), ForwardedMode::Standard);
    assert!(standard.contains_key("forwarded"));
    assert!(!standard.contains_key("x-forwarded-for"));

    let mut legacy = HeaderMap::new();
    apply(&mut legacy, &facts(), ForwardedMode::Legacy);
    assert!(!legacy.contains_key("forwarded"));
    assert!(legacy.contains_key("x-forwarded-for"));

    let mut none = HeaderMap::new();
    apply(&mut none, &facts(), ForwardedMode::None);
    assert!(none.is_empty());
}

#[test]
fn APPENDS_to_an_existing_chain_rather_than_replacing_it() {
    // The chain records every proxy a request passed through; overwriting makes
    // this proxy look like the origin and hides what is in front of it.
    let mut headers = HeaderMap::new();
    headers.insert("forwarded", HeaderValue::from_static("for=203.0.113.9;proto=http"));
    headers.insert("x-forwarded-for", HeaderValue::from_static("203.0.113.9"));

    apply(&mut headers, &facts(), ForwardedMode::Both);

    assert_eq!(
        get(&headers, "forwarded").as_deref(),
        Some("for=203.0.113.9;proto=http, for=192.0.2.1;proto=https;host=api.example.com"),
    );
    assert_eq!(get(&headers, "x-forwarded-for").as_deref(), Some("203.0.113.9, 192.0.2.1"));
}

#[test]
fn does_NOT_overwrite_an_existing_proto_or_host() {
    // A value already present came from a proxy CLOSER to the client.
    let mut headers = HeaderMap::new();
    headers.insert("x-forwarded-proto", HeaderValue::from_static("http"));
    headers.insert("x-forwarded-host", HeaderValue::from_static("origin.example"));

    apply(&mut headers, &facts(), ForwardedMode::Legacy);

    assert_eq!(get(&headers, "x-forwarded-proto").as_deref(), Some("http"));
    assert_eq!(get(&headers, "x-forwarded-host").as_deref(), Some("origin.example"));
}

#[test]
fn quotes_a_host_that_is_not_a_bare_token() {
    let mut headers = HeaderMap::new();
    let facts = Facts { host: Some("api.example.com:8443"), ..facts() };
    apply(&mut headers, &facts, ForwardedMode::Standard);
    assert!(get(&headers, "forwarded").unwrap().contains("host=\"api.example.com:8443\""));
}

#[test]
fn handles_an_unknown_client_address_in_both_spellings() {
    let mut headers = HeaderMap::new();
    let facts = Facts { client_address: None, ..facts() };
    apply(&mut headers, &facts, ForwardedMode::Both);
    assert!(get(&headers, "forwarded").unwrap().contains("for=unknown"));
    assert_eq!(get(&headers, "x-forwarded-for").as_deref(), Some(""));
}

#[test]
fn parses_the_configured_mode() {
    assert_eq!(ForwardedMode::parse("both"), Some(ForwardedMode::Both));
    assert_eq!(ForwardedMode::parse("STANDARD"), Some(ForwardedMode::Standard));
    assert_eq!(ForwardedMode::parse(" legacy "), Some(ForwardedMode::Legacy));
    assert_eq!(ForwardedMode::parse("none"), Some(ForwardedMode::None));
    // ⚠ Unknown is None, not a silent default: a typo that quietly meant
    // "both" would look like the setting working.
    assert_eq!(ForwardedMode::parse("standrad"), None);
}
