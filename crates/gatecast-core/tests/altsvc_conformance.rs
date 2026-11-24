//! The Rust and TypeScript `Alt-Svc` parsers must agree.
//!
//! ⚠ Every case here is duplicated in `gatecast/test/alt-svc-upstream.test.ts`
//! ON PURPOSE. A proxy that upgraded a backend on one engine and not the other
//! would make "is HTTP/3 in use?" depend on which listener happened to be
//! configured, and the symptom would appear at the BACKEND — far from the
//! setting that caused it.
#![allow(non_snake_case)]

use gatecast_core::altsvc::{parse, Parsed, UpstreamAltSvc, MAX_LIFETIME_SECS};

const NOW: u64 = 1_000_000_000;

fn advertised(value: &str) -> Option<(String, u64)> {
    match parse(value, NOW) {
        Parsed::Advertised(a) => Some((a.authority, a.expires_at)),
        _ => None,
    }
}

#[test]
fn reads_an_h3_advertisement_and_its_lifetime() {
    assert_eq!(advertised(r#"h3=":443"; ma=3600"#), Some((":443".into(), NOW + 3600)));
}

#[test]
fn defaults_the_lifetime_when_ma_is_absent() {
    // RFC 7838's default. Treating absent as 0 would discard every
    // advertisement that did not spell out a number.
    assert_eq!(advertised(r#"h3=":443""#), Some((":443".into(), NOW + 86_400)));
}

#[test]
fn CLAMPS_a_lifetime_the_backend_asked_for() {
    // `ma` is a maximum we impose, not a number we trust — without this one
    // header keeps us trying QUIC for 68 years after the backend stops
    // answering, and no deploy on our side changes it.
    assert_eq!(
        advertised(r#"h3=":443"; ma=2147483647"#),
        Some((":443".into(), NOW + MAX_LIFETIME_SECS)),
    );
}

#[test]
fn accepts_ONLY_h3_not_the_draft_tokens() {
    // `h3-29` is a different wire format and `h3c` is not h3 at all.
    assert_eq!(advertised(r#"h3-29=":443"; ma=3600"#), None);
    assert_eq!(advertised(r#"h3c=":443""#), None);
    assert_eq!(advertised(r#"h2=":443""#), None);
}

#[test]
fn finds_h3_among_several_entries() {
    assert_eq!(
        advertised(r#"h2=":443", h3-29=":443"; ma=60, h3=":8443"; ma=120"#),
        Some((":8443".into(), NOW + 120)),
    );
}

#[test]
fn honours_clear_as_distinct_from_no_h3() {
    assert_eq!(parse("clear", NOW), Parsed::Clear);
    assert_eq!(parse("CLEAR", NOW), Parsed::Clear);
    assert_eq!(parse(r#"h2=":443""#, NOW), Parsed::None);
}

#[test]
fn does_not_split_inside_a_QUOTED_authority() {
    // A quoted value may contain a comma; naive splitting would truncate the
    // authority and send traffic elsewhere.
    assert_eq!(advertised(r#"h3="alt,host:443"; ma=60"#), Some(("alt,host:443".into(), NOW + 60)));
}

#[test]
fn falls_back_to_the_DEFAULT_on_a_malformed_ma() {
    // `ma=abc` is a broken header, not an instruction to expire immediately.
    assert_eq!(advertised(r#"h3=":443"; ma=abc"#), Some((":443".into(), NOW + 86_400)));
    assert_eq!(advertised(r#"h3=":443"; ma=-5"#), Some((":443".into(), NOW + 86_400)));
}

#[test]
fn ignores_junk_without_panicking() {
    for junk in ["", "   ", ";;;", "h3", "h3=", "=", r#"h3="""#] {
        assert_eq!(parse(junk, NOW), Parsed::None, "input: {junk:?}");
    }
}

#[test]
fn learns_per_BACKEND_never_globally() {
    let mut known = UpstreamAltSvc::default();
    known.record("apm", Some(r#"h3=":443"; ma=60"#), NOW);
    assert_eq!(known.h3_for("apm", NOW), Some(":443"));
    assert_eq!(known.h3_for("metrics", NOW), None);
}

#[test]
fn EXPIRES_rather_than_trusting_forever() {
    let mut known = UpstreamAltSvc::default();
    known.record("apm", Some(r#"h3=":443"; ma=60"#), NOW);
    assert_eq!(known.h3_for("apm", NOW + 59), Some(":443"));
    assert_eq!(known.h3_for("apm", NOW + 61), None);
    assert!(known.live_backends(NOW).is_empty());
}

#[test]
fn reports_a_DISCOVERY_once_and_a_renewal_as_no_news() {
    let mut known = UpstreamAltSvc::default();
    assert!(known.record("apm", Some(r#"h3=":443"; ma=60"#), NOW));
    // The header is on every response; logging each would bury the moment the
    // path actually changed.
    assert!(!known.record("apm", Some(r#"h3=":443"; ma=60"#), NOW + 1));
    // A DIFFERENT authority is news again — traffic is about to move.
    assert!(known.record("apm", Some(r#"h3=":8443"; ma=60"#), NOW + 2));
}

#[test]
fn an_OPTED_OUT_backend_is_never_upgraded() {
    let mut known = UpstreamAltSvc::new(["apm"]);
    assert!(!known.record("apm", Some(r#"h3=":443"; ma=60"#), NOW));
    assert_eq!(known.h3_for("apm", NOW), None);
    assert!(known.is_opted_out("apm"));
}

#[test]
fn opting_out_at_RUNTIME_drops_what_was_learned() {
    // The case a constructor-only opt-out cannot express, and the moment
    // somebody is reaching for the switch.
    let mut known = UpstreamAltSvc::default();
    known.record("apm", Some(r#"h3=":443"; ma=3600"#), NOW);
    assert_eq!(known.h3_for("apm", NOW), Some(":443"));

    known.opt_out("apm");
    assert_eq!(known.h3_for("apm", NOW), None);
}

#[test]
fn lifting_an_opt_out_does_NOT_resume_the_old_advertisement() {
    // It must be re-learned: resuming would act on a decision taken before
    // whatever caused the opt-out, which is the one thing known to be wrong.
    let mut known = UpstreamAltSvc::default();
    known.record("apm", Some(r#"h3=":443"; ma=3600"#), NOW);
    known.opt_out("apm");
    known.allow("apm");
    assert_eq!(known.h3_for("apm", NOW), None);

    known.record("apm", Some(r#"h3=":443"; ma=3600"#), NOW);
    assert_eq!(known.h3_for("apm", NOW), Some(":443"));
}
