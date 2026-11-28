//! Client-certificate authentication — the decisions, not the TLS.
//!
//! Byte-compatible with `auth/plugins/mtls.ts`. Reading a certificate off a
//! socket belongs to rustls; what belongs here is everything that decides
//! whether a certificate that *did* arrive should authenticate anyone, and as
//! whom.
//!
//! ## Two sources, very different trust
//!
//! 1. **The TLS socket** — the proxy terminated TLS and asked for a client
//!    certificate. The chain was verified against the configured CA, and nothing
//!    the client sends can forge that.
//! 2. **A header** — something upstream terminated TLS and forwarded the
//!    certificate (an ALB sends `x-amzn-mtls-clientcert`, Envoy sends
//!    `x-forwarded-client-cert`). **A header is client-supplied unless something
//!    stops the client supplying it.**
//!
//! ⚠ **A forwarded certificate is honoured ONLY on a surface declared
//! `trusted`.** Otherwise anyone can set `x-amzn-mtls-clientcert` to a
//! certificate they generated and be authenticated as whoever it names. That is
//! not a hypothetical risk to weigh — it is the default outcome of reading the
//! header without the check, and it turns mTLS from the strongest authentication
//! available into the weakest.
//!
//! [`CertificateSource::Header`] therefore cannot be constructed into an
//! accepted identity without passing `trusted`; see [`accept`].

/// Where a certificate came from, and so how far it may be trusted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CertificateSource {
    /// Verified by our own TLS stack. `socket.authorized` was true.
    Socket,
    /// Forwarded by an upstream hop in a header.
    Header,
}

impl CertificateSource {
    pub fn as_str(self) -> &'static str {
        match self {
            CertificateSource::Socket => "socket",
            CertificateSource::Header => "header",
        }
    }
}

/// The fields a decision needs from a certificate.
#[derive(Debug, Clone)]
pub struct CertificateIdentity {
    /// The full subject DN, e.g. `CN=alice,O=Example`.
    pub subject: String,
    pub issuer: String,
    /// Always present — this is what makes a stable identity possible even when
    /// the configured field is missing.
    pub fingerprint: String,
    pub subject_alt_name: Option<String>,
    pub source: CertificateSource,
}

/// Which certificate field becomes the principal id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PrincipalFrom {
    #[default]
    Cn,
    San,
    Fingerprint,
}

impl PrincipalFrom {
    /// Unknown spellings fall back to `cn`, matching the TypeScript `default:`
    /// branch. A typo must not silently switch identities to a fingerprint.
    pub fn parse(value: Option<&str>) -> Self {
        match value.map(str::trim) {
            Some("fingerprint") => PrincipalFrom::Fingerprint,
            Some("san") => PrincipalFrom::San,
            _ => PrincipalFrom::Cn,
        }
    }
}

/// Configuration for the decision.
#[derive(Debug, Clone, Default)]
pub struct MtlsConfig {
    pub principal_from: PrincipalFrom,
    /// Empty allows any certificate that VERIFIED — already a real constraint
    /// when the proxy terminates TLS, not "anything".
    pub allowed_subjects: Vec<String>,
    pub allowed_issuers: Vec<String>,
}

/// Pull a field out of an X.509 DN (`CN=a,O=b`).
///
/// Splits on `,`, newline and `/` because the three stacks that produce these
/// strings disagree about the separator, and a DN rendered `/CN=a/O=b` would
/// otherwise yield no CN at all — which silently falls back to the fingerprint
/// and makes an allowlist match nothing.
pub fn dn_field(distinguished_name: &str, key: &str) -> Option<String> {
    for part in distinguished_name.split([',', '\n', '/']) {
        let mut pieces = part.splitn(2, '=');
        let name = pieces.next()?;
        if !name.trim().eq_ignore_ascii_case(key) {
            continue;
        }
        // Rejoin on `=`: a value may legitimately contain one.
        let value = pieces.next().unwrap_or("").trim();
        if !value.is_empty() {
            return Some(value.to_string());
        }
    }
    None
}

/// Why a certificate was refused. Distinguished so a log can say which.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rejection {
    /// A forwarded certificate on a surface that is not trusted.
    UntrustedSource,
    SubjectNotAllowed { cn: Option<String> },
    IssuerNotAllowed { issuer: Option<String> },
}

/// An accepted client certificate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CertPrincipal {
    pub id: String,
    pub cn: Option<String>,
    pub issuer: Option<String>,
    pub fingerprint: String,
    pub subject_alt_name: Option<String>,
    /// Recorded so an audit can tell a socket-verified certificate from a
    /// forwarded one. They are not equally strong.
    pub certificate_source: CertificateSource,
}

/// Decide whether a certificate authenticates anyone, and as whom.
///
/// `surface_trusted` is checked FIRST and only matters for a forwarded
/// certificate — a socket certificate was verified by our own TLS stack, so the
/// surface's reachability says nothing about it either way.
pub fn accept(
    identity: &CertificateIdentity,
    config: &MtlsConfig,
    surface_trusted: bool,
) -> Result<CertPrincipal, Rejection> {
    // ⚠ The check that makes the header path safe. Before any field is read.
    if identity.source == CertificateSource::Header && !surface_trusted {
        return Err(Rejection::UntrustedSource);
    }

    let cn = dn_field(&identity.subject, "CN");
    let issuer = dn_field(&identity.issuer, "CN");

    // An allowlist that is set and does not match is a refusal — including when
    // the field is ABSENT. Treating a missing CN as "no opinion" would let a
    // certificate with no CN past a list of permitted CNs.
    if !config.allowed_subjects.is_empty()
        && !cn.as_ref().is_some_and(|c| config.allowed_subjects.iter().any(|a| a == c))
    {
        return Err(Rejection::SubjectNotAllowed { cn });
    }
    if !config.allowed_issuers.is_empty()
        && !issuer.as_ref().is_some_and(|i| config.allowed_issuers.iter().any(|a| a == i))
    {
        return Err(Rejection::IssuerNotAllowed { issuer });
    }

    let id = match config.principal_from {
        PrincipalFrom::Fingerprint => Some(identity.fingerprint.clone()),
        PrincipalFrom::San => identity.subject_alt_name.clone().or_else(|| cn.clone()),
        PrincipalFrom::Cn => cn.clone(),
    }
    // The fingerprint always exists, so a certificate missing the requested
    // field still yields a STABLE identity rather than an anonymous pass.
    .unwrap_or_else(|| identity.fingerprint.clone());

    Ok(CertPrincipal {
        id,
        cn,
        issuer,
        fingerprint: identity.fingerprint.clone(),
        subject_alt_name: identity.subject_alt_name.clone(),
        certificate_source: identity.source,
    })
}

/// A distinguished name as Node's `getPeerCertificate()` gives it to
/// TypeScript's `upstreamTls.forward` headers: from the `X509Certificate` form
/// held in [`CertificateIdentity`] (one `KEY=value` per line, `,+"\\<>;`
/// escaped) to `KEY=value` pairs joined by `,`, values unescaped, a repeated
/// key once at its first place with its values joined by `,` (a JavaScript
/// array's `String`).
pub fn node_flat_name(dn: &str) -> String {
    let mut fields: Vec<(String, Vec<String>)> = Vec::new();
    for line in dn.lines().filter(|l| !l.is_empty()) {
        let Some((key, raw)) = line.split_once('=') else { continue };
        let mut value = String::with_capacity(raw.len());
        let mut chars = raw.chars();
        while let Some(c) = chars.next() {
            if c == '\\' {
                if let Some(next) = chars.next() {
                    value.push(next);
                }
            } else {
                value.push(c);
            }
        }
        match fields.iter_mut().find(|(k, _)| k == key) {
            Some((_, values)) => values.push(value),
            None => fields.push((key.to_string(), vec![value])),
        }
    }
    fields.iter().map(|(k, v)| format!("{k}={}", v.join(","))).collect::<Vec<_>>().join(",")
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;

    fn cert(source: CertificateSource) -> CertificateIdentity {
        CertificateIdentity {
            subject: "CN=alice,O=Example".into(),
            issuer: "CN=Example CA,O=Example".into(),
            fingerprint: "AA:BB:CC".into(),
            subject_alt_name: Some("alice.devices.example".into()),
            source,
        }
    }

    #[test]
    fn a_forwarded_certificate_is_REFUSED_on_an_untrusted_surface() {
        // ⚠ The check the whole header path depends on. Without it, anyone can
        // set the header to a certificate they generated and be authenticated as
        // whoever it names.
        let result = accept(&cert(CertificateSource::Header), &MtlsConfig::default(), false);
        assert_eq!(result.unwrap_err(), Rejection::UntrustedSource);
    }

    #[test]
    fn a_forwarded_certificate_is_accepted_on_a_trusted_surface() {
        let result = accept(&cert(CertificateSource::Header), &MtlsConfig::default(), true);
        assert_eq!(result.unwrap().id, "alice");
    }

    #[test]
    fn a_socket_certificate_does_not_need_a_trusted_surface() {
        // It was verified by our own TLS stack; the surface's reachability says
        // nothing about it either way.
        let result = accept(&cert(CertificateSource::Socket), &MtlsConfig::default(), false);
        assert_eq!(result.unwrap().id, "alice");
    }

    #[test]
    fn the_principal_comes_from_the_configured_field() {
        let base = cert(CertificateSource::Socket);
        for (from, expected) in [
            (PrincipalFrom::Cn, "alice"),
            (PrincipalFrom::San, "alice.devices.example"),
            (PrincipalFrom::Fingerprint, "AA:BB:CC"),
        ] {
            let config = MtlsConfig { principal_from: from, ..Default::default() };
            assert_eq!(accept(&base, &config, false).unwrap().id, expected, "{from:?}");
        }
    }

    #[test]
    fn a_missing_field_falls_back_to_the_fingerprint_not_to_anonymity() {
        let mut c = cert(CertificateSource::Socket);
        c.subject_alt_name = None;
        c.subject = "O=Example".into(); // no CN either
        let config = MtlsConfig { principal_from: PrincipalFrom::San, ..Default::default() };
        assert_eq!(accept(&c, &config, false).unwrap().id, "AA:BB:CC");
    }

    #[test]
    fn an_unknown_principal_from_falls_back_to_cn() {
        // A typo must not silently switch every identity to a fingerprint.
        assert_eq!(PrincipalFrom::parse(Some("cnn")), PrincipalFrom::Cn);
        assert_eq!(PrincipalFrom::parse(None), PrincipalFrom::Cn);
        assert_eq!(PrincipalFrom::parse(Some(" san ")), PrincipalFrom::San);
    }

    #[test]
    fn an_allowlist_refuses_a_certificate_that_is_not_on_it() {
        let config = MtlsConfig {
            allowed_subjects: vec!["bob".into()],
            ..Default::default()
        };
        let err = accept(&cert(CertificateSource::Socket), &config, false).unwrap_err();
        assert_eq!(err, Rejection::SubjectNotAllowed { cn: Some("alice".into()) });
    }

    #[test]
    fn an_allowlist_refuses_a_certificate_with_NO_cn_at_all() {
        // "Missing" must not read as "no opinion" — that would let a certificate
        // with no CN past a list of permitted CNs.
        let mut c = cert(CertificateSource::Socket);
        c.subject = "O=Example".into();
        let config = MtlsConfig { allowed_subjects: vec!["alice".into()], ..Default::default() };
        assert_eq!(
            accept(&c, &config, false).unwrap_err(),
            Rejection::SubjectNotAllowed { cn: None }
        );
    }

    #[test]
    fn an_empty_allowlist_allows_any_VERIFIED_certificate() {
        let config = MtlsConfig::default();
        assert!(accept(&cert(CertificateSource::Socket), &config, false).is_ok());
    }

    #[test]
    fn the_issuer_allowlist_is_checked_too() {
        let config = MtlsConfig {
            allowed_issuers: vec!["Other CA".into()],
            ..Default::default()
        };
        assert_eq!(
            accept(&cert(CertificateSource::Socket), &config, false).unwrap_err(),
            Rejection::IssuerNotAllowed { issuer: Some("Example CA".into()) }
        );
    }

    #[test]
    fn the_trust_check_happens_BEFORE_the_allowlists() {
        // Ordering matters for what a log says: a forwarded certificate on an
        // untrusted surface is refused for that reason, not for failing a list
        // it should never have been measured against.
        let config = MtlsConfig { allowed_subjects: vec!["nobody".into()], ..Default::default() };
        assert_eq!(
            accept(&cert(CertificateSource::Header), &config, false).unwrap_err(),
            Rejection::UntrustedSource
        );
    }

    #[test]
    fn dn_fields_parse_across_separator_conventions() {
        // Three stacks, three separators. A DN rendered `/CN=a/O=b` yielding no
        // CN would fall back to the fingerprint and make an allowlist match
        // nothing — a silent lockout rather than an error.
        assert_eq!(dn_field("CN=a,O=b", "CN").as_deref(), Some("a"));
        assert_eq!(dn_field("/CN=a/O=b", "CN").as_deref(), Some("a"));
        assert_eq!(dn_field("CN=a\nO=b", "CN").as_deref(), Some("a"));
        assert_eq!(dn_field("O=b", "CN"), None);
    }

    #[test]
    fn a_dn_value_may_contain_an_equals_sign() {
        assert_eq!(dn_field("CN=a=b,O=c", "CN").as_deref(), Some("a=b"));
    }

    #[test]
    fn dn_keys_are_matched_case_insensitively() {
        assert_eq!(dn_field("cn=a", "CN").as_deref(), Some("a"));
    }

    #[test]
    fn the_source_is_recorded_for_audit() {
        // A socket-verified certificate and a forwarded one are not equally
        // strong, and an audit has to be able to tell them apart.
        let p = accept(&cert(CertificateSource::Header), &MtlsConfig::default(), true).unwrap();
        assert_eq!(p.certificate_source, CertificateSource::Header);
    }

    #[test]
    fn node_flat_name_matches_get_peer_certificate() {
        assert_eq!(super::node_flat_name("O=Example\nCN=alice"), "O=Example,CN=alice");
        assert_eq!(super::node_flat_name("O=Example\\, Inc.\nCN=Smith\\, John"), "O=Example, Inc.,CN=Smith, John");
        assert_eq!(super::node_flat_name("OU=a\nCN=x\nOU=b"), "OU=a,b,CN=x");
    }
}
