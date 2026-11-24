//! A client certificate's identity, as TypeScript's `mtls` plugin reads it
//! from Node's `X509Certificate`: `subject` / `issuer` (relative names in
//! certificate order, one per line, `,+"\<>;` escaped), `fingerprint256`
//! (upper-case hex, colon-separated) and `subjectAltName`
//! (`DNS:a, IP Address:1.2.3.4, email:x, URI:y`). The decision on top —
//! allowlists, which field is the principal, trusted surface — is
//! `gatecast_core::mtls::accept`. Pinned against Node by gatecast's
//! `test/conformance/mtls-identity.conformance.test.ts`.

use gatecast_core::mtls::{CertificateIdentity, CertificateSource};
use x509_parser::prelude::*;

fn short_name(oid: &x509_parser::der_parser::oid::Oid) -> String {
    match oid.to_id_string().as_str() {
        "2.5.4.6" => "C".into(),
        "2.5.4.8" => "ST".into(),
        "2.5.4.7" => "L".into(),
        "2.5.4.10" => "O".into(),
        "2.5.4.11" => "OU".into(),
        "2.5.4.3" => "CN".into(),
        "2.5.4.5" => "serialNumber".into(),
        "2.5.4.4" => "SN".into(),
        "2.5.4.42" => "GN".into(),
        "2.5.4.12" => "title".into(),
        "1.2.840.113549.1.9.1" => "emailAddress".into(),
        "0.9.2342.19200300.100.1.25" => "DC".into(),
        "0.9.2342.19200300.100.1.1" => "UID".into(),
        other => other.into(),
    }
}

fn escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for (i, c) in value.chars().enumerate() {
        let edge =
            (i == 0 && (c == ' ' || c == '#')) || (i + 1 == value.chars().count() && c == ' ');
        if matches!(c, ',' | '+' | '"' | '\\' | '<' | '>' | ';') || edge {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

fn name(n: &X509Name<'_>) -> String {
    n.iter_rdn()
        .flat_map(|rdn| rdn.iter())
        .map(|atv| {
            let value = atv
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|_| String::from_utf8_lossy(atv.attr_value().data).into_owned());
            format!("{}={}", short_name(atv.attr_type()), escape(&value))
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn ip(bytes: &[u8]) -> String {
    match bytes.len() {
        4 => bytes
            .iter()
            .map(u8::to_string)
            .collect::<Vec<_>>()
            .join("."),
        16 => bytes
            .chunks(2)
            .map(|c| format!("{:X}", u16::from_be_bytes([c[0], c[1]])))
            .collect::<Vec<_>>()
            .join(":"),
        _ => "<invalid>".into(),
    }
}

fn san(cert: &X509Certificate<'_>) -> Option<String> {
    let ext = cert.subject_alternative_name().ok().flatten()?;
    let parts: Vec<String> = ext
        .value
        .general_names
        .iter()
        .map(|n| match n {
            GeneralName::DNSName(d) => format!("DNS:{d}"),
            GeneralName::IPAddress(b) => format!("IP Address:{}", ip(b)),
            GeneralName::RFC822Name(e) => format!("email:{e}"),
            GeneralName::URI(u) => format!("URI:{u}"),
            GeneralName::DirectoryName(d) => format!("DirName:{}", name(d).replace('\n', "/")),
            GeneralName::RegisteredID(o) => format!("Registered ID:{}", o.to_id_string()),
            _ => "othername:<unsupported>".into(),
        })
        .collect();
    (!parts.is_empty()).then(|| parts.join(", "))
}

/// The identity of a DER certificate.
pub fn identity_from_der(der: &[u8], source: CertificateSource) -> Option<CertificateIdentity> {
    let (_, cert) = X509Certificate::from_der(der).ok()?;
    let digest = ring::digest::digest(&ring::digest::SHA256, der);
    let fingerprint = digest
        .as_ref()
        .iter()
        .map(|b| format!("{b:02X}"))
        .collect::<Vec<_>>()
        .join(":");
    Some(CertificateIdentity {
        subject: name(cert.subject()),
        issuer: name(cert.issuer()),
        fingerprint,
        subject_alt_name: san(&cert),
        source,
    })
}

/// The identity of the first certificate in a PEM block.
pub fn identity_from_pem(pem: &str, source: CertificateSource) -> Option<CertificateIdentity> {
    let (_, block) = x509_parser::pem::parse_x509_pem(pem.trim_start().as_bytes()).ok()?;
    identity_from_der(&block.contents, source)
}

/// A FORWARDED certificate: an ALB URL-encodes the PEM, so a value holding a
/// `%` is decoded first (`decodeURIComponent`; malformed → none).
pub fn identity_from_header(raw: &str) -> Option<CertificateIdentity> {
    let pem = if raw.contains('%') {
        decode_uri_component(raw)?
    } else {
        raw.to_string()
    };
    identity_from_pem(&pem, CertificateSource::Header)
}

fn decode_uri_component(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = std::str::from_utf8(bytes.get(i + 1..i + 3)?).ok()?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}
