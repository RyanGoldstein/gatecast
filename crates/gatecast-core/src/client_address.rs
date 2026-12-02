//! The client's address, for limits, IP lists and logs (`docs/LIMITS.md` §1).
//!
//! ⚠ NEVER for auth or provenance: those read the socket's peer only. A
//! forwarding header is written by whoever sent the request; this trusts the
//! part of it that proxies we were told about wrote, and nothing else.
//!
//! The SAME algorithm as TypeScript's `client-address.ts`, held to the shared
//! corpus `packages/gatecast/test/fixtures/client-address.json`.

use crate::net::{matches_any, normalize_address};

/// Which header the trusted proxies write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ClientHeader {
    /// `X-Forwarded-For` (ALB, CloudFront, most proxies). The default.
    #[default]
    XForwardedFor,
    /// RFC 7239 `Forwarded`, its `for=` parameters.
    Forwarded,
}

impl ClientHeader {
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "x-forwarded-for" => Some(ClientHeader::XForwardedFor),
            "forwarded" => Some(ClientHeader::Forwarded),
            _ => None,
        }
    }

    /// The header's (lowercase) name.
    pub fn name(self) -> &'static str {
        match self {
            ClientHeader::XForwardedFor => "x-forwarded-for",
            ClientHeader::Forwarded => "forwarded",
        }
    }
}

/// Check a `trustedProxies` list: every rule an IPv4 address or CIDR, an IPv6
/// address, or `private`. ⚠ `*` is refused: trusting every peer lets every
/// client choose its own address.
pub fn check_trusted_proxies(rules: &[String]) -> Result<(), String> {
    for rule in rules {
        let rule = rule.trim();
        if rule == "*" {
            return Err("trustedProxies: `*` would let every client choose its own address".into());
        }
        if rule == "private" {
            continue;
        }
        let valid = match rule.split_once('/') {
            Some((base, bits)) => {
                is_ipv4(base) && !bits.is_empty() && bits.bytes().all(|b| b.is_ascii_digit()) && bits.parse::<u32>().is_ok_and(|b| b <= 32)
            }
            None => ip_literal(rule).is_some(),
        };
        if !valid {
            return Err(format!("trustedProxies: {rule:?} is not an IPv4 address or CIDR, or an IPv6 address"));
        }
    }
    Ok(())
}

fn is_ipv4(value: &str) -> bool {
    let parts: Vec<&str> = value.split('.').collect();
    parts.len() == 4
        && parts.iter().all(|p| {
            !p.is_empty() && p.len() <= 3 && p.bytes().all(|b| b.is_ascii_digit()) && p.parse::<u16>().is_ok_and(|o| o <= 255)
        })
}

/// An IP literal, normalised; `None` for anything else (a name, `unknown`, an
/// obfuscated identifier, a zone index).
fn ip_literal(value: &str) -> Option<String> {
    if value.contains('%') {
        return None;
    }
    if is_ipv4(value) {
        return Some(value.to_string());
    }
    value.parse::<std::net::Ipv6Addr>().ok().map(|_| normalize_address(value))
}

/// One hop's address: an IP, with an optional port (`1.2.3.4:80`,
/// `[2001:db8::1]:80`) or brackets.
fn hop_address(raw: &str) -> Option<String> {
    let raw = raw.trim();
    if let Some(rest) = raw.strip_prefix('[') {
        let (inside, after) = rest.split_once(']')?;
        if !(after.is_empty() || after.strip_prefix(':').is_some_and(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))) {
            return None;
        }
        return inside.parse::<std::net::Ipv6Addr>().ok().filter(|_| !inside.contains('%')).map(|_| normalize_address(inside));
    }
    if let Some((host, port)) = raw.split_once(':') {
        // One colon: IPv4 with a port. More: a bare IPv6 address.
        if !port.contains(':') {
            return (is_ipv4(host) && !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit())).then(|| host.to_string());
        }
    }
    ip_literal(raw)
}

/// The hops a header lists, left to right; `None` for a hop that is not an
/// address.
fn hops(header: ClientHeader, values: &[&str]) -> Vec<Option<String>> {
    let joined = values.join(",");
    let elements = joined.split(',').map(str::trim).filter(|e| !e.is_empty());
    match header {
        ClientHeader::XForwardedFor => elements.map(hop_address).collect(),
        ClientHeader::Forwarded => elements
            .map(|element| {
                element
                    .split(';')
                    .filter_map(|pair| pair.split_once('='))
                    .find(|(k, _)| k.trim().eq_ignore_ascii_case("for"))
                    .and_then(|(_, v)| {
                        let v = v.trim();
                        let v = v.strip_prefix('"').and_then(|v| v.strip_suffix('"')).unwrap_or(v);
                        hop_address(v)
                    })
            })
            .collect(),
    }
}

/// The client's address: the socket peer, unless the peer is a trusted proxy;
/// then the header's hops are read from the RIGHT, and the first one that is
/// not itself trusted is the client. A hop that is not an address stops the
/// walk at the last trusted hop: nothing to its left was written by a proxy we
/// trust. `trusted` is expanded (`net::expand_rules`).
pub fn client_address(peer: Option<&str>, trusted: &[String], header: ClientHeader, values: &[&str]) -> Option<String> {
    let mut current = normalize_address(peer?);
    if trusted.is_empty() || !matches_any(Some(&current), trusted) {
        return Some(current);
    }
    for hop in hops(header, values).into_iter().rev() {
        let Some(address) = hop else { return Some(current) };
        current = address;
        if !matches_any(Some(&current), trusted) {
            break;
        }
    }
    Some(current)
}

/// `clientAddress` — which peers are trusted proxies and which header they
/// write. The default trusts none: the client is the socket peer.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClientAddressConfig {
    /// Expanded (`net::expand_rules`) and checked (`check_trusted_proxies`).
    pub trusted: Vec<String>,
    pub header: ClientHeader,
}

impl ClientAddressConfig {
    /// Checked and expanded.
    pub fn new(trusted_proxies: &[String], header: ClientHeader) -> Result<Self, String> {
        check_trusted_proxies(trusted_proxies)?;
        let trusted = crate::net::expand_rules(&trusted_proxies.iter().map(|r| r.trim().to_string()).collect::<Vec<_>>());
        Ok(ClientAddressConfig { trusted, header })
    }

    /// The client of a request with these headers from this peer.
    pub fn of(&self, peer: Option<&str>, headers: &http::HeaderMap) -> Option<String> {
        let values: Vec<&str> = if self.trusted.is_empty() {
            Vec::new()
        } else {
            headers.get_all(self.header.name()).iter().filter_map(|v| v.to_str().ok()).collect()
        };
        client_address(peer, &self.trusted, self.header, &values)
    }
}
