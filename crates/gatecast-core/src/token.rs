//! Where a bearer credential may come from.
//!
//! Byte-compatible with `auth/token-sources.ts`. Extraction only — nothing here
//! validates a token, and that separation is deliberate: "where may a credential
//! arrive from" is a policy question with security consequences of its own, and
//! it should be answerable without a signing key or a network.
//!
//! ⚠ **`query` is opt-in, and stays opt-in.** A token in a query string is
//! written to the proxy's own access log, to every load balancer and CDN log in
//! front of it, to browser history, and to the `Referer` header of anything the
//! page subsequently loads. It is the one transport that leaks a live credential
//! into systems that were never meant to hold one. It is also the easiest to
//! make work, which is exactly why the default has to refuse it rather than
//! leaving it to whoever is in a hurry.

/// The transports a token may arrive on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokenSource {
    Bearer,
    Cookie,
    Subprotocol,
    Header,
    Query,
}

impl TokenSource {
    pub fn as_str(self) -> &'static str {
        match self {
            TokenSource::Bearer => "bearer",
            TokenSource::Cookie => "cookie",
            TokenSource::Subprotocol => "subprotocol",
            TokenSource::Header => "header",
            TokenSource::Query => "query",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        match name.trim() {
            "bearer" => Some(TokenSource::Bearer),
            "cookie" => Some(TokenSource::Cookie),
            "subprotocol" => Some(TokenSource::Subprotocol),
            "header" => Some(TokenSource::Header),
            "query" => Some(TokenSource::Query),
            _ => None,
        }
    }
}

/// Evaluation order. **Not** the order a deployment writes its configuration in.
///
/// Fixed here so the transport a token is taken from cannot be changed by
/// reordering a config list — which would be an invisible way to alter which
/// credential wins when a request carries two.
pub const ALL_TOKEN_SOURCES: [TokenSource; 5] = [
    TokenSource::Bearer,
    TokenSource::Cookie,
    TokenSource::Subprotocol,
    TokenSource::Header,
    TokenSource::Query,
];

/// Everything except `query`. See the module docs for why.
pub const DEFAULT_TOKEN_SOURCES: [TokenSource; 4] = [
    TokenSource::Bearer,
    TokenSource::Cookie,
    TokenSource::Subprotocol,
    TokenSource::Header,
];

pub const DEFAULT_COOKIE_NAME: &str = "access_token";
pub const DEFAULT_QUERY_PARAM: &str = "access_token";
pub const DEFAULT_HEADER_NAME: &str = "x-access-token";

/// Parse a configured list, keeping [`ALL_TOKEN_SOURCES`] order and dropping
/// anything unrecognised.
pub fn parse_token_sources(names: &[&str]) -> Vec<TokenSource> {
    ALL_TOKEN_SOURCES
        .iter()
        .copied()
        .filter(|source| names.iter().any(|n| n.trim() == source.as_str()))
        .collect()
}

/// Names in a configured list that are not token sources.
///
/// Returned rather than ignored: a typo like `subprotocal` would otherwise
/// silently narrow the allowlist, and a narrower allowlist fails as "my token
/// stopped working" somewhere far from the configuration that caused it.
pub fn unknown_token_sources(names: &[&str]) -> Vec<String> {
    names
        .iter()
        .map(|n| n.trim())
        .filter(|n| !n.is_empty() && TokenSource::parse(n).is_none())
        .map(|n| n.to_string())
        .collect()
}

/// The request fields extraction needs.
pub struct TokenRequest<'a> {
    pub url: &'a str,
    /// Lowercased header names paired with their values.
    pub headers: &'a [(String, String)],
}

impl<'a> TokenRequest<'a> {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(n, _)| n == name).map(|(_, v)| v.as_str())
    }
}

/// Where extraction should look and under what names.
pub struct TokenOptions<'a> {
    pub allow: &'a [TokenSource],
    pub cookie_name: &'a str,
    pub query_param: &'a str,
    pub header_name: &'a str,
    pub subprotocol_prefix: &'a str,
}

/// The WebSocket subprotocol prefix that carries a credential — TypeScript's
/// `DEFAULT_SUBPROTOCOL_PREFIX`.
pub const DEFAULT_SUBPROTOCOL_PREFIX: &str = "bearer.";

impl Default for TokenOptions<'_> {
    fn default() -> Self {
        TokenOptions {
            allow: &DEFAULT_TOKEN_SOURCES,
            cookie_name: DEFAULT_COOKIE_NAME,
            query_param: DEFAULT_QUERY_PARAM,
            header_name: DEFAULT_HEADER_NAME,
            // TypeScript's DEFAULT_SUBPROTOCOL_PREFIX — what gatecast's own
            // browser client sends. `access_token.` here meant a client that
            // worked against one runtime failed authentication against the other.
            subprotocol_prefix: DEFAULT_SUBPROTOCOL_PREFIX,
        }
    }
}

/// A token and the transport it arrived on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtractedToken {
    pub token: String,
    pub source: TokenSource,
}

/// `Authorization: Bearer <token>`, case-insensitive on the scheme.
fn from_bearer(req: &TokenRequest) -> Option<String> {
    let value = req.header("authorization")?;
    let rest = value.strip_prefix("Bearer").or_else(|| {
        // Case-insensitive without allocating for the common path.
        let (head, tail) = value.split_at_checked(6)?;
        head.eq_ignore_ascii_case("Bearer").then_some(tail)
    })?;
    // At least one space is required — `BearerXYZ` is not a bearer token.
    if !rest.starts_with([' ', '\t']) {
        return None;
    }
    let token = rest.trim();
    (!token.is_empty()).then(|| token.to_string())
}

fn from_cookie(req: &TokenRequest, name: &str) -> Option<String> {
    let header = req.header("cookie")?;
    for part in header.split(';') {
        let eq = part.find('=')?;
        if part[..eq].trim() != name {
            continue;
        }
        let value = part[eq + 1..].trim();
        if value.is_empty() {
            return None;
        }
        return Some(percent_decode(value));
    }
    None
}

/// Minimal percent-decoding, matching `decodeURIComponent` for the shapes a
/// cookie value takes. Invalid escapes are left literal rather than throwing:
/// a malformed cookie should fail to authenticate, not fail the request.
fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hex = &value[i + 1..i + 3];
            if let Ok(byte) = u8::from_str_radix(hex, 16) {
                out.push(byte);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn from_query(req: &TokenRequest, param: &str) -> Option<String> {
    let q = req.url.find('?')?;
    for pair in req.url[q + 1..].split('&') {
        let (name, value) = match pair.find('=') {
            Some(eq) => (&pair[..eq], &pair[eq + 1..]),
            None => (pair, ""),
        };
        // Query keys are percent-encoded too, and `+` means space.
        if percent_decode(&name.replace('+', " ")) != param {
            continue;
        }
        let decoded = percent_decode(&value.replace('+', " "));
        return (!decoded.is_empty()).then_some(decoded);
    }
    None
}

fn from_header(req: &TokenRequest, name: &str) -> Option<String> {
    let value = req.header(&name.to_ascii_lowercase())?.trim();
    (!value.is_empty()).then(|| value.to_string())
}

fn from_subprotocol(req: &TokenRequest, prefix: &str) -> Option<String> {
    let offered = req.header("sec-websocket-protocol")?;
    for protocol in offered.split(',') {
        let protocol = protocol.trim();
        if let Some(token) = protocol.strip_prefix(prefix) {
            if !token.is_empty() {
                return Some(token.to_string());
            }
        }
    }
    None
}

/// Take the first token found, in [`ALL_TOKEN_SOURCES`] order.
pub fn extract_token(req: &TokenRequest, options: &TokenOptions) -> Option<ExtractedToken> {
    for source in ALL_TOKEN_SOURCES {
        if !options.allow.contains(&source) {
            continue;
        }
        let token = match source {
            TokenSource::Bearer => from_bearer(req),
            TokenSource::Cookie => from_cookie(req, options.cookie_name),
            TokenSource::Query => from_query(req, options.query_param),
            TokenSource::Header => from_header(req, options.header_name),
            TokenSource::Subprotocol => from_subprotocol(req, options.subprotocol_prefix),
        };
        if let Some(token) = token {
            return Some(ExtractedToken { token, source });
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req<'a>(url: &'a str, headers: &'a [(String, String)]) -> TokenRequest<'a> {
        TokenRequest { url, headers }
    }

    fn hdrs(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs.iter().map(|(a, b)| (a.to_string(), b.to_string())).collect()
    }

    #[test]
    fn query_is_refused_by_default() {
        // The whole point of the default. A token here leaks into access logs,
        // CDN logs, browser history and the Referer header.
        let h = hdrs(&[]);
        let r = req("/?access_token=leaky", &h);
        assert_eq!(extract_token(&r, &TokenOptions::default()), None);
    }

    #[test]
    fn query_works_when_explicitly_allowed() {
        let h = hdrs(&[]);
        let r = req("/?access_token=deliberate", &h);
        let options = TokenOptions { allow: &[TokenSource::Query], ..Default::default() };
        assert_eq!(
            extract_token(&r, &options),
            Some(ExtractedToken { token: "deliberate".into(), source: TokenSource::Query })
        );
    }

    #[test]
    fn bearer_wins_over_cookie_regardless_of_config_order() {
        // Evaluation order is fixed, so reordering a config list cannot silently
        // change which credential is used when a request carries two.
        let h = hdrs(&[("authorization", "Bearer from-header"), ("cookie", "access_token=from-cookie")]);
        let r = req("/", &h);
        let reversed = [TokenSource::Cookie, TokenSource::Bearer];
        let options = TokenOptions { allow: &reversed, ..Default::default() };
        assert_eq!(extract_token(&r, &options).unwrap().source, TokenSource::Bearer);
    }

    #[test]
    fn bearer_is_case_insensitive_but_needs_a_space() {
        let h = hdrs(&[("authorization", "bearer lower")]);
        assert_eq!(extract_token(&req("/", &h), &TokenOptions::default()).unwrap().token, "lower");

        // `BearerXYZ` is not a bearer token, and reading it as one would accept
        // a credential the client never framed as such.
        let bad = hdrs(&[("authorization", "BearerXYZ")]);
        assert_eq!(extract_token(&req("/", &bad), &TokenOptions::default()), None);
    }

    #[test]
    fn an_empty_bearer_is_not_a_token() {
        let h = hdrs(&[("authorization", "Bearer   ")]);
        assert_eq!(extract_token(&req("/", &h), &TokenOptions::default()), None);
    }

    #[test]
    fn a_cookie_value_is_percent_decoded() {
        let h = hdrs(&[("cookie", "other=x; access_token=a%2Eb%2Dc")]);
        assert_eq!(
            extract_token(&req("/", &h), &TokenOptions::default()).unwrap().token,
            "a.b-c"
        );
    }

    #[test]
    fn an_empty_cookie_is_not_a_token() {
        let h = hdrs(&[("cookie", "access_token=")]);
        assert_eq!(extract_token(&req("/", &h), &TokenOptions::default()), None);
    }

    #[test]
    fn a_cookie_name_must_match_exactly() {
        // `xaccess_token` must not satisfy a rule about `access_token`.
        let h = hdrs(&[("cookie", "xaccess_token=nope")]);
        assert_eq!(extract_token(&req("/", &h), &TokenOptions::default()), None);
    }

    #[test]
    fn a_subprotocol_carries_the_token_after_its_prefix() {
        let h = hdrs(&[("sec-websocket-protocol", "chat, bearer.abc123")]);
        let got = extract_token(&req("/", &h), &TokenOptions::default()).unwrap();
        assert_eq!(got.token, "abc123");
        assert_eq!(got.source, TokenSource::Subprotocol);
    }

    #[test]
    fn a_bare_prefix_with_no_token_is_not_a_token() {
        let h = hdrs(&[("sec-websocket-protocol", "bearer.")]);
        assert_eq!(extract_token(&req("/", &h), &TokenOptions::default()), None);
    }

    #[test]
    fn an_unknown_source_name_is_reported_not_ignored() {
        // A typo would otherwise narrow the allowlist silently, and surface far
        // away as "my token stopped working".
        assert_eq!(unknown_token_sources(&["bearer", "subprotocal"]), vec!["subprotocal"]);
        assert!(unknown_token_sources(&["bearer", "cookie"]).is_empty());
    }

    #[test]
    fn parsing_keeps_canonical_order_not_config_order() {
        assert_eq!(
            parse_token_sources(&["query", "bearer"]),
            vec![TokenSource::Bearer, TokenSource::Query]
        );
    }

    #[test]
    fn nothing_is_extracted_from_an_empty_request() {
        let h = hdrs(&[]);
        assert_eq!(extract_token(&req("/", &h), &TokenOptions::default()), None);
    }
}
