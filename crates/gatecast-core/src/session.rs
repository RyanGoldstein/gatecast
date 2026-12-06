//! Session handoff (`docs/SESSION.md`): the pure part — which request is which,
//! the token's exact bytes, the cookie and CORS headers, and removing the cookie
//! from what is forwarded. The signing and the verification are the caller's
//! (a signer callback; `oidc::verify_signed`).
//!
//! ⚠ The SAME functions as TypeScript's `src/session-core.ts`, held to the
//! shared corpus `packages/gatecast/test/fixtures/session.json`.

use crate::base64;
use crate::json::Value;

/// Default cookie name: the `__Host-` prefix makes the browser enforce
/// host-only, `Secure` and `Path=/`.
pub const DEFAULT_COOKIE: &str = "__Host-gatecast-session";
/// Default token lifetime.
pub const DEFAULT_TTL_SECONDS: u64 = 900;
/// The largest accepted `PUT` body.
pub const MAX_BODY_BYTES: usize = 4096;

/// Claims a session token sets itself, never copied from the caller's
/// (`session.mint.claims`). `uid` is the token's own too. ⇄ TypeScript
/// `SESSION_RESERVED_CLAIMS`.
pub const RESERVED_CLAIMS: [&str; 6] = ["iss", "aud", "exp", "nbf", "iat", "jti"];

/// The longest session token minted: it becomes a cookie, and a browser drops
/// a cookie over 4096 bytes (name and attributes included) without saying so.
/// ⇄ TypeScript `MAX_SESSION_TOKEN_BYTES`.
pub const MAX_TOKEN_BYTES: usize = 3800;

/// Which of the caller's verified claims a minted token carries
/// (`session.mint.claims`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CopyClaims {
    /// Every claim but [`RESERVED_CLAIMS`] and `uid`.
    All,
    /// Only these, when present.
    Only(Vec<String>),
}

/// A claim name the token sets itself: refused in `session.mint.claims`.
pub fn reserved_claim(name: &str) -> bool {
    name == "uid" || RESERVED_CLAIMS.contains(&name)
}

/// The caller's claims to copy, or `None` for none. ⇄ TypeScript `copiedClaims`.
pub fn copied_claims(source: Option<&crate::json::Map>, which: Option<&CopyClaims>) -> Option<crate::json::Map> {
    let (source, which) = (source?, which?);
    let out: crate::json::Map = match which {
        CopyClaims::All => source.iter().filter(|(k, _)| !reserved_claim(k)).map(|(k, v)| (k.clone(), v.clone())).collect(),
        CopyClaims::Only(names) => names.iter().filter_map(|n| source.get(n).map(|v| (n.clone(), v.clone()))).collect(),
    };
    (!out.is_empty()).then_some(out)
}

/// What a request to the session endpoint is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Route {
    Mint,
    Accept,
    Clear,
    Preflight,
    /// 405 with this `Allow`.
    MethodNotAllowed(&'static str),
    /// Not a session host: the path is not served (404).
    NotServed,
}

/// A host pattern: exact, or `*.` followed by a suffix (one label or more).
pub fn host_matches(pattern: &str, host: &str) -> bool {
    let host = host.split(':').next().unwrap_or("").to_ascii_lowercase();
    let pattern = pattern.to_ascii_lowercase();
    match pattern.strip_prefix("*.") {
        Some(suffix) => host.len() > suffix.len() + 1 && host.ends_with(&format!(".{suffix}")),
        None => host == pattern,
    }
}

/// Route a request by host and method. Mint hosts win when a host is on both
/// lists.
pub fn route(method: &str, host: &str, mint_hosts: &[String], accept_hosts: &[String]) -> Route {
    if mint_hosts.iter().any(|p| host_matches(p, host)) {
        return if method == "POST" { Route::Mint } else { Route::MethodNotAllowed("POST") };
    }
    if accept_hosts.iter().any(|p| host_matches(p, host)) {
        return match method {
            "PUT" => Route::Accept,
            "DELETE" => Route::Clear,
            "OPTIONS" => Route::Preflight,
            _ => Route::MethodNotAllowed("PUT, DELETE, OPTIONS"),
        };
    }
    Route::NotServed
}

/// A route's session (the route already matched the request): POST mints
/// when it mints; PUT, DELETE and OPTIONS are the accept side's when it
/// accepts; anything else is 405 with the methods it serves. ⇄ TypeScript
/// `sessionRouteByMethod`.
pub fn route_by_method(method: &str, mints: bool, accepts: bool) -> Route {
    if mints && method == "POST" {
        return Route::Mint;
    }
    if accepts {
        match method {
            "PUT" => return Route::Accept,
            "DELETE" => return Route::Clear,
            "OPTIONS" => return Route::Preflight,
            _ => {}
        }
    }
    match (mints, accepts) {
        (true, true) => Route::MethodNotAllowed("POST, PUT, DELETE, OPTIONS"),
        (true, false) => Route::MethodNotAllowed("POST"),
        (false, true) => Route::MethodNotAllowed("PUT, DELETE, OPTIONS"),
        (false, false) => Route::NotServed,
    }
}

/// Whether a cross-origin caller may use the accept side: no `Origin` (not a
/// browser cross-site call), or one on the list exactly.
pub fn origin_allowed(origin: Option<&str>, allowed: &[String]) -> bool {
    match origin {
        None => true,
        Some(o) => allowed.iter().any(|a| a == o),
    }
}

/// CORS response headers for an allowed `origin` (none without one).
pub fn cors_headers(origin: Option<&str>, preflight: bool) -> Vec<(&'static str, String)> {
    let Some(origin) = origin else { return Vec::new() };
    let mut out = vec![
        ("access-control-allow-origin", origin.to_string()),
        ("access-control-allow-credentials", "true".into()),
        ("vary", "Origin".into()),
    ];
    if preflight {
        out.push(("access-control-allow-methods", "PUT, DELETE".into()));
        out.push(("access-control-allow-headers", "content-type".into()));
        out.push(("access-control-max-age", "600".into()));
    }
    out
}

fn b64url(bytes: &[u8]) -> String {
    base64::encode_url_unpadded(bytes)
}

/// The JWS signing input (`header.payload`, base64url) for a token: the bytes
/// a signer signs. Header and payload keys in a fixed order, so both runtimes
/// produce the same bytes.
///
/// Copied claims (`session.mint.claims`) come first; the token's own `aud`,
/// `uid`, `iat` and `exp` follow and win. ⇄ TypeScript `sessionSigningInput`.
pub fn signing_input(kid: Option<&str>, audience: &[String], uid: &str, iat: u64, exp: u64, claims: Option<&crate::json::Map>) -> String {
    let mut header = crate::json::Map::new();
    header.insert("alg".into(), Value::String("EdDSA".into()));
    header.insert("typ".into(), Value::String("JWT".into()));
    if let Some(kid) = kid {
        header.insert("kid".into(), Value::String(kid.into()));
    }
    // An existing key keeps its place, as in a JavaScript object spread.
    let mut payload = claims.cloned().unwrap_or_default();
    payload.insert(
        "aud".into(),
        match audience {
            [one] => Value::String(one.clone()),
            many => Value::Array(many.iter().map(|a| Value::String(a.clone())).collect()),
        },
    );
    payload.insert("uid".into(), Value::String(uid.into()));
    payload.insert("iat".into(), Value::Number(iat.to_string()));
    payload.insert("exp".into(), Value::Number(exp.to_string()));
    format!("{}.{}", b64url(Value::Object(header).to_string().as_bytes()), b64url(Value::Object(payload).to_string().as_bytes()))
}

/// The token: the signing input and its signature.
pub fn assemble(signing_input: &str, signature: &[u8]) -> String {
    format!("{signing_input}.{}", b64url(signature))
}

/// The mint response body.
pub fn mint_body(token: &str, exp: u64) -> String {
    format!(r#"{{"token":{},"expiresAt":{}}}"#, Value::String(token.into()).to_string(), exp * 1000)
}

/// `Set-Cookie` keeping `token` until `max_age` seconds from now.
pub fn set_cookie(name: &str, token: &str, max_age: u64) -> String {
    format!("{name}={token}; Path=/; HttpOnly; Secure; SameSite=Strict; Max-Age={max_age}")
}

/// `Set-Cookie` removing it.
pub fn clear_cookie(name: &str) -> String {
    format!("{name}=; Path=/; HttpOnly; Secure; SameSite=Strict; Max-Age=0")
}

/// The token in a `PUT` body `{"token": "…"}`, or `None` if it has none.
pub fn token_from_body(body: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(body).ok()?;
    // A leading byte-order mark is dropped, as TypeScript's `TextDecoder` does.
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    match crate::json::parse(text)?.as_object()?.get("token")? {
        Value::String(t) if !t.is_empty() => Some(t.clone()),
        _ => None,
    }
}

/// The value of cookie `name` in a `Cookie` header.
pub fn cookie_value(header: &str, name: &str) -> Option<String> {
    header.split(';').map(str::trim).find_map(|pair| {
        let (k, v) = pair.split_once('=')?;
        (k == name).then(|| v.to_string())
    })
}

/// A `Cookie` header without cookie `name`; `None` when nothing is left.
pub fn strip_cookie(header: &str, name: &str) -> Option<String> {
    let kept: Vec<&str> = header
        .split(';')
        .map(str::trim)
        .filter(|pair| !pair.is_empty() && pair.split_once('=').map_or(*pair, |(k, _)| k) != name)
        .collect();
    (!kept.is_empty()).then(|| kept.join("; "))
}
