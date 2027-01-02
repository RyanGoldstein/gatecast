//! Session handoff: the `<prefix>/session` endpoint (`docs/SESSION.md`). The
//! decisions are `gatecast_core::session` (shared with TypeScript); this reads
//! requests, calls the signer and the verifier, and answers.
//! ⇄ TypeScript `src/session.ts`.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use gatecast_core::auth::AuthSelector;
use gatecast_core::session::{self as core, Route};
use http::{HeaderValue, Response, StatusCode};
use http_body_util::{BodyExt, Full};

use crate::{ProxyBody, ProxyConfig, UpstreamBody};

/// Signs a token's signing input; returns the 64-byte Ed25519 signature. A KMS
/// or HSM call, or [`LocalEd25519Signer`].
pub trait SessionSigner: Send + Sync {
    fn sign<'a>(&'a self, input: &'a [u8]) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, String>> + Send + 'a>>;
}

/// An anonymous token's `uid`: this, then a random id. ⇄ TypeScript `ANONYMOUS_PREFIX`.
pub const ANONYMOUS_PREFIX: &str = "anonymous:";

/// A signer over a local Ed25519 private key (PKCS#8 PEM).
pub struct LocalEd25519Signer(ring::signature::Ed25519KeyPair);

impl LocalEd25519Signer {
    pub fn from_pem(pem: &str) -> Result<Self, String> {
        let der = rustls_pemfile::private_key(&mut pem.as_bytes())
            .map_err(|e| e.to_string())?
            .ok_or("no private key in the PEM")?;
        ring::signature::Ed25519KeyPair::from_pkcs8_maybe_unchecked(der.secret_der())
            .map(LocalEd25519Signer)
            .map_err(|_| "the key is not Ed25519 (PKCS#8)".to_string())
    }
}

impl SessionSigner for LocalEd25519Signer {
    fn sign<'a>(&'a self, input: &'a [u8]) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, String>> + Send + 'a>> {
        Box::pin(async move { Ok(self.0.sign(input).as_ref().to_vec()) })
    }
}

pub struct Mint {
    pub hosts: Vec<String>,
    pub auth: AuthSelector,
    pub audience: Vec<String>,
    pub ttl_seconds: u64,
    pub key_id: Option<String>,
    pub signer: Arc<dyn SessionSigner>,
    /// The caller's verified claims a token carries (`session.mint.claims`);
    /// `None` for none.
    pub claims: Option<core::CopyClaims>,
}

pub struct Accept {
    pub hosts: Vec<String>,
    pub audience: String,
    /// `{"keys":[…]}`: Ed25519 JWKs.
    pub jwks_json: String,
    pub origins: Vec<String>,
    pub cookie_name: String,
    pub max_lifetime_secs: u64,
    pub leeway_secs: u64,
}

/// The endpoint: its path and its two sides.
pub struct SessionConfig {
    pub path: String,
    pub mint: Option<Mint>,
    pub accept: Option<Accept>,
}

/// A base64 DER SPKI Ed25519 public key as a JWK (`OKP`, `Ed25519`).
pub fn spki_to_jwk(spki_base64: &str) -> Result<serde_json::Value, String> {
    use base64::Engine;
    const PREFIX: [u8; 12] = [0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00];
    let der = base64::engine::general_purpose::STANDARD
        .decode(spki_base64.trim())
        .map_err(|e| format!("not base64: {e}"))?;
    if der.len() != 44 || der[..12] != PREFIX {
        return Err("not an Ed25519 SubjectPublicKeyInfo".into());
    }
    Ok(serde_json::json!({ "kty": "OKP", "crv": "Ed25519", "x": gatecast_core::base64::encode_url_unpadded(&der[12..]) }))
}

fn answer(status: StatusCode, headers: Vec<(&str, String)>, body: String) -> Response<ProxyBody> {
    let mut response = Response::builder().status(status).header("cache-control", "no-store");
    for (k, v) in headers {
        if let Ok(v) = HeaderValue::from_str(&v) {
            response = response.header(k, v);
        }
    }
    response
        .body(Full::new(Bytes::from(body)).map_err(|never| match never {}).boxed())
        .expect("session response builds")
}

fn json_error(status: StatusCode, mut headers: Vec<(&'static str, String)>, error: &str) -> Response<ProxyBody> {
    headers.push(("content-type", "application/json".into()));
    answer(status, headers, format!(r#"{{"error":"{error}"}}"#))
}

/// Answer one request to the session path.
pub(crate) async fn serve(
    session: &SessionConfig,
    config: &Arc<ProxyConfig>,
    parts: &http::request::Parts,
    body: UpstreamBody,
    peer: Option<std::net::SocketAddr>,
    routed: bool,
) -> Response<ProxyBody> {
    let header = |name: &str| parts.headers.get(name).and_then(|v| v.to_str().ok());
    let host = header("host").map(str::to_string).or_else(|| parts.uri.host().map(str::to_string)).unwrap_or_default();
    let empty: Vec<String> = Vec::new();
    // A route's session: the route already matched; the method decides.
    let route = if routed {
        core::route_by_method(parts.method.as_str(), session.mint.is_some(), session.accept.is_some())
    } else {
        core::route(
            parts.method.as_str(),
            &host,
            session.mint.as_ref().map_or(&empty, |m| &m.hosts),
            session.accept.as_ref().map_or(&empty, |a| &a.hosts),
        )
    };
    let origin = header("origin");
    match route {
        Route::NotServed => json_error(StatusCode::NOT_FOUND, Vec::new(), "Not found"),
        Route::MethodNotAllowed(allow) => json_error(StatusCode::METHOD_NOT_ALLOWED, vec![("allow", allow.into())], "Method not allowed"),
        Route::Mint => {
            let mint = session.mint.as_ref().expect("routed to mint");
            let headers: Vec<(String, String)> = parts
                .headers
                .iter()
                .map(|(k, v)| (k.as_str().to_ascii_lowercase(), v.to_str().unwrap_or("").to_string()))
                .collect();
            let path = parts.uri.path_and_query().map(|p| p.as_str()).unwrap_or("/");
            let remote = peer.map(|p| p.ip().to_string());
            let connection = crate::auth::Connection {
                surface: &config.surface_name,
                trusted: config.surface_trusted,
                remote_address: remote.as_deref(),
                internal_cidrs: &config.internal_cidrs,
                internal: &config.internal_auth,
                mtls: &config.mtls,
                signed: config.signed.as_ref(),
            };
            let outcome = if mint.auth.methods.is_empty() {
                None
            } else {
                Some(crate::auth::authenticate_at(&mint.auth, &connection, config.oidc.as_ref(), &config.jwks, path, &headers, crate::auth::now_secs()).await)
            };
            let (caller, claims) = match outcome {
                Some(crate::auth::Outcome::Authenticated(principal)) => {
                    let source = match gatecast_core::json::parse(&principal.claims) {
                        Some(gatecast_core::json::Value::Object(map)) => Some(map),
                        _ => None,
                    };
                    (principal.id, core::copied_claims(source.as_ref(), mint.claims.as_ref()))
                }
                // Optional (or no methods): anyone it did not verify gets an
                // anonymous token. ⇄ TypeScript.
                _ if !mint.auth.required || mint.auth.methods.is_empty() => (format!("{ANONYMOUS_PREFIX}{}", gatecast_core::messaging::random_connection_id()), None),
                Some(crate::auth::Outcome::Unavailable(_)) => return json_error(StatusCode::SERVICE_UNAVAILABLE, Vec::new(), "Service unavailable"),
                _ => return json_error(StatusCode::UNAUTHORIZED, Vec::new(), "Unauthorized"),
            };
            let iat = crate::auth::now_secs();
            let exp = iat + mint.ttl_seconds;
            let input = core::signing_input(mint.key_id.as_deref(), &mint.audience, &caller, iat, exp, claims.as_ref());
            match mint.signer.sign(input.as_bytes()).await {
                Ok(signature) => {
                    let token = core::assemble(&input, &signature);
                    // A cookie a browser would drop without saying so. ⇄ TypeScript.
                    if token.len() > core::MAX_TOKEN_BYTES {
                        gatecast_core::dp_error!(
                            "session: a {}-byte token would exceed the cookie limit ({}); copy fewer claims (session.mint.claims)",
                            token.len(),
                            core::MAX_TOKEN_BYTES
                        );
                        return json_error(StatusCode::INTERNAL_SERVER_ERROR, Vec::new(), "Session token too large");
                    }
                    answer(StatusCode::OK, vec![("content-type", "application/json".into())], core::mint_body(&token, exp))
                }
                Err(why) => {
                    gatecast_core::dp_error!("gatecast-proxy: session: signing failed: {why}");
                    json_error(StatusCode::SERVICE_UNAVAILABLE, Vec::new(), "Service unavailable")
                }
            }
        }
        Route::Accept | Route::Clear | Route::Preflight => {
            let accept = session.accept.as_ref().expect("routed to accept");
            if !core::origin_allowed(origin, &accept.origins) {
                return json_error(StatusCode::FORBIDDEN, Vec::new(), "Forbidden");
            }
            let cors: Vec<(&'static str, String)> = core::cors_headers(origin, route == Route::Preflight);
            if route == Route::Preflight {
                return answer(StatusCode::NO_CONTENT, cors, String::new());
            }
            if route == Route::Clear {
                let mut headers = cors;
                headers.push(("set-cookie", core::clear_cookie(&accept.cookie_name)));
                return answer(StatusCode::NO_CONTENT, headers, String::new());
            }
            let media = header("content-type").unwrap_or("").split(';').next().unwrap_or("").trim().to_ascii_lowercase();
            if media != "application/json" {
                return json_error(StatusCode::UNSUPPORTED_MEDIA_TYPE, cors, "Unsupported media type");
            }
            let limited = http_body_util::Limited::new(body, core::MAX_BODY_BYTES);
            let bytes = match limited.collect().await {
                Ok(collected) => collected.to_bytes(),
                Err(_) => {
                    crate::telemetry::record_refusal(crate::telemetry::Refusal::BodyTooLarge);
                    return json_error(StatusCode::PAYLOAD_TOO_LARGE, cors, "Payload too large");
                }
            };
            let Some(token) = core::token_from_body(&bytes) else {
                return json_error(StatusCode::UNAUTHORIZED, cors, "Unauthorized");
            };
            let now = crate::auth::now_secs();
            let policy = gatecast_core::oidc::SignedPolicy {
                audience: accept.audience.clone(),
                max_lifetime_secs: accept.max_lifetime_secs,
                leeway_secs: accept.leeway_secs,
                user_claim: Some("uid".into()),
            };
            match gatecast_core::oidc::verify_signed_any(&token, &accept.jwks_json, &policy, now) {
                Ok(_) => {
                    let exp = token
                        .split('.')
                        .nth(1)
                        .and_then(|p| {
                            use base64::Engine;
                            base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(p).ok()
                        })
                        .and_then(|p| serde_json::from_slice::<serde_json::Value>(&p).ok())
                        .and_then(|v| v.get("exp").and_then(|e| e.as_u64()))
                        .unwrap_or(now);
                    let mut headers = cors;
                    headers.push(("set-cookie", core::set_cookie(&accept.cookie_name, &token, exp.saturating_sub(now))));
                    answer(StatusCode::NO_CONTENT, headers, String::new())
                }
                Err(gatecast_core::oidc::Rejection::WrongAudience) => json_error(StatusCode::FORBIDDEN, cors, "Forbidden"),
                Err(_) => json_error(StatusCode::UNAUTHORIZED, cors, "Unauthorized"),
            }
        }
    }
}

/// A `session` option as JSON — `gatecast-server`'s config and a route's
/// `session` — checked: `{ mint?: { hosts, auth, audience, ttlSeconds?,
/// keyId?, privateKeyFile }, accept?: { hosts, audience, keys, origins?,
/// cookieName?, maxLifetimeSec?, leewaySec? } }`. `routed`: a route's, which
/// names no hosts (the route's matching decides). ⇄ TypeScript
/// `resolveSession` / `resolveRouteSession`; a KMS signer is a library
/// caller's `SessionSigner` instead of `privateKeyFile`.
pub fn from_json(value: &serde_json::Value, path: &str, routed: bool) -> Result<SessionConfig, String> {
    from_json_with(value, path, routed, None)
}

/// Makes the signer `session.mint.kms` names (`{ keyId, region?, endpoint? }`):
/// the host's, which knows where AWS credentials come from
/// (`gatecast_proxy::aws::KmsEd25519Signer`). A library reads no environment.
pub type SignerFactory = dyn Fn(&serde_json::Value) -> Result<Arc<dyn SessionSigner>, String> + Send + Sync;

/// [`from_json`], with the factory for `session.mint.kms`. Without one, a
/// `kms` mint is refused.
pub fn from_json_with(value: &serde_json::Value, path: &str, routed: bool, signers: Option<&SignerFactory>) -> Result<SessionConfig, String> {
    fn object<'a>(value: &'a serde_json::Value, what: &str, fields: &[&str]) -> Result<&'a serde_json::Map<String, serde_json::Value>, String> {
        let object = value.as_object().ok_or_else(|| format!("{what} must be an object"))?;
        if let Some(unknown) = object.keys().find(|k| !fields.contains(&k.as_str())) {
            return Err(format!("{what}: unknown field {unknown:?}"));
        }
        Ok(object)
    }
    fn strings(value: Option<&serde_json::Value>, what: &str) -> Result<Vec<String>, String> {
        let list: Vec<String> = match value {
            Some(serde_json::Value::String(one)) => vec![one.clone()],
            Some(serde_json::Value::Array(many)) => many
                .iter()
                .map(|v| v.as_str().map(str::to_string).ok_or_else(|| format!("{what} must be strings")))
                .collect::<Result<_, _>>()?,
            None => Vec::new(),
            _ => return Err(format!("{what} must be a string or a list")),
        };
        if list.iter().any(String::is_empty) {
            return Err(format!("{what} has an empty entry"));
        }
        Ok(list)
    }
    let hosts = |o: &serde_json::Map<String, serde_json::Value>, what: &str| -> Result<Vec<String>, String> {
        let hosts = strings(o.get("hosts"), &format!("{what}.hosts"))?;
        if routed && !hosts.is_empty() {
            return Err(format!("{what}.hosts: a route's session takes no hosts (the route's matching decides)"));
        }
        if !routed && hosts.is_empty() {
            return Err(format!("{what}.hosts is empty"));
        }
        Ok(hosts)
    };
    let top = object(value, "session", &["mint", "accept"])?;
    let mint = match top.get("mint") {
        None => None,
        Some(m) => {
            let m = object(m, "session.mint", &["hosts", "auth", "audience", "ttlSeconds", "keyId", "privateKeyFile", "kms", "claims"])?;
            let signer: Arc<dyn SessionSigner> = match (m.get("privateKeyFile"), m.get("kms")) {
                (Some(_), Some(_)) => return Err("session.mint: privateKeyFile or kms, not both".into()),
                (None, Some(kms)) => {
                    let kms_object = object(kms, "session.mint.kms", &["keyId", "region", "endpoint"])?;
                    if kms_object.get("keyId").and_then(|v| v.as_str()).is_none_or(str::is_empty) {
                        return Err("session.mint.kms.keyId is required".into());
                    }
                    let factory = signers.ok_or("session.mint.kms: this build signs with local keys only (the `aws` feature)")?;
                    factory(kms).map_err(|e| format!("session.mint.kms: {e}"))?
                }
                (file, None) => {
                    let file = file.and_then(|v| v.as_str()).ok_or("session.mint.privateKeyFile is required (or kms)")?;
                    let pem = std::fs::read_to_string(file).map_err(|e| format!("session.mint.privateKeyFile {file:?}: {e}"))?;
                    Arc::new(LocalEd25519Signer::from_pem(&pem).map_err(|e| format!("session.mint.privateKeyFile: {e}"))?)
                }
            };
            // Stated, never defaulted: `false` (every token anonymous) or an
            // optional selector are choices made on purpose.
            let auth = match m.get("auth") {
                None => return Err("session.mint.auth is required: who may mint (a selector; optional or false for anonymous tokens)".into()),
                Some(serde_json::Value::Bool(false)) => AuthSelector { methods: Vec::new(), required: false },
                Some(other) => AuthSelector::from_json(Some(&gatecast_core::json::parse(&other.to_string()).ok_or("session.mint.auth is not JSON")?))
                    .map_err(|why| format!("session.mint.auth: {why}"))?
                    .ok_or("session.mint.auth is required")?,
            };
            let audience = strings(m.get("audience"), "session.mint.audience")?;
            if audience.is_empty() {
                return Err("session.mint.audience is empty".into());
            }
            // ⇄ TypeScript's wording.
            let claims = match m.get("claims") {
                None => None,
                Some(serde_json::Value::String(all)) if all == "all" => Some(core::CopyClaims::All),
                Some(serde_json::Value::Array(list)) => {
                    let names: Vec<String> = list
                        .iter()
                        .map(|c| c.as_str().filter(|s| !s.is_empty()).map(str::to_string))
                        .collect::<Option<_>>()
                        .ok_or("session.mint.claims: 'all' or a list of claim names")?;
                    if let Some(reserved) = names.iter().find(|n| core::reserved_claim(n)) {
                        return Err(format!("session.mint.claims: {reserved} is the token's own, never copied"));
                    }
                    Some(core::CopyClaims::Only(names))
                }
                Some(_) => return Err("session.mint.claims: 'all' or a list of claim names".into()),
            };
            Some(Mint {
                hosts: hosts(m, "session.mint")?,
                auth,
                audience,
                ttl_seconds: m.get("ttlSeconds").and_then(|v| v.as_u64()).unwrap_or(core::DEFAULT_TTL_SECONDS),
                key_id: m.get("keyId").and_then(|v| v.as_str()).map(str::to_string),
                signer,
                claims,
            })
        }
    };
    let accept = match top.get("accept") {
        None => None,
        Some(a) => {
            let a = object(a, "session.accept", &["hosts", "audience", "keys", "origins", "cookieName", "maxLifetimeSec", "leewaySec"])?;
            let audience = a.get("audience").and_then(|v| v.as_str()).filter(|s| !s.is_empty()).ok_or("session.accept.audience is required")?;
            let keys = a
                .get("keys")
                .and_then(|v| v.as_array())
                .filter(|k| !k.is_empty())
                .ok_or("session.accept.keys is empty")?
                .iter()
                .map(|k| match k {
                    serde_json::Value::String(spki) => spki_to_jwk(spki).map_err(|e| format!("session.accept.keys: {e}")),
                    other => Ok(other.clone()),
                })
                .collect::<Result<Vec<_>, _>>()?;
            Some(Accept {
                hosts: hosts(a, "session.accept")?,
                audience: audience.to_string(),
                jwks_json: serde_json::json!({ "keys": keys }).to_string(),
                origins: strings(a.get("origins"), "session.accept.origins")?,
                cookie_name: a.get("cookieName").and_then(|v| v.as_str()).unwrap_or(core::DEFAULT_COOKIE).to_string(),
                max_lifetime_secs: a.get("maxLifetimeSec").and_then(|v| v.as_u64()).unwrap_or(core::DEFAULT_TTL_SECONDS),
                leeway_secs: a.get("leewaySec").and_then(|v| v.as_u64()).unwrap_or(60),
            })
        }
    };
    if mint.is_none() && accept.is_none() {
        return Err("session needs mint, accept or both".into());
    }
    Ok(SessionConfig { path: path.to_string(), mint, accept })
}
