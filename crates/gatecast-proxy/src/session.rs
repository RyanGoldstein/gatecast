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
) -> Response<ProxyBody> {
    let header = |name: &str| parts.headers.get(name).and_then(|v| v.to_str().ok());
    let host = header("host").map(str::to_string).or_else(|| parts.uri.host().map(str::to_string)).unwrap_or_default();
    let empty: Vec<String> = Vec::new();
    let route = core::route(
        parts.method.as_str(),
        &host,
        session.mint.as_ref().map_or(&empty, |m| &m.hosts),
        session.accept.as_ref().map_or(&empty, |a| &a.hosts),
    );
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
            let caller = match crate::auth::authenticate_at(&mint.auth, &connection, config.oidc.as_ref(), &config.jwks, path, &headers, crate::auth::now_secs()).await {
                crate::auth::Outcome::Authenticated(principal) => principal.id,
                crate::auth::Outcome::Unavailable(_) => return json_error(StatusCode::SERVICE_UNAVAILABLE, Vec::new(), "Service unavailable"),
                _ => return json_error(StatusCode::UNAUTHORIZED, Vec::new(), "Unauthorized"),
            };
            let iat = crate::auth::now_secs();
            let exp = iat + mint.ttl_seconds;
            let input = core::signing_input(mint.key_id.as_deref(), &mint.audience, &caller, iat, exp);
            match mint.signer.sign(input.as_bytes()).await {
                Ok(signature) => answer(
                    StatusCode::OK,
                    vec![("content-type", "application/json".into())],
                    core::mint_body(&core::assemble(&input, &signature), exp),
                ),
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
