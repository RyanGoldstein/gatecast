//! The session handoff end to end in Rust (`docs/SESSION.md`): mint on the
//! site host with the local Ed25519 signer, accept on the target host, the
//! cookie identifying the caller on a catch-all `signed` route — and the
//! backend never seeing it. The refusals as TypeScript's `session.test.ts`.

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;

use base64::Engine;
use bytes::Bytes;
use gatecast_core::auth::AuthSelector;
use gatecast_core::paths::{AuthPathPolicy, PathFilter};
use gatecast_core::pipeline::PolicySet;
use gatecast_core::route::{Route, Router, ShouldHandle};
use gatecast_core::session::CopyClaims;
use gatecast_core::surfaces::ResolvedSurface;
use gatecast_proxy::session::{spki_to_jwk, Accept, LocalEd25519Signer, Mint, SessionConfig};
use gatecast_proxy::{Backend, HttpServer, ProxyConfig};
use http::{HeaderMap, Request, StatusCode};
use http_body_util::{BodyExt, Empty, Full};
use hyper::body::Incoming;
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use ring::signature::KeyPair;
use tokio::net::TcpListener;

const COOKIE: &str = "__Host-gatecast-session";

/// (principal, cookie) per request the backend saw.
type Seen = Arc<std::sync::Mutex<Vec<(Option<String>, Option<String>)>>>;

async fn start_backend() -> (SocketAddr, Seen) {
    let seen: Seen = Arc::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let recorder = Arc::clone(&seen);
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else { continue };
            let recorder = Arc::clone(&recorder);
            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                    let recorder = Arc::clone(&recorder);
                    async move {
                        let get = |n: &str| req.headers().get(n).and_then(|v| v.to_str().ok()).map(str::to_string);
                        recorder.lock().unwrap().push((get(gatecast_proxy::auth::PRINCIPAL_HEADER), get("cookie")));
                        Ok::<_, Infallible>(http::Response::new(Empty::<Bytes>::new()))
                    }
                });
                let _ = auto::Builder::new(TokioExecutor::new()).serve_connection(TokioIo::new(stream), service).await;
            });
        }
    });
    (addr, seen)
}

struct Keys {
    pem: String,
    spki: String,
    pair: ring::signature::Ed25519KeyPair,
}

fn keys() -> Keys {
    let rng = ring::rand::SystemRandom::new();
    let pkcs8 = ring::signature::Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
    let b64 = base64::engine::general_purpose::STANDARD;
    let pem = format!("-----BEGIN PRIVATE KEY-----\n{}\n-----END PRIVATE KEY-----\n", b64.encode(pkcs8.as_ref()));
    let pair = ring::signature::Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap();
    let mut der = vec![0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00];
    der.extend_from_slice(pair.public_key().as_ref());
    Keys { pem, spki: b64.encode(der), pair }
}

async fn start_proxy(backend: SocketAddr, keys: &Keys, internal: &str) -> SocketAddr {
    start_proxy_with(backend, keys, internal, AuthSelector::required("internal")).await
}

async fn start_proxy_with(backend: SocketAddr, keys: &Keys, internal: &str, mint_auth: AuthSelector) -> SocketAddr {
    start_proxy_claims(backend, keys, internal, mint_auth, None).await
}

async fn start_proxy_claims(backend: SocketAddr, keys: &Keys, internal: &str, mint_auth: AuthSelector, claims: Option<CopyClaims>) -> SocketAddr {
    let mut route = Route::new("apm", ShouldHandle::path("/"));
    route.backend = Some("web".into());
    route.auth = Some(AuthSelector::required("signed"));
    let mut config = ProxyConfig::new(Backend::http(backend.to_string()));
    config.policy = Some(Arc::new(PolicySet {
        filter: PathFilter::default(),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![route]),
        surfaces: vec![ResolvedSurface::main("/_", Vec::new())],
        default_method: None,
    }));
    config.backends = HashMap::from([("web".to_string(), Backend::http(backend.to_string()))]);
    config.internal_cidrs = gatecast_core::net::expand_rules(&[internal.to_string()]);
    let jwks_json = serde_json::json!({ "keys": [spki_to_jwk(&keys.spki).unwrap()] }).to_string();
    config.signed = Some(gatecast_proxy::auth::SignedSettings {
        jwks_json: jwks_json.clone(),
        policy: gatecast_core::oidc::SignedPolicy {
            audience: "apm".into(),
            max_lifetime_secs: 900,
            leeway_secs: 60,
            user_claim: Some("uid".into()),
        },
        cookie_name: Some(COOKIE.into()),
    });
    config.session_cookie = Some(COOKIE.into());
    config.session = Some(Arc::new(SessionConfig {
        path: "/_/session".into(),
        mint: Some(Mint {
            hosts: vec!["site.test".into()],
            auth: mint_auth,
            audience: vec!["apm".into()],
            ttl_seconds: 900,
            key_id: Some("k1".into()),
            signer: Arc::new(LocalEd25519Signer::from_pem(&keys.pem).unwrap()),
            claims,
        }),
        accept: Some(Accept {
            hosts: vec!["apm.test".into()],
            audience: "apm".into(),
            jwks_json,
            origins: vec!["https://site.test".into()],
            cookie_name: COOKIE.into(),
            max_lifetime_secs: 900,
            leeway_secs: 60,
        }),
    }));
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config).await.unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    addr
}

struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    body: String,
}

async fn send(proxy: SocketAddr, method: &str, host: &str, path: &str, headers: &[(&str, &str)], body: &str) -> Reply {
    let client: Client<HttpConnector, Full<Bytes>> = Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let mut builder = Request::builder().method(method).uri(format!("http://{proxy}{path}")).header("host", host);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let response = client.request(builder.body(Full::new(Bytes::from(body.to_string()))).unwrap()).await.unwrap();
    let (parts, body) = response.into_parts();
    let body = String::from_utf8(body.collect().await.unwrap().to_bytes().to_vec()).unwrap();
    Reply { status: parts.status, headers: parts.headers, body }
}

fn now() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs()
}

fn token(pair: &ring::signature::Ed25519KeyPair, aud: &str, exp: u64) -> String {
    let input = gatecast_core::session::signing_input(Some("k1"), &[aud.to_string()], "alice", exp - 900, exp, None);
    gatecast_core::session::assemble(&input, pair.sign(input.as_bytes()).as_ref())
}

fn put_body(token: &str) -> String {
    serde_json::json!({ "token": token }).to_string()
}

const JSON_FROM_SITE: &[(&str, &str)] = &[("content-type", "application/json"), ("origin", "https://site.test")];

#[tokio::test]
async fn mint_accept_and_the_cookie_on_a_route() {
    let keys = keys();
    let (backend, seen) = start_backend().await;
    let proxy = start_proxy(backend, &keys, "127.0.0.1/32").await;

    // Mint for the internal caller.
    let minted = send(proxy, "POST", "site.test", "/_/session", &[("x-internal-principal", "alice")], "").await;
    assert_eq!(minted.status, StatusCode::OK);
    assert_eq!(minted.headers["cache-control"], "no-store");
    let body: serde_json::Value = serde_json::from_str(&minted.body).unwrap();
    let token = body["token"].as_str().unwrap().to_string();
    let payload: serde_json::Value = serde_json::from_slice(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(token.split('.').nth(1).unwrap()).unwrap(),
    )
    .unwrap();
    assert_eq!((payload["aud"].as_str(), payload["uid"].as_str()), (Some("apm"), Some("alice")));
    assert_eq!(body["expiresAt"].as_u64().unwrap(), payload["exp"].as_u64().unwrap() * 1000);

    // Accept: the cookie and CORS for the site.
    let accepted = send(proxy, "PUT", "apm.test", "/_/session", JSON_FROM_SITE, &put_body(&token)).await;
    assert_eq!(accepted.status, StatusCode::NO_CONTENT);
    let cookie = accepted.headers["set-cookie"].to_str().unwrap();
    assert!(cookie.starts_with(&format!("{COOKIE}={token}; Path=/; HttpOnly; Secure; SameSite=Strict; Max-Age=")), "{cookie}");
    assert_eq!(accepted.headers["access-control-allow-origin"], "https://site.test");
    assert_eq!(accepted.headers["access-control-allow-credentials"], "true");

    // ⚠ The cookie identifies alice on the route; the backend never sees it.
    let header = format!("a=1; {COOKIE}={token}; b=2");
    let ok = send(proxy, "GET", "apm.test", "/intake", &[("cookie", &header)], "").await;
    assert_eq!(ok.status, StatusCode::OK);
    assert_eq!(seen.lock().unwrap().last().cloned(), Some((Some("alice".into()), Some("a=1; b=2".into()))));
    assert_eq!(send(proxy, "GET", "apm.test", "/intake", &[("cookie", "a=1")], "").await.status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn methods_preflight_clear_and_refusals() {
    let keys = keys();
    let other = keys_other();
    let (backend, _) = start_backend().await;
    let proxy = start_proxy(backend, &keys, "127.0.0.1/32").await;

    // ⚠ Not for a caller it cannot authenticate (not from an internal range).
    let elsewhere = start_proxy(backend, &keys, "10.0.0.0/8").await;
    let refused = send(elsewhere, "POST", "site.test", "/_/session", &[("x-internal-principal", "alice")], "").await;
    assert_eq!(refused.status, StatusCode::UNAUTHORIZED);

    let a = send(proxy, "PUT", "site.test", "/_/session", &[], "").await;
    assert_eq!((a.status, a.headers["allow"].to_str().unwrap()), (StatusCode::METHOD_NOT_ALLOWED, "POST"));
    let b = send(proxy, "POST", "apm.test", "/_/session", &[], "").await;
    assert_eq!((b.status, b.headers["allow"].to_str().unwrap()), (StatusCode::METHOD_NOT_ALLOWED, "PUT, DELETE, OPTIONS"));
    assert_eq!(send(proxy, "POST", "other.test", "/_/session", &[], "").await.status, StatusCode::NOT_FOUND);

    let p = send(proxy, "OPTIONS", "apm.test", "/_/session", &[("origin", "https://site.test"), ("access-control-request-method", "PUT")], "").await;
    assert_eq!((p.status, p.headers["access-control-allow-methods"].to_str().unwrap()), (StatusCode::NO_CONTENT, "PUT, DELETE"));
    let d = send(proxy, "DELETE", "apm.test", "/_/session", &[("origin", "https://site.test")], "").await;
    assert_eq!(d.status, StatusCode::NO_CONTENT);
    assert_eq!(d.headers["set-cookie"], format!("{COOKIE}=; Path=/; HttpOnly; Secure; SameSite=Strict; Max-Age=0").as_str());

    let good = token(&keys.pair, "apm", now() + 600);
    let evil = [("content-type", "application/json"), ("origin", "https://evil.example")];
    assert_eq!(send(proxy, "PUT", "apm.test", "/_/session", &evil, &put_body(&good)).await.status, StatusCode::FORBIDDEN);
    let wrong_aud = token(&keys.pair, "metrics", now() + 600);
    assert_eq!(send(proxy, "PUT", "apm.test", "/_/session", JSON_FROM_SITE, &put_body(&wrong_aud)).await.status, StatusCode::FORBIDDEN);
    let expired = token(&keys.pair, "apm", now() - 120);
    assert_eq!(send(proxy, "PUT", "apm.test", "/_/session", JSON_FROM_SITE, &put_body(&expired)).await.status, StatusCode::UNAUTHORIZED);
    let forged = token(&other, "apm", now() + 600);
    assert_eq!(send(proxy, "PUT", "apm.test", "/_/session", JSON_FROM_SITE, &put_body(&forged)).await.status, StatusCode::UNAUTHORIZED);
    assert_eq!(send(proxy, "PUT", "apm.test", "/_/session", JSON_FROM_SITE, &put_body("not.a.token")).await.status, StatusCode::UNAUTHORIZED);
    let text = [("content-type", "text/plain"), ("origin", "https://site.test")];
    assert_eq!(send(proxy, "PUT", "apm.test", "/_/session", &text, &good).await.status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    let big = put_body(&"x".repeat(5000));
    assert_eq!(send(proxy, "PUT", "apm.test", "/_/session", &[("content-type", "application/json")], &big).await.status, StatusCode::PAYLOAD_TOO_LARGE);
}

fn keys_other() -> ring::signature::Ed25519KeyPair {
    keys().pair
}

#[tokio::test]
async fn an_optional_mint_names_whom_it_verifies_and_makes_anyone_else_anonymous() {
    let keys = keys();
    let (backend, _) = start_backend().await;
    let uid = |body: &str| -> String {
        let token = serde_json::from_str::<serde_json::Value>(body).unwrap()["token"].as_str().unwrap().to_string();
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(token.split('.').nth(1).unwrap()).unwrap();
        serde_json::from_slice::<serde_json::Value>(&payload).unwrap()["uid"].as_str().unwrap().to_string()
    };
    let optional = AuthSelector { methods: vec!["internal".into()], required: false };
    let inside = start_proxy_with(backend, &keys, "127.0.0.1/32", optional.clone()).await;
    let named = send(inside, "POST", "site.test", "/_/session", &[("x-internal-principal", "alice")], "").await;
    assert_eq!((named.status, uid(&named.body)), (StatusCode::OK, "alice".to_string()));
    // Not from an internal range: not verified, so anonymous.
    let outside = start_proxy_with(backend, &keys, "10.0.0.0/8", optional).await;
    let anonymous = send(outside, "POST", "site.test", "/_/session", &[("x-internal-principal", "alice")], "").await;
    assert_eq!(anonymous.status, StatusCode::OK);
    let id = uid(&anonymous.body);
    assert!(id.starts_with("anonymous:") && id.len() == "anonymous:".len() + 36, "{id}");
    // No methods at all (`auth: false`): always anonymous.
    let never = start_proxy_with(backend, &keys, "127.0.0.1/32", AuthSelector { methods: Vec::new(), required: false }).await;
    let anyone = send(never, "POST", "site.test", "/_/session", &[("x-internal-principal", "alice")], "").await;
    assert!(uid(&anyone.body).starts_with("anonymous:"));
}

// ── session.mint.claims: TypeScript's session-claims.test.ts ───────────────

/// The caller's verified claims, as an identity provider's token would carry
/// them — here through the internal claims header.
const IDP_CLAIMS: &str = r#"{"iss":"https://idp.example","aud":"api://default","exp":4000000000,"iat":1700000000,"nbf":1700000000,"jti":"j1","sub":"alice@example.com","uid":"spoofed","tenant_id":"t-42","groups":["editors"],"data_share":true}"#;

async fn mint_with_claims(claims: Option<CopyClaims>, header: &str) -> (Keys, Reply) {
    let keys = keys();
    let (backend, _) = start_backend().await;
    let proxy = start_proxy_claims(backend, &keys, "127.0.0.1/32", AuthSelector::required("internal"), claims).await;
    let reply = send(proxy, "POST", "site.test", "/_/session", &[("x-internal-principal", "alice"), ("x-internal-claims", header)], "").await;
    (keys, reply)
}

fn token_of(reply: &Reply) -> String {
    serde_json::from_str::<serde_json::Value>(&reply.body).unwrap()["token"].as_str().unwrap().to_string()
}

fn payload_of(token: &str) -> serde_json::Value {
    serde_json::from_slice(&base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(token.split('.').nth(1).unwrap()).unwrap()).unwrap()
}

#[tokio::test]
async fn claims_all_copies_every_claim_but_the_tokens_own() {
    let (_, reply) = mint_with_claims(Some(CopyClaims::All), IDP_CLAIMS).await;
    assert_eq!(reply.status, StatusCode::OK);
    let payload = payload_of(&token_of(&reply));
    assert_eq!(payload["aud"], "apm");
    assert_eq!(payload["uid"], "alice");
    assert_eq!(payload["sub"], "alice@example.com");
    assert_eq!(payload["tenant_id"], "t-42");
    assert_eq!(payload["groups"], serde_json::json!(["editors"]));
    assert_eq!(payload["data_share"], true);
    for gone in ["iss", "jti", "nbf"] {
        assert!(payload.get(gone).is_none(), "{gone}");
    }
    assert!(payload["exp"].as_u64().unwrap() < 4_000_000_000);
    assert!(payload["iat"].as_u64().unwrap() > 1_700_000_000);
}

#[tokio::test]
async fn claims_a_list_copies_only_those_and_none_by_default() {
    let keys_of = |payload: &serde_json::Value| {
        let mut keys: Vec<String> = payload.as_object().unwrap().keys().cloned().collect();
        keys.sort();
        keys
    };
    let (_, listed) = mint_with_claims(Some(CopyClaims::Only(vec!["tenant_id".into(), "absent".into()])), IDP_CLAIMS).await;
    assert_eq!(keys_of(&payload_of(&token_of(&listed))), ["aud", "exp", "iat", "tenant_id", "uid"]);
    let (_, none) = mint_with_claims(None, IDP_CLAIMS).await;
    assert_eq!(keys_of(&payload_of(&token_of(&none))), ["aud", "exp", "iat", "uid"]);
}

#[tokio::test]
async fn claims_reach_the_accepting_host_through_signed() {
    let (keys, reply) = mint_with_claims(Some(CopyClaims::All), IDP_CLAIMS).await;
    let jwks = serde_json::json!({ "keys": [spki_to_jwk(&keys.spki).unwrap()] }).to_string();
    let policy = gatecast_core::oidc::SignedPolicy { audience: "apm".into(), max_lifetime_secs: 900, leeway_secs: 60, user_claim: Some("uid".into()) };
    let principal = gatecast_core::oidc::verify_signed_any(&token_of(&reply), &jwks, &policy, now()).unwrap();
    assert_eq!(principal.id, "alice");
    let claims: serde_json::Value = serde_json::from_str(&principal.claims).unwrap();
    assert_eq!(claims["tenant_id"], "t-42");
    assert_eq!(claims["groups"], serde_json::json!(["editors"]));
    assert_eq!(claims["sub"], "alice@example.com");
    assert_eq!(claims["uid"], "alice");
    assert_eq!(claims["via"], "signed");
    for gone in ["aud", "exp", "iat"] {
        assert!(claims.get(gone).is_none(), "{gone}");
    }
}

#[tokio::test]
async fn claims_a_token_too_big_for_a_cookie_is_refused_at_mint() {
    let big = format!(r#"{{"big":"{}"}}"#, "x".repeat(gatecast_core::session::MAX_TOKEN_BYTES));
    let (_, reply) = mint_with_claims(Some(CopyClaims::All), &big).await;
    assert_eq!(reply.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(reply.body.contains("too large"), "{}", reply.body);
}

#[test]
fn claims_a_bad_option_is_refused_at_start_up() {
    let dir = std::env::temp_dir().join(format!("gatecast-claims-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("key.pem");
    std::fs::write(&file, keys().pem).unwrap();
    let config = |claims: serde_json::Value| {
        let value = serde_json::json!({ "mint": { "hosts": ["site.test"], "auth": false, "audience": ["apm"], "privateKeyFile": file, "claims": claims } });
        gatecast_proxy::session::from_json(&value, "/_/session", false).err()
    };
    assert!(config(serde_json::json!(["exp"])).unwrap().contains("exp is the token's own"));
    assert!(config(serde_json::json!(["uid"])).unwrap().contains("uid is the token's own"));
    assert!(config(serde_json::json!("everything")).unwrap().contains("'all' or a list"));
    assert!(config(serde_json::json!([""])).unwrap().contains("'all' or a list"));
    assert!(config(serde_json::json!("all")).is_none());
    assert!(config(serde_json::json!(["tenant_id"])).is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn copied_claims_as_typescript() {
    use gatecast_core::json::{parse, Value};
    let map = |text: &str| match parse(text) {
        Some(Value::Object(m)) => m,
        _ => panic!("object"),
    };
    let copy = gatecast_core::session::copied_claims;
    assert_eq!(copy(None, Some(&CopyClaims::All)), None);
    assert_eq!(copy(Some(&map(r#"{"a":1}"#)), None), None);
    assert_eq!(copy(Some(&map(r#"{"iss":"x","exp":1}"#)), Some(&CopyClaims::All)), None);
    assert_eq!(copy(Some(&map(r#"{"a":1,"b":2}"#)), Some(&CopyClaims::Only(vec!["b".into(), "c".into()]))), Some(map(r#"{"b":2}"#)));
}
