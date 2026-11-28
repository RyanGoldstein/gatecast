//! The SNS transport's inbound side: the signature check that is the ONLY
//! thing separating a real delivery from anyone who found the public publish
//! URL, and the publish endpoint treating a verified delivery as an
//! authenticated publisher. Keys and certificates are made with `openssl`
//! (skipped without it); the certificate "URL" names an AWS host and the
//! fetcher is injected, as TypeScript's `fetchCert`.
#![cfg(feature = "transport-sns")]
#![allow(non_snake_case)]

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use base64::Engine;
use bytes::Bytes;
use gatecast_core::json::Value;
use gatecast_proxy::pubsub::sns::{CertFetcher, SnsTransport};
use gatecast_proxy::pubsub::{Decoded, PubSubTransport, SnsConfig};
use http_body_util::{BodyExt, Full};

const ARN: &str = "arn:aws:sns:us-east-1:123456789012:proxy";
const CERT_URL: &str = "https://sns.us-east-1.amazonaws.com/SimpleNotificationService-x.pem";

struct Keys {
    pkcs8: Vec<u8>,
    cert_pem: String,
    key_path: std::path::PathBuf,
}

fn keys() -> Option<Keys> {
    // ⚠ A directory PER CALL: the tests in this binary run in parallel threads of
    // one process, and a directory named by the pid alone let one test regenerate
    // the key another was signing with — an intermittent "signature mismatch"
    // (unseen until the gate built this file: it needs the transport-sns feature).
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("dp-sns-{}-{n}", std::process::id()));
    std::fs::create_dir_all(&dir).ok()?;
    let (key, cert, der) = (dir.join("k.pem"), dir.join("c.pem"), dir.join("k.der"));
    let ok = |args: &[&str]| std::process::Command::new("openssl").args(args).output().map(|o| o.status.success()).unwrap_or(false);
    let path = |p: &std::path::Path| p.to_string_lossy().into_owned();
    if !ok(&["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", &path(&key), "-out", &path(&cert), "-days", "1", "-subj", "/CN=sns.amazonaws.com"])
        || !ok(&["pkcs8", "-topk8", "-nocrypt", "-in", &path(&key), "-outform", "DER", "-out", &path(&der)])
    {
        return None;
    }
    Some(Keys { pkcs8: std::fs::read(der).ok()?, cert_pem: std::fs::read_to_string(cert).ok()?, key_path: key })
}

fn now_iso() -> String {
    let secs = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() as i64;
    iso(secs)
}

fn iso(secs: i64) -> String {
    let (days, rem) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    // Civil from days (Howard Hinnant).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.000Z", rem / 3600, rem % 3600 / 60, rem % 60)
}

/// A signed SNS envelope of `kind`, with `fields` overriding the defaults.
fn envelope(keys: &Keys, kind: &str, fields: &[(&str, &str)], version: &str) -> gatecast_core::json::Map {
    let mut m: gatecast_core::json::Map = [
        ("Type", kind),
        ("MessageId", "m-1"),
        ("TopicArn", ARN),
        ("Message", r#"{"topic":"doc.1","text":"hello"}"#),
        ("Timestamp", &now_iso()),
        ("SignatureVersion", version),
        ("SigningCertURL", CERT_URL),
    ]
    .iter()
    .map(|(k, v)| (k.to_string(), Value::String(v.to_string())))
    .collect();
    if kind != "Notification" {
        m.insert("Token".into(), Value::String("tok".into()));
        m.insert("SubscribeURL".into(), Value::String("http://127.0.0.1:1/confirm".into()));
    }
    for (k, v) in fields {
        m.insert(k.to_string(), Value::String(v.to_string()));
    }
    let text = gatecast_core::broadcast::sns_string_to_sign(&m).unwrap();
    let sig = if version == "2" {
        let pair = ring::signature::RsaKeyPair::from_pkcs8(&keys.pkcs8).unwrap();
        let mut sig = vec![0u8; pair.public().modulus_len()];
        pair.sign(&ring::signature::RSA_PKCS1_SHA256, &ring::rand::SystemRandom::new(), text.as_bytes(), &mut sig).unwrap();
        sig
    } else {
        // ring verifies SHA-1 signatures but will not make one.
        let input = keys.key_path.with_extension(format!("txt{}", std::process::id()));
        std::fs::write(&input, &text).unwrap();
        let out = std::process::Command::new("openssl")
            .args(["dgst", "-sha1", "-sign"])
            .arg(&keys.key_path)
            .arg(&input)
            .output()
            .unwrap();
        out.stdout
    };
    m.insert("Signature".into(), Value::String(base64::engine::general_purpose::STANDARD.encode(sig)));
    m
}

fn transport(keys: &Keys, verify: Option<bool>, fetched: Arc<Mutex<Vec<String>>>) -> SnsTransport {
    let pem = keys.cert_pem.clone();
    let fetcher: CertFetcher = Arc::new(move |url: String| {
        fetched.lock().unwrap().push(url);
        let pem = pem.clone();
        Box::pin(async move { Ok(pem) })
    });
    SnsTransport::new(SnsConfig {
        topic_arn: Some(ARN.into()),
        endpoint_url: Some("https://proxy.example.com".into()),
        verify_signatures: verify,
        ..Default::default()
    })
    .unwrap()
    .with_cert_fetcher(fetcher)
}

fn headers(kind: &str) -> http::HeaderMap {
    let mut h = http::HeaderMap::new();
    h.insert("x-amz-sns-message-type", kind.parse().unwrap());
    h
}

fn body(m: &gatecast_core::json::Map) -> Vec<u8> {
    Value::Object(m.clone()).to_string().into_bytes()
}

#[tokio::test]
async fn a_signed_notification_is_VERIFIED_and_every_forgery_refused() {
    let Some(keys) = keys() else { return eprintln!("skipped: no openssl") };
    let fetched = Arc::new(Mutex::new(Vec::new()));
    let sns = transport(&keys, None, Arc::clone(&fetched));
    for version in ["1", "2"] {
        assert_eq!(sns.verify(&envelope(&keys, "Notification", &[], version)).await, Ok(()), "SignatureVersion {version}");
    }
    assert_eq!(fetched.lock().unwrap().len(), 1, "the certificate is fetched once, then cached");

    let reason = |fields: &'static [(&'static str, &'static str)]| {
        let (keys, sns) = (&keys, &sns);
        async move {
            let mut m = envelope(keys, "Notification", &[], "2");
            for (k, v) in fields {
                m.insert(k.to_string(), Value::String(v.to_string()));
            }
            sns.verify(&m).await.unwrap_err()
        }
    };
    assert!(reason(&[("Message", r#"{"topic":"doc.1","text":"FORGED"}"#)]).await.contains("signature mismatch"));
    assert!(reason(&[("TopicArn", "arn:aws:sns:us-east-1:9:theirs")]).await.contains("unexpected TopicArn"));
    assert!(reason(&[("SigningCertURL", "https://sns.us-east-1.amazonaws.com.evil.io/c.pem")]).await.contains("host not trusted"));
    assert!(reason(&[("SigningCertURL", "http://sns.us-east-1.amazonaws.com/c.pem")]).await.contains("not https"));
    assert!(reason(&[("SignatureVersion", "3")]).await.contains("unsupported SignatureVersion"));
    let old = iso(std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() as i64 - 7200);
    let mut stale = envelope(&keys, "Notification", &[("Timestamp", &old)], "2");
    assert_eq!(sns.verify(&stale).await.unwrap_err(), "message too old");
    stale.shift_remove("Signature");
    assert_eq!(sns.verify(&stale).await.unwrap_err(), "missing Signature");
}

#[tokio::test]
async fn decode_unwraps_a_notification_handles_handshakes_and_refuses_the_rest() {
    let Some(keys) = keys() else { return eprintln!("skipped: no openssl") };
    let sns = transport(&keys, None, Arc::default());
    let plane = Arc::new(gatecast_proxy::control::ControlPlane::new(*b"0123456789abcdef", "/_proxy"));
    let ctx = plane.attach_transport(Arc::new(transport(&keys, None, Arc::default())));

    let note = envelope(&keys, "Notification", &[], "2");
    assert_eq!(
        sns.decode(&body(&note), &headers("Notification"), "sns", &ctx).await,
        Decoded::Message { topic: "doc.1".into(), body: br#"{"topic":"doc.1","text":"hello"}"#.to_vec(), verified: true }
    );
    // Not an SNS envelope: the endpoint handles it (and wants provenance).
    assert_eq!(sns.decode(b"{}", &http::HeaderMap::new(), "sns", &ctx).await, Decoded::NotDecoded);
    let mut forged = note.clone();
    forged.insert("Message".into(), Value::String(r#"{"topic":"admin","x":1}"#.into()));
    assert_eq!(
        sns.decode(&body(&forged), &headers("Notification"), "sns", &ctx).await,
        Decoded::Refused("SNS signature verification failed".into())
    );
    assert_eq!(
        sns.decode(&body(&envelope(&keys, "UnsubscribeConfirmation", &[], "2")), &headers("UnsubscribeConfirmation"), "sns", &ctx).await,
        Decoded::Handled
    );

    // The handshake: SubscribeURL is fetched — only AFTER the signature checks.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let confirmed = Arc::new(Mutex::new(0));
    let hits = Arc::clone(&confirmed);
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let service = hyper::service::service_fn(move |_req| {
            *hits.lock().unwrap() += 1;
            async { Ok::<_, std::convert::Infallible>(hyper::Response::new(Full::new(Bytes::from_static(b"ok")))) }
        });
        let _ = hyper::server::conn::http1::Builder::new().serve_connection(hyper_util::rt::TokioIo::new(stream), service).await;
    });
    let url = format!("http://127.0.0.1:{port}/confirm");
    let confirm = envelope(&keys, "SubscriptionConfirmation", &[("SubscribeURL", &url)], "2");
    assert_eq!(sns.decode(&body(&confirm), &headers("SubscriptionConfirmation"), "sns", &ctx).await, Decoded::Handled);
    assert_eq!(*confirmed.lock().unwrap(), 1);
    // A forged handshake never makes this process fetch a URL of its choosing.
    let mut evil = confirm.clone();
    evil.insert("SubscribeURL".into(), Value::String("http://127.0.0.1:1/evil".into()));
    assert!(matches!(sns.decode(&body(&evil), &headers("SubscriptionConfirmation"), "sns", &ctx).await, Decoded::Refused(_)));
}

async fn proxy_with(sns: SnsTransport) -> SocketAddr {
    let set = gatecast_core::pipeline::PolicySet {
        filter: gatecast_core::paths::PathFilter::default(),
        auth_paths: gatecast_core::paths::AuthPathPolicy::default(),
        router: gatecast_core::route::Router::new(Vec::new()),
        surfaces: vec![gatecast_core::surfaces::ResolvedSurface::main("/_proxy", vec!["publish".to_string()])],
        default_method: None,
    };
    let mut config = gatecast_proxy::ProxyConfig::new(gatecast_proxy::Backend::parse("127.0.0.1:1"));
    config.policy = Some(Arc::new(set));
    let plane = Arc::new(gatecast_proxy::control::ControlPlane::new(*b"0123456789abcdef", "/_proxy"));
    plane.attach_transport(Arc::new(sns));
    config.control = Some(plane);
    let server = gatecast_proxy::HttpServer::bind("127.0.0.1:0".parse().unwrap(), config).await.unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    addr
}

async fn post(addr: SocketAddr, kind: Option<&str>, body: Vec<u8>) -> (u16, String) {
    let client: hyper_util::client::legacy::Client<_, Full<Bytes>> =
        hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new()).build_http();
    let mut request = http::Request::builder().method("POST").uri(format!("http://{addr}/_proxy/publish/sns"));
    if let Some(kind) = kind {
        request = request.header("x-amz-sns-message-type", kind);
    }
    let response = client.request(request.body(Full::new(Bytes::from(body))).unwrap()).await.unwrap();
    let status = response.status().as_u16();
    (status, String::from_utf8_lossy(&response.into_body().collect().await.unwrap().to_bytes()).into_owned())
}

#[tokio::test]
async fn the_publish_endpoint_accepts_a_VERIFIED_delivery_without_internal_provenance() {
    let Some(keys) = keys() else { return eprintln!("skipped: no openssl") };
    // No INTERNAL_CIDRS, untrusted surface: the caller is "the internet", as SNS is.
    let proxy = proxy_with(transport(&keys, None, Arc::default())).await;
    let note = body(&envelope(&keys, "Notification", &[], "2"));
    assert_eq!(post(proxy, Some("Notification"), note.clone()).await, (202, r#"{"ok":true,"recipients":0}"#.into()));
    // The same body, unsigned by SNS (a direct POST): no provenance, refused.
    assert_eq!(post(proxy, None, br#"{"topic":"doc.1"}"#.to_vec()).await.0, 403);
    // Tampered: refused before anything is published.
    let mut forged = envelope(&keys, "Notification", &[], "2");
    forged.insert("Message".into(), Value::String(r#"{"topic":"admin"}"#.into()));
    assert_eq!(post(proxy, Some("Notification"), body(&forged)).await.0, 400);
    // A handshake is answered, nothing published.
    let unsub = body(&envelope(&keys, "UnsubscribeConfirmation", &[], "2"));
    assert_eq!(post(proxy, Some("UnsubscribeConfirmation"), unsub).await, (200, r#"{"ok":true}"#.into()));

    // ⚠ Verification OFF: the envelope is unwrapped but proves nothing, so it
    // needs provenance like any publish — fail-closed.
    let open = proxy_with(transport(&keys, Some(false), Arc::default())).await;
    assert_eq!(post(open, Some("Notification"), note).await.0, 403);
}
