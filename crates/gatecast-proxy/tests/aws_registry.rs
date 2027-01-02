//! The calls behind `gatecast_proxy::aws` and `gatecast_proxy::registry`,
//! against fakes — never real AWS, never a real Redis:
//! - `KmsEd25519Signer` signs exactly as `LocalEd25519Signer` does (a fake
//!   KMS holding the same key), with a SigV4-signed `TrentService.Sign`;
//! - the credential provider reads a container endpoint, with its token, and
//!   caches what it got;
//! - the connection registry's Redis commands (⇄ TypeScript's, test/registry.test.ts).

use std::sync::{Arc, Mutex};

#[cfg(feature = "aws")]
use base64::Engine as _;
use gatecast_core::registry::RegistryRule;
use gatecast_proxy::registry::ConnectionRegistry;
#[cfg(feature = "aws")]
use gatecast_proxy::session::{LocalEd25519Signer, SessionSigner};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

#[cfg(feature = "aws")]
/// One HTTP/1.1 request: (head lines, body).
async fn read_request<R: AsyncBufReadExt + Unpin>(r: &mut R) -> Option<(Vec<String>, Vec<u8>)> {
    let mut head = Vec::new();
    loop {
        let mut line = String::new();
        if r.read_line(&mut line).await.ok()? == 0 {
            return None;
        }
        let line = line.trim_end().to_string();
        if line.is_empty() {
            break;
        }
        head.push(line);
    }
    let length = head
        .iter()
        .find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length:").map(|v| v.trim().parse::<usize>().unwrap_or(0)))
        .unwrap_or(0);
    let mut body = vec![0; length];
    r.read_exact(&mut body).await.ok()?;
    Some((head, body))
}

#[cfg(feature = "aws")]
/// A fake HTTP server answering each request with `answer(head, body)`; the heads it saw.
async fn http_fake(answer: impl Fn(&[String], &[u8]) -> (u16, String) + Send + Sync + 'static) -> (String, Arc<Mutex<Vec<Vec<String>>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (seen2, answer) = (Arc::clone(&seen), Arc::new(answer));
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let (seen, answer) = (Arc::clone(&seen2), Arc::clone(&answer));
            tokio::spawn(async move {
                let (read, mut write) = stream.into_split();
                let mut read = BufReader::new(read);
                while let Some((head, body)) = read_request(&mut read).await {
                    let (status, text) = answer(&head, &body);
                    seen.lock().unwrap().push(head);
                    let reply = format!("HTTP/1.1 {status} X\r\ncontent-length: {}\r\ncontent-type: application/json\r\n\r\n{text}", text.len());
                    if write.write_all(reply.as_bytes()).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    (addr, seen)
}

#[cfg(feature = "aws")]
fn pem_of(pkcs8: &[u8]) -> String {
    let b64 = base64::engine::general_purpose::STANDARD.encode(pkcs8);
    format!("-----BEGIN PRIVATE KEY-----\n{b64}\n-----END PRIVATE KEY-----\n")
}

#[cfg(feature = "aws")]
fn header<'a>(head: &'a [String], name: &str) -> Option<&'a str> {
    head.iter().find_map(|l| l.split_once(':').filter(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.trim()))
}

#[cfg(feature = "aws")]
#[tokio::test]
async fn kms_signs_as_the_local_signer_does() {
    let pkcs8 = ring::signature::Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    let key = ring::signature::Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap();
    // A fake KMS holding the key: what KMS does for ED25519_SHA_512 over a RAW message.
    let (addr, seen) = http_fake(move |_head, body| {
        let request: serde_json::Value = serde_json::from_slice(body).unwrap();
        let message = base64::engine::general_purpose::STANDARD.decode(request["Message"].as_str().unwrap()).unwrap();
        let signature = base64::engine::general_purpose::STANDARD.encode(key.sign(&message).as_ref());
        (200, serde_json::json!({ "KeyId": "k", "Signature": signature, "SigningAlgorithm": "ED25519_SHA_512" }).to_string())
    })
    .await;
    let credentials = Arc::new(gatecast_proxy::aws::CredentialProvider::new(gatecast_core::aws::CredentialSource::Static(gatecast_core::aws::Credentials {
        access_key_id: "AKIDEXAMPLE".into(),
        secret_access_key: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into(),
        session_token: Some("tok".into()),
        expires_at: None,
    })));
    let kms = gatecast_proxy::aws::KmsEd25519Signer::new("alias/session", "us-west-2", Some(format!("http://{addr}/")), credentials);
    let local = LocalEd25519Signer::from_pem(&pem_of(pkcs8.as_ref())).unwrap();
    let input = b"eyJhbGciOiJFZERTQSJ9.eyJ1aWQiOiJhbGljZSJ9";
    assert_eq!(kms.sign(input).await.unwrap(), local.sign(input).await.unwrap());
    let head = seen.lock().unwrap()[0].clone();
    assert!(head[0].starts_with("POST / "), "{head:?}");
    assert_eq!(header(&head, "x-amz-target"), Some("TrentService.Sign"));
    assert_eq!(header(&head, "x-amz-security-token"), Some("tok"));
    let authorization = header(&head, "authorization").unwrap();
    assert!(
        authorization.starts_with("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/") && authorization.contains("/us-west-2/kms/aws4_request, SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date;x-amz-security-token;x-amz-target, Signature="),
        "{authorization}"
    );
}

#[cfg(feature = "aws")]
#[tokio::test]
async fn a_kms_refusal_names_only_its_type() {
    let (addr, _) = http_fake(|_, _| (400, r#"{"__type":"AccessDeniedException","message":"secret detail"}"#.into())).await;
    let credentials = Arc::new(gatecast_proxy::aws::CredentialProvider::new(gatecast_core::aws::CredentialSource::Static(gatecast_core::aws::Credentials {
        access_key_id: "a".into(),
        secret_access_key: "s".into(),
        session_token: None,
        expires_at: None,
    })));
    let kms = gatecast_proxy::aws::KmsEd25519Signer::new("k", "us-west-2", Some(format!("http://{addr}/")), credentials);
    assert_eq!(kms.sign(b"x").await.unwrap_err(), "KMS Sign: HTTP 400 AccessDeniedException");
}

#[cfg(feature = "aws")]
#[tokio::test]
async fn container_credentials_are_fetched_with_the_token_and_cached() {
    let (addr, seen) = http_fake(|_, _| (200, r#"{"AccessKeyId":"ASIAEXAMPLE","SecretAccessKey":"secret","Token":"tok","Expiration":"2099-01-01T00:00:00Z"}"#.into())).await;
    let provider = gatecast_proxy::aws::CredentialProvider::new(gatecast_core::aws::CredentialSource::Container {
        url: format!("http://{addr}/v1/credentials"),
        token: Some("pod-token".into()),
        token_file: None,
    });
    let first = provider.credentials().await.unwrap();
    assert_eq!(first.access_key_id, "ASIAEXAMPLE");
    assert_eq!(first.session_token.as_deref(), Some("tok"));
    let second = provider.credentials().await.unwrap();
    assert_eq!(second, first);
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1, "cached");
    assert_eq!(header(&seen[0], "authorization"), Some("pod-token"));
}

// ── The connection registry, against a fake Redis ──────────────────────

async fn read_command<R: AsyncBufReadExt + Unpin>(r: &mut R) -> Option<Vec<String>> {
    let mut line = String::new();
    if r.read_line(&mut line).await.ok()? == 0 {
        return None;
    }
    let n: usize = line.trim().strip_prefix('*')?.parse().ok()?;
    let mut args = Vec::new();
    for _ in 0..n {
        line.clear();
        r.read_line(&mut line).await.ok()?;
        let len: usize = line.trim().strip_prefix('$')?.parse().ok()?;
        let mut buf = vec![0; len + 2];
        r.read_exact(&mut buf).await.ok()?;
        args.push(String::from_utf8_lossy(&buf[..len]).into_owned());
    }
    Some(args)
}

/// A Redis that keeps sets, and the commands it was sent.
async fn redis_fake() -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let log = Arc::new(Mutex::new(Vec::new()));
    let sets: Arc<Mutex<std::collections::HashMap<String, std::collections::BTreeSet<String>>>> = Arc::default();
    let log2 = Arc::clone(&log);
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let (log, sets) = (Arc::clone(&log2), Arc::clone(&sets));
            tokio::spawn(async move {
                let (read, mut write) = stream.into_split();
                let mut read = BufReader::new(read);
                while let Some(args) = read_command(&mut read).await {
                    log.lock().unwrap().push(args.join(" "));
                    let reply = {
                        let mut sets = sets.lock().unwrap();
                        match args[0].to_ascii_uppercase().as_str() {
                            "SADD" => format!(":{}\r\n", u8::from(sets.entry(args[1].clone()).or_default().insert(args[2].clone()))),
                            "SREM" => format!(":{}\r\n", u8::from(sets.get_mut(&args[1]).is_some_and(|s| s.remove(&args[2])))),
                            "SCARD" => format!(":{}\r\n", sets.get(&args[1]).map_or(0, |s| s.len())),
                            "DEL" => format!(":{}\r\n", u8::from(sets.remove(&args[1]).is_some())),
                            "SMEMBERS" => {
                                let members: Vec<String> = sets.get(&args[1]).map(|s| s.iter().cloned().collect()).unwrap_or_default();
                                format!("*{}\r\n{}", members.len(), members.iter().map(|m| format!("${}\r\n{m}\r\n", m.len())).collect::<String>())
                            }
                            "EXPIRE" => ":1\r\n".into(),
                            _ => "+OK\r\n".into(),
                        }
                    };
                    if write.write_all(reply.as_bytes()).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    (addr, log)
}

#[tokio::test]
async fn the_registry_sends_what_typescript_sends() {
    let (addr, log) = redis_fake().await;
    let rule = RegistryRule { key_prefix: Some("app:".into()), ttl_secs: 60, url: None };
    let registry = ConnectionRegistry::new(&rule, Some(&format!("redis://{addr}")), Some("ignored:")).unwrap();
    registry.connected("u1", "https://gw/_/callback/a").await.unwrap();
    registry.connected("u1", "https://gw/_/callback/b").await.unwrap();
    assert_eq!(registry.lookup("u1").await.unwrap(), vec!["https://gw/_/callback/a", "https://gw/_/callback/b"]);
    registry.disconnected("u1", "https://gw/_/callback/a").await.unwrap();
    registry.disconnected("u1", "https://gw/_/callback/b").await.unwrap();
    // The same sequence as TypeScript's ConnectionRegistry (test/registry.test.ts).
    assert_eq!(
        *log.lock().unwrap(),
        vec![
            "SADD app:u1 https://gw/_/callback/a", "EXPIRE app:u1 60",
            "SADD app:u1 https://gw/_/callback/b", "EXPIRE app:u1 60",
            "SMEMBERS app:u1",
            "SREM app:u1 https://gw/_/callback/a", "SCARD app:u1",
            "SREM app:u1 https://gw/_/callback/b", "SCARD app:u1", "DEL app:u1",
        ]
    );
}

#[test]
fn the_registry_needs_a_redis() {
    let rule = RegistryRule { key_prefix: None, ttl_secs: 60, url: None };
    assert!(ConnectionRegistry::new(&rule, None, None).err().unwrap().contains("needs a Redis"));
    let registry = ConnectionRegistry::new(&rule, Some("redis://127.0.0.1:1"), Some("app:dev")).unwrap();
    assert_eq!(registry.key("u1"), "app:dev:u1");
}
