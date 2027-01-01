//! Terminating TLS, with client certificates — TypeScript's `src/tls.ts`.
//!
//! `TlsOptions` mirrors TypeScript's: `cert` / `key` (inline PEM or a path),
//! `client_ca` (setting it is what turns on mTLS) and `client_cert`:
//!
//! | | asks for one | refuses without a valid one |
//! |---|---|---|
//! | `None` | no | — |
//! | `Optional` (default with a CA) | yes | no — the auth layer decides |
//! | `Required` | yes | yes, at the handshake |
//!
//! ⚠ `Optional` reproduces Node exactly: a certificate that does NOT verify
//! must not fail the handshake (Node completes it and sets
//! `socket.authorized = false`), or `{methods: ['mtls'], required: false}` —
//! authenticate if you can, admit either way — would be impossible. So the
//! handshake accepts any certificate (still proving possession of its key),
//! and the chain is verified AFTER it, against the same CAs. Only a verified
//! certificate becomes an identity ([`PeerCert`]).

use std::sync::Arc;

use rustls::client::danger::HandshakeSignatureValid;
use rustls::pki_types::{CertificateDer, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::server::WebPkiClientVerifier;
use rustls::{DigitallySignedStruct, DistinguishedName, SignatureScheme};

/// What a listener does about client certificates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientCertMode {
    None,
    Optional,
    Required,
}

/// TypeScript's `TlsOptions`.
#[derive(Debug, Clone, Default)]
pub struct TlsOptions {
    /// PEM certificate chain, or a path to one.
    pub cert: String,
    /// PEM private key, or a path to one.
    pub key: String,
    /// CAs that may issue client certificates (each PEM or a path).
    pub client_ca: Vec<String>,
    /// Default: `Optional` when `client_ca` is set, `None` otherwise.
    pub client_cert: Option<ClientCertMode>,
    /// ALPN. Default: `h2`, `http/1.1`.
    pub alpn: Option<Vec<String>>,
}

/// `readPem`: inline PEM as-is, anything else read as a file.
pub fn read_pem(value: &str) -> Result<String, String> {
    if value.contains("-----BEGIN") {
        return Ok(value.to_string());
    }
    std::fs::read_to_string(value).map_err(|e| {
        format!("TLS material \"{value}\" is neither inline PEM nor a readable file: {e}")
    })
}

/// A server configuration and how its client certificates are judged.
#[derive(Clone)]
pub struct ServerTls {
    pub config: Arc<rustls::ServerConfig>,
    pub client_certs: ClientCertCheck,
}

/// How a connection's presented certificate becomes (or does not become) an identity.
#[derive(Clone, Default)]
pub enum ClientCertCheck {
    /// No client certificates are requested.
    #[default]
    None,
    /// The handshake verified it (`Required`): presented means verified.
    AtHandshake,
    /// Verify after the handshake (`Optional`).
    After(Arc<dyn ClientCertVerifier>),
}

impl std::fmt::Debug for ClientCertCheck {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            ClientCertCheck::None => "None",
            ClientCertCheck::AtHandshake => "AtHandshake",
            ClientCertCheck::After(_) => "After",
        })
    }
}

/// Accepts any certificate at the handshake (key possession is still
/// checked through the inner verifier); the chain is judged afterwards.
#[derive(Debug)]
struct AcceptThenVerify(Arc<dyn ClientCertVerifier>);

impl ClientCertVerifier for AcceptThenVerify {
    fn offer_client_auth(&self) -> bool {
        true
    }
    fn client_auth_mandatory(&self) -> bool {
        false
    }
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        self.0.root_hint_subjects()
    }
    fn verify_client_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        Ok(ClientCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        m: &[u8],
        c: &CertificateDer<'_>,
        d: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls12_signature(m, c, d)
    }
    fn verify_tls13_signature(
        &self,
        m: &[u8],
        c: &CertificateDer<'_>,
        d: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls13_signature(m, c, d)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_verify_schemes()
    }
}

/// A certificate chain and its private key, from PEM text — what the QUIC
/// listener takes (`handler::start_server`'s HTTP/3).
pub fn parse_pem_pair(cert_pem: &str, key_pem: &str) -> Result<(Vec<CertificateDer<'static>>, rustls::pki_types::PrivateKeyDer<'static>), String> {
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut cert_pem.as_bytes())
        .collect::<Result<_, _>>()
        .map_err(|e| format!("TLS cert: {e}"))?;
    if certs.is_empty() {
        return Err("TLS cert contains no certificates".into());
    }
    let key = rustls_pemfile::private_key(&mut key_pem.as_bytes())
        .map_err(|e| format!("TLS key: {e}"))?
        .ok_or("TLS key contains no private key")?;
    Ok((certs, key))
}

/// Build the server configuration — `resolveTls` + `createListener`.
pub fn server_tls(options: &TlsOptions) -> Result<ServerTls, String> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let cert_pem = read_pem(&options.cert)?;
    let key_pem = read_pem(&options.key)?;
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut cert_pem.as_bytes())
        .collect::<Result<_, _>>()
        .map_err(|e| format!("TLS cert: {e}"))?;
    if certs.is_empty() {
        return Err("TLS cert contains no certificates".into());
    }
    let key = rustls_pemfile::private_key(&mut key_pem.as_bytes())
        .map_err(|e| format!("TLS key: {e}"))?
        .ok_or("TLS key contains no private key")?;

    let mode = options
        .client_cert
        .unwrap_or(if options.client_ca.is_empty() {
            ClientCertMode::None
        } else {
            ClientCertMode::Optional
        });
    if mode != ClientCertMode::None && options.client_ca.is_empty() {
        return Err("client certificates are requested but no client CA is configured".into());
    }
    let builder = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?;
    let (builder, client_certs) = match mode {
        ClientCertMode::None => (builder.with_no_client_auth(), ClientCertCheck::None),
        _ => {
            let mut roots = rustls::RootCertStore::empty();
            for ca in &options.client_ca {
                let pem = read_pem(ca)?;
                for der in rustls_pemfile::certs(&mut pem.as_bytes()) {
                    roots
                        .add(der.map_err(|e| format!("client CA: {e}"))?)
                        .map_err(|e| format!("client CA: {e}"))?;
                }
            }
            let verifier =
                WebPkiClientVerifier::builder_with_provider(Arc::new(roots), Arc::clone(&provider))
                    .build()
                    .map_err(|e| format!("client CA: {e}"))?;
            if mode == ClientCertMode::Required {
                (
                    builder.with_client_cert_verifier(verifier),
                    ClientCertCheck::AtHandshake,
                )
            } else {
                let lenient: Arc<dyn ClientCertVerifier> =
                    Arc::new(AcceptThenVerify(Arc::clone(&verifier)));
                (
                    builder.with_client_cert_verifier(lenient),
                    ClientCertCheck::After(verifier),
                )
            }
        }
    };
    let mut config = builder
        .with_single_cert(certs, key)
        .map_err(|e| format!("TLS: {e}"))?;
    config.alpn_protocols = options
        .alpn
        .clone()
        .unwrap_or_else(|| vec!["h2".into(), "http/1.1".into()])
        .into_iter()
        .map(String::into_bytes)
        .collect();
    Ok(ServerTls {
        config: Arc::new(config),
        client_certs,
    })
}

/// The VERIFIED client certificate of a finished handshake, if any — Node's
/// `socket.authorized === true` plus `getPeerCertificate()`.
pub fn verified_peer(
    check: &ClientCertCheck,
    conn: &rustls::ServerConnection,
) -> Option<gatecast_core::mtls::CertificateIdentity> {
    let chain = conn.peer_certificates()?;
    let (end, intermediates) = chain.split_first()?;
    let verified = match check {
        ClientCertCheck::None => false,
        ClientCertCheck::AtHandshake => true,
        ClientCertCheck::After(verifier) => verifier
            .verify_client_cert(end, intermediates, UnixTime::now())
            .is_ok(),
    };
    verified
        .then(|| crate::mtls::identity_from_der(end, gatecast_core::mtls::CertificateSource::Socket))
        .flatten()
}

tokio::task_local! {
    /// The verified client certificate of the connection serving the current
    /// request — scoped around each request by the accept loop, read by the
    /// `mtls` auth method.
    pub(crate) static PEER_CERT: Option<Arc<gatecast_core::mtls::CertificateIdentity>>;
}

/// The current request's verified client certificate.
pub(crate) fn peer_cert() -> Option<Arc<gatecast_core::mtls::CertificateIdentity>> {
    PEER_CERT.try_with(Clone::clone).ok().flatten()
}

/// How often rotated material is looked for — TypeScript's
/// `TLS_RELOAD_INTERVAL_MS`. Certificates change on the order of weeks.
pub const RELOAD_INTERVAL: std::time::Duration = std::time::Duration::from_secs(300);

/// TLS that picks up rotated certificates WITHOUT a restart — TypeScript's
/// `watchTlsMaterial`.
///
/// ⚠ POLLING content, not watching files: a Kubernetes Secret volume updates
/// by swapping a `..data` symlink, which file watches miss, and a FUSE mount
/// (the S3 CSI driver) delivers no inotify at all. New connections get the new
/// material; existing ones keep what they negotiated. A rebuild that fails —
/// most likely a half-written pair — keeps the working material and retries
/// on the next tick.
pub struct ReloadingTls {
    options: TlsOptions,
    current: std::sync::RwLock<ServerTls>,
    fingerprint: std::sync::Mutex<Option<String>>,
    /// Told the new PEM certificate and key after each reload — the listeners
    /// that are not this TCP config (the QUIC listener's `set_certificate`).
    followers: std::sync::Mutex<Vec<ReloadFollower>>,
}

/// Takes renewed PEM material; an `Err` is logged and leaves that listener's old certificate.
pub type ReloadFollower = Box<dyn Fn(&str, &str) -> Result<(), String> + Send + Sync>;

impl ReloadingTls {
    pub fn new(options: TlsOptions) -> Result<Arc<Self>, String> {
        let built = server_tls(&options)?;
        let fingerprint = fingerprint(&material_paths(&options));
        Ok(Arc::new(ReloadingTls {
            options,
            current: std::sync::RwLock::new(built),
            fingerprint: std::sync::Mutex::new(fingerprint),
            followers: std::sync::Mutex::new(Vec::new()),
        }))
    }

    /// Hand each reload's certificate and key (PEM) to `follower` too.
    pub fn follow(&self, follower: ReloadFollower) {
        self.followers.lock().expect("tls lock").push(follower);
    }

    /// The material new connections get.
    pub fn current(&self) -> ServerTls {
        self.current.read().expect("tls lock").clone()
    }

    /// Look once: `Some(Ok)` reloaded, `Some(Err)` changed but failed to load
    /// (the previous material stays), `None` unchanged or nothing to watch.
    pub fn check(&self) -> Option<Result<(), String>> {
        let paths = material_paths(&self.options);
        if paths.is_empty() {
            return None;
        }
        let next = fingerprint(&paths)?;
        if self.fingerprint.lock().expect("tls lock").as_deref() == Some(next.as_str()) {
            return None;
        }
        Some(match server_tls(&self.options) {
            Ok(built) => {
                *self.current.write().expect("tls lock") = built;
                *self.fingerprint.lock().expect("tls lock") = Some(next);
                let followers = self.followers.lock().expect("tls lock");
                if !followers.is_empty() {
                    match (read_pem(&self.options.cert), read_pem(&self.options.key)) {
                        (Ok(cert), Ok(key)) => {
                            for follower in followers.iter() {
                                if let Err(why) = follower(&cert, &key) {
                                    gatecast_core::dp_error!("gatecast-proxy: tls: a listener kept its previous certificate — {why}");
                                }
                            }
                        }
                        (Err(why), _) | (_, Err(why)) => gatecast_core::dp_error!("gatecast-proxy: tls: the other listeners kept their certificate — {why}"),
                    }
                }
                Ok(())
            }
            // The fingerprint is NOT recorded, so the next tick retries.
            Err(why) => Err(why),
        })
    }

    /// Poll every `interval` until this value is dropped.
    pub fn watch(self: &Arc<Self>, interval: std::time::Duration) {
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(interval);
            tick.tick().await;
            loop {
                tick.tick().await;
                let Some(tls) = weak.upgrade() else { return };
                match tls.check() {
                    Some(Ok(())) => gatecast_core::dp_error!("gatecast-proxy: tls: reloaded certificate material"),
                    Some(Err(why)) => gatecast_core::dp_error!(
                        "gatecast-proxy: tls: reload FAILED, keeping the previous certificate — {why}"
                    ),
                    None => {}
                }
            }
        });
    }
}

/// Every configured value that is a path rather than inline PEM.
fn material_paths(options: &TlsOptions) -> Vec<String> {
    std::iter::once(&options.cert)
        .chain(std::iter::once(&options.key))
        .chain(options.client_ca.iter())
        .filter(|v| !v.contains("-----BEGIN"))
        .cloned()
        .collect()
}

/// A hash of the material's CONTENT; `None` when a file cannot be read (a
/// transient failure is not a change).
fn fingerprint(paths: &[String]) -> Option<String> {
    let mut ctx = ring::digest::Context::new(&ring::digest::SHA256);
    for path in paths {
        ctx.update(&std::fs::read(path).ok()?);
        ctx.update(&[0]);
    }
    Some(
        ctx.finish()
            .as_ref()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect(),
    )
}

/// CAs trusted for BACKENDS — TypeScript's `upstreamTls.clientCert.ca` (PEM).
/// ⚠ Replaces the platform roots, as Node's `ca` does. Empty is an error: every
/// upstream would then fail validation, which looks like a network fault.
pub fn upstream_roots_from_pem(pem: &str) -> Result<rustls::RootCertStore, String> {
    let mut roots = rustls::RootCertStore::empty();
    for cert in rustls_pemfile::certs(&mut pem.as_bytes()) {
        roots.add(cert.map_err(|err| err.to_string())?).map_err(|err| err.to_string())?;
    }
    if roots.is_empty() {
        return Err("contained no certificates — every upstream would fail certificate validation, \
                    which looks like a network fault rather than a config one"
            .into());
    }
    Ok(roots)
}

/// The proxy's own certificate for backends — `upstreamTls.clientCert` (PEM).
pub fn upstream_client_cert_from_pem(cert_pem: &str, key_pem: &str) -> Result<crate::UpstreamClientCert, String> {
    let certs = rustls_pemfile::certs(&mut cert_pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| format!("cert: {err}"))?;
    if certs.is_empty() {
        return Err("cert contained no certificates".into());
    }
    let key = rustls_pemfile::private_key(&mut key_pem.as_bytes())
        .map_err(|err| format!("key: {err}"))?
        .ok_or("key contained no private key")?;
    Ok(crate::UpstreamClientCert { certs, key })
}

