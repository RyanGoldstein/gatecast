//! The HTTP/3 client, callable from Node.
//!
//! # ⚠ What this costs, and when it is worth it
//!
//! Every request through here crosses the napi boundary (measured 11.5–26µs)
//! and buffers its body on both sides. Against the Node HTTP/1.1 forwarder,
//! which streams and crosses nothing, that is a real tax — so this is NOT a
//! faster path by default. It wins only where HTTP/3 itself wins: many
//! concurrent requests to one backend, where a pooled QUIC connection
//! multiplexes them instead of queueing them behind each other.
//!
//! That is why the forwarder upgrades a backend only after DISCOVERING it
//! advertises `Alt-Svc`, and why the opt-out is per backend: the trade is
//! workload-shaped, and the operator watching it is better placed to judge than
//! a default.

use std::collections::HashMap;
use std::sync::Arc;

use napi::bindgen_prelude::*;
use napi_derive::napi;

/// How the client is built.
#[napi(object)]
pub struct Http3ClientOptions {
    /// PEM bundle of CAs that may issue backend certificates.
    ///
    /// ⚠ REQUIRED rather than defaulted to the system store. A proxy choosing
    /// for itself which CAs to trust for upstream traffic is a decision that
    /// belongs to whoever deployed it, and trusting the public web PKI for an
    /// in-cluster backend is wrong in both directions — it accepts issuers that
    /// should never sign for it, and rejects the private CA that does.
    pub ca_pem: String,
    pub connect_timeout_ms: Option<u32>,
    pub request_timeout_ms: Option<u32>,
}

/// What a backend answered.
#[napi(object)]
pub struct Http3Response {
    pub status: u16,
    pub headers: HashMap<String, String>,
    pub body: Buffer,
}

/// A pooled HTTP/3 client.
#[napi]
pub struct Http3Client {
    inner: Arc<gatecast_http3::Http3Client>,
}

#[napi]
impl Http3Client {
    #[napi(factory)]
    pub fn create(options: Http3ClientOptions) -> Result<Http3Client> {
        let _ = rustls::crypto::ring::default_provider().install_default();

        let mut roots = rustls::RootCertStore::empty();
        let mut added = 0usize;
        for cert in rustls_pemfile::certs(&mut options.ca_pem.as_bytes()) {
            let cert = cert.map_err(|err| Error::from_reason(format!("caPem: {err}")))?;
            roots
                .add(cert)
                .map_err(|err| Error::from_reason(format!("caPem: {err}")))?;
            added += 1;
        }
        // ⚠ An empty trust store is not "trust nothing", it is "every backend
        // fails a certificate check" — which surfaces as a connect error per
        // request and looks like a network problem. Refuse at construction,
        // where the cause is still visible.
        if added == 0 {
            return Err(Error::from_reason(
                "caPem contained no certificates — every upstream would fail certificate \
                 validation, which looks like a network fault rather than a config one",
            ));
        }

        let client_options = gatecast_http3::ClientOptions {
            connect_timeout: std::time::Duration::from_millis(u64::from(
                options.connect_timeout_ms.unwrap_or(5_000),
            )),
            request_timeout: std::time::Duration::from_millis(u64::from(
                options.request_timeout_ms.unwrap_or(30_000),
            )),
        };

        let inner = gatecast_http3::Http3Client::new(roots, client_options)
            .map_err(|err| Error::from_reason(format!("http3 client: {err}")))?;
        Ok(Http3Client { inner: Arc::new(inner) })
    }

    /// Forward one request over HTTP/3.
    #[napi]
    pub async fn request(
        &self,
        authority: String,
        method: String,
        url: String,
        headers: HashMap<String, String>,
        body: Option<Buffer>,
    ) -> Result<Http3Response> {
        let mut builder = http::Request::builder().method(method.as_str()).uri(url.as_str());
        for (name, value) in &headers {
            // ⚠ Hop-by-hop headers must not be forwarded, and `connection` in
            // particular is FORBIDDEN in HTTP/3: the peer must reject a request
            // carrying it, so passing one through turns a working request into
            // a protocol error the backend never sees.
            if is_hop_by_hop(name) {
                continue;
            }
            builder = builder.header(name.as_str(), value.as_str());
        }
        let request = builder
            .body(())
            .map_err(|err| Error::from_reason(format!("request: {err}")))?;

        let payload = body.map(|b| bytes::Bytes::from(b.to_vec())).unwrap_or_default();
        let (response, response_body) = self
            .inner
            .request(&authority, request, payload)
            .await
            .map_err(|err| Error::from_reason(format!("http3 {authority}: {err}")))?;

        let mut out = HashMap::new();
        for (name, value) in response.headers() {
            if let Ok(text) = value.to_str() {
                out.insert(name.as_str().to_string(), text.to_string());
            }
        }

        Ok(Http3Response {
            status: response.status().as_u16(),
            headers: out,
            body: Buffer::from(response_body.to_vec()),
        })
    }

    /// QUIC handshakes completed — the number that shows pooling is working.
    #[napi(getter)]
    pub fn handshakes(&self) -> u32 {
        self.inner.handshakes() as u32
    }
}

/// Headers that describe THIS connection and must not be forwarded onto another.
fn is_hop_by_hop(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "host"
    )
}
