//! Native gRPC to a backend, over HTTP/2 — for a route that serves a gRPC
//! backend to REST clients (`transcode` `expose: "rest"`,
//! docs/TRANSCODING.md). One HTTP/2 client per process (plaintext with prior
//! knowledge for `http`, TLS offering only `h2` for `https`, with the
//! configured upstream roots and client certificate), the call bounded by
//! `backend_timeout`, the answer's trailers (`grpc-status`) returned with it.
//! ⇄ TypeScript `grpc-upstream.ts`.

use std::sync::OnceLock;

use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, Request, StatusCode, Uri};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::TokioExecutor;

use crate::{Backend, ProxyConfig};

type GrpcClient = Client<hyper_rustls::HttpsConnector<HttpConnector>, Full<Bytes>>;

static CLIENT: OnceLock<GrpcClient> = OnceLock::new();

fn client(config: &ProxyConfig) -> &'static GrpcClient {
    CLIENT.get_or_init(|| {
        Client::builder(TokioExecutor::new())
            .http2_only(true)
            .build(crate::upstream_connector_for(config.upstream_roots.clone(), config.upstream_client_cert.clone(), true))
    })
}

/// Request fields that mean nothing on an HTTP/2 stream, or that this sets itself.
const DROPPED: [&str; 10] = ["host", "connection", "keep-alive", "proxy-connection", "transfer-encoding", "upgrade", "http2-settings", "content-length", "te", "content-type"];

/// The backend's answer: status, headers, body, trailers.
pub(crate) struct GrpcAnswer {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
    pub trailers: Option<HeaderMap>,
}

/// POST one framed message to `path` on `backend`, with the caller's verified
/// identity (and never a client-supplied one). `Err`: (status, why) — 504 for
/// a backend that did not answer in time, else 502.
pub(crate) async fn call(
    config: &ProxyConfig,
    backend: &Backend,
    path: &str,
    headers: &HeaderMap,
    principal: Option<&crate::module::Principal>,
    body: Bytes,
) -> Result<GrpcAnswer, (StatusCode, String)> {
    let uri: Uri = path.parse().map_err(|_| (StatusCode::BAD_REQUEST, "bad request URI".to_string()))?;
    let target = backend.rewrite(&uri).map_err(|_| (StatusCode::BAD_REQUEST, "bad request URI".to_string()))?;
    let mut outgoing = HeaderMap::new();
    for (name, value) in headers {
        if !DROPPED.contains(&name.as_str()) {
            outgoing.append(name.clone(), value.clone());
        }
    }
    // Identity is the proxy's to assert, as the HTTP/1.1 forwarder does.
    for (header, value) in [(Some(config.principal_header.as_str()), principal.map(|p| p.id.as_str())), (config.claims_header.as_deref(), principal.map(|p| p.claims.as_str()))] {
        let Some(header) = header else { continue };
        if let Ok(name) = http::HeaderName::from_bytes(header.as_bytes()) {
            outgoing.remove(&name);
            if let Some(value) = value.and_then(|v| HeaderValue::from_str(v).ok()) {
                outgoing.insert(name, value);
            }
        }
    }
    outgoing.insert(http::header::CONTENT_TYPE, HeaderValue::from_static("application/grpc"));
    outgoing.insert(http::header::TE, HeaderValue::from_static("trailers"));
    let mut request = Request::builder().method(Method::POST).uri(target).version(http::Version::HTTP_2);
    if let Some(map) = request.headers_mut() {
        *map = outgoing;
    }
    let request = request.body(Full::new(body)).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let exchange = async {
        let response = client(config).request(request).await.map_err(|e| (StatusCode::BAD_GATEWAY, e.to_string()))?;
        let (parts, body) = response.into_parts();
        let collected = body.collect().await.map_err(|e| (StatusCode::BAD_GATEWAY, e.to_string()))?;
        let trailers = collected.trailers().cloned();
        Ok::<_, (StatusCode, String)>(GrpcAnswer { status: parts.status, headers: parts.headers, body: collected.to_bytes(), trailers })
    };
    match crate::within_backend_timeout(config.backend_timeout, exchange).await {
        Ok(answer) => answer,
        Err(crate::BackendTimedOut(limit)) => Err((StatusCode::GATEWAY_TIMEOUT, format!("backend did not respond within {}ms", limit.as_millis()))),
    }
}
