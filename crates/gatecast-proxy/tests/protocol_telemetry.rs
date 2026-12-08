#![cfg(feature = "http3")]
//! `network.protocol.version` on the HTTP metrics over HTTP/2 and HTTP/3 —
//! the HTTP/1.1 case is in `telemetry.rs`; the TypeScript twin is
//! `packages/gatecast/test/protocol-telemetry.test.ts`. A process of its own:
//! the meter provider is global.
#![allow(non_snake_case)]

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Bytes;
use gatecast_proxy::{Backend, H3Proxy, HttpServer, Http3Server, ProxyConfig};
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use opentelemetry::Value;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, SdkMeterProvider};
use tokio::net::TcpListener;

async fn start_backend() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else { continue };
            tokio::spawn(async move {
                let service = hyper::service::service_fn(|_req: Request<Incoming>| async {
                    Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(b"ok"))))
                });
                let _ = auto::Builder::new(TokioExecutor::new()).serve_connection(TokioIo::new(stream), service).await;
            });
        }
    });
    addr
}

fn test_cert() -> (
    Vec<rustls::pki_types::CertificateDer<'static>>,
    rustls::pki_types::PrivateKeyDer<'static>,
) {
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let cert = certified.cert.der().clone();
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(certified.key_pair.serialize_der());
    (vec![cert], key.into())
}

async fn h3_get(
    addr: SocketAddr,
    cert: rustls::pki_types::CertificateDer<'static>,
    path: &str,
) -> (StatusCode, String) {
    h3_get_with(addr, cert, path, &[]).await
}

async fn h3_get_with(
    addr: SocketAddr,
    cert: rustls::pki_types::CertificateDer<'static>,
    path: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, String) {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).unwrap();
    let mut tls = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    tls.alpn_protocols = vec![b"h3".to_vec()];

    let cfg = quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(tls).unwrap(),
    ));
    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    endpoint.set_default_client_config(cfg);

    let conn = endpoint.connect(addr, "localhost").unwrap().await.unwrap();
    let (mut driver, mut send_request) = h3::client::new(h3_quinn::Connection::new(conn))
        .await
        .unwrap();
    let drive = tokio::spawn(async move {
        let _ = std::future::poll_fn(|cx| driver.poll_close(cx)).await;
    });

    let mut req = Request::builder().uri(format!("https://localhost{path}"));
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    let req = req.body(()).unwrap();
    let mut stream = send_request.send_request(req).await.unwrap();
    stream.finish().await.unwrap();

    let response = stream.recv_response().await.unwrap();
    let status = response.status();
    let mut body = Vec::new();
    while let Some(mut chunk) = stream.recv_data().await.unwrap() {
        use bytes::Buf;
        body.extend_from_slice(chunk.copy_to_bytes(chunk.remaining()).as_ref());
    }

    drop(send_request);
    drive.abort();
    endpoint.wait_idle().await;
    (status, String::from_utf8(body).unwrap())
}

/// `proxy.http.requests` points with this protocol version.
fn requests_with(exporter: &InMemoryMetricExporter, version: &str) -> u64 {
    let metrics = exporter.get_finished_metrics().unwrap();
    let Some(latest) = metrics.last() else { return 0 };
    let mut n = 0;
    for sm in latest.scope_metrics() {
        for m in sm.metrics().filter(|m| m.name() == "proxy.http.requests") {
            if let AggregatedMetrics::U64(MetricData::Sum(s)) = m.data() {
                for p in s.data_points() {
                    if p.attributes().any(|kv| kv.key.as_str() == "network.protocol.version" && kv.value == Value::from(version.to_string())) {
                        n += p.value();
                    }
                }
            }
        }
    }
    n
}

#[tokio::test(flavor = "multi_thread")]
async fn HTTP2_is_2_and_HTTP3_is_3() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let exporter = InMemoryMetricExporter::default();
    let meters = SdkMeterProvider::builder().with_periodic_exporter(exporter.clone()).build();
    opentelemetry::global::set_meter_provider(meters.clone());

    let backend = start_backend().await;

    // HTTP/2 (prior knowledge) on the TCP listener.
    // Plaintext HTTP/2 (prior knowledge) is opt-in.
    let mut h2c = ProxyConfig::new(Backend::http(backend.to_string()));
    h2c.h2c = true;
    let tcp = HttpServer::bind("127.0.0.1:0".parse().unwrap(), h2c).await.unwrap();
    let tcp_addr = tcp.local_addr();
    tokio::spawn(tcp.serve());
    let client: Client<HttpConnector, Full<Bytes>> = Client::builder(TokioExecutor::new()).http2_only(true).build(HttpConnector::new());
    let res = client.request(Request::get(format!("http://{tcp_addr}/two")).body(Full::new(Bytes::new())).unwrap()).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    res.into_body().collect().await.unwrap();

    // HTTP/3, which reaches the pipeline as HTTP/1.1 over the bridge.
    let (certs, key) = test_cert();
    let cert = certs[0].clone();
    let h3 = Http3Server::bind("127.0.0.1:0".parse().unwrap(), certs, key).unwrap();
    let h3_addr = h3.local_addr();
    tokio::spawn(h3.serve(Arc::new(H3Proxy::new(ProxyConfig::new(Backend::http(backend.to_string()))))));
    let (status, _) = h3_get(h3_addr, cert, "/three").await;
    assert_eq!(status, StatusCode::OK);

    // The body finishing records the request; give the drop a moment.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    meters.force_flush().unwrap();
    assert_eq!(requests_with(&exporter, "2"), 1, "HTTP/2");
    assert_eq!(requests_with(&exporter, "3"), 1, "HTTP/3");
    assert_eq!(requests_with(&exporter, "1.1"), 0, "nothing recorded as HTTP/1.1");
}
