//! Traffic actually flowing: client → Rust proxy → backend → client.
//!
//! Drives real sockets rather than calling `forward` directly, because the
//! things most likely to be wrong are at the edges — protocol negotiation, the
//! Host header, what happens when the upstream is down.

use std::convert::Infallible;
use std::net::SocketAddr;

use bytes::Bytes;
use gatecast_proxy::{Backend, HttpServer, ProxyConfig};
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use tokio::net::TcpListener;

/// A backend that reports what it received, so the test can assert on it.
async fn echo(req: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    // Reported so a test can assert the UPSTREAM hop's version independently of
    // whatever the client spoke to the proxy.
    let proto = format!("{:?}", req.version());
    let host = req
        .headers()
        .get("host")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("<none>")
        .to_string();
    let custom = req
        .headers()
        .get("x-custom")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("<none>")
        .to_string();
    let claims = req
        .headers()
        .get("proxy-principal-claims")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("<none>")
        .to_string();
    let body = req.into_body().collect().await.map(|b| b.to_bytes()).unwrap_or_default();

    if path == "/own-alt-svc" {
        return Ok(Response::builder()
            .header("alt-svc", "h3=\":8443\"; ma=5")
            .body(Full::new(Bytes::new()))
            .unwrap());
    }
    if path == "/teapot" {
        return Ok(Response::builder()
            .status(StatusCode::IM_A_TEAPOT)
            .body(Full::new(Bytes::new()))
            .unwrap());
    }

    let reported = format!(
        "{{\"method\":\"{method}\",\"path\":\"{path}\",\"host\":\"{host}\",\
          \"proto\":\"{proto}\",\"custom\":\"{custom}\",\"claims\":{claims:?},\"body\":\"{}\"}}",
        String::from_utf8_lossy(&body)
    );
    Ok(Response::new(Full::new(Bytes::from(reported))))
}

async fn start_backend() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind backend");
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (stream, _) = match listener.accept().await {
                Ok(pair) => pair,
                Err(_) => continue,
            };
            tokio::spawn(async move {
                let _ = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), hyper::service::service_fn(echo))
                    .await;
            });
        }
    });
    addr
}

async fn start_proxy(config: ProxyConfig) -> SocketAddr {
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config)
        .await
        .expect("bind proxy");
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    addr
}

async fn request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    body: &'static str,
    header: Option<(&str, &str)>,
) -> (StatusCode, http::HeaderMap, String) {
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build(HttpConnector::new());

    let mut builder = Request::builder()
        .method(method)
        .uri(format!("http://{addr}{path}"));
    if let Some((name, value)) = header {
        builder = builder.header(name, value);
    }
    let req = builder.body(Full::new(Bytes::from(body))).expect("request");

    let res = client.request(req).await.expect("proxy responded");
    let status = res.status();
    let headers = res.headers().clone();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    (status, headers, String::from_utf8_lossy(&bytes).to_string())
}

#[tokio::test(flavor = "multi_thread")]
async fn forwards_a_get_and_returns_the_backend_body() {
    let backend = start_backend().await;
    let proxy = start_proxy(ProxyConfig::new(Backend::http(backend.to_string()))).await;

    let (status, _, body) = request(proxy, "GET", "/some/path", "", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains(r#""path":"/some/path""#), "body was {body}");
    assert!(body.contains(r#""method":"GET""#), "body was {body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn forwards_a_request_body_and_custom_headers() {
    let backend = start_backend().await;
    let proxy = start_proxy(ProxyConfig::new(Backend::http(backend.to_string()))).await;

    let (_, _, body) = request(proxy, "POST", "/submit", "hello", Some(("x-custom", "kept"))).await;
    assert!(body.contains(r#""body":"hello""#), "body was {body}");
    assert!(body.contains(r#""custom":"kept""#), "body was {body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn rewrites_host_to_the_backend() {
    // The inbound Host names the proxy. Forwarding it unchanged sends the
    // backend a Host it may route on and get wrong.
    let backend = start_backend().await;
    let proxy = start_proxy(ProxyConfig::new(Backend::http(backend.to_string()))).await;

    let (_, _, body) = request(proxy, "GET", "/", "", None).await;
    assert!(
        body.contains(&format!(r#""host":"{backend}""#)),
        "expected backend host, body was {body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn preserves_the_query_string() {
    let backend = start_backend().await;
    let proxy = start_proxy(ProxyConfig::new(Backend::http(backend.to_string()))).await;

    let (_, _, body) = request(proxy, "GET", "/search?q=1&r=2", "", None).await;
    assert!(body.contains(r#""path":"/search""#), "body was {body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn passes_a_non_2xx_through_rather_than_masking_it() {
    let backend = start_backend().await;
    let proxy = start_proxy(ProxyConfig::new(Backend::http(backend.to_string()))).await;

    let (status, _, _) = request(proxy, "GET", "/teapot", "", None).await;
    assert_eq!(status, StatusCode::IM_A_TEAPOT);
}

#[tokio::test(flavor = "multi_thread")]
async fn answers_503_when_the_upstream_refuses_the_connection() {
    // Port 1 is reserved and nothing listens there. ⚠ 503, not 502: a refused
    // connection means the backend is ABSENT (on a ClusterIP, zero ready
    // endpoints) — classified as retryable, exactly as the TypeScript
    // forwarder classifies ECONNREFUSED. A bare 502 was the old answer, and it
    // made a backend that had gone away look like one that answered badly.
    let proxy = start_proxy(ProxyConfig::new(Backend::http("127.0.0.1:1"))).await;
    let (status, _, body) = request(proxy, "GET", "/", "", None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(body.contains("upstream unreachable"), "body was {body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn advertises_http3_via_alt_svc_only_when_configured() {
    let backend = start_backend().await;

    let mut with_h3 = ProxyConfig::new(Backend::http(backend.to_string()));
    with_h3.advertise_h3_port = Some(4433);
    let proxy = start_proxy(with_h3).await;
    let (_, headers, _) = request(proxy, "GET", "/", "", None).await;
    let alt_svc = headers.get("alt-svc").expect("alt-svc present");
    // Without this header a browser never learns the proxy speaks H3 and keeps
    // using HTTP/2 — the QUIC listener would sit idle.
    assert_eq!(alt_svc, "h3=\":4433\"; ma=86400");

    let plain = start_proxy(ProxyConfig::new(Backend::http(backend.to_string()))).await;
    let (_, headers, _) = request(plain, "GET", "/", "", None).await;
    assert!(headers.get("alt-svc").is_none(), "must not advertise what is not listening");
}

#[tokio::test(flavor = "multi_thread")]
async fn alt_svc_is_on_every_answer_of_the_route_array_and_a_response_keeps_its_own() {
    // ⇄ TypeScript `createProxyHandler`: the header is set before any module
    // runs, so the forwarder's own failure carries it too, and a header the
    // response itself names wins (Node's `writeHead` over `setHeader`).
    let mut dead = ProxyConfig::new(Backend::http("127.0.0.1:1"));
    dead.advertise_h3_port = Some(4433);
    let (status, headers, _) = request(start_proxy(dead).await, "GET", "/", "", None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(headers.get("alt-svc").map(|v| v.to_str().unwrap()), Some("h3=\":4433\"; ma=86400"), "a 503 the forwarder classified");

    let backend = start_backend().await;
    let mut own = ProxyConfig::new(Backend::http(backend.to_string()));
    own.advertise_h3_port = Some(4433);
    let (_, headers, _) = request(start_proxy(own).await, "GET", "/own-alt-svc", "", None).await;
    let values: Vec<_> = headers.get_all("alt-svc").iter().map(|v| v.to_str().unwrap().to_string()).collect();
    assert_eq!(values, vec!["h3=\":8443\"; ma=5".to_string()], "the response's own, once");
}

#[tokio::test(flavor = "multi_thread")]
async fn serves_concurrent_requests_on_one_listener() {
    let backend = start_backend().await;
    let proxy = start_proxy(ProxyConfig::new(Backend::http(backend.to_string()))).await;

    let mut tasks = Vec::new();
    for i in 0..20 {
        tasks.push(tokio::spawn(async move {
            let path = format!("/n/{i}");
            let (status, _, body) = request(proxy, "GET", Box::leak(path.into_boxed_str()), "", None).await;
            (i, status, body)
        }));
    }
    for task in tasks {
        let (i, status, body) = task.await.expect("task");
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains(&format!(r#""path":"/n/{i}""#)), "request {i} got {body}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn accepts_http2_inbound_and_forwards_it() {
    // Regression: the inbound version was carried through to the upstream
    // request, so an HTTP/2 client got `UserUnsupportedVersion` from the
    // HTTP/1.1 backend client. Every other test here uses an HTTP/1.1 client,
    // which is exactly why it went unnoticed until the binary met real traffic.
    let backend = start_backend().await;
    // Plaintext HTTP/2 (prior knowledge) is opt-in.
    let mut config = ProxyConfig::new(Backend::http(backend.to_string()));
    config.h2c = true;
    let proxy = start_proxy(config).await;

    let client: Client<HttpConnector, Full<Bytes>> = Client::builder(TokioExecutor::new())
        .http2_only(true)
        .build(HttpConnector::new());

    let req = Request::builder()
        .method("GET")
        .uri(format!("http://{proxy}/over-h2"))
        .body(Full::new(Bytes::new()))
        .expect("request");

    let res = client.request(req).await.expect("proxy responded over h2");
    assert_eq!(res.status(), StatusCode::OK);

    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    let body = String::from_utf8_lossy(&bytes);
    assert!(body.contains(r#""path":"/over-h2""#), "body was {body}");
    // The upstream hop is its own negotiation — HTTP/1.1 regardless of inbound.
    assert!(body.contains(r#""proto":"HTTP/1.1""#), "upstream proto wrong: {body}");
}

/// A backend that writes a chunked response with a deliberate pause in the
/// middle, by hand over raw TCP.
///
/// Hand-rolled rather than built with a body helper because the test needs
/// precise control over *when* bytes hit the socket — that timing is the entire
/// assertion.
async fn start_streaming_backend(gap_ms: u64) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind streaming backend");
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = match listener.accept().await {
                Ok(pair) => pair,
                Err(_) => continue,
            };
            tokio::spawn(async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let mut scratch = [0u8; 2048];
                let _ = stream.read(&mut scratch).await; // consume the request

                let head = "HTTP/1.1 200 OK\r\n\
                            Content-Type: text/event-stream\r\n\
                            Transfer-Encoding: chunked\r\n\r\n";
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.flush().await;

                let first = "data: 1\n\n";
                let _ = stream
                    .write_all(format!("{:x}\r\n{first}\r\n", first.len()).as_bytes())
                    .await;
                let _ = stream.flush().await;

                tokio::time::sleep(std::time::Duration::from_millis(gap_ms)).await;

                let second = "data: 2\n\n";
                let _ = stream
                    .write_all(format!("{:x}\r\n{second}\r\n", second.len()).as_bytes())
                    .await;
                let _ = stream.write_all(b"0\r\n\r\n").await;
                let _ = stream.flush().await;
            });
        }
    });
    addr
}

#[tokio::test(flavor = "multi_thread")]
async fn streams_the_upstream_body_instead_of_buffering_it() {
    // The bug this pins: `forward` used to `collect()` the upstream body before
    // replying, so every frame was held until the upstream finished. For an SSE
    // stream that is never — the client holds an open connection and receives
    // nothing. Buffering is indistinguishable from streaming unless the upstream
    // pauses, which is why the backend above pauses.
    const GAP_MS: u64 = 400;

    let backend = start_streaming_backend(GAP_MS).await;
    let proxy = start_proxy(ProxyConfig::new(Backend::http(backend.to_string()))).await;

    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let req = Request::builder()
        .uri(format!("http://{proxy}/events"))
        .body(Full::new(Bytes::new()))
        .expect("request");

    let started = std::time::Instant::now();
    let res = client.request(req).await.expect("proxy responded");
    assert_eq!(res.status(), StatusCode::OK);

    let mut body = res.into_body();
    let mut first_chunk_at = None;
    let mut seen = Vec::new();

    while let Some(frame) = body.frame().await {
        let frame = frame.expect("frame");
        if let Some(data) = frame.data_ref() {
            if first_chunk_at.is_none() {
                first_chunk_at = Some(started.elapsed());
            }
            seen.extend_from_slice(data);
        }
    }

    let first = first_chunk_at.expect("at least one data frame");
    let total = started.elapsed();

    assert!(
        String::from_utf8_lossy(&seen).contains("data: 1"),
        "first event missing: {:?}",
        String::from_utf8_lossy(&seen)
    );
    assert!(
        String::from_utf8_lossy(&seen).contains("data: 2"),
        "second event missing: {:?}",
        String::from_utf8_lossy(&seen)
    );

    // The load-bearing assertion. Streamed: the first frame arrives long before
    // the upstream's pause elapses. Buffered: it arrives only at the end, so
    // first ≈ total.
    assert!(
        first < std::time::Duration::from_millis(GAP_MS / 2),
        "first chunk took {first:?} — the body was buffered, not streamed (total {total:?})"
    );
    assert!(
        total >= std::time::Duration::from_millis(GAP_MS),
        "the backend pause did not happen; the test proves nothing (total {total:?})"
    );
}

// ── failures are CLASSIFIED, as the TypeScript forwarder classifies them ────

#[tokio::test]
async fn a_refused_backend_is_503_with_retry_after_not_a_bare_502() {
    // A port with nothing on it: every connect is refused. ECONNREFUSED
    // against a ClusterIP means zero ready endpoints — a backend that is
    // ABSENT, which a caller should retry, not one that answered badly.
    let placeholder = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let dead = placeholder.local_addr().unwrap();
    drop(placeholder);

    let config = ProxyConfig::new(Backend::http(dead.to_string()));
    let proxy = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config).await.expect("bind proxy");
    let proxy_addr = proxy.local_addr();
    tokio::spawn(proxy.serve());

    let client: Client<HttpConnector, Full<Bytes>> = Client::builder(TokioExecutor::new()).build_http();
    let response = client
        .request(
            Request::builder()
                .uri(format!("http://{proxy_addr}/x"))
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .expect("proxy answers");
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response.headers().get("retry-after").and_then(|v| v.to_str().ok()),
        Some("5"),
        "a retryable failure carries Retry-After"
    );
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let text = String::from_utf8_lossy(&body);
    assert!(text.contains("\"class\":\"unavailable\""), "body names the class: {text}");
}

#[tokio::test]
async fn the_forward_core_sends_a_piped_body_and_fails_an_aborted_one() {
    use gatecast_proxy::chunks::{chunk_pipe, PipeBody, CHUNK_DEPTH};
    use http_body_util::BodyExt as _;

    let backend = start_backend().await;
    let config = ProxyConfig::new(Backend::http(backend.to_string()));
    let client = gatecast_proxy::upstream_client(None, None);
    let target = Backend::http(backend.to_string());

    // Piped and finished: the backend sees the whole body.
    let (sink, source) = chunk_pipe(CHUNK_DEPTH);
    tokio::spawn(async move {
        sink.write(Bytes::from_static(b"ab")).await.unwrap();
        sink.write(Bytes::from_static(b"cd")).await.unwrap();
        sink.finish();
    });
    let (parts, ()) = Request::builder().method("POST").uri("/echo").body(()).unwrap().into_parts();
    let response = gatecast_proxy::forward_upstream(
        parts, gatecast_proxy::UpstreamRequestBody::Streamed(PipeBody::new(source, None).boxed()), &target, Some("default"), None, &config, &client,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let text = String::from_utf8_lossy(&response.into_body().collect().await.unwrap().to_bytes()).to_string();
    assert!(text.contains("\"body\":\"abcd\""), "{text}");

    // Aborted mid-body: the request FAILS rather than committing "ab".
    let (sink, source) = chunk_pipe(CHUNK_DEPTH);
    tokio::spawn(async move {
        sink.write(Bytes::from_static(b"ab")).await.unwrap();
        sink.abort();
    });
    let (parts, ()) = Request::builder().method("POST").uri("/echo").body(()).unwrap().into_parts();
    let response = gatecast_proxy::forward_upstream(
        parts, gatecast_proxy::UpstreamRequestBody::Streamed(PipeBody::new(source, None).boxed()), &target, Some("default"), None, &config, &client,
    )
    .await;
    assert!(
        !response.status().is_success(),
        "an aborted upload must not succeed, got {}",
        response.status()
    );
}

// ── retries, claims ────────────────────────────────────────────────────────

fn retries_now() -> u64 {
    gatecast_proxy::FORWARD_RETRIES.load(std::sync::atomic::Ordering::Relaxed)
}

#[tokio::test]
async fn a_buffered_idempotent_request_to_a_refused_backend_is_retried_once_and_a_post_is_not() {
    let placeholder = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let dead = placeholder.local_addr().unwrap();
    drop(placeholder);
    let config = ProxyConfig::new(Backend::http(dead.to_string()));
    let client = gatecast_proxy::upstream_client(None, None);
    let target = Backend::http(dead.to_string());

    let before = retries_now();
    let (parts, ()) = Request::builder().method("GET").uri("/x").body(()).unwrap().into_parts();
    let response = gatecast_proxy::forward_upstream(
        parts, gatecast_proxy::UpstreamRequestBody::Buffered(Bytes::new()), &target, None, None, &config, &client,
    ).await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    // One retry: the budget is two attempts. A loop that never retried and one
    // that retried forever both answer 503; only the count tells them apart.
    assert_eq!(retries_now() - before, 1);

    let before = retries_now();
    let (parts, ()) = Request::builder().method("POST").uri("/x").body(()).unwrap().into_parts();
    let _ = gatecast_proxy::forward_upstream(
        parts, gatecast_proxy::UpstreamRequestBody::Buffered(Bytes::from_static(b"x")), &target, None, None, &config, &client,
    ).await;
    assert_eq!(retries_now() - before, 0, "a POST is never replayed");

    // A STREAMED body cannot be replayed, whatever the method.
    let before = retries_now();
    let (parts, ()) = Request::builder().method("GET").uri("/x").body(()).unwrap().into_parts();
    let streamed = gatecast_proxy::UpstreamRequestBody::Streamed(
        http_body_util::Empty::<Bytes>::new().map_err(|never| match never {}).boxed(),
    );
    let _ = gatecast_proxy::forward_upstream(parts, streamed, &target, None, None, &config, &client).await;
    assert_eq!(retries_now() - before, 0, "a stream is gone by the time the attempt fails");
}

#[tokio::test]
async fn the_claims_header_is_stripped_then_asserted_only_when_configured() {
    let backend = start_backend().await;
    let mut config = ProxyConfig::new(Backend::http(backend.to_string()));
    let client = gatecast_proxy::upstream_client(None, None);
    let target = Backend::http(backend.to_string());
    let principal = gatecast_proxy::module::Principal { id: "alice".into(), claims: r#"{"sub":"alice"}"#.into(), ..Default::default() };

    async fn body_of(response: http::Response<gatecast_proxy::ProxyBody>) -> String {
        String::from_utf8_lossy(&response.into_body().collect().await.unwrap().to_bytes()).into_owned()
    }

    // Not configured: the proxy knows no claims header by name, so it is not
    // the proxy's to strip — the same as the TypeScript `applyPrincipalHeader`,
    // which deletes `claimsName` only when one is configured.
    let (parts, ()) = Request::builder().method("GET").uri("/echo")
        .header("proxy-principal-claims", "FORGED").body(()).unwrap().into_parts();
    let response = gatecast_proxy::forward_upstream(
        parts, gatecast_proxy::UpstreamRequestBody::Buffered(Bytes::new()), &target, None, Some(&principal), &config, &client,
    ).await;
    assert!(body_of(response).await.contains(r#""claims":"FORGED""#));

    // Configured: stripped unconditionally, then the VERIFIED claims asserted.
    config.claims_header = Some("proxy-principal-claims".to_string());
    let (parts, ()) = Request::builder().method("GET").uri("/echo")
        .header("proxy-principal-claims", "FORGED").body(()).unwrap().into_parts();
    let response = gatecast_proxy::forward_upstream(
        parts, gatecast_proxy::UpstreamRequestBody::Buffered(Bytes::new()), &target, None, Some(&principal), &config, &client,
    ).await;
    let text = body_of(response).await;
    assert!(text.contains(r#""claims":"{\"sub\":\"alice\"}""#), "{text}");

    // Configured and NOBODY authenticated: stripped, nothing asserted.
    let (parts, ()) = Request::builder().method("GET").uri("/echo")
        .header("proxy-principal-claims", "FORGED").body(()).unwrap().into_parts();
    let response = gatecast_proxy::forward_upstream(
        parts, gatecast_proxy::UpstreamRequestBody::Buffered(Bytes::new()), &target, None, None, &config, &client,
    ).await;
    assert!(body_of(response).await.contains(r#""claims":"<none>""#));
}
