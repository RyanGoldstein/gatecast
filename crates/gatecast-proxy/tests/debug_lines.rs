//! The debug lines (`NODE_DEBUG=gatecast` in TypeScript, `set_debug` here) for
//! one proxied request: the same lines, in the same order, with the same text
//! as TypeScript writes for it (`packages/gatecast/test/log-timestamps.test.ts`
//! captures them there).

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use gatecast_proxy::{Backend, HttpServer, ProxyConfig};
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use tokio::net::TcpListener;

async fn ok(_req: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
    Ok(Response::new(Full::new(Bytes::from_static(b"ok"))))
}

async fn start_backend() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind backend");
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let _ = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), hyper::service::service_fn(ok))
                    .await;
            });
        }
    });
    addr
}

/// `rest` is `elapsed=<digits>.<two digits>ms` followed by `tail`.
fn elapsed_then(rest: &str, tail: &str) -> bool {
    let Some(rest) = rest.strip_prefix("elapsed=") else { return false };
    let Some((number, after)) = rest.split_once("ms") else { return false };
    let Some((whole, fraction)) = number.split_once('.') else { return false };
    !whole.is_empty() && whole.chars().all(|c| c.is_ascii_digit()) && fraction.len() == 2 && fraction.chars().all(|c| c.is_ascii_digit()) && after == tail
}

#[tokio::test(flavor = "multi_thread")]
async fn a_proxied_request_writes_the_typescript_lines_in_order() {
    let lines: Arc<Mutex<Vec<String>>> = Arc::default();
    let into = Arc::clone(&lines);
    gatecast_core::log::set_debug_sink(Some(Arc::new(move |_, line: &str| into.lock().unwrap().push(line.to_string()))));
    gatecast_core::log::set_debug(true);

    let backend = start_backend().await;
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), ProxyConfig::new(Backend::http(backend.to_string())))
        .await
        .expect("bind proxy");
    let proxy = server.local_addr();
    tokio::spawn(server.serve());

    let client: Client<HttpConnector, Full<Bytes>> = Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let req = Request::builder().uri(format!("http://{proxy}/x")).body(Full::new(Bytes::new())).unwrap();
    let res = client.request(req).await.expect("proxy responded");
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.into_body().collect().await.unwrap().to_bytes(), Bytes::from_static(b"ok"));

    // `completed` is written when the response body is done, which the server
    // notices just after the client has read it.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !lines.lock().unwrap().iter().any(|l| l.starts_with("[server] completed")) && std::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    gatecast_core::log::set_debug(false);
    gatecast_core::log::set_debug_sink(None);

    let lines = lines.lock().unwrap().clone();
    assert_eq!(lines.len(), 5, "lines were {lines:#?}");
    assert_eq!(lines[0], "[server] GET /x route_type=proxy");
    assert_eq!(lines[1], "[proxy] authorize GET /x");
    assert_eq!(lines[2], format!("[proxy] forwarding GET /x -> http://{backend}/x"));
    let responded = lines[3].strip_prefix("[proxy] backend responded status=200 ").unwrap_or_default();
    assert!(elapsed_then(responded, ""), "line was {:?}", lines[3]);
    let completed = lines[4].strip_prefix("[server] completed GET /x status=200 ").unwrap_or_default();
    assert!(elapsed_then(completed, &format!(" upstream={backend}")), "line was {:?}", lines[4]);
}
