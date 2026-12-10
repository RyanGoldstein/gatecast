//! `logUpstream` through real sockets: a backend's 5xx is logged with its
//! headers and first bytes, the client still gets the whole body, and a 200 is
//! not logged. ⇄ TypeScript `test/upstream-log.test.ts`.

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use gatecast_core::log::Level;
use gatecast_core::pipeline::PolicySet;
use gatecast_core::route::{Route, Router, ShouldHandle};
use gatecast_core::upstream_log::UpstreamLog;
use gatecast_proxy::{Backend, HttpServer, ProxyConfig};
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use tokio::net::TcpListener;

fn error_body() -> String {
    format!("{{\"error\":\"{}\"}}", "x".repeat(3000))
}

async fn start_backend() -> SocketAddr {
    let listener = TcpListener::bind::<SocketAddr>("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else { continue };
            tokio::spawn(async move {
                let service = hyper::service::service_fn(|req: Request<Incoming>| async move {
                    let fail = req.uri().path().starts_with("/fail");
                    let _ = req.into_body().collect().await;
                    Ok::<_, Infallible>(if fail {
                        Response::builder()
                            .status(500)
                            .header("content-type", "application/json")
                            .header("set-cookie", "secret=1")
                            .body(Full::new(Bytes::from(error_body())))
                            .unwrap()
                    } else {
                        Response::new(Full::new(Bytes::from_static(b"fine")))
                    })
                });
                let _ = auto::Builder::new(TokioExecutor::new()).serve_connection(TokioIo::new(stream), service).await;
            });
        }
    });
    addr
}

async fn send(proxy: SocketAddr, path: &str, body: &'static str) -> (StatusCode, String) {
    let client: Client<HttpConnector, Full<Bytes>> = Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let req = Request::builder()
        .method("POST")
        .uri(format!("http://{proxy}{path}"))
        .header("content-type", "application/x-protobuf")
        .header("cookie", "mine=1")
        .body(Full::new(Bytes::from_static(body.as_bytes())))
        .unwrap();
    let response = client.request(req).await.unwrap();
    let status = response.status();
    let text = String::from_utf8(response.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap();
    (status, text)
}

#[tokio::test]
async fn a_5xx_is_logged_with_what_the_backend_sent_and_the_client_gets_it_whole() {
    let lines: Arc<Mutex<Vec<String>>> = Arc::default();
    let into = Arc::clone(&lines);
    gatecast_core::log::set_logger(Some(Arc::new(move |level, line: &str| {
        if level == Level::Warn {
            into.lock().unwrap().push(line.to_string());
        }
    })));

    let backend = start_backend().await;
    let mut route = Route::new("apm", ShouldHandle::path("/"));
    route.backend = Some("apm".into());
    route.auth = Some(gatecast_core::auth::AuthSelector::none());
    route.log_upstream = Some(Arc::new(UpstreamLog::from_json(&serde_json::json!({ "bodyBytes": 32 })).unwrap()));
    let mut config = ProxyConfig::new(Backend::http(backend.to_string()));
    config.policy = Some(Arc::new(PolicySet {
        filter: Default::default(),
        auth_paths: Default::default(),
        router: Router::new(vec![route]),
        surfaces: vec![gatecast_core::surfaces::ResolvedSurface::main("/_proxy", vec![])],
        default_method: None,
    }));
    config.backends = HashMap::from([("apm".to_string(), Backend::http(backend.to_string()))]);
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config).await.unwrap();
    let proxy = server.local_addr();
    tokio::spawn(server.serve());

    let (status, body) = send(proxy, "/fail?token=hidden", "REQUEST-PAYLOAD").await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(body, error_body(), "the client gets the whole body");
    let (status, body) = send(proxy, "/ok", "").await;
    assert_eq!((status, body.as_str()), (StatusCode::OK, "fine"));

    let logged: Vec<String> = lines.lock().unwrap().iter().filter(|l| l.contains("upstream answered")).cloned().collect();
    assert_eq!(logged.len(), 1, "{logged:?}");
    let line = &logged[0];
    let expected_start = "gatecast-proxy: upstream answered 500 at=";
    assert!(line.starts_with(expected_start), "{line}");
    assert!(line.contains(&format!(" route=apm POST /fail upstream={backend} request=")), "{line}");
    assert!(line.contains("request={\"content-type\":\"application/x-protobuf\",\"content-length\":\"15\"}"), "{line}");
    let shown = serde_json::Value::String(error_body()[..32].to_string()).to_string();
    assert!(line.ends_with(&format!(" bodyLength={} body={shown}", error_body().len())), "{line}");
    for secret in ["hidden", "REQUEST-PAYLOAD", "mine=1", "secret=1"] {
        assert!(!line.contains(secret), "{secret} in {line}");
    }
    gatecast_core::log::set_logger(None);
}

/// A Rust handler's `log_upstream` reaches its route, as TypeScript's
/// `logUpstream` reaches the resolved route.
#[test]
fn a_rust_handlers_log_upstream_reaches_its_route() {
    struct Apm(Arc<UpstreamLog>);
    impl gatecast_proxy::handler::RouteHandler for Apm {
        fn name(&self) -> &str {
            "apm"
        }
        fn should_handle(&self) -> ShouldHandle {
            ShouldHandle::path("/")
        }
        fn log_upstream(&self) -> Option<Arc<UpstreamLog>> {
            Some(Arc::clone(&self.0))
        }
    }
    let log = Arc::new(UpstreamLog::from_json(&serde_json::json!(true)).unwrap());
    let handlers: Vec<Arc<dyn gatecast_proxy::handler::RouteHandler>> = vec![Arc::new(Apm(Arc::clone(&log)))];
    let routes = gatecast_proxy::handler::routes_from(&handlers);
    assert_eq!(routes[0].log_upstream.as_deref(), Some(&*log));
}
