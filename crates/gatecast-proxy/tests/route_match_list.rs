//! A route reached two ways — on its own host, and under a path on another
//! host that strips its prefix — forwards the SAME path to its backend either
//! way. ⇄ TypeScript `test/route-match-list.test.ts`.
#![allow(non_snake_case)]

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use gatecast_core::paths::{AuthPathPolicy, PathFilter};
use gatecast_core::pipeline::PolicySet;
use gatecast_core::route::{Route, RouteMatch, Router, ShouldHandle};
use gatecast_proxy::{Backend, HttpServer, ProxyConfig};
use http::{Request, StatusCode};
use http_body_util::Empty;
use hyper::body::Incoming;
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use tokio::net::TcpListener;

type Seen = Arc<Mutex<Vec<String>>>;

/// A backend recording the path and query of each request it receives.
async fn start_backend() -> (SocketAddr, Seen) {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let listener = TcpListener::bind::<SocketAddr>("127.0.0.1:0".parse().unwrap()).await.unwrap();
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
                        recorder.lock().unwrap().push(req.uri().path_and_query().map(|p| p.as_str().to_string()).unwrap_or_default());
                        Ok::<_, Infallible>(http::Response::new(Empty::<Bytes>::new()))
                    }
                });
                let _ = auto::Builder::new(TokioExecutor::new()).serve_connection(TokioIo::new(stream), service).await;
            });
        }
    });
    (addr, seen)
}

async fn start_proxy(backend: SocketAddr) -> SocketAddr {
    let mut route = Route::new(
        "messages",
        ShouldHandle::any_of(vec![
            RouteMatch::host(&["messages.example.com"]),
            RouteMatch::host(&["example.com"]).with_path("/_/messages").stripping("/_/messages"),
        ]),
    );
    route.backend = Some("primary".into());
    let set = PolicySet {
        filter: PathFilter::default(),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![route]),
        surfaces: Vec::new(),
        default_method: None,
    };
    let mut config = ProxyConfig::new(Backend::http(backend.to_string()));
    config.policy = Some(Arc::new(set));
    let mut named = HashMap::new();
    named.insert("primary".to_string(), Backend::http(backend.to_string()));
    config.backends = named;
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config).await.unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    addr
}

async fn get(proxy: SocketAddr, host: &str, path: &str) -> StatusCode {
    let client: Client<HttpConnector, Empty<Bytes>> = Client::builder(TokioExecutor::new()).build_http();
    let request = Request::get(format!("http://{proxy}{path}")).header("host", host).body(Empty::new()).unwrap();
    client.request(request).await.unwrap().status()
}

#[tokio::test]
async fn both_ways_in_forward_the_same_path() {
    let (backend, seen) = start_backend().await;
    let proxy = start_proxy(backend).await;

    assert_eq!(get(proxy, "messages.example.com", "/socket?x=1").await, StatusCode::OK);
    assert_eq!(get(proxy, "example.com", "/_/messages/socket?x=1").await, StatusCode::OK);
    assert_eq!(get(proxy, "example.com", "/_/messages").await, StatusCode::OK);
    assert_eq!(seen.lock().unwrap().as_slice(), &["/socket?x=1", "/socket?x=1", "/"]);
}

#[tokio::test]
async fn the_other_host_without_the_path_is_not_this_route() {
    let (backend, seen) = start_backend().await;
    let proxy = start_proxy(backend).await;

    assert_eq!(get(proxy, "example.com", "/docs").await, StatusCode::NOT_FOUND);
    assert!(seen.lock().unwrap().is_empty());
}
