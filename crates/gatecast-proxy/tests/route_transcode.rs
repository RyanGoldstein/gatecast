//! 33-7's exit test, Rust side: ONE OpenAPI spec, ONE REST backend, and through
//! one route a REST client, a gRPC-Web client and a NATIVE gRPC client (HTTP/2,
//! status in trailers). The TypeScript twin is
//! `packages/gatecast/test/route-transcode.test.ts` (gRPC-Web only there).

#![allow(non_snake_case)]

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use gatecast_codec::grpc_web;
use gatecast_core::paths::{AuthPathPolicy, PathFilter};
use gatecast_core::pipeline::PolicySet;
use gatecast_core::route::{Route, Router, ShouldHandle};
use gatecast_proxy::{Backend, HttpServer, ProxyConfig};
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use serde_json::{json, Map, Value};
use tokio::net::TcpListener;

const SPEC: &str = include_str!("../../../packages/gatecast/test/fixtures/openapi/petstore.json");

type Seen = Arc<Mutex<Vec<(String, String, String)>>>;

/// The REST backend the spec describes.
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
                        let method = req.method().to_string();
                        let uri = req.uri().to_string();
                        let body = String::from_utf8_lossy(&req.into_body().collect().await.unwrap().to_bytes()).to_string();
                        recorder.lock().unwrap().push((method.clone(), uri.clone(), body.clone()));
                        let (status, value) = match (method.as_str(), uri.as_str()) {
                            ("GET", "/pets/7") => (200, json!({ "id": 7, "name": "Rex", "tag": "dog" })),
                            ("GET", u) if u.starts_with("/pets?") || u == "/pets" => (200, json!({ "pets": [{ "id": 7, "name": "Rex" }] })),
                            ("POST", "/pets") => (201, serde_json::from_str(&body).unwrap_or(json!({}))),
                            _ => (404, json!({ "error": "no such pet" })),
                        };
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(status)
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(value.to_string())))
                                .unwrap(),
                        )
                    }
                });
                let _ = auto::Builder::new(TokioExecutor::new()).serve_connection(TokioIo::new(stream), service).await;
            });
        }
    });
    (addr, seen)
}

fn transcoder() -> gatecast_codec::transcode::Transcoder {
    let compiled = gatecast_codec::openapi::compile_openapi(
        SPEC,
        &gatecast_codec::openapi::CompileOptions {
            package_name: Some("petstore".into()),
            service_name: Some("PetStore".into()),
            strict: false,
        },
    )
    .unwrap();
    gatecast_codec::transcode::Transcoder::from(&compiled.descriptor_set, &compiled.http_rules).unwrap()
}

async fn start_proxy(backend: SocketAddr) -> SocketAddr {
    let mut route = Route::new("petstore", ShouldHandle::path("/"));
    route.backend = Some("pets".into());
    let set = PolicySet {
        filter: PathFilter::default(),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![route]),
        surfaces: Vec::new(),
        default_method: None,
    };
    let mut config = ProxyConfig::new(Backend::http(backend.to_string()));
    // Native gRPC tests speak plaintext HTTP/2 (prior knowledge), which is opt-in.
    config.h2c = true;
    config.policy = Some(Arc::new(set));
    config.backends = HashMap::from([("pets".to_string(), Backend::http(backend.to_string()))]);
    let compiled = gatecast_proxy::transcode::compile_transcode("petstore", SPEC, Some("petstore".into()), Some("PetStore".into()), None).unwrap();
    config.transcodes.insert("petstore".into(), Arc::new(compiled));
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config).await.unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    addr
}

/// The gRPC request frame for a REST-shaped call, built by the transcoder itself.
fn frame_for(method: &str, path: &str, query: Map<String, Value>, body: Option<Value>) -> (String, Vec<u8>) {
    let t = transcoder();
    let matched = t.match_route(method, path).unwrap().expect("route in the spec");
    t.rest_to_grpc(&matched, &query, body.as_ref()).unwrap()
}

async fn grpc_web(proxy: SocketAddr, path: &str, frame: Vec<u8>) -> (StatusCode, String, grpc_web::GrpcWebResponse) {
    let client: Client<HttpConnector, Full<Bytes>> = Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let req = Request::post(format!("http://{proxy}{path}"))
        .header("content-type", "application/grpc-web+proto")
        .body(Full::new(Bytes::from(frame)))
        .unwrap();
    let res = client.request(req).await.unwrap();
    let status = res.status();
    let ct = res.headers().get("content-type").and_then(|v| v.to_str().ok()).unwrap_or_default().to_string();
    let body = res.into_body().collect().await.unwrap().to_bytes();
    (status, ct, grpc_web::parse_response(&body).unwrap())
}

#[tokio::test]
async fn a_REST_client_passes_through_untouched() {
    let (backend, _) = start_backend().await;
    let proxy = start_proxy(backend).await;
    let client: Client<HttpConnector, Full<Bytes>> = Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let res = client.request(Request::get(format!("http://{proxy}/pets/7")).body(Full::new(Bytes::new())).unwrap()).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body: Value = serde_json::from_slice(&res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(body["name"], "Rex");
}

#[tokio::test]
async fn GRPC_WEB_ShowPetById_reaches_the_REST_backend_and_comes_back_as_a_message() {
    let (backend, seen) = start_backend().await;
    let proxy = start_proxy(backend).await;
    let (path, frame) = frame_for("GET", "/pets/7", Map::new(), None);
    assert_eq!(path, "/petstore.PetStore/ShowPetById");
    let (status, ct, reply) = grpc_web(proxy, &path, frame).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ct, "application/grpc-web+proto");
    assert_eq!(reply.trailers.as_ref().unwrap().status, 0, "{:?}", reply.trailers.as_ref().unwrap().message);
    let message = transcoder().grpc_to_rest("ShowPetById", &gatecast_codec::grpc::frame_grpc_message(&reply.messages[0])).unwrap();
    assert_eq!(message["result"]["name"], "Rex");
    assert_eq!(seen.lock().unwrap().last().unwrap().1, "/pets/7");
}

#[tokio::test]
async fn GRPC_WEB_a_backend_404_is_NOT_FOUND_and_streaming_is_UNIMPLEMENTED() {
    let (backend, seen) = start_backend().await;
    let proxy = start_proxy(backend).await;
    let (path, frame) = frame_for("GET", "/pets/404", Map::new(), None);
    let (_, _, reply) = grpc_web(proxy, &path, frame).await;
    assert_eq!(reply.trailers.as_ref().unwrap().status, 5);
    let before = seen.lock().unwrap().len();
    let (_, _, reply) = grpc_web(proxy, "/petstore.PetStore/WatchPets", gatecast_codec::grpc::frame_grpc_message(&[])).await;
    assert_eq!(reply.trailers.as_ref().unwrap().status, 12);
    assert_eq!(seen.lock().unwrap().len(), before, "never reached the backend");
}

#[tokio::test]
async fn NATIVE_GRPC_over_HTTP2_with_the_status_in_TRAILERS() {
    let (backend, seen) = start_backend().await;
    let proxy = start_proxy(backend).await;
    let (path, frame) = frame_for("POST", "/pets", Map::new(), Some(json!({ "id": 12, "name": "Kit" })));
    let client: Client<HttpConnector, Full<Bytes>> = Client::builder(TokioExecutor::new()).http2_only(true).build(HttpConnector::new());
    let req = Request::post(format!("http://{proxy}{path}"))
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(Full::new(Bytes::from(frame)))
        .unwrap();
    let res = client.request(req).await.expect("h2c");
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.headers().get("content-type").unwrap(), "application/grpc");
    let collected = res.into_body().collect().await.unwrap();
    let trailers = collected.trailers().cloned().expect("grpc-status arrives in trailers");
    assert_eq!(trailers.get("grpc-status").unwrap(), "0");
    let message = transcoder().grpc_to_rest("CreatePet", &collected.to_bytes()).unwrap();
    assert_eq!(message["result"]["name"], "Kit");
    let (method, uri, body) = seen.lock().unwrap().last().cloned().unwrap();
    assert_eq!((method.as_str(), uri.as_str()), ("POST", "/pets"));
    assert_eq!(serde_json::from_str::<Value>(&body).unwrap()["name"], "Kit");
}

#[tokio::test]
async fn NATIVE_GRPC_an_error_is_TRAILERS_ONLY() {
    let (backend, _) = start_backend().await;
    let proxy = start_proxy(backend).await;
    let client: Client<HttpConnector, Full<Bytes>> = Client::builder(TokioExecutor::new()).http2_only(true).build(HttpConnector::new());
    let req = Request::post(format!("http://{proxy}/petstore.PetStore/Nope"))
        .header("content-type", "application/grpc")
        .body(Full::new(Bytes::from(gatecast_codec::grpc::frame_grpc_message(&[]))))
        .unwrap();
    let res = client.request(req).await.unwrap();
    assert_eq!(res.headers().get("grpc-status").unwrap(), "12");
}

#[test]
fn a_spec_that_does_not_compile_is_refused_NAMING_THE_ROUTE() {
    let err = gatecast_proxy::transcode::compile_transcode("bad", SPEC, Some("petstore".into()), Some("Pets".into()), None).unwrap_err();
    assert!(err.starts_with("route bad: transcode spec does not compile"), "{err}");
}
