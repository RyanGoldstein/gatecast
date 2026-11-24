//! An unmatched request — TypeScript's `notFoundRoute` (404
//! `{"error":"Not found"}`) or, with `fallback: false`, the default backend.

#![allow(non_snake_case)]

use std::sync::Arc;

use bytes::Bytes;
use gatecast_core::paths::{AuthPathPolicy, PathFilter};
use gatecast_core::pipeline::PolicySet;
use gatecast_core::route::{Route, Router, ShouldHandle};
use gatecast_proxy::{Backend, HttpServer, ProxyConfig};
use http_body_util::{BodyExt, Empty};
use hyper_util::rt::TokioExecutor;

async fn get(fallback: bool) -> (u16, String) {
    let mut config = ProxyConfig::new(Backend::http("127.0.0.1:1"));
    config.policy = Some(Arc::new(PolicySet {
        filter: PathFilter::default(),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![Route::new("api", ShouldHandle::path("/api"))]),
        surfaces: Vec::new(),
        default_method: None,
    }));
    config.fallback_to_default = fallback;
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config)
        .await
        .unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    let client: hyper_util::client::legacy::Client<_, Empty<Bytes>> =
        hyper_util::client::legacy::Client::builder(TokioExecutor::new()).build_http();
    let response = client
        .get(format!("http://{addr}/nowhere").parse().unwrap())
        .await
        .unwrap();
    let status = response.status().as_u16();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&body).into_owned())
}

#[tokio::test]
async fn an_UNMATCHED_request_is_TypeScripts_404_unless_fallback_says_otherwise() {
    assert_eq!(
        get(false).await,
        (404, r#"{"error":"Not found"}"#.to_string())
    );
    // Forwarded to the (dead) default backend instead: a gateway answer.
    assert_eq!(get(true).await.0, 503);
}
