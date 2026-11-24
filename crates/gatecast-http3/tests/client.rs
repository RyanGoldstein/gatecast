//! The HTTP/3 client, against this crate's own listener.
#![allow(non_snake_case)]

mod common;

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use gatecast_http3::{ClientError, ClientOptions, Http3Client, Http3Server, Reply};
use http::{Request, StatusCode};

/// A listener that reports what it received, so the client's side is provable.
async fn echo_server() -> (String, rustls::pki_types::CertificateDer<'static>) {
    common::install_crypto();
    let (certs, key) = common::test_cert();
    let cert = certs[0].clone();
    let server = Http3Server::bind("127.0.0.1:0".parse().unwrap(), certs, key).expect("bind");
    let addr = server.local_addr();

    tokio::spawn(server.serve(Arc::new(|req: Request<()>, body: Bytes| async move {
        match req.uri().path() {
            "/teapot" => Reply::status(StatusCode::IM_A_TEAPOT),
            "/reflect" => Reply::text(body),
            path => Reply::text(Bytes::from(format!("{} {path}", req.method()))),
        }
    })));

    (format!("localhost:{}", addr.port()), cert)
}

fn client_for(cert: rustls::pki_types::CertificateDer<'static>) -> Http3Client {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).expect("trust the test cert");
    Http3Client::new(roots, ClientOptions::default()).expect("client")
}

fn get(path: &str) -> Request<()> {
    Request::builder()
        .method("GET")
        .uri(format!("https://localhost{path}"))
        .body(())
        .expect("request")
}

#[tokio::test]
async fn round_trips_a_request() {
    let (authority, cert) = echo_server().await;
    let client = client_for(cert);

    let (response, body) = client
        .request(&authority, get("/hello"), Bytes::new())
        .await
        .expect("request");

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(body, Bytes::from_static(b"GET /hello"));
}

#[tokio::test]
async fn carries_a_request_body() {
    let (authority, cert) = echo_server().await;
    let client = client_for(cert);

    let req = Request::builder()
        .method("POST")
        .uri("https://localhost/reflect")
        .body(())
        .expect("request");
    let (response, body) = client
        .request(&authority, req, Bytes::from_static(b"payload"))
        .await
        .expect("request");

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(body, Bytes::from_static(b"payload"));
}

#[tokio::test]
async fn preserves_a_non_200_status() {
    let (authority, cert) = echo_server().await;
    let client = client_for(cert);

    let (response, _) = client
        .request(&authority, get("/teapot"), Bytes::new())
        .await
        .expect("request");

    // ⚠ A proxy that normalised upstream statuses would hide exactly the
    // information the caller needs.
    assert_eq!(response.status(), StatusCode::IM_A_TEAPOT);
}

#[tokio::test]
async fn REUSES_one_connection_across_requests() {
    let (authority, cert) = echo_server().await;
    let client = client_for(cert);

    for i in 0..5 {
        let (response, _) = client
            .request(&authority, get(&format!("/n{i}")), Bytes::new())
            .await
            .expect("request");
        assert_eq!(response.status(), StatusCode::OK);
    }

    // ⚠ HANDSHAKES, not pool size. THE point of the client is that five
    // requests cost ONE handshake; reconnecting per request would be strictly
    // worse than the HTTP/1.1 path it replaces — the same round trips, plus a
    // TLS handshake, plus a boundary crossing.
    //
    // This asserted `pooled() == 1` and passed against a mutation that
    // reconnected every time: it inserted a fresh connection over the old one,
    // so the SIZE never changed. Only the handshake count tells them apart.
    assert_eq!(client.handshakes(), 1, "five requests should cost one handshake");
    assert_eq!(client.pooled().await, 1);
}

#[tokio::test]
async fn pools_separately_per_authority() {
    let (first, cert_a) = echo_server().await;
    let (second, cert_b) = echo_server().await;

    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert_a).expect("trust a");
    roots.add(cert_b).expect("trust b");
    let client = Http3Client::new(roots, ClientOptions::default()).expect("client");

    client.request(&first, get("/a"), Bytes::new()).await.expect("first");
    client.request(&second, get("/b"), Bytes::new()).await.expect("second");

    // Two backends must not share a connection — they are different peers.
    assert_eq!(client.pooled().await, 2);
}

#[tokio::test]
async fn serves_CONCURRENT_requests_over_the_same_connection() {
    let (authority, cert) = echo_server().await;
    let client = Arc::new(client_for(cert));

    let mut tasks = Vec::new();
    for i in 0..8 {
        let client = Arc::clone(&client);
        let authority = authority.clone();
        tasks.push(tokio::spawn(async move {
            client.request(&authority, get(&format!("/c{i}")), Bytes::new()).await
        }));
    }
    for task in tasks {
        let (response, _) = task.await.expect("task").expect("request");
        assert_eq!(response.status(), StatusCode::OK);
    }

    // ⚠ Still ONE handshake for eight concurrent requests. `SendRequest` is
    // handed out by CLONE precisely so they multiplex; an exclusive handle
    // would serialise them and reintroduce the head-of-line blocking HTTP/3
    // exists to remove.
    assert_eq!(client.handshakes(), 1, "eight concurrent requests, one handshake");
    assert_eq!(client.pooled().await, 1);
}

#[tokio::test]
async fn a_CONNECT_failure_is_distinguishable_from_a_request_failure() {
    common::install_crypto();
    // Nothing listening: a caller needs to tell "cannot reach it" from "it
    // answered badly", because only one of those is worth retrying elsewhere.
    let client = Http3Client::new(
        rustls::RootCertStore::empty(),
        ClientOptions { connect_timeout: Duration::from_millis(300), ..ClientOptions::default() },
    )
    .expect("client");

    let err = client
        .request("127.0.0.1:1", get("/"), Bytes::new())
        .await
        .expect_err("should fail");

    assert!(
        matches!(err, ClientError::Connect(_) | ClientError::Timeout),
        "expected a connect failure, got {err:?}",
    );
}

#[tokio::test]
async fn an_unresolvable_authority_fails_as_an_ADDRESS_error() {
    common::install_crypto();
    let client =
        Http3Client::new(rustls::RootCertStore::empty(), ClientOptions::default()).expect("client");

    let err = client
        .request("not a host:99999", get("/"), Bytes::new())
        .await
        .expect_err("should fail");

    // Not a Connect error: nothing was attempted, and reporting it as one would
    // send someone looking at the network for a configuration typo.
    assert!(matches!(err, ClientError::Address(_)), "got {err:?}");
}


#[tokio::test]
async fn REFUSES_a_certificate_that_does_not_NAME_the_backend() {
    let (authority, cert) = echo_server().await;
    let client = client_for(cert);

    // Same listener, same trusted CA, reached by IP instead of the name the
    // certificate carries. It must still be refused.
    //
    // ⚠ This is the check that stops "trusted by us" from meaning "may
    // impersonate any backend". Without it, anything holding a certificate we
    // trust — every other service in the mesh — could answer for any upstream,
    // and the proxy would forward to it without complaint. Found by writing the
    // other tests against `127.0.0.1` and watching them fail.
    let port = authority.rsplit_once(':').expect("authority has a port").1;
    let err = client
        .request(&format!("127.0.0.1:{port}"), get("/"), Bytes::new())
        .await
        .expect_err("a name mismatch must not be served");

    match err {
        ClientError::Connect(why) => assert!(
            why.contains("certificate"),
            "expected a certificate failure, got: {why}",
        ),
        other => panic!("expected a connect failure, got {other:?}"),
    }
}
