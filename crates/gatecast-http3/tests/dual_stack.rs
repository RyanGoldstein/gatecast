//! `Http3Server::bind_any`: one listener answers IPv6 AND IPv4 clients. The
//! listeners used to bind `0.0.0.0`, so a client resolving the host to `::1`
//! first found nothing on UDP and never left TCP.
#![allow(non_snake_case)]

mod common;

use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Bytes;
use gatecast_http3::{Http3Server, Reply};
use http::{Request, StatusCode};

#[tokio::test]
async fn bind_any_serves_IPV6_and_IPV4_clients_on_one_port() {
    common::install_crypto();
    let (certs, key) = common::test_cert();
    let cert = certs[0].clone();
    let server = Http3Server::bind_any(0, certs, key).expect("bind");
    let port = server.local_addr().port();
    assert!(
        server.local_addr().is_ipv6(),
        "dual-stack on a host with IPv6: {}",
        server.local_addr()
    );
    tokio::spawn(
        server.serve(Arc::new(|req: Request<()>, _body: Bytes| async move {
            Reply::text(Bytes::from(req.uri().path().to_string()))
        })),
    );

    for target in [
        SocketAddr::from(([0, 0, 0, 0, 0, 0, 0, 1], port)),
        SocketAddr::from(([127, 0, 0, 1], port)),
    ] {
        let (status, body) = common::client_get(target, cert.clone(), "/hello").await;
        assert_eq!(
            (status, body.as_str()),
            (StatusCode::OK, "/hello"),
            "via {target}"
        );
    }
}

#[tokio::test]
async fn bind_any_reports_a_port_in_use_rather_than_falling_back() {
    common::install_crypto();
    let (certs, key) = common::test_cert();
    let first = Http3Server::bind_any(0, certs.clone(), key.clone_key()).expect("bind");
    let taken = first.local_addr().port();
    assert!(
        Http3Server::bind_any(taken, certs, key).is_err(),
        "port {taken} is taken"
    );
}
