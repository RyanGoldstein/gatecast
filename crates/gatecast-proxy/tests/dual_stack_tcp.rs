//! `HttpServer::bind_any`: one TCP listener answers IPv6 and IPv4 clients, as
//! Node's `listen(port)` does. It bound `0.0.0.0`, so a client resolving the
//! host to `::1` first was refused.
#![allow(non_snake_case)]

use std::net::SocketAddr;

use gatecast_proxy::{Backend, HttpServer, ProxyConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

async fn first_line(addr: SocketAddr) -> String {
    let mut stream = TcpStream::connect(addr).await.unwrap_or_else(|err| panic!("connect {addr}: {err}"));
    stream.write_all(b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").await.unwrap();
    let mut reply = Vec::new();
    stream.read_to_end(&mut reply).await.unwrap();
    String::from_utf8_lossy(&reply).lines().next().unwrap_or_default().to_string()
}

#[tokio::test]
async fn bind_any_serves_IPV6_and_IPV4_clients_on_one_port() {
    // Nothing listens on the backend: a 502 is still an answer from the gateway.
    let server = HttpServer::bind_any(0, ProxyConfig::new(Backend::http("127.0.0.1:9"))).await.expect("bind");
    let port = server.local_addr().port();
    assert!(server.local_addr().is_ipv6(), "dual-stack on a host with IPv6: {}", server.local_addr());
    tokio::spawn(server.serve());
    for target in [SocketAddr::from(([0, 0, 0, 0, 0, 0, 0, 1], port)), SocketAddr::from(([127, 0, 0, 1], port))] {
        assert!(first_line(target).await.starts_with("HTTP/1.1 "), "via {target}");
    }
}

#[tokio::test]
async fn bind_any_reports_a_port_in_use() {
    let first = HttpServer::bind_any(0, ProxyConfig::new(Backend::http("127.0.0.1:9"))).await.expect("bind");
    let taken = first.local_addr().port();
    assert!(HttpServer::bind_any(taken, ProxyConfig::new(Backend::http("127.0.0.1:9"))).await.is_err());
}
