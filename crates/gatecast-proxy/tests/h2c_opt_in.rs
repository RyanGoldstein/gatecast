//! Plaintext HTTP/2 (prior knowledge) is opt-in (`ProxyConfig.h2c`): without
//! it a plaintext connection is HTTP/1.1 only, as TypeScript's `h2c` option.
//! ⇄ TypeScript `test/socket-reset.test.ts`.
#![allow(non_snake_case)]

use std::net::SocketAddr;

use gatecast_proxy::{Backend, HttpServer, ProxyConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

async fn start(h2c: bool) -> SocketAddr {
    let mut config = ProxyConfig::new(Backend::http("127.0.0.1:9".to_string()));
    config.h2c = h2c;
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config).await.unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    addr
}

/// The first bytes the server answers an HTTP/2 preface (and an empty SETTINGS frame) with.
async fn answer_to_preface(addr: SocketAddr) -> Vec<u8> {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\x00\x00\x00\x04\x00\x00\x00\x00\x00").await.unwrap();
    let mut buf = vec![0u8; 64];
    let n = tokio::time::timeout(std::time::Duration::from_secs(5), stream.read(&mut buf)).await.unwrap().unwrap();
    buf.truncate(n);
    buf
}

#[tokio::test]
async fn without_h2c_a_plaintext_preface_is_not_answered_as_HTTP2() {
    // HTTP/1.1 refuses it: hyper closes the connection (Node answers 400). Never a SETTINGS frame.
    let reply = answer_to_preface(start(false).await).await;
    assert!(reply.is_empty() || reply.starts_with(b"HTTP/1.1 4"), "{:?}", String::from_utf8_lossy(&reply));
}

#[tokio::test]
async fn with_h2c_it_is_HTTP2_a_SETTINGS_frame_first() {
    let reply = answer_to_preface(start(true).await).await;
    // A frame header: 3-byte length, then type 0x4 (SETTINGS).
    assert!(reply.len() >= 9 && reply[3] == 0x4, "{reply:?}");
}
