//! Config file: `tls.tcp` (default true) — the `tls` block secures the TCP
//! listener unless `tcp` is false, in which case it secures only HTTP/3.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A scratch directory, removed when the test ends.
struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn free_udp_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn scratch(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("gatecast-config-tls-{tag}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Writes a certificate and a config file; returns (config path, cert PEM, the directory's guard).
fn config(tag: &str, port: u16, tls: impl FnOnce(&str, &str) -> serde_json::Value) -> (PathBuf, String, Scratch) {
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let dir = scratch(tag);
    let (cert, key) = (dir.join("cert.pem"), dir.join("key.pem"));
    std::fs::write(&cert, certified.cert.pem()).unwrap();
    std::fs::write(&key, certified.key_pair.serialize_pem()).unwrap();
    let path = dir.join("proxy.json");
    let body = serde_json::json!({ "port": port, "backend": "127.0.0.1:9", "tls": tls(cert.to_str().unwrap(), key.to_str().unwrap()) });
    std::fs::write(&path, body.to_string()).unwrap();
    (path, certified.cert.pem(), Scratch(dir))
}

fn spawn(config: &PathBuf) -> Server {
    Server(
        Command::new(env!("CARGO_BIN_EXE_gatecast-server"))
            .arg("--config")
            .arg(config)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    )
}

fn wait_listening(port: u16) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while TcpStream::connect(("127.0.0.1", port)).is_err() {
        assert!(Instant::now() < deadline, "gatecast-server did not listen on {port}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

const REQUEST: &[u8] = b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";

fn plain_get(port: u16) -> String {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    stream.write_all(REQUEST).unwrap();
    let mut reply = String::new();
    let _ = stream.read_to_string(&mut reply);
    reply
}

fn tls_get(port: u16, cert_pem: &str) -> Result<String, std::io::Error> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut roots = rustls::RootCertStore::empty();
    for cert in rustls_pemfile::certs(&mut cert_pem.as_bytes()) {
        roots.add(cert.unwrap()).unwrap();
    }
    let config = rustls::ClientConfig::builder().with_root_certificates(roots).with_no_client_auth();
    let connection = rustls::ClientConnection::new(Arc::new(config), "localhost".try_into().unwrap()).unwrap();
    let socket = TcpStream::connect(("127.0.0.1", port))?;
    socket.set_read_timeout(Some(Duration::from_secs(5)))?;
    let mut stream = rustls::StreamOwned::new(connection, socket);
    stream.write_all(REQUEST)?;
    let mut reply = Vec::new();
    match stream.read_to_end(&mut reply) {
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof && !reply.is_empty() => {}
        Err(err) => return Err(err),
    }
    Ok(String::from_utf8_lossy(&reply).into_owned())
}

#[test]
fn the_tls_block_secures_tcp_by_default() {
    let port = free_port();
    let (path, pem, _scratch) = config("default", port, |cert, key| serde_json::json!({ "cert": cert, "key": key }));
    let _server = spawn(&path);
    wait_listening(port);
    assert!(tls_get(port, &pem).expect("TLS on TCP").starts_with("HTTP/1.1 "));
}

#[test]
fn tcp_false_leaves_tcp_plaintext_and_secures_http3_only() {
    let port = free_port();
    let h3 = free_udp_port();
    let (path, pem, _scratch) = config("quic-only", port, |cert, key| serde_json::json!({ "cert": cert, "key": key, "http3Port": h3, "tcp": false }));
    let _server = spawn(&path);
    wait_listening(port);
    assert!(plain_get(port).starts_with("HTTP/1.1 "), "plaintext TCP");
    assert!(tls_get(port, &pem).is_err(), "no TLS on TCP");
}

fn exits_with_2(path: &PathBuf) {
    let mut server = spawn(path);
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = server.0.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < deadline, "started instead of refusing");
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(status.code(), Some(2));
}

#[test]
fn tcp_false_without_http3_refuses_to_start() {
    let (path, _, _scratch) = config("nothing", free_port(), |cert, key| serde_json::json!({ "cert": cert, "key": key, "tcp": false }));
    exits_with_2(&path);
}

#[test]
fn tcp_false_with_client_certificates_refuses_to_start() {
    let h3 = free_udp_port();
    let (path, _, _scratch) = config("mtls", free_port(), |cert, key| serde_json::json!({ "cert": cert, "key": key, "http3Port": h3, "tcp": false, "clientCa": [cert] }));
    exits_with_2(&path);
}

#[test]
fn http3_bind_port_is_bound_while_http3_port_is_only_advertised() {
    // TypeScript's `http3BindPort` / `http3Port`: behind a load balancer that
    // maps 4433 to this pod's port, the pod binds its own and tells clients 4433.
    let port = free_port();
    let bind = free_udp_port();
    // A backend that answers, so the reply is a proxied 200.
    let backend = TcpListener::bind("127.0.0.1:0").unwrap();
    let backend_port = backend.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for mut stream in backend.incoming().flatten() {
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf);
            let _ = stream.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok");
        }
    });
    let (path, _, _scratch) = config("bind-port", port, |cert, key| serde_json::json!({ "cert": cert, "key": key, "http3Port": 4433, "http3BindPort": bind, "tcp": false }));
    let body = std::fs::read_to_string(&path).unwrap().replace("127.0.0.1:9", &format!("127.0.0.1:{backend_port}"));
    std::fs::write(&path, body).unwrap();
    let _server = spawn(&path);
    wait_listening(port);
    let reply = plain_get(port).to_ascii_lowercase();
    assert!(reply.starts_with("http/1.1 200"), "{reply}");
    assert!(reply.contains("alt-svc: h3=\":4433\""), "{reply}");
    assert!(UdpSocket::bind(("::", bind)).is_err(), "udp/{bind} is bound by the QUIC listener");
}
