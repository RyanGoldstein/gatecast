//! Environment mode: TLS_CERT/TLS_KEY secure the TCP listener only with
//! TLS_TCP. TCP usually sits behind a load balancer that terminates TLS, so
//! plaintext stays the default there even when the material is present.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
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
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// A self-signed `localhost` certificate, written to files (the variables take
/// a path or inline PEM; the path is the deployed shape).
fn material(tag: &str) -> (PathBuf, PathBuf, String, Scratch) {
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let dir = std::env::temp_dir().join(format!("gatecast-env-tls-{tag}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let (cert, key) = (dir.join("cert.pem"), dir.join("key.pem"));
    std::fs::write(&cert, certified.cert.pem()).unwrap();
    std::fs::write(&key, certified.key_pair.serialize_pem()).unwrap();
    (cert, key, certified.cert.pem(), Scratch(dir))
}

fn start(port: u16, env: &[(&str, &str)]) -> Server {
    let mut command = Command::new(env!("CARGO_BIN_EXE_gatecast-server"));
    command
        .env("BACKEND", "127.0.0.1:9")
        .env("PORT", port.to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    for name in ["TLS_CERT", "TLS_KEY", "TLS_TCP", "H3_PORT"] {
        command.env_remove(name);
    }
    command.envs(env.iter().copied());
    let server = Server(command.spawn().unwrap());
    let deadline = Instant::now() + Duration::from_secs(10);
    while TcpStream::connect(("127.0.0.1", port)).is_err() {
        assert!(
            Instant::now() < deadline,
            "gatecast-server did not listen on {port}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    server
}

const REQUEST: &[u8] = b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";

fn plain_get(port: u16) -> String {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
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
    let config = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connection =
        rustls::ClientConnection::new(Arc::new(config), "localhost".try_into().unwrap()).unwrap();
    let socket = TcpStream::connect(("127.0.0.1", port))?;
    socket.set_read_timeout(Some(Duration::from_secs(5)))?;
    let mut stream = rustls::StreamOwned::new(connection, socket);
    stream.write_all(REQUEST)?;
    let mut reply = Vec::new();
    match stream.read_to_end(&mut reply) {
        Ok(_) => {}
        // A server closing without close_notify still answered.
        Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof && !reply.is_empty() => {}
        Err(err) => return Err(err),
    }
    Ok(String::from_utf8_lossy(&reply).into_owned())
}

#[test]
fn tls_material_alone_leaves_tcp_plaintext() {
    let (cert, key, pem, _scratch) = material("plain");
    let port = free_port();
    let _server = start(
        port,
        &[
            ("TLS_CERT", cert.to_str().unwrap()),
            ("TLS_KEY", key.to_str().unwrap()),
        ],
    );
    assert!(
        plain_get(port).starts_with("HTTP/1.1 "),
        "plaintext HTTP answered"
    );
    assert!(
        tls_get(port, &pem).is_err(),
        "no TLS on TCP without TLS_TCP"
    );
}

#[test]
fn tls_tcp_secures_the_tcp_listener() {
    let (cert, key, pem, _scratch) = material("tls");
    let port = free_port();
    let _server = start(
        port,
        &[
            ("TLS_CERT", cert.to_str().unwrap()),
            ("TLS_KEY", key.to_str().unwrap()),
            ("TLS_TCP", "true"),
        ],
    );
    let reply = tls_get(port, &pem).expect("TLS handshake and an answer");
    assert!(reply.starts_with("HTTP/1.1 "), "{reply}");
    assert!(
        !plain_get(port).starts_with("HTTP/1.1 "),
        "plaintext refused once TLS is on"
    );
}

#[test]
fn tls_tcp_without_material_refuses_to_start() {
    let mut server = Server(
        Command::new(env!("CARGO_BIN_EXE_gatecast-server"))
            .env("BACKEND", "127.0.0.1:9")
            .env("PORT", free_port().to_string())
            .env("TLS_TCP", "true")
            .env_remove("TLS_CERT")
            .env_remove("TLS_KEY")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    // Bounded: a server that starts anyway must fail this, not hang it.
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
