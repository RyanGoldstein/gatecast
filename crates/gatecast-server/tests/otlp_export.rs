//! OTLP export: with `OTEL_EXPORTER_OTLP_ENDPOINT` set, the binary installs a
//! MeterProvider and a collector receives the pipeline's `proxy.*` metrics;
//! without it, nothing is exported and startup says so.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

/// A collector that answers every POST 200 and hands over (path, body).
fn collector() -> (u16, mpsc::Receiver<(String, Vec<u8>)>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let tx = tx.clone();
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut stream = stream;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        return;
                    }
                    let path = line.split_whitespace().nth(1).unwrap_or("").to_string();
                    let mut length = 0usize;
                    loop {
                        let mut header = String::new();
                        if reader.read_line(&mut header).unwrap_or(0) == 0 {
                            return;
                        }
                        if header == "\r\n" {
                            break;
                        }
                        if let Some((name, value)) = header.split_once(':') {
                            if name.eq_ignore_ascii_case("content-length") {
                                length = value.trim().parse().unwrap_or(0);
                            }
                        }
                    }
                    let mut body = vec![0; length];
                    if reader.read_exact(&mut body).is_err() {
                        return;
                    }
                    let _ = tx.send((path, body));
                    let _ = stream.write_all(b"HTTP/1.1 200 OK\r\ncontent-type: application/x-protobuf\r\ncontent-length: 0\r\n\r\n");
                }
            });
        }
    });
    (port, rx)
}

fn start(port: u16, env: &[(&str, &str)]) -> (Server, mpsc::Receiver<String>) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_gatecast-server"));
    command.env("BACKEND", "127.0.0.1:9").env("PORT", port.to_string()).stdout(Stdio::piped()).stderr(Stdio::null());
    for (name, _) in std::env::vars() {
        if name.starts_with("OTEL_") {
            command.env_remove(name);
        }
    }
    command.envs(env.iter().copied());
    let mut child = command.spawn().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (tx, lines) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });
    let server = Server(child);
    let deadline = Instant::now() + Duration::from_secs(10);
    while TcpStream::connect(("127.0.0.1", port)).is_err() {
        assert!(Instant::now() < deadline, "gatecast-server did not listen on {port}");
        std::thread::sleep(Duration::from_millis(50));
    }
    (server, lines)
}

fn get(port: u16) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    stream.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").unwrap();
    let mut reply = String::new();
    let _ = stream.read_to_string(&mut reply);
}

fn line_containing(lines: &mpsc::Receiver<String>, needle: &str) -> Option<String> {
    let deadline = Instant::now() + Duration::from_secs(5);
    while let Some(left) = deadline.checked_duration_since(Instant::now()) {
        match lines.recv_timeout(left) {
            Ok(line) if line.contains(needle) => return Some(line),
            Ok(_) => {}
            Err(_) => return None,
        }
    }
    None
}

#[test]
fn with_an_endpoint_a_collector_receives_the_proxy_metrics() {
    let (collector_port, received) = collector();
    let port = free_port();
    let endpoint = format!("http://127.0.0.1:{collector_port}");
    let (_server, lines) = start(port, &[("OTEL_EXPORTER_OTLP_ENDPOINT", &endpoint), ("OTEL_METRIC_EXPORT_INTERVAL", "200"), ("OTEL_SERVICE_NAME", "otlp-test")]);
    let started = line_containing(&lines, "telemetry export:").expect("a startup line about export");
    assert!(started.contains("telemetry export: on"), "{started}");
    assert!(started.contains(&format!("{endpoint}/v1/metrics")), "{started}");
    get(port);

    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let left = deadline.checked_duration_since(Instant::now()).expect("no proxy.* metric reached the collector within 15s");
        let Ok((path, body)) = received.recv_timeout(left) else { panic!("no proxy.* metric reached the collector within 15s") };
        let has = |needle: &[u8]| body.windows(needle.len()).any(|w| w == needle);
        if path == "/v1/metrics" && has(b"proxy.http.requests") {
            assert!(has(b"otlp-test"), "the resource carries OTEL_SERVICE_NAME");
            break;
        }
    }
}

#[test]
fn without_an_endpoint_nothing_is_exported_and_startup_says_so() {
    let port = free_port();
    let (_server, lines) = start(port, &[]);
    let started = line_containing(&lines, "telemetry export:").expect("a startup line about export");
    assert!(started.contains("telemetry export: off"), "{started}");
    assert!(line_containing(&lines, "telemetry: NO SDK REGISTERED").is_some());
}
