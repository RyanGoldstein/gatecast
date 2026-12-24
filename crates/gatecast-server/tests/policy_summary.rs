//! The startup "effective policy" summary: printed by `gatecast-server` as by
//! TypeScript's `logPolicy`, one `gatecast-server: <line>` per line, before the
//! listener reports it is up. The rendering itself is held to the TypeScript's
//! fixture in `crates/gatecast-core/tests/policy_summary.rs`; this pins that
//! the binary prints it, from what it actually serves.

use std::io::{BufRead, BufReader};
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

/// Start the binary with `config` and collect its stdout up to the
/// "listening on tcp" line.
fn startup_lines(tag: &str, config: serde_json::Value) -> Vec<String> {
    let dir = std::env::temp_dir().join(format!("gatecast-policy-summary-{tag}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let _scratch = Scratch(dir.clone());
    let path = dir.join("proxy.json");
    std::fs::write(&path, config.to_string()).unwrap();

    let mut child = Command::new(env!("CARGO_BIN_EXE_gatecast-server"))
        .arg("--config")
        .arg(&path)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let _server = Server(child);

    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let Ok(line) = line else { break };
            let done = line.contains("listening on tcp/");
            if tx.send(line).is_err() || done {
                break;
            }
        }
    });
    let mut lines = Vec::new();
    while let Ok(line) = rx.recv_timeout(Duration::from_secs(20)) {
        let done = line.contains("listening on tcp/");
        lines.push(line);
        if done {
            return lines;
        }
    }
    panic!("the server never reported listening; stdout so far:\n{}", lines.join("\n"));
}

#[test]
fn the_summary_is_printed_before_listening_from_what_is_served() {
    let port = free_port();
    let lines = startup_lines(
        "config",
        serde_json::json!({
            "port": port,
            "backend": "127.0.0.1:9",
            "routes": [
                { "name": "api", "path": "/api", "auth": "oidc" },
                { "name": "apm", "host": ["apm.example.com", "apm.*.example.com"], "messaging": true }
            ],
            "control": { "endpoints": ["message", "publish"] },
            "paths": { "deny": ["/_/publish"] }
        }),
    );
    let text = lines.join("\n");
    let at = |needle: &str| {
        lines
            .iter()
            .position(|line| line.contains(needle))
            .unwrap_or_else(|| panic!("no line containing {needle:?} in:\n{text}"))
    };

    let start = at("gatecast-server: effective policy:");
    assert!(start < at("listening on tcp/"), "printed before the listener reports it is up:\n{text}");
    // Route rows, by name, with what each matches and declares.
    assert!(lines[at("gatecast-server:     api  ")].ends_with("path /api                               auth: oidc"), "{text}");
    at("host=apm.example.com,apm.*.example.com  auth: NONE (no default configured)");
    at("gatecast-server:   path filter: deny=[/_/publish] → 404");
    at("gatecast-server:   messaging (WebSocket + SSE): apm");
    at("gatecast-server:   engine: native (gatecast-server)");
    at("gatecast-server:   tls: terminated upstream (the proxy serves plaintext)");
    at("gatecast-server:   telemetry: NO SDK REGISTERED");
    at(&format!("main  :{port} (shared)"));
    // The publish endpoint is open but the path filter refuses it.
    at("the path filter refuses /_/publish (404) — nothing can publish there");
    // A route authenticates, so the headline warning is absent.
    assert!(!text.contains("nothing is authenticated"), "{text}");
}

#[test]
fn a_server_with_no_routes_says_nothing_is_authenticated() {
    let lines = startup_lines("bare", serde_json::json!({ "port": free_port(), "backend": "127.0.0.1:9" }));
    let text = lines.join("\n");
    assert!(text.contains("gatecast-server:   routes: none loaded"), "{text}");
    assert!(
        text.contains("gatecast-server:   WARNING: nothing is authenticated and no auth plugins were discovered"),
        "{text}"
    );
}
