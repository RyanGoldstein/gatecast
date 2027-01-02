//! The Rust host against `tests/fixtures/sandbox.wasm` (a Rust-authored
//! plugin, source in `tests/guest/`): the phases, and the sandbox.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use gatecast_components::{
    http_allowed, load, AuthResult, BodyState, CallError, Context, Flow, Limits, NoObserver, Phase, PluginSet, RequestState,
};

fn fixture() -> Vec<u8> {
    std::fs::read(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/sandbox.wasm")).expect("the fixture")
}

async fn plugins(limits: Limits) -> PluginSet {
    load(vec![(PathBuf::from("sandbox.wasm"), fixture())], limits, Arc::new(NoObserver)).await.expect("loads")
}

fn ctx(path: &str, headers: &[(&str, &str)]) -> Context {
    Context {
        method: "POST".into(),
        path: path.into(),
        headers: headers.iter().map(|(n, v)| (n.to_string(), v.to_string())).collect(),
        backend: None,
        principal: None,
        response: None,
        responded_by: None,
        local: None,
    }
}

fn request(path: &str) -> RequestState {
    RequestState::new(path.into(), Some("10.0.0.1".into()))
}

fn body_of(flow: &Flow) -> String {
    match flow {
        Flow::Reply(reply) => String::from_utf8_lossy(&reply.body).into_owned(),
        other => panic!("expected a reply, got {other:?}"),
    }
}

#[tokio::test]
async fn the_manifest_is_read_at_load() {
    let set = plugins(Limits::default()).await;
    let plugin = set.get("sandbox").expect("named sandbox");
    assert_eq!(plugin.phases(), &[Phase::Authenticate, Phase::OnRequest, Phase::OnResponse]);
    assert!(plugin.size() > 0);
}

#[tokio::test]
async fn on_request_changes_the_context_and_reads_the_body_lazily() {
    let set = plugins(Limits::default()).await;
    let plugin = set.get("sandbox").unwrap();
    let mut req = request("/upper");
    let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&reads);
    req.body = BodyState::Unread(Box::new(move || {
        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async { Ok(bytes::Bytes::from_static(b"hello")) })
    }));
    let call = plugin.on_request(ctx("/upper", &[("x-upper", "1"), ("x-remove-me", "y")]), req).await.unwrap();
    assert!(matches!(call.result.flow, Flow::Continue));
    let changed = call.result.context.expect("the context came back");
    assert_eq!(changed.headers, vec![("x-upper".to_string(), "1".to_string()), ("x-plugin".to_string(), "example".to_string())]);
    assert_eq!(changed.local.as_deref(), Some("POST"));
    assert!(call.request.body_touched);
    assert!(matches!(&call.request.body, BodyState::Buffered(b) if b.as_ref() == b"HELLO"));
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 1);

    // Not asked for: never read.
    let mut req = request("/plain");
    let untouched = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&untouched);
    req.body = BodyState::Unread(Box::new(move || {
        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async { Ok(bytes::Bytes::new()) })
    }));
    let call = plugin.on_request(ctx("/plain", &[]), req).await.unwrap();
    assert!(!call.request.body_touched);
    assert_eq!(untouched.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[tokio::test]
async fn deny_and_reply_and_authenticate() {
    let set = plugins(Limits::default()).await;
    let plugin = set.get("sandbox").unwrap();
    let call = plugin.on_request(ctx("/x", &[("x-deny", "no entry")]), request("/x")).await.unwrap();
    assert!(matches!(call.result.flow, Flow::Deny(ref d) if d.status == 403 && d.reason == "no entry"));
    let call = plugin.on_request(ctx("/reply", &[]), request("/reply")).await.unwrap();
    assert_eq!(body_of(&call.result.flow), r#"{"replied":true,"method":"POST","who":"anonymous"}"#);
    let call = plugin.authenticate(ctx("/x", &[("authorization", "Bearer good")]), request("/x")).await.unwrap();
    assert!(matches!(call.result, AuthResult::Allow(ref p) if p.id == "u1" && p.claims == r#"{"role":"admin"}"#));
    let call = plugin.authenticate(ctx("/x", &[("authorization", "Bearer bad")]), request("/x")).await.unwrap();
    assert!(matches!(call.result, AuthResult::Unauthenticated));
    let call = plugin.authenticate(ctx("/x", &[]), request("/x")).await.unwrap();
    assert!(matches!(call.result, AuthResult::Pass));
}

#[tokio::test]
async fn no_file_is_granted() {
    let set = plugins(Limits::default()).await;
    let call = set.get("sandbox").unwrap().on_request(ctx("/fs", &[]), request("/fs")).await.unwrap();
    assert_eq!(body_of(&call.result.flow), "fs: denied");
}

#[tokio::test]
async fn no_environment_is_granted() {
    let set = plugins(Limits::default()).await;
    let call = set.get("sandbox").unwrap().on_request(ctx("/env", &[]), request("/env")).await.unwrap();
    assert_eq!(body_of(&call.result.flow), "env: 0");
}

#[test]
fn a_runaway_loop_is_stopped_by_the_time_limit() {
    // The check runs on its own thread so that a loop the time limit fails to
    // stop fails this test instead of hanging it: a guest that never yields
    // also blocks the runtime it was called on.
    let (done, finished) = std::sync::mpsc::channel();
    let (loaded, load) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            let set = plugins(Limits { timeout_ms: 50, ..Limits::default() }).await;
            let plugin = set.get("sandbox").unwrap();
            // Loading compiles the component, which is slow in a debug build:
            // the deadline below starts only once it has loaded.
            let _ = loaded.send(());
            let started = Instant::now();
            let outcome = plugin.on_request(ctx("/spin", &[]), request("/spin")).await;
            assert!(matches!(outcome, Err(CallError::Timeout)), "{:?}", outcome.err());
            assert!(started.elapsed() < Duration::from_secs(2), "stopped promptly: {:?}", started.elapsed());
            // The instance was discarded; the next call gets a fresh one.
            let call = plugin.on_request(ctx("/env", &[]), request("/env")).await.unwrap();
            assert_eq!(body_of(&call.result.flow), "env: 0");
        });
        let _ = done.send(());
    });
    load.recv().expect("the plugin loads");
    match finished.recv_timeout(Duration::from_secs(30)) {
        Ok(()) => {}
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => panic!("the runaway call never returned"),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => panic!("the check failed: see the panic above"),
    }
}

#[tokio::test]
async fn the_memory_cap_is_enforced() {
    let set = plugins(Limits { memory_bytes: 32 << 20, ..Limits::default() }).await;
    let outcome = set.get("sandbox").unwrap().on_request(ctx("/grow", &[]), request("/grow")).await;
    assert!(matches!(outcome, Err(CallError::Trap(_))), "a 256 MiB allocation under a 32 MiB cap traps");
    // Under a cap that fits, the same call succeeds.
    let set = plugins(Limits { memory_bytes: 512 << 20, timeout_ms: 5000, ..Limits::default() }).await;
    let call = set.get("sandbox").unwrap().on_request(ctx("/grow", &[]), request("/grow")).await.unwrap();
    assert_eq!(body_of(&call.result.flow), format!("grew {}", 256 << 20));
}

async fn backend() -> (String, tokio::task::JoinHandle<()>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let authority = listener.local_addr().unwrap().to_string();
    let task = tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let mut buf = [0u8; 1024];
            let _ = socket.read(&mut buf).await;
            let _ = socket.write_all(b"HTTP/1.1 204 No Content\r\nconnection: close\r\n\r\n").await;
        }
    });
    (authority, task)
}

#[tokio::test(flavor = "multi_thread")]
async fn outgoing_http_only_to_the_allowlist() {
    let (authority, task) = backend().await;
    let path = format!("/http?url=http://{authority}/ping");
    let denied = plugins(Limits { timeout_ms: 5000, ..Limits::default() }).await;
    let call = denied.get("sandbox").unwrap().on_request(ctx(&path, &[]), request(&path)).await.unwrap();
    assert_eq!(body_of(&call.result.flow), "http: denied");
    let allowed = plugins(Limits { timeout_ms: 5000, allow_http: vec![authority.clone()], ..Limits::default() }).await;
    let call = allowed.get("sandbox").unwrap().on_request(ctx(&path, &[]), request(&path)).await.unwrap();
    assert_eq!(body_of(&call.result.flow), "http: 204");
    task.abort();
}

#[tokio::test]
async fn a_malformed_component_is_refused_at_load() {
    let refuse = |bytes: Vec<u8>| async move {
        match load(vec![(PathBuf::from("bad.wasm"), bytes)], Limits::default(), Arc::new(NoObserver)).await {
            Ok(_) => panic!("loaded"),
            Err(err) => err.0,
        }
    };
    let garbage = refuse(b"not wasm at all".to_vec()).await;
    assert!(garbage.starts_with("plugin bad.wasm is not a WebAssembly component"), "{garbage}");
    // A core module is not a component.
    let core = refuse(vec![0, 0x61, 0x73, 0x6d, 1, 0, 0, 0]).await;
    assert!(core.starts_with("plugin bad.wasm is not a WebAssembly component"), "{core}");
    // An empty component implements nothing.
    let empty = refuse(vec![0, 0x61, 0x73, 0x6d, 0x0d, 0, 1, 0]).await;
    assert!(empty.starts_with("plugin bad.wasm does not implement the world gatecast:module/module@0.6.0"), "{empty}");
}

#[tokio::test]
async fn a_javascript_plugin_is_refused_with_the_compile_command() {
    let dir = std::env::temp_dir().join(format!("gatecast-js-plugin-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("tenant.js"), "export default {}").unwrap();
    let err = match gatecast_components::load_dir(&dir, Limits::default(), Arc::new(NoObserver)).await {
        Ok(_) => panic!("loaded"),
        Err(err) => err.0,
    };
    std::fs::remove_dir_all(&dir).unwrap();
    assert_eq!(
        err,
        "plugin tenant.js is JavaScript, which runs only when gatecast runs under Node — compile it to a component with `gatecast compile tenant.js -o tenant.wasm`"
    );
}

#[test]
fn the_http_allowlist_matches_the_shared_fixture() {
    let raw = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../../packages/gatecast/test/fixtures/plugin-http-allow.json")).unwrap();
    let cases: serde_json::Value = serde_json::from_str(&raw).unwrap();
    for case in cases.as_array().unwrap() {
        let allow: Vec<String> = case["allow"].as_array().unwrap().iter().map(|v| v.as_str().unwrap().to_string()).collect();
        let authority = case["authority"].as_str().unwrap();
        assert_eq!(http_allowed(&allow, authority), case["allowed"].as_bool().unwrap(), "{case}");
    }
}
