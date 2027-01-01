//! Control requests on host-matched routes, held to
//! `packages/gatecast/test/fixtures/control-hosts.json` (written from the
//! TypeScript server by `scripts/gen-control-hosts-fixture.mjs`): a backend's
//! callback sent to the URL as handed out (Host = the callback base's
//! IP:port), a forged one, and `publish` / `callback` asked for on the public
//! port while the internal surface hosts them. `start_server` in the
//! fixture's shape must answer every case as TypeScript does.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use gatecast_core::route::ShouldHandle;
use gatecast_core::surfaces::SurfaceConfig;
use gatecast_proxy::control::ControlPlane;
use gatecast_proxy::handler::{start_server, RouteHandler, ServerOptions};
use gatecast_proxy::Backend;
use http::Request;
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use serde_json::Value;

const FIXTURE: &str = include_str!("../../../packages/gatecast/test/fixtures/control-hosts.json");
const ROUTE_HOST: &str = "messages.example";

struct Messages;

#[async_trait::async_trait]
impl RouteHandler for Messages {
    fn name(&self) -> &str {
        "messages"
    }
    fn should_handle(&self) -> ShouldHandle {
        ShouldHandle::host_any(&[ROUTE_HOST])
    }
    fn backend(&self) -> Option<&str> {
        Some("web")
    }
    fn auth_selector(&self) -> Option<gatecast_core::auth::AuthSelector> {
        Some(gatecast_core::auth::AuthSelector::none())
    }
    fn messaging(&self) -> bool {
        true
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn surface(name: &str, port: Option<u16>, trusted: bool, proxy: bool, endpoints: &[&str]) -> SurfaceConfig {
    SurfaceConfig {
        name: name.into(),
        port,
        endpoints: Some(endpoints.iter().map(|e| e.to_string()).collect()),
        trusted,
        proxy,
        ..Default::default()
    }
}

/// One HTTP/1.1 request with an explicit Host; the status and body.
async fn send(port: u16, path: &str, host: &str, body: &str) -> (u16, String) {
    let stream = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await.unwrap();
    tokio::spawn(conn);
    let request = Request::post(path)
        .header("host", host)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(body.to_string())))
        .unwrap();
    let response = sender.send_request(request).await.unwrap();
    let status = response.status().as_u16();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&body).into_owned())
}

/// An SSE connection on the route: `next` is the next `data:` event.
struct Sse {
    body: hyper::body::Incoming,
    buffer: String,
}

impl Sse {
    async fn open(port: u16) -> Sse {
        let stream = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await.unwrap();
        tokio::spawn(conn);
        let request = Request::get("/").header("host", ROUTE_HOST).header("accept", "text/event-stream").body(Full::new(Bytes::new())).unwrap();
        let response = sender.send_request(request).await.unwrap();
        assert_eq!(response.status(), 200, "SSE on the route");
        // The sender must outlive the stream.
        Box::leak(Box::new(sender));
        Sse { body: response.into_body(), buffer: String::new() }
    }

    async fn next(&mut self, wait: Duration) -> Option<Value> {
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            while let Some(end) = self.buffer.find("\n\n") {
                let block: String = self.buffer.drain(..end + 2).collect();
                let data: Vec<&str> = block.lines().filter_map(|l| l.strip_prefix("data:")).map(str::trim).collect();
                if !data.is_empty() {
                    return Some(serde_json::from_str(&data.join("\n")).unwrap());
                }
            }
            let frame = tokio::time::timeout_at(deadline, self.body.frame()).await.ok()??.ok()?;
            if let Ok(data) = frame.into_data() {
                self.buffer.push_str(&String::from_utf8_lossy(&data));
            }
        }
    }
}

#[tokio::test]
async fn start_server_answers_every_case_as_the_fixture_says() {
    let fixture: Value = serde_json::from_str(FIXTURE).unwrap();
    let public = free_port();
    let internal = free_port();
    let mut backends = std::collections::HashMap::new();
    backends.insert("web".to_string(), Backend::parse("127.0.0.1:1"));
    let options = ServerOptions {
        port: public,
        handlers: vec![Arc::new(Messages)],
        backends,
        default_backend: Backend::parse("127.0.0.1:1"),
        policy: None,
        delegate: None,
        control: Some(Arc::new(ControlPlane::new(gatecast_core::messaging::random_secret(), "/_"))),
        oidc: None,
        internal_cidrs: Vec::new(),
        allowed_origins: Vec::new(),
        origin_required: false,
        surfaces: vec![
            surface("public", None, false, true, &["client", "worker", "message"]),
            surface("internal", Some(internal), true, false, &["publish", "callback"]),
        ],
        pubsub: None,
        // Where other pods reach this one: an IP, as `http://$POD_IP:$PORT`.
        callback_base_url: Some(format!("http://127.0.0.1:{public}")),
        internal_auth: Default::default(),
        paths: Default::default(),
        connection_headers: Vec::new(),
        response_headers: Vec::new(),
        tls: None,
        mtls: Default::default(),
        signed: None,
        client_address: Default::default(),
        ip_list: None,
        limiter: None,
        connection_caps: None,
        session: None,
        browser_tools: false,
        replay_redis: None,
        webhooks: None,
        http3: None,
        strip_prefix: None,
        stun: None,
    };
    tokio::spawn(async move {
        if let Err(why) = start_server(options, std::future::pending::<()>()).await {
            panic!("start_server: {why}");
        }
    });
    for _ in 0..100 {
        if tokio::net::TcpStream::connect(("127.0.0.1", public)).await.is_ok() && tokio::net::TcpStream::connect(("127.0.0.1", internal)).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let mut sse = Sse::open(public).await;
    let greeting = sse.next(Duration::from_secs(3)).await.expect("the connection details");
    let callback = greeting["callbackUrl"].as_str().unwrap().to_string();
    let (authority, path) = {
        let rest = callback.strip_prefix("http://").unwrap();
        let slash = rest.find('/').unwrap();
        (rest[..slash].to_string(), rest[slash..].to_string())
    };
    let callback_port = match authority.rsplit(':').next().unwrap().parse::<u16>().unwrap() {
        p if p == internal => "internal",
        p if p == public => "public",
        _ => "other",
    };
    assert_eq!(callback_port, fixture["callbackPort"].as_str().unwrap(), "the surface a callback URL names");
    let forged = {
        let mut p = path.clone();
        let last = if p.ends_with('0') { '1' } else { '0' };
        p.pop();
        p.push(last);
        p
    };
    let fill = |value: &str| value.replace("{callback}", &path).replace("{forged}", &forged).replace("{authority}", &authority);

    for case in fixture["cases"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let port = if case["port"] == "public" { public } else { internal };
        let (status, body) = send(port, &fill(case["path"].as_str().unwrap()), &fill(case["host"].as_str().unwrap()), case["body"].as_str().unwrap()).await;
        assert_eq!(status as u64, case["status"].as_u64().unwrap(), "{name}: {body}");
        let response: Value = serde_json::from_str(&body).unwrap_or(Value::String(body.clone()));
        assert_eq!(response, case["response"], "{name}");
        if case["delivered"] == true {
            let pushed = sse.next(Duration::from_secs(2)).await;
            assert_eq!(pushed.as_ref(), Some(&case["pushed"]), "{name}: what the connection received");
        }
    }
}
