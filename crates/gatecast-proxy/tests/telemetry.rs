//! What the proxy RECORDS, read back through an in-memory SDK: the instrument
//! names and attributes TypeScript records (pinned by name in
//! `gatecast_core::telemetry`), gauges that net to zero, and one trace from the
//! client's `traceparent` through `proxy.http.request` and
//! `proxy.forwardRequest` to the backend.
//!
//! One test, because the providers are process-global and the instruments are
//! created once from whatever provider is installed first.

#![allow(non_snake_case)]

use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use gatecast_core::paths::{AuthPathPolicy, PathFilter};
use gatecast_core::pipeline::PolicySet;
use gatecast_core::route::{Route, Router, ShouldHandle};
use gatecast_proxy::control::ControlPlane;
use gatecast_proxy::{Backend, HttpServer, ProxyConfig};
use futures_util::{SinkExt, StreamExt};
use http::Request;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use opentelemetry::trace::SpanKind;
use opentelemetry::Value;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, SdkMeterProvider};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

/// Answers 200 and remembers each request's `traceparent`.
async fn backend(seen: Arc<Mutex<Vec<Option<String>>>>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                continue;
            };
            let seen = Arc::clone(&seen);
            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                    let seen = Arc::clone(&seen);
                    async move {
                        seen.lock().unwrap().push(
                            req.headers()
                                .get("traceparent")
                                .map(|v| v.to_str().unwrap().to_string()),
                        );
                        Ok::<_, Infallible>(http::Response::new(Full::new(Bytes::from("ok"))))
                    }
                });
                let _ = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    addr
}

/// Data points of one metric: attributes → value (sums) or count (histograms).
fn points(
    metrics: &[opentelemetry_sdk::metrics::data::ResourceMetrics],
    name: &str,
) -> Vec<(BTreeMap<String, String>, f64)> {
    let mut out = Vec::new();
    for rm in metrics {
        for sm in rm.scope_metrics() {
            for m in sm.metrics().filter(|m| m.name() == name) {
                let attrs = |kvs: &mut dyn Iterator<Item = &opentelemetry::KeyValue>| {
                    kvs.map(|kv| {
                        (
                            kv.key.to_string(),
                            match &kv.value {
                                Value::String(s) => s.to_string(),
                                other => other.to_string(),
                            },
                        )
                    })
                    .collect::<BTreeMap<_, _>>()
                };
                match m.data() {
                    AggregatedMetrics::U64(MetricData::Sum(s)) => out.extend(
                        s.data_points()
                            .map(|p| (attrs(&mut p.attributes()), p.value() as f64)),
                    ),
                    AggregatedMetrics::I64(MetricData::Sum(s)) => out.extend(
                        s.data_points()
                            .map(|p| (attrs(&mut p.attributes()), p.value() as f64)),
                    ),
                    AggregatedMetrics::F64(MetricData::Histogram(h)) => out.extend(
                        h.data_points()
                            .map(|p| (attrs(&mut p.attributes()), p.count() as f64)),
                    ),
                    other => panic!("{name}: unexpected data {other:?}"),
                }
            }
        }
    }
    out
}

fn attrs(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

#[tokio::test]
async fn the_proxy_records_TypeScripts_instruments_and_one_connected_trace() {
    let metric_exporter = InMemoryMetricExporter::default();
    let meters = SdkMeterProvider::builder()
        .with_periodic_exporter(metric_exporter.clone())
        .build();
    opentelemetry::global::set_meter_provider(meters.clone());
    let span_exporter = InMemorySpanExporter::default();
    let tracers = SdkTracerProvider::builder()
        .with_simple_exporter(span_exporter.clone())
        .build();
    opentelemetry::global::set_tracer_provider(tracers.clone());

    let seen = Arc::new(Mutex::new(Vec::new()));
    let upstream = backend(Arc::clone(&seen)).await;
    let mut api = Route::new("api", ShouldHandle::path("/api"));
    api.backend = Some("api".into());
    let mut rooms = Route::new("rooms", ShouldHandle::path("/rooms"));
    rooms.messaging = true;
    let mut config = ProxyConfig::new(Backend::http("127.0.0.1:1"));
    config.policy = Some(Arc::new(PolicySet {
        filter: PathFilter::default(),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![api, rooms]),
        surfaces: Vec::new(),
        default_method: None,
    }));
    config.backends = HashMap::from([("api".to_string(), Backend::http(upstream.to_string()))]);
    config.control = Some(Arc::new(ControlPlane::new(
        gatecast_core::messaging::random_secret(),
        "/_proxy",
    )));
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config)
        .await
        .unwrap();
    let proxy = server.local_addr();
    tokio::spawn(server.serve());

    // ── HTTP, continuing the caller's trace ──────────────────────────
    let client: hyper_util::client::legacy::Client<_, Full<Bytes>> =
        hyper_util::client::legacy::Client::builder(TokioExecutor::new()).build_http();
    let inbound = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
    let request = Request::builder()
        .uri(format!("http://{proxy}/api/x"))
        .header("traceparent", inbound)
        .body(Full::new(Bytes::new()))
        .unwrap();
    let response = client.request(request).await.unwrap();
    assert_eq!(response.status(), 200);
    let _ = response.into_body().collect().await;

    // ── a realtime session ───────────────────────────────────────────
    let (mut socket, _) = tokio_tungstenite::connect_async(offer_json(format!("ws://{proxy}/rooms")))
        .await
        .unwrap();
    let _hello = socket.next().await;
    socket
        .send(Message::Text(
            r#"{"topic":"room","action":"subscribe","_ref":"s"}"#.into(),
        ))
        .await
        .unwrap();
    let _ = socket.next().await;
    socket
        .send(Message::Text(
            r#"{"topic":"room","data":1,"_ref":"p"}"#.into(),
        ))
        .await
        .unwrap();
    let _ = socket.next().await;
    socket.close(None).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    meters.force_flush().unwrap();
    let metrics = metric_exporter.get_finished_metrics().unwrap();
    // Cumulative: the last export holds every point.
    let latest = &metrics[metrics.len() - 1..];

    assert_eq!(
        points(latest, "proxy.http.requests"),
        vec![(
            attrs(&[
                ("method", "GET"),
                ("network.protocol.version", "1.1"),
                ("route_type", "proxy"),
                ("status_code", "200")
            ]),
            1.0
        )]
    );
    assert_eq!(
        points(latest, "proxy.http.request.duration"),
        vec![(attrs(&[("method", "GET"), ("network.protocol.version", "1.1"), ("route_type", "proxy")]), 1.0)]
    );
    assert_eq!(
        points(latest, "proxy.http.in_flight"),
        vec![(attrs(&[("route_type", "proxy")]), 0.0)],
        "nets to zero"
    );
    assert_eq!(
        points(latest, "proxy.backend.request.duration"),
        vec![(attrs(&[("backend", "api"), ("engine", "native")]), 1.0)]
    );
    assert_eq!(
        points(latest, "proxy.backend.in_flight"),
        vec![(attrs(&[("backend", "api"), ("engine", "native")]), 0.0)]
    );
    let stages: Vec<_> = points(latest, "proxy.pipeline.stage.duration")
        .into_iter()
        .map(|(a, _)| a)
        .collect();
    assert!(
        stages.contains(&attrs(&[("engine", "native"), ("stage", "router")])),
        "{stages:?}"
    );
    // The hooks series is superseded by the module series.
    assert!(!stages.iter().any(|a| a.get("stage").map(String::as_str) == Some("hooks")), "{stages:?}");

    // ── the compiled pipelines ───────────────────────────────────────
    // Every module the request reached, per phase, with the attributes
    // TypeScript records; `respond` alone has a response phase here.
    let mut modules = points(latest, "proxy.pipeline.module.duration");
    modules.sort_by(|a, b| a.0.cmp(&b.0));
    let module = |name: &str, phase: &str| (attrs(&[("engine", "native"), ("module", name), ("phase", phase), ("route", "api")]), 1.0);
    assert_eq!(
        modules,
        {
            let mut want = vec![
                module("authorize", "request"),
                module("forward", "request"),
                module("respond", "request"),
                module("respond", "response"),
            ];
            want.sort_by(|a, b| a.0.cmp(&b.0));
            want
        }
    );
    // All native: nothing crossed an engine boundary.
    assert_eq!(points(latest, "proxy.pipeline.crossings"), vec![]);
    // Compiled once, at bind — not per request.
    assert_eq!(
        points(latest, "proxy.pipeline.compile.duration"),
        vec![(attrs(&[("reason", "startup")]), 1.0)]
    );
    // api and rooms: respond, authorize, forward; the unrouted array: respond, forward.
    assert_eq!(
        points(latest, "proxy.pipeline.modules"),
        vec![(attrs(&[("engine", "native"), ("host", "portable")]), 8.0)]
    );

    assert_eq!(
        points(latest, "proxy.connections.active"),
        vec![(attrs(&[("transport", "ws")]), 0.0)]
    );
    let mut actions = points(latest, "proxy.pubsub.actions");
    actions.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        actions,
        vec![
            (attrs(&[("action", "publish")]), 1.0),
            (attrs(&[("action", "subscribe")]), 1.0)
        ]
    );
    assert_eq!(
        points(latest, "proxy.subscriptions.active"),
        vec![(attrs(&[]), 0.0)],
        "subscribed, then closed"
    );
    assert_eq!(
        points(latest, "proxy.messages.received"),
        vec![(attrs(&[("transport", "ws")]), 2.0)]
    );
    assert_eq!(
        points(latest, "proxy.pubsub.fanout"),
        vec![(attrs(&[]), 0.0)],
        "the publisher is not its own recipient"
    );

    // ── one trace, client → proxy → backend ──────────────────────────
    let spans = span_exporter.get_finished_spans().unwrap();
    let server = spans
        .iter()
        .find(|s| s.name == "proxy.http.request")
        .expect("server span");
    assert_eq!(server.span_kind, SpanKind::Server);
    assert_eq!(
        server.span_context.trace_id().to_string(),
        "0af7651916cd43dd8448eb211c80319c"
    );
    assert_eq!(server.parent_span_id.to_string(), "b7ad6b7169203331");
    let forward = spans
        .iter()
        .find(|s| s.name == "proxy.forwardRequest")
        .expect("client span");
    assert_eq!(forward.span_kind, SpanKind::Client);
    assert_eq!(forward.parent_span_id, server.span_context.span_id());
    let sent = seen.lock().unwrap()[0]
        .clone()
        .expect("backend got a traceparent");
    assert_eq!(
        sent,
        format!(
            "00-0af7651916cd43dd8448eb211c80319c-{}-01",
            forward.span_context.span_id()
        )
    );

    for name in [
        "proxy.ws.connection",
        "proxy.pubsub.subscribe",
        "proxy.pubsub.publish",
    ] {
        assert!(spans.iter().any(|s| s.name == name), "{name} missing");
    }
    let subscribe = spans
        .iter()
        .find(|s| s.name == "proxy.pubsub.subscribe")
        .unwrap();
    assert!(subscribe
        .attributes
        .iter()
        .any(|kv| kv.key.as_str() == "pubsub.authorized" && kv.value == Value::Bool(true)));
}

/// A gatecast client's request: it offers `gatecast.json.v1` (explicit
/// protocols, docs/TYPED-STREAMS.md), beside any credential already offered.
fn offer_json(request: impl tokio_tungstenite::tungstenite::client::IntoClientRequest) -> tokio_tungstenite::tungstenite::handshake::client::Request {
    let mut request = request.into_client_request().unwrap();
    let offered = match request.headers().get("sec-websocket-protocol").and_then(|v| v.to_str().ok()) {
        Some(existing) => format!("{existing}, gatecast.json.v1"),
        None => "gatecast.json.v1".to_string(),
    };
    request.headers_mut().insert("sec-websocket-protocol", offered.parse().unwrap());
    request
}
