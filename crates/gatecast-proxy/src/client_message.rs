//! A client message that is not a pub-sub action, forwarded to a backend —
//! TypeScript's `handleClientMessage` (and the RPC half of `ws.ts`).
//!
//! Two shapes, as in TypeScript:
//!
//! - **Bare**: the message is POSTed to the path the connection was opened on
//!   (or wherever `on_message` redirects it) and the reply pushed back with
//!   `gatecast_core::rpc::format_for_push`.
//! - **RPC** (`{"_ref", "request": {method, path, headers, body, backend}}`,
//!   WebSocket only): bounded by the per-connection in-flight cap and the
//!   timeout, carries the connection's verified principal, and the reply is
//!   correlated — `gatecast_core::rpc::response_frame` / `error_frame`.
//!
//! ⚠ A client never chooses the principal header. The HTTP pipeline strips it
//! unconditionally; client messages used to forward whatever the client sent
//! (all of an SSE client's POST headers, an RPC request's `headers`), which on
//! a route with no principal let a client name its own identity to the backend.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use gatecast_core::json::Value;
use gatecast_core::rpc::{InFlight, RpcLimits};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;

use crate::control::ControlPlane;
use crate::handler::RouteHandler;
use crate::module::{Context, Flow, Principal, ResponseParts};
use crate::Backend;

/// What forwarding needs to know about the connection a message arrived on.
pub(crate) struct MessageRoute {
    pub handler: Option<Arc<dyn RouteHandler>>,
    pub path: String,
    pub backend: Option<String>,
    pub principal: Option<Principal>,
    pub selector: Option<gatecast_core::auth::AuthSelector>,
}

/// A message on its way to a backend, after `on_message`.
#[derive(Debug, Clone, Default)]
pub(crate) struct Outbound {
    pub body: Bytes,
    pub headers: Vec<(String, String)>,
    pub method: Option<String>,
    pub path: Option<String>,
    pub backend: Option<String>,
}

/// Forwards client messages; one per server, shared by its connections.
pub struct MessageForwarder {
    backends: HashMap<String, Backend>,
    functions: HashMap<String, crate::functions::BackendFunction>,
    client: Client<hyper_rustls::HttpsConnector<HttpConnector>, Full<Bytes>>,
    limits: RpcLimits,
    principal_header: String,
    claims_header: Option<String>,
    in_flight: Mutex<InFlight>,
}

/// Request headers that describe one hop, never the message.
const HOP_BY_HOP: [&str; 9] = [
    "connection",
    "keep-alive",
    "proxy-connection",
    "transfer-encoding",
    "upgrade",
    "te",
    "trailer",
    "host",
    "content-length",
];

impl MessageForwarder {
    /// Backends are resolved BY NAME, as TypeScript resolves them — a route
    /// naming none forwards to `default`, which must be configured like any
    /// other name.
    pub fn new(config: &crate::ProxyConfig) -> Self {
        let connector = { crate::ensure_crypto_provider(); hyper_rustls::HttpsConnectorBuilder::new() }
            .with_webpki_roots()
            .https_or_http()
            .enable_http1()
            .build();
        MessageForwarder {
            backends: config.backends.clone(),
            functions: config.functions.clone(),
            client: Client::builder(TokioExecutor::new()).build(connector),
            limits: config.rpc_limits,
            principal_header: config.principal_header.to_ascii_lowercase(),
            claims_header: config
                .claims_header
                .as_ref()
                .map(|c| c.to_ascii_lowercase()),
            in_flight: Mutex::new(InFlight::new()),
        }
    }

    /// How many RPCs are in flight on a connection (tests).
    pub fn in_flight(&self, id: &str) -> u32 {
        self.in_flight.lock().expect("in-flight lock").count(id)
    }

    /// Whether `name` is a backend or a function backend.
    fn knows(&self, name: &str) -> bool {
        self.functions.contains_key(name) || self.backends.contains_key(name)
    }

    /// Send to `name`: a function backend is called in process (under an
    /// INTERNAL span `proxy.clientMessage.forward`, `http.url`
    /// `function:<name><path>`), anything else over HTTP. ⇄ TypeScript
    /// `handleClientMessage`. `None`: no such backend.
    #[allow(clippy::too_many_arguments)]
    async fn dispatch(
        &self,
        name: &str,
        parent: &opentelemetry::Context,
        method: &str,
        path: &str,
        headers: &[(String, String)],
        body: Bytes,
        principal: Option<&Principal>,
        connection_id: &str,
        timeout_ms: Option<u32>,
        from: Option<crate::functions::Caller>,
    ) -> Option<Result<(u16, http::HeaderMap, Bytes), (u16, String)>> {
        if let Some(function) = self.functions.get(name) {
            use opentelemetry::trace::{SpanKind, TraceContextExt, Tracer};
            use opentelemetry::KeyValue;
            let tracer = crate::telemetry::tracer();
            let span = tracer
                .span_builder("proxy.clientMessage.forward")
                .with_kind(SpanKind::Internal)
                .with_attributes([
                    KeyValue::new("http.method", method.to_string()),
                    KeyValue::new("http.url", format!("function:{name}{path}")),
                ])
                .start_with_context(&tracer, parent);
            let cx = parent.with_span(span);
            let request = crate::functions::FunctionRequest {
                method: method.to_string(),
                path: path.to_string(),
                headers: headers.iter().map(|(k, v)| (k.to_ascii_lowercase(), v.clone())).collect(),
                body,
                principal: principal.cloned(),
                connection_id: connection_id.to_string(),
            };
            let started = std::time::Instant::now();
            let result = crate::functions::call_function_from(name, function, request, timeout_ms, from).await;
            if let Err((_, why)) = &result {
                cx.span().set_status(opentelemetry::trace::Status::error(why.clone()));
            }
            cx.span().end();
            let i = crate::telemetry::instruments();
            i.backend_request_duration.record(crate::telemetry::ms_since(started), &[KeyValue::new("backend", name.to_string())]);
            i.messages_forwarded.add(1, &[]);
            return Some(result.map(|answer| (answer.status, header_map(&answer.headers), answer.body)));
        }
        let backend = self.backends.get(name)?;
        let started = std::time::Instant::now();
        let sent = self.send(name, parent, backend, method, path, headers, body, timeout_ms).await;
        if let Ok((status, _, _)) = &sent {
            gatecast_core::dp_debug!(
                "[message] forwarded connectionId={connection_id} backend={name} {method} {path} status={status} elapsed={:.2}ms",
                crate::telemetry::ms_since(started)
            );
        }
        Some(sent)
    }

    /// Send one request; the timeout bounds the wait for the response HEAD,
    /// as TypeScript's `forwardRequest` does.
    /// Send under a CLIENT span `proxy.clientMessage.forward` (child of
    /// `parent`), carrying its `traceparent`; `proxy.backend.request.duration`
    /// (`backend`) and `proxy.messages.forwarded` on an answer — as
    /// TypeScript's `handleClientMessage`.
    #[allow(clippy::too_many_arguments)]
    async fn send(
        &self,
        name: &str,
        parent: &opentelemetry::Context,
        backend: &Backend,
        method: &str,
        path: &str,
        headers: &[(String, String)],
        body: Bytes,
        timeout_ms: Option<u32>,
    ) -> Result<(u16, http::HeaderMap, Bytes), (u16, String)> {
        use opentelemetry::trace::{SpanKind, TraceContextExt, Tracer};
        use opentelemetry::KeyValue;
        let tracer = crate::telemetry::tracer();
        let span = tracer
            .span_builder("proxy.clientMessage.forward")
            .with_kind(SpanKind::Client)
            .with_attributes([
                KeyValue::new("http.method", method.to_string()),
                KeyValue::new("http.url", format!("{}://{}{}", backend.scheme, backend.authority, path)),
            ])
            .start_with_context(&tracer, parent);
        let cx = parent.with_span(span);
        let mut headers = headers.to_vec();
        if let Some((traceparent, tracestate)) = crate::telemetry::inject(&cx) {
            headers.retain(|(k, _)| !k.eq_ignore_ascii_case("traceparent") && !k.eq_ignore_ascii_case("tracestate"));
            headers.push(("traceparent".into(), traceparent));
            if let Some(state) = tracestate {
                headers.push(("tracestate".into(), state));
            }
        }
        let started = std::time::Instant::now();
        let result = self.send_untraced(backend, method, path, &headers, body, timeout_ms).await;
        if result.is_ok() {
            let i = crate::telemetry::instruments();
            i.backend_request_duration.record(crate::telemetry::ms_since(started), &[KeyValue::new("backend", name.to_string())]);
            i.messages_forwarded.add(1, &[]);
        }
        cx.span().end();
        result
    }

    async fn send_untraced(
        &self,
        backend: &Backend,
        method: &str,
        path: &str,
        headers: &[(String, String)],
        body: Bytes,
        timeout_ms: Option<u32>,
    ) -> Result<(u16, http::HeaderMap, Bytes), (u16, String)> {
        let method = http::Method::from_bytes(method.as_bytes())
            .map_err(|_| (400, format!("invalid method {method:?}")))?;
        let uri = format!(
            "{}://{}{}",
            backend.scheme,
            backend.authority,
            if path.starts_with('/') {
                path.to_string()
            } else {
                format!("/{path}")
            }
        );
        let mut request = http::Request::builder().method(method).uri(&uri);
        for (name, value) in headers {
            let lower = name.to_ascii_lowercase();
            if HOP_BY_HOP.contains(&lower.as_str()) {
                continue;
            }
            request = request.header(lower, value);
        }
        let request = request
            .header(http::header::HOST, backend.authority.as_str())
            .body(Full::new(body))
            .map_err(|e| (502, e.to_string()))?;
        let pending = self.client.request(request);
        let response = match timeout_ms {
            Some(ms) => tokio::time::timeout(Duration::from_millis(u64::from(ms)), pending)
                .await
                .map_err(|_| (504, format!("backend did not respond within {ms}ms")))?,
            None => pending.await,
        }
        .map_err(|e| (502, e.to_string()))?;
        let (parts, body) = response.into_parts();
        let bytes = body
            .collect()
            .await
            .map_err(|e| (502, e.to_string()))?
            .to_bytes();
        Ok((parts.status.as_u16(), parts.headers, bytes))
    }
}

/// Response headers as Node presents them: lower-case names, `set-cookie`
/// an array, other repeats joined with `, `.
pub(crate) fn headers_json(headers: &http::HeaderMap) -> Value {
    let mut out: gatecast_core::json::Map = gatecast_core::json::Map::new();
    for name in headers.keys() {
        let values: Vec<String> = headers
            .get_all(name)
            .iter()
            .map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned())
            .collect();
        let value = if name == http::header::SET_COOKIE {
            Value::Array(values.into_iter().map(Value::String).collect())
        } else {
            Value::String(values.join(", "))
        };
        out.insert(name.as_str().to_string(), value);
    }
    Value::Object(out)
}

fn header_map(headers: &[(String, String)]) -> http::HeaderMap {
    let mut map = http::HeaderMap::new();
    for (k, v) in headers {
        if let (Ok(name), Ok(value)) = (
            http::HeaderName::from_bytes(k.as_bytes()),
            http::HeaderValue::from_str(v),
        ) {
            map.append(name, value);
        }
    }
    map
}

/// The route's `on_response`, over a buffered reply — TypeScript calls
/// `route.onResponse(resCtx, reqCtx)` for a forwarded message too.
pub(crate) async fn on_response(
    handler: Option<&Arc<dyn RouteHandler>>,
    method: &str,
    path: &str,
    backend: &str,
    request_headers: &[(String, String)],
    reply: (u16, http::HeaderMap, Bytes),
) -> (u16, http::HeaderMap, Bytes) {
    let Some(handler) = handler else { return reply };
    let mut ctx = Context::new(
        http::Method::from_bytes(method.as_bytes()).unwrap_or(http::Method::POST),
        path.to_string(),
        header_map(request_headers),
    );
    ctx.backend = Some(backend.to_string());
    ctx.response = Some(ResponseParts {
        status: http::StatusCode::from_u16(reply.0).unwrap_or(http::StatusCode::BAD_GATEWAY),
        headers: reply.1,
        body: Some(reply.2),
        trailers: None,
    });
    ctx.responded_by = Some("forward".to_string());
    match handler.on_response(&mut ctx).await {
        Flow::Respond {
            status,
            headers,
            body,
        } => (status.as_u16(), headers, body),
        _ => match ctx.response {
            Some(r) => (r.status.as_u16(), r.headers, r.body.unwrap_or_default()),
            None => (502, http::HeaderMap::new(), Bytes::new()),
        },
    }
}

fn unknown_backend(name: &str) -> String {
    let mut o = gatecast_core::json::Map::new();
    o.insert(
        "error".to_string(),
        Value::String(format!("Unknown backend: {name}")),
    );
    Value::Object(o).to_string()
}

/// `encodeRpcBody`: absent/null → empty; a string as-is; anything else as JSON.
fn rpc_body(body: Option<&Value>) -> Bytes {
    match body {
        None | Some(Value::Null) => Bytes::new(),
        Some(Value::String(s)) => Bytes::from(s.clone()),
        Some(other) => Bytes::from(other.to_string()),
    }
}

/// Forward a non-pub-sub message from connection `id`. Replies (and RPC
/// failures) are PUSHED to the connection; `Err` is a bare-message failure
/// the caller reports (`{"error":…}` on a socket, 502 on the message endpoint).
/// `rpc`: whether an RPC envelope is honoured (WebSocket) or forwarded as an
/// ordinary message (the SSE message endpoint, as in TypeScript).
/// The caller a function sees: this connection, pushed to through the control plane.
fn caller_of(control: &Arc<ControlPlane>, id: &str, principal: Option<&Principal>) -> crate::functions::Caller {
    let plane = Arc::clone(control);
    let target = id.to_string();
    crate::functions::Caller::new(id, principal.cloned(), move |body| plane.push(&target, body))
}

pub(crate) async fn forward(
    control: &Arc<ControlPlane>,
    id: &str,
    message: Outbound,
    rpc: bool,
) -> Result<(), (u16, String)> {
    let Some(forwarder) = control.forwarder() else {
        return Err((
            501,
            "client messages are not forwarded by this server".into(),
        ));
    };
    let Some(route) = control.message_route(id) else {
        return Err((404, "Connection not found".into()));
    };
    gatecast_core::dp_debug!("[message] handling client message connectionId={id}");
    let principal_header = forwarder.principal_header.clone();
    let claims_header = forwarder.claims_header.clone();
    // Identity headers are the proxy's to set, never the client's.
    let identity = |k: &str| {
        k.eq_ignore_ascii_case(&principal_header)
            || claims_header
                .as_deref()
                .is_some_and(|c| k.eq_ignore_ascii_case(c))
    };
    let mut headers: Vec<(String, String)> = message
        .headers
        .into_iter()
        .filter(|(k, _)| !identity(k))
        .collect();
    if !headers
        .iter()
        .any(|(k, _)| k.eq_ignore_ascii_case("content-type"))
    {
        headers.push(("content-type".into(), "application/json".into()));
    }

    let envelope = if rpc {
        gatecast_core::rpc::parse_envelope(&message.body)
    } else {
        None
    };
    let Some(envelope) = envelope else {
        // ── bare ──────────────────────────────────────────────────────
        let method = message.method.unwrap_or_else(|| "POST".into());
        let path = message.path.unwrap_or_else(|| route.path.clone());
        let name = message
            .backend
            .or(route.backend.clone())
            .unwrap_or_else(|| "default".into());
        if !forwarder.knows(&name) {
            control.push(id, unknown_backend(&name).as_bytes());
            return Ok(());
        }
        let parent = message_span(id, opentelemetry::Context::current());
        let Some(reply) = forwarder
            .dispatch(&name, &parent, &method, &path, &headers, message.body, None, id, None, Some(caller_of(control, id, None)))
            .await
        else {
            control.push(id, unknown_backend(&name).as_bytes());
            return Ok(());
        };
        let reply = reply?;
        let (_, reply_headers, body) = on_response(
            route.handler.as_ref(),
            &method,
            &path,
            &name,
            &headers,
            reply,
        )
        .await;
        let ct = reply_headers
            .get(http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok());
        control.push(id, gatecast_core::rpc::format_for_push(ct, &body).as_bytes());
        return Ok(());
    };

    // ── RPC ───────────────────────────────────────────────────────────
    let reference = envelope.reference;
    let request = gatecast_core::json::parse(&envelope.request)
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();
    let string = |k: &str| match request.get(k) {
        Some(Value::String(s)) => Some(s.clone()),
        _ => None,
    };
    let limits = forwarder.limits;
    if !forwarder
        .in_flight
        .lock()
        .expect("in-flight lock")
        .reserve(id, limits)
    {
        let refusal = gatecast_core::rpc::error_frame(
            &reference,
            429,
            &format!(
                "too many requests in flight on this connection (limit {})",
                limits.max_in_flight
            ),
        );
        control.push(id, refusal.as_bytes());
        crate::telemetry::instruments()
            .rpc_rejected
            .add(1, &[opentelemetry::KeyValue::new("limit", i64::from(limits.max_in_flight))]);
        return Ok(());
    }
    let rpc_started = std::time::Instant::now();
    crate::telemetry::instruments().rpc_in_flight.add(1, &[]);
    // Continue the caller's trace: a socket has no per-message headers, so an
    // inbound `traceparent` can only arrive inside the envelope.
    let carried = |k: &str| match request.get("headers") {
        Some(Value::Object(h)) => h.iter().find(|(name, _)| name.eq_ignore_ascii_case(k)).and_then(|(_, v)| match v {
            Value::String(s) => Some(s.clone()),
            _ => None,
        }),
        _ => None,
    };
    let caller = match carried("traceparent") {
        Some(tp) => crate::telemetry::extract(Some(&tp), carried("tracestate").as_deref()),
        None => opentelemetry::Context::current(),
    };
    let parent = message_span(id, caller);
    if let Some(Value::Object(extra)) = request.get("headers") {
        for (k, v) in extra {
            if identity(k) {
                continue;
            }
            let v = match v {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            headers.retain(|(name, _)| !name.eq_ignore_ascii_case(k));
            headers.push((k.to_ascii_lowercase(), v));
        }
    }
    // The identity established when the socket was authorized, on every
    // request it makes — never re-verified per frame, never client-chosen.
    // A CR or LF would smuggle a header: refused rather than rewritten, as
    // the HTTP pipeline does.
    if let Some(principal) = route
        .principal
        .as_ref()
        .filter(|p| !p.id.contains(['\r', '\n']))
    {
        headers.push((principal_header.clone(), principal.id.clone()));
        if let Some(claims) = &claims_header {
            headers.push((claims.clone(), principal.claims.clone()));
        }
    }
    let method = string("method")
        .or(message.method)
        .unwrap_or_else(|| "POST".into());
    let path = string("path")
        .or(message.path)
        .unwrap_or_else(|| route.path.clone());
    let name = string("backend")
        .or(message.backend)
        .or(route.backend.clone())
        .unwrap_or_else(|| "default".into());
    let mut outcome: Result<(), u16> = Ok(());
    let body = match request.get("bodyBase64") {
        // `bodyBase64`: a body as bytes, sent untouched. ⇄ TypeScript.
        Some(Value::String(encoded)) => gatecast_core::base64::decode(encoded).map(Bytes::from).unwrap_or_default(),
        _ => rpc_body(request.get("body")),
    };
    let principal = route.principal.as_ref().filter(|p| !p.id.contains(['\r', '\n']));
    let frame = match forwarder
        .dispatch(&name, &parent, &method, &path, &headers, body, principal, id, Some(limits.timeout_ms), Some(caller_of(control, id, principal)))
        .await
    {
        // TypeScript pushes the bare "Unknown backend" error here too.
        None => unknown_backend(&name),
        Some(sent) => match sent {
            Ok(reply) => {
                let (status, reply_headers, body) = on_response(
                    route.handler.as_ref(),
                    &method,
                    &path,
                    &name,
                    &headers,
                    reply,
                )
                .await;
                gatecast_core::rpc::response_frame(
                    &reference,
                    status,
                    &headers_json(&reply_headers),
                    &body,
                )
            }
            Err((status, why)) => {
                outcome = Err(status);
                gatecast_core::rpc::error_frame(&reference, status, &why)
            }
        },
    };
    {
        use opentelemetry::KeyValue;
        let i = crate::telemetry::instruments();
        match outcome {
            Ok(()) => i.rpc_requests.add(1, &[KeyValue::new("outcome", "ok")]),
            Err(status) => i.rpc_requests.add(
                1,
                &[KeyValue::new("outcome", if status == 504 { "timeout" } else { "error" }), KeyValue::new("status", i64::from(status))],
            ),
        }
        i.rpc_in_flight.add(-1, &[]);
        i.rpc_duration.record(crate::telemetry::ms_since(rpc_started), &[]);
    }
    forwarder
        .in_flight
        .lock()
        .expect("in-flight lock")
        .release(id);
    control.push(id, frame.as_bytes());
    Ok(())
}

/// `proxy.clientMessage` (`connection.id`) under `parent`, as the context
/// the forward continues.
fn message_span(id: &str, parent: opentelemetry::Context) -> opentelemetry::Context {
    use opentelemetry::trace::{TraceContextExt, Tracer};
    let tracer = crate::telemetry::tracer();
    let span = tracer
        .span_builder("proxy.clientMessage")
        .with_attributes([opentelemetry::KeyValue::new("connection.id", id.to_string())])
        .start_with_context(&tracer, &parent);
    parent.with_span(span)
}

