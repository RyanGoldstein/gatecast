//! Route-level transcoding: a REST backend served to gRPC clients —
//! TypeScript's `route-transcode.ts`, plus native gRPC.
//!
//! A route with a `transcode` option compiles its OpenAPI spec once at start-up
//! (an error fails the start, naming the route). A gRPC-Web call (binary or
//! text) or a native gRPC call (HTTP/2, `application/grpc`) to
//! `/<package>.<Service>/<Method>` becomes the REST call the spec describes,
//! forwarded to the route's backend as usual; the JSON answer is framed back.
//! Anything else passes through untouched, so REST and gRPC clients share one
//! route and one backend. Unary only: a streaming rpc answers UNIMPLEMENTED.

use std::collections::HashMap;

use bytes::Bytes;
use gatecast_codec::grpc::{frame_grpc_message, http_to_grpc_status, status, unframe_grpc_message, GrpcStatus};
use gatecast_codec::grpc_web::{self, GrpcWebEncoding};
use gatecast_codec::openapi::{compile_openapi, CompileOptions};
use gatecast_codec::transcode::{HttpRule, Transcoder};
use http::{HeaderMap, HeaderValue, Method, StatusCode};

use crate::module::{Context, Engine, Flow, Module};

/// gRPC's own default message limit.
pub const DEFAULT_TRANSCODE_MAX_BODY: usize = 4 * 1024 * 1024;

/// What a transcoding route's clients see.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Expose {
    /// gRPC and gRPC-Web clients, a REST backend.
    #[default]
    Grpc,
    /// REST (JSON) clients, a gRPC backend implementing the compiled service.
    Rest,
}

/// A route's compiled `transcode` option.
pub struct RouteTranscode {
    transcoder: Transcoder,
    by_path: HashMap<String, HttpRule>,
    max_body: usize,
    expose: Expose,
}

impl RouteTranscode {
    /// The same option, serving `expose`'s clients. ⇄ TypeScript `expose`.
    pub fn with_expose(mut self, expose: Expose) -> Self {
        self.expose = expose;
        self
    }

    pub fn expose(&self) -> Expose {
        self.expose
    }
}

impl std::fmt::Debug for RouteTranscode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RouteTranscode").field("rpcs", &self.by_path.len()).finish()
    }
}

/// Compile a route's spec (`expose` must be `grpc`). The error names the route.
pub fn compile_transcode(
    route: &str,
    spec_json: &str,
    package_name: Option<String>,
    service_name: Option<String>,
    max_body: Option<usize>,
) -> Result<RouteTranscode, String> {
    let options = CompileOptions { package_name, service_name, strict: false };
    let compiled = compile_openapi(spec_json, &options)
        .map_err(|e| format!("route {route}: transcode spec does not compile: {e}"))?;
    if !compiled.ok {
        let errors: Vec<_> = compiled.diagnostics.iter().filter(|d| d.severity == "error").map(|d| d.message.clone()).collect();
        return Err(format!("route {route}: transcode spec does not compile: {}", errors.join("; ")));
    }
    let transcoder = Transcoder::from(&compiled.descriptor_set, &compiled.http_rules)
        .map_err(|e| format!("route {route}: transcode spec does not compile: {e}"))?;
    let by_path = compiled.http_rules.iter().map(|r| (Transcoder::grpc_path(r), r.clone())).collect();
    Ok(RouteTranscode { transcoder, by_path, max_body: max_body.unwrap_or(DEFAULT_TRANSCODE_MAX_BODY), expose: Expose::Grpc })
}

#[derive(Clone, Copy)]
enum Wire {
    Web(GrpcWebEncoding),
    Native,
}

fn wire_of(headers: &HeaderMap) -> Option<Wire> {
    let ct = headers.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok());
    if let Some(encoding) = grpc_web::parse_grpc_web_content_type(ct) {
        return Some(Wire::Web(encoding));
    }
    let ct = ct?.split(';').next()?.trim().to_ascii_lowercase();
    (ct == "application/grpc" || ct == "application/grpc+proto").then_some(Wire::Native)
}

/// The answer to a call, in its wire form: (status, headers, body, trailers).
fn answer(wire: Wire, message: Option<Vec<u8>>, code: GrpcStatus, text: Option<&str>) -> (HeaderMap, Bytes, Option<HeaderMap>) {
    let mut headers = HeaderMap::new();
    match wire {
        Wire::Web(encoding) => {
            let messages: Vec<Vec<u8>> = message.into_iter().collect();
            let body = grpc_web::build_response(&messages, code, text, &[]);
            let body = match encoding {
                GrpcWebEncoding::Text => grpc_web::encode_text(&body).into_bytes(),
                GrpcWebEncoding::Binary => body,
            };
            headers.insert(http::header::CONTENT_TYPE, HeaderValue::from_static(grpc_web::grpc_web_content_type(encoding)));
            (headers, Bytes::from(body), None)
        }
        Wire::Native => {
            headers.insert(http::header::CONTENT_TYPE, HeaderValue::from_static("application/grpc"));
            let mut status_headers = HeaderMap::new();
            status_headers.insert("grpc-status", HeaderValue::from(code));
            if let Some(text) = text.and_then(|t| HeaderValue::from_str(&percent_encode(t)).ok()) {
                status_headers.insert("grpc-message", text);
            }
            match message {
                // A message, then trailers.
                Some(m) => (headers, Bytes::from(frame_grpc_message(&m)), Some(status_headers)),
                // Trailers-only: the status rides in the headers.
                None => {
                    headers.extend(status_headers);
                    (headers, Bytes::new(), None)
                }
            }
        }
    }
}

/// `grpc-message` is percent-encoded (gRPC over HTTP/2 spec).
fn percent_encode(text: &str) -> String {
    text.bytes()
        .map(|b| if (0x20..0x7f).contains(&b) && b != b'%' { (b as char).to_string() } else { format!("%{b:02X}") })
        .collect()
}

fn fail(wire: Wire, code: GrpcStatus, text: &str) -> Flow {
    let (headers, body, _) = answer(wire, None, code, Some(text));
    Flow::Respond { status: StatusCode::OK, headers, body }
}

/// The pipeline stage: gRPC in → REST to the backend → gRPC out.
///
/// The call being transcoded is kept for the response phase in the context's
/// `locals` — `"<wire> <path>"`, the rule found again by its path — in the
/// slot the compiler gave this module. ⇄ TypeScript `transcodeStage`.
pub struct TranscodeModule {
    transcode: std::sync::Arc<RouteTranscode>,
    local: usize,
}

impl TranscodeModule {
    pub fn new(transcode: std::sync::Arc<RouteTranscode>, local: usize) -> std::sync::Arc<Self> {
        std::sync::Arc::new(TranscodeModule { transcode, local })
    }
}

/// `wire` as the word kept in `locals`, and back.
fn wire_word(wire: Wire) -> &'static str {
    match wire {
        Wire::Native => "native",
        Wire::Web(GrpcWebEncoding::Binary) => "web",
        Wire::Web(GrpcWebEncoding::Text) => "web-text",
    }
}

fn wire_from_word(word: &str) -> Option<Wire> {
    match word {
        "native" => Some(Wire::Native),
        "web" => Some(Wire::Web(GrpcWebEncoding::Binary)),
        "web-text" => Some(Wire::Web(GrpcWebEncoding::Text)),
        _ => None,
    }
}

#[async_trait::async_trait]
impl Module for TranscodeModule {
    fn name(&self) -> &str {
        "transcode"
    }

    fn engine(&self) -> Engine {
        Engine::Native
    }

    fn has_response_phase(&self) -> bool {
        true
    }

    async fn on_request(&self, ctx: &mut Context) -> Flow {
        let Some(wire) = wire_of(&ctx.headers) else { return Flow::Next };
        let path = ctx.path.split('?').next().unwrap_or_default().to_string();
        let Some(rule) = self.transcode.by_path.get(&path).cloned() else {
            return fail(wire, status::UNIMPLEMENTED, &format!("unknown method {path}"));
        };
        if rule.streaming != "none" {
            return fail(wire, status::UNIMPLEMENTED, "streaming rpcs are not transcoded");
        }
        let raw = match ctx.body().await {
            Ok(raw) => raw,
            Err(e) => return fail(wire, status::INTERNAL, &e.to_string()),
        };
        if raw.len() > self.transcode.max_body {
            crate::telemetry::record_refusal(crate::telemetry::Refusal::BodyTooLarge);
            return fail(wire, status::RESOURCE_EXHAUSTED, "request too large");
        }
        let frame = match wire {
            Wire::Web(GrpcWebEncoding::Text) => grpc_web::decode_text(&String::from_utf8_lossy(&raw)),
            _ => raw.to_vec(),
        };
        if frame.first().is_some_and(|flags| flags & 1 == 1) {
            return fail(wire, status::UNIMPLEMENTED, "compressed messages are not supported");
        }
        let (method, rest_path, body) = match self.transcode.transcoder.grpc_to_rest_request(&rule.rpc, &frame) {
            Ok(rest) => rest,
            Err(e) => return fail(wire, status::INVALID_ARGUMENT, &e),
        };
        ctx.method = Method::from_bytes(method.as_bytes()).unwrap_or(Method::POST);
        ctx.path = rest_path;
        for name in ["content-type", "content-length", "accept", "te", "x-grpc-web", "x-user-agent", "grpc-timeout", "grpc-accept-encoding", "grpc-encoding"] {
            ctx.headers.remove(name);
        }
        ctx.headers.insert(http::header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
        ctx.headers.insert(http::header::ACCEPT, HeaderValue::from_static("application/json"));
        ctx.set_body(body.map(|b| Bytes::from(b.to_string())).unwrap_or_default());
        ctx.set_local(self.local, format!("{} {path}", wire_word(wire)));
        Flow::Next
    }

    async fn on_response(&self, ctx: &mut Context) -> Flow {
        let Some(kept) = ctx.take_local(self.local) else { return Flow::Next };
        let Some((wire, path)) = kept.split_once(' ') else { return Flow::Next };
        let (Some(wire), Some(rule)) = (wire_from_word(wire), self.transcode.by_path.get(path).cloned()) else { return Flow::Next };
        if ctx.responded_by.as_deref() != Some("forward") || ctx.response.is_none() {
            return Flow::Next;
        }
        let body = ctx.response_body().await.unwrap_or_default();
        let upstream = ctx.response.as_ref().map(|r| r.status).unwrap_or(StatusCode::BAD_GATEWAY);
        let (message, code, text) = if upstream.is_success() {
            let json: serde_json::Value = if body.is_empty() {
                serde_json::json!({})
            } else {
                match serde_json::from_slice(&body) {
                    Ok(json) => json,
                    Err(e) => serde_json::json!({ "__invalid": e.to_string() }),
                }
            };
            // The compiler wraps a schema'd answer as `<Rpc>Response { result }`.
            let wrapped = if rule.response_type.ends_with(&format!(".{}Response", rule.rpc)) {
                serde_json::json!({ "result": json })
            } else {
                json
            };
            match self.transcode.transcoder.rest_to_grpc_response(&rule.rpc, &wrapped)
                .and_then(|framed| unframe_grpc_message(&framed).map(|u| u.message.to_vec()))
            {
                Ok(message) => (Some(message), status::OK, None),
                Err(e) => (None, status::INTERNAL, Some(format!("backend answer not transcodable: {e}"))),
            }
        } else {
            (None, http_to_grpc_status(upstream.as_u16()), Some(format!("backend answered HTTP {}", upstream.as_u16())))
        };
        let (headers, body, trailers) = answer(wire, message, code, text.as_deref());
        if let Some(response) = ctx.response.as_mut() {
            response.status = StatusCode::OK;
            response.headers = headers;
            response.body = Some(body);
            response.trailers = trailers;
        }
        Flow::Next
    }
}

// ── expose: rest ──────────────────────────────────────────────────────

/// The name `grpc-status` code `code` goes by, as TypeScript's `GrpcStatus` enum.
fn status_name(code: GrpcStatus) -> &'static str {
    const NAMES: [&str; 17] = [
        "OK", "CANCELLED", "UNKNOWN", "INVALID_ARGUMENT", "DEADLINE_EXCEEDED", "NOT_FOUND", "ALREADY_EXISTS", "PERMISSION_DENIED",
        "RESOURCE_EXHAUSTED", "FAILED_PRECONDITION", "ABORTED", "OUT_OF_RANGE", "UNIMPLEMENTED", "INTERNAL", "UNAVAILABLE", "DATA_LOSS", "UNAUTHENTICATED",
    ];
    NAMES.get(code as usize).copied().unwrap_or("")
}

/// `grpc-message` is percent-encoded (gRPC over HTTP/2).
fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(b) = u8::from_str_radix(&text[i + 1..i + 3], 16) {
                out.push(b);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| text.to_string())
}

/// A query string as the transcoder takes it: a repeated key, a list.
pub(crate) fn query_of(path: &str) -> serde_json::Map<String, serde_json::Value> {
    let mut out = serde_json::Map::new();
    let Some((_, query)) = path.split_once('?') else { return out };
    // `application/x-www-form-urlencoded`, as TypeScript's `URLSearchParams` reads it.
    let decode = |part: &str| percent_decode(&part.replace('+', " "));
    for pair in query.split('&').filter(|p| !p.is_empty()) {
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        let (name, value) = (decode(name), serde_json::Value::String(decode(value)));
        match out.get_mut(&name) {
            Some(serde_json::Value::Array(list)) => list.push(value),
            Some(prior) => {
                let first = prior.take();
                *prior = serde_json::Value::Array(vec![first, value]);
            }
            None => {
                out.insert(name, value);
            }
        }
    }
    out
}

fn json_answer(status: StatusCode, value: &serde_json::Value) -> Flow {
    let mut headers = HeaderMap::new();
    headers.insert(http::header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    Flow::Respond { status, headers, body: Bytes::from(value.to_string()) }
}

/// `expose: "rest"`: REST in → native gRPC to the backend over HTTP/2 → JSON
/// out, answered here. A request matching an operation of the spec becomes its
/// rpc's message (path, query and body merged, as gRPC-Gateway does); the
/// answer comes back as the operation's JSON — unwrapped from
/// `<Rpc>Response { result }` — with a non-OK `grpc-status` as its HTTP
/// status. Anything matching no operation is 404: a gRPC backend has no REST
/// paths. ⇄ TypeScript `restExposeStage` with the forwarder's `forwardGrpc`.
///
/// The backend and the configuration come from the request handle.
pub struct RestExposeModule {
    transcode: std::sync::Arc<RouteTranscode>,
}

impl RestExposeModule {
    pub fn new(transcode: std::sync::Arc<RouteTranscode>) -> std::sync::Arc<Self> {
        std::sync::Arc::new(RestExposeModule { transcode })
    }
}

#[async_trait::async_trait]
impl Module for RestExposeModule {
    fn name(&self) -> &str {
        "transcode"
    }

    fn engine(&self) -> Engine {
        Engine::Native
    }

    async fn on_request(&self, ctx: &mut Context) -> Flow {
        let error = |status: StatusCode, message: &str| json_answer(status, &serde_json::json!({ "error": message }));
        let matched = match self.transcode.transcoder.match_route(ctx.method.as_str(), &ctx.path) {
            Ok(Some(matched)) => matched,
            _ => return error(StatusCode::NOT_FOUND, "Not found"),
        };
        if matched.rule.streaming != "none" {
            return error(StatusCode::NOT_IMPLEMENTED, "streaming rpcs are not served to REST clients");
        }
        let mut body = None;
        if !matches!(ctx.method, Method::GET | Method::HEAD | Method::DELETE) {
            let raw = match ctx.body().await {
                Ok(raw) => raw,
                Err(e) => return error(StatusCode::BAD_REQUEST, &e.to_string()),
            };
            if raw.len() > self.transcode.max_body {
                crate::telemetry::record_refusal(crate::telemetry::Refusal::BodyTooLarge);
                return error(StatusCode::PAYLOAD_TOO_LARGE, "request too large");
            }
            if !raw.is_empty() {
                match serde_json::from_slice::<serde_json::Value>(&raw) {
                    Ok(value) => body = Some(value),
                    Err(_) => return error(StatusCode::BAD_REQUEST, "the body is not JSON"),
                }
            }
        }
        let (path, frame) = match self.transcode.transcoder.rest_to_grpc(&matched, &query_of(&ctx.path), body.as_ref()) {
            Ok(call) => call,
            Err(e) => return error(StatusCode::BAD_REQUEST, &e),
        };
        // The route's backend — or the one a hook chose by assigning it.
        let Some(handle) = ctx.request.as_ref() else { return error(StatusCode::INTERNAL_SERVER_ERROR, "no request to forward") };
        let backend = match crate::stages::chosen_backend(ctx, handle) {
            Ok((backend, _)) => backend,
            Err(message) => return error(StatusCode::BAD_GATEWAY, &message),
        };
        let mut headers = ctx.headers.clone();
        for name in ["content-type", "content-length", "accept", "accept-encoding"] {
            headers.remove(name);
        }
        let rule = matched.rule;
        let answer = match crate::grpc_upstream::call(&handle.config, &backend, &path, &headers, ctx.principal.as_ref(), Bytes::from(frame)).await {
            Ok(answer) => answer,
            Err((status, why)) => return error(status, &why),
        };
        let header = |name: &str| -> Option<String> {
            answer
                .trailers
                .as_ref()
                .and_then(|t| t.get(name))
                .or_else(|| answer.headers.get(name))
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
        };
        let Some(grpc_status) = header("grpc-status").filter(|_| answer.status == StatusCode::OK) else {
            return error(StatusCode::BAD_GATEWAY, &format!("the backend did not answer as gRPC (HTTP {})", answer.status.as_u16()));
        };
        let code: GrpcStatus = grpc_status.trim().parse().unwrap_or(status::UNKNOWN);
        if code != status::OK {
            let message = percent_decode(&header("grpc-message").unwrap_or_default());
            let message = if message.is_empty() { status_name(code).to_string() } else { message };
            let status = StatusCode::from_u16(gatecast_codec::grpc::grpc_to_http_status(code)).unwrap_or(StatusCode::BAD_GATEWAY);
            return json_answer(status, &serde_json::json!({ "error": if message.is_empty() { "error".to_string() } else { message }, "code": code }));
        }
        match self.transcode.transcoder.grpc_to_rest(&rule.rpc, &answer.body) {
            Ok(decoded) => {
                // The compiler wraps a schema'd answer as `<Rpc>Response { result }`.
                let value = if rule.response_type.ends_with(&format!(".{}Response", rule.rpc)) && decoded.is_object() {
                    decoded.get("result").cloned().unwrap_or(serde_json::Value::Null)
                } else {
                    decoded
                };
                json_answer(StatusCode::OK, &value)
            }
            Err(e) => error(StatusCode::BAD_GATEWAY, &format!("backend answer not transcodable: {e}")),
        }
    }
}
