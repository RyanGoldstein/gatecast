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

/// A route's compiled `transcode` option.
pub struct RouteTranscode {
    transcoder: Transcoder,
    by_path: HashMap<String, HttpRule>,
    max_body: usize,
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
    Ok(RouteTranscode { transcoder, by_path, max_body: max_body.unwrap_or(DEFAULT_TRANSCODE_MAX_BODY) })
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
pub struct TranscodeModule {
    transcode: std::sync::Arc<RouteTranscode>,
    call: std::sync::Mutex<Option<(HttpRule, Wire)>>,
}

impl TranscodeModule {
    pub fn new(transcode: std::sync::Arc<RouteTranscode>) -> std::sync::Arc<Self> {
        std::sync::Arc::new(TranscodeModule { transcode, call: std::sync::Mutex::new(None) })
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
        if let Ok(mut slot) = self.call.lock() {
            *slot = Some((rule, wire));
        }
        Flow::Next
    }

    async fn on_response(&self, ctx: &mut Context) -> Flow {
        let Some((rule, wire)) = self.call.lock().ok().and_then(|mut slot| slot.take()) else { return Flow::Next };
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
