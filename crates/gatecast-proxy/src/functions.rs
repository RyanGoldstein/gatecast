//! Function backends: a backend that is a function in this process —
//! TypeScript's `functions.ts` (`docs/FUNCTIONS.md`).
//!
//! A socket RPC, a bare client message or an SSE client's message naming one
//! (`ProxyConfig.functions`) calls it directly — no HTTP request — and its
//! answer goes back like any backend's, through the route's `on_response`.
//! `grpc_backend` binds functions to the rpcs of the service an OpenAPI spec
//! compiles to, reached by gRPC path (protobuf bytes or JSON) or REST method
//! and path, answering as TypeScript's `grpcBackend` does (held to the shared
//! corpus `test/fixtures/function-backends.json`). A Rust host serving its own
//! HTTP service calls it from a function, so there is no `appBackend`.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use gatecast_codec::grpc::{grpc_to_http_status, status, unframe_grpc_message, GrpcStatus};
use gatecast_codec::openapi::{compile_openapi, CompileOptions};
use gatecast_codec::transcode::Transcoder;
use serde_json::{json, Value};

use crate::module::Principal;

/// What a function backend is given: the request a backend would get.
#[derive(Debug, Clone)]
pub struct FunctionRequest {
    pub method: String,
    /// Path and query, as the client gave them.
    pub path: String,
    /// Lower-case names. The principal header is the gateway's, as for any backend.
    pub headers: Vec<(String, String)>,
    pub body: Bytes,
    /// The caller the connection was authorized as, on an RPC; none on a bare message.
    pub principal: Option<Principal>,
    pub connection_id: String,
}

impl FunctionRequest {
    /// A header's value, by name (any case).
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }
}

/// A function backend's answer. ⇄ TypeScript `FunctionResponse`, whose body
/// kinds become these constructors (with the same content types).
#[derive(Debug, Clone)]
pub struct FunctionResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Bytes,
}

impl FunctionResponse {
    /// No body, 200.
    pub fn empty() -> Self {
        FunctionResponse { status: 200, headers: Vec::new(), body: Bytes::new() }
    }
    /// Bytes, `application/octet-stream` (set a `content-type` header to say otherwise).
    pub fn bytes(body: impl Into<Bytes>) -> Self {
        Self::empty().with_header("content-type", "application/octet-stream").with_body(body)
    }
    /// Text, `text/plain; charset=utf-8`.
    pub fn text(body: impl Into<String>) -> Self {
        Self::empty().with_header("content-type", "text/plain; charset=utf-8").with_body(body.into())
    }
    /// A JSON value, `application/json`.
    pub fn json(value: &Value) -> Self {
        Self::empty().with_header("content-type", "application/json").with_body(value.to_string())
    }
    pub fn with_status(mut self, status: u16) -> Self {
        self.status = status;
        self
    }
    /// Set a header, replacing one of the same name.
    pub fn with_header(mut self, name: &str, value: &str) -> Self {
        let name = name.to_ascii_lowercase();
        self.headers.retain(|(k, _)| *k != name);
        self.headers.push((name, value.to_string()));
        self
    }
    fn with_body(mut self, body: impl Into<Bytes>) -> Self {
        self.body = body.into();
        self
    }
}

pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

/// A function backend. `Err` is a failure: logged, and answered 500 without its text.
pub type BackendFunction = Arc<dyn Fn(FunctionRequest) -> BoxFuture<Result<FunctionResponse, String>> + Send + Sync>;

/// Make a `BackendFunction` from an async closure.
pub fn backend_function<F, Fut>(f: F) -> BackendFunction
where
    F: Fn(FunctionRequest) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<FunctionResponse, String>> + Send + 'static,
{
    Arc::new(move |request| Box::pin(f(request)))
}

/// Call a function backend, bounded by `timeout_ms` (the RPC timeout; none for
/// a bare message): 504 on a timeout, 500 on an `Err` or a panic (logged, its
/// text kept off the wire). ⇄ TypeScript `callFunction`.
pub async fn call_function(name: &str, function: &BackendFunction, request: FunctionRequest, timeout_ms: Option<u32>) -> Result<FunctionResponse, (u16, String)> {
    call_function_from(name, function, request, timeout_ms, None).await
}

/// The gatecast connection a function call came from: its id, the principal
/// it was authorized as (on an RPC), and `push`, which sends a message to that
/// connection — to answer later, or more than once. Read inside a function
/// with [`caller`]. ⇄ TypeScript `GatecastRequestContext` (`caller()`,
/// `gatecastContext(req)`).
#[derive(Clone)]
pub struct Caller {
    pub connection_id: String,
    pub principal: Option<Principal>,
    sender: Sender,
}

/// Where a [`Caller`]'s messages go.
type Sender = Arc<dyn Fn(&[u8]) -> bool + Send + Sync>;

impl Caller {
    /// A caller whose messages go to `send` (the control plane's `push` for a
    /// real connection; anything in a test).
    pub fn new(connection_id: impl Into<String>, principal: Option<Principal>, send: impl Fn(&[u8]) -> bool + Send + Sync + 'static) -> Self {
        Caller { connection_id: connection_id.into(), principal, sender: Arc::new(send) }
    }

    /// Send a message to the caller's connection: JSON, a string as is (as
    /// TypeScript's `push`). False when the connection has closed.
    pub fn push(&self, message: &Value) -> bool {
        // As a backend's pushed body: nothing the app sends may carry gatecast's own field.
        let text = match message {
            Value::String(text) => gatecast_core::frames::content_push(text),
            other => gatecast_core::frames::content_push(&other.to_string()),
        };
        (self.sender)(text.as_bytes())
    }
}

impl std::fmt::Debug for Caller {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Caller").field("connection_id", &self.connection_id).field("principal", &self.principal).finish_non_exhaustive()
    }
}

tokio::task_local! {
    static CALLER: Caller;
}

/// The connection the function call in progress came from; `None` outside a
/// function call, or for a call with no connection. A task the function
/// spawns does not inherit it: clone the `Caller` into the task.
/// ⇄ TypeScript `caller()`.
pub fn caller() -> Option<Caller> {
    CALLER.try_with(Clone::clone).ok()
}

/// [`call_function`], with [`caller`] answering inside the function.
pub async fn call_function_from(name: &str, function: &BackendFunction, request: FunctionRequest, timeout_ms: Option<u32>, from: Option<Caller>) -> Result<FunctionResponse, (u16, String)> {
    let call = function(request);
    // Spawned, so a panic is a failed call, not a lost connection task.
    let task = match from {
        Some(from) => tokio::spawn(CALLER.scope(from, call)),
        None => tokio::spawn(call),
    };
    let abort = task.abort_handle();
    let joined = match timeout_ms {
        Some(ms) => match tokio::time::timeout(Duration::from_millis(u64::from(ms)), task).await {
            Ok(joined) => joined,
            Err(_) => {
                abort.abort();
                return Err((504, format!("backend function \"{name}\" did not respond within {ms}ms")));
            }
        },
        None => task.await,
    };
    let failure = match joined {
        Ok(Ok(response)) => return Ok(response),
        Ok(Err(why)) => why,
        Err(join) => format!("panicked: {join}"),
    };
    gatecast_core::dp_error!("gatecast-proxy: backend function \"{name}\" failed: {failure}");
    Err((500, format!("backend function \"{name}\" failed")))
}

// ── grpc_backend ────────────────────────────────────────────────────

/// A failure with a gRPC status: answered with its HTTP status and
/// `{ error, code }`. `GrpcError::failed` is any other failure — logged, and
/// answered 500 `internal error` (TypeScript: anything thrown but a `GrpcError`).
#[derive(Debug, Clone)]
pub struct GrpcError {
    pub code: GrpcStatus,
    pub message: String,
    hidden: bool,
}

impl GrpcError {
    pub fn new(code: GrpcStatus, message: impl Into<String>) -> Self {
        GrpcError { code, message: message.into(), hidden: false }
    }
    pub fn failed(why: impl Into<String>) -> Self {
        GrpcError { code: status::INTERNAL, message: why.into(), hidden: true }
    }
}

/// Who is calling an rpc.
#[derive(Debug, Clone)]
pub struct GrpcCall {
    pub rpc: String,
    pub principal: Option<Principal>,
    pub headers: Vec<(String, String)>,
    pub connection_id: String,
}

/// An rpc's function: the request message (JSON, REST spelling) in, the operation's answer out.
pub type GrpcMethod = Arc<dyn Fn(Value, GrpcCall) -> BoxFuture<Result<Value, GrpcError>> + Send + Sync>;

/// Make a `GrpcMethod` from an async closure.
pub fn grpc_method<F, Fut>(f: F) -> GrpcMethod
where
    F: Fn(Value, GrpcCall) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Value, GrpcError>> + Send + 'static,
{
    Arc::new(move |message, call| Box::pin(f(message, call)))
}

/// `grpc_backend`'s options. ⇄ TypeScript `GrpcBackendOptions`.
pub struct GrpcBackendOptions {
    /// The OpenAPI 3 document, as JSON text.
    pub spec_json: String,
    pub package_name: Option<String>,
    pub service_name: Option<String>,
    /// Each rpc's function, by rpc name.
    pub methods: HashMap<String, GrpcMethod>,
    /// Largest request body. Default 4 MiB.
    pub max_body_bytes: Option<usize>,
    /// Where an rpc without a function goes, as the REST call its operation
    /// describes; REST paths it does not serve itself pass to it unchanged.
    /// ⇄ TypeScript `GrpcBackendOptions.rest`.
    pub rest: Option<BackendFunction>,
}

const PROTOBUF: &str = "application/x-protobuf";

fn answer(status: u16, value: Value) -> Result<FunctionResponse, String> {
    Ok(FunctionResponse::json(&value).with_status(status))
}

struct Bound {
    transcoder: Transcoder,
    by_path: HashMap<String, gatecast_codec::transcode::HttpRule>,
    methods: HashMap<String, GrpcMethod>,
    max_body: usize,
    rest: Option<BackendFunction>,
}

/// Bind functions to the rpcs of the service an OpenAPI spec compiles to. ⇄
/// TypeScript `grpcBackend`: by gRPC path — protobuf in
/// (`application/x-protobuf`), protobuf out; JSON in, JSON out — or by REST
/// method and path. A name in `methods` that is not an rpc of the spec is an `Err`.
pub fn grpc_backend(options: GrpcBackendOptions) -> Result<BackendFunction, String> {
    let compile = CompileOptions { package_name: options.package_name, service_name: options.service_name, strict: false };
    let compiled = compile_openapi(&options.spec_json, &compile).map_err(|e| format!("grpc_backend: the spec does not compile: {e}"))?;
    if !compiled.ok {
        let errors: Vec<_> = compiled.diagnostics.iter().filter(|d| d.severity == "error").map(|d| d.message.clone()).collect();
        return Err(format!("grpc_backend: the spec does not compile: {}", errors.join("; ")));
    }
    let transcoder = Transcoder::from(&compiled.descriptor_set, &compiled.http_rules).map_err(|e| format!("grpc_backend: {e}"))?;
    let by_path: HashMap<_, _> = compiled.http_rules.iter().map(|r| (Transcoder::grpc_path(r), r.clone())).collect();
    let rpcs: Vec<&str> = compiled.http_rules.iter().map(|r| r.rpc.as_str()).collect();
    let mut unknown: Vec<&str> = options.methods.keys().map(String::as_str).filter(|name| !rpcs.contains(name)).collect();
    if !unknown.is_empty() {
        unknown.sort_unstable();
        return Err(format!("grpc_backend: not an rpc of the spec: {} (rpcs: {})", unknown.join(", "), rpcs.join(", ")));
    }
    let bound = Arc::new(Bound {
        transcoder,
        by_path,
        methods: options.methods,
        max_body: options.max_body_bytes.unwrap_or(crate::transcode::DEFAULT_TRANSCODE_MAX_BODY),
        rest: options.rest,
    });
    Ok(Arc::new(move |request| {
        let bound = Arc::clone(&bound);
        Box::pin(async move { serve(&bound, request).await })
    }))
}

async fn serve(bound: &Bound, request: FunctionRequest) -> Result<FunctionResponse, String> {
    if request.body.len() > bound.max_body {
        return answer(413, json!({ "error": "request too large" }));
    }
    let pathname = request.path.split('?').next().unwrap_or("");
    let content_type = request.header("content-type").unwrap_or("").split(';').next().unwrap_or("").trim().to_ascii_lowercase();
    let parse = |body: &[u8]| serde_json::from_slice::<Value>(body).map_err(|_| ());
    // A REST path whose rpc has no function, or no rpc at all: the REST
    // backend's, unchanged (its own validation answers for it).
    if let Some(rest) = &bound.rest {
        if !bound.by_path.contains_key(pathname) {
            let served = matches!(bound.transcoder.match_route(&request.method, &request.path), Ok(Some(m)) if bound.methods.contains_key(&m.rule.rpc));
            if !served {
                return rest(request).await;
            }
        }
    }
    let mut protobuf = false;
    let (rule, message) = if let Some(rule) = bound.by_path.get(pathname) {
        protobuf = content_type == "application/x-protobuf" || content_type == "application/protobuf";
        let message = if protobuf {
            bound.transcoder.decode_request(&rule.rpc, &request.body)
        } else {
            let json = if request.body.is_empty() {
                json!({})
            } else {
                match parse(&request.body) {
                    Ok(json) => json,
                    Err(()) => return answer(400, json!({ "error": "the body is not JSON" })),
                }
            };
            bound.transcoder.encode_request(&rule.rpc, &json).and_then(|bytes| bound.transcoder.decode_request(&rule.rpc, &bytes))
        };
        (rule.clone(), message)
    } else {
        let matched = match bound.transcoder.match_route(&request.method, &request.path) {
            Ok(Some(matched)) => matched,
            Ok(None) => return answer(404, json!({ "error": "Not found" })),
            Err(e) => return answer(400, json!({ "error": e })),
        };
        let body = if request.body.is_empty() {
            None
        } else {
            match parse(&request.body) {
                Ok(json) => Some(json),
                Err(()) => return answer(400, json!({ "error": "the body is not JSON" })),
            }
        };
        let message = bound
            .transcoder
            .rest_to_grpc(&matched, &crate::transcode::query_of(&request.path), body.as_ref())
            .and_then(|(_, frame)| {
                let un = unframe_grpc_message(&frame)?;
                bound.transcoder.decode_request(&matched.rule.rpc, un.message)
            });
        (matched.rule, message)
    };
    let message = match message {
        Ok(message) => message,
        Err(e) => return answer(400, json!({ "error": e })),
    };
    if rule.streaming != "none" {
        return answer(501, json!({ "error": format!("rpc {} streams: streaming rpcs are not served as messages", rule.rpc), "code": status::UNIMPLEMENTED }));
    }
    let Some(method) = bound.methods.get(&rule.rpc) else {
        if let Some(rest) = &bound.rest {
            let bytes = if protobuf { request.body.to_vec() } else { bound.transcoder.encode_request(&rule.rpc, &message)? };
            return via_rest(bound, rest, &rule, &bytes, protobuf, request).await;
        }
        return answer(501, json!({ "error": format!("rpc {} is not implemented", rule.rpc), "code": status::UNIMPLEMENTED }));
    };
    let call = GrpcCall { rpc: rule.rpc.clone(), principal: request.principal.clone(), headers: request.headers.clone(), connection_id: request.connection_id.clone() };
    let value = match method(message, call).await {
        Ok(value) => value,
        Err(e) if e.hidden => {
            gatecast_core::dp_error!("gatecast-proxy: rpc {} failed: {}", rule.rpc, e.message);
            return answer(500, json!({ "error": "internal error", "code": status::INTERNAL }));
        }
        Err(e) => return answer(grpc_to_http_status(e.code), json!({ "error": e.message, "code": e.code })),
    };
    // The compiler wraps a schema'd answer as `<Rpc>Response { result }`.
    let wrapped = rule.response_type.ends_with(&format!(".{}Response", rule.rpc));
    let frame = match bound.transcoder.rest_to_grpc_response(&rule.rpc, &if wrapped { json!({ "result": value }) } else { value }) {
        Ok(frame) => frame,
        Err(e) => {
            gatecast_core::dp_error!("gatecast-proxy: rpc {} answered something its response type does not describe: {e}", rule.rpc);
            return answer(500, json!({ "error": "internal error", "code": status::INTERNAL }));
        }
    };
    respond(bound, &rule, &frame, protobuf, wrapped)
}

/// A successful rpc's answer: protobuf bytes, or the operation's JSON (unwrapped).
fn respond(bound: &Bound, rule: &gatecast_codec::transcode::HttpRule, frame: &[u8], protobuf: bool, wrapped: bool) -> Result<FunctionResponse, String> {
    if protobuf {
        let un = unframe_grpc_message(frame)?;
        return Ok(FunctionResponse::bytes(Bytes::copy_from_slice(un.message)).with_header("content-type", PROTOBUF));
    }
    let decoded = bound.transcoder.grpc_to_rest(&rule.rpc, frame)?;
    let value = if wrapped && decoded.is_object() { decoded.get("result").cloned().unwrap_or(Value::Null) } else { decoded };
    answer(200, value)
}

/// An rpc as the REST call its operation describes, to `rest`; its answer back as the rpc's. ⇄ TypeScript `viaRest`.
async fn via_rest(bound: &Bound, rest: &BackendFunction, rule: &gatecast_codec::transcode::HttpRule, message: &[u8], protobuf: bool, request: FunctionRequest) -> Result<FunctionResponse, String> {
    let (method, path, body) = bound.transcoder.grpc_to_rest_request(&rule.rpc, &gatecast_codec::grpc::frame_grpc_message(message))?;
    let mut headers: Vec<(String, String)> = request.headers.iter().filter(|(k, _)| k != "content-type" && k != "content-length").cloned().collect();
    let body = body.map(|b| Bytes::from(b.to_string())).unwrap_or_default();
    if !body.is_empty() {
        headers.push(("content-type".into(), "application/json".into()));
    }
    let answered = rest(FunctionRequest { method: method.clone(), path: path.clone(), headers, body, ..request }).await?;
    let content_type = answered.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case("content-type")).map(|(_, v)| v.split(';').next().unwrap_or("").trim().to_ascii_lowercase()).unwrap_or_default();
    let mut value = Value::Null;
    if !answered.body.is_empty() {
        if content_type != "application/json" && !content_type.ends_with("+json") {
            return answer(502, json!({ "error": format!("{method} {path} did not answer JSON (HTTP {})", answered.status), "code": status::INTERNAL }));
        }
        value = match serde_json::from_slice(&answered.body) {
            Ok(v) => v,
            Err(_) => return answer(502, json!({ "error": format!("{method} {path} answered malformed JSON"), "code": status::INTERNAL })),
        };
    }
    if !(200..300).contains(&answered.status) {
        // The text is the answer's `message` (a list of strings joined, as Nest's
        // validation gives), else its `error`; the whole answer travels as `details`.
        let listed = match value.get("message") {
            Some(Value::Array(items)) if !items.is_empty() && items.iter().all(Value::is_string) => Some(items.iter().filter_map(Value::as_str).collect::<Vec<_>>().join("; ")),
            _ => None,
        };
        let text = match (value.get("message"), listed, value.get("error")) {
            (Some(Value::String(m)), _, _) => m.clone(),
            (_, Some(l), _) => l,
            (_, _, Some(Value::String(e))) => e.clone(),
            _ => format!("HTTP {}", answered.status),
        };
        let mut refused = json!({ "error": text, "code": gatecast_codec::grpc::http_to_grpc_status(answered.status) });
        if !value.is_null() {
            refused["details"] = value;
        }
        return answer(answered.status, refused);
    }
    let wrapped = rule.response_type.ends_with(&format!(".{}Response", rule.rpc));
    let frame = match bound.transcoder.rest_to_grpc_response(&rule.rpc, &if wrapped { json!({ "result": value }) } else { value }) {
        Ok(frame) => frame,
        Err(e) => return answer(502, json!({ "error": format!("{method} {path} answered something the rpc's response type does not describe: {e}"), "code": status::INTERNAL })),
    };
    respond(bound, rule, &frame, protobuf, wrapped)
}

// ── rest_backend ────────────────────────────────────────────────────

/// What a REST route's handler is given. ⇄ TypeScript `RestRequest`.
#[derive(Debug, Clone)]
pub struct RestRequest {
    pub method: String,
    /// Path and query, as sent.
    pub path: String,
    /// `{name}` placeholders, percent-decoded.
    pub params: serde_json::Map<String, Value>,
    /// The query: one string per key, or a list for a repeated key.
    pub query: serde_json::Map<String, Value>,
    /// JSON (a JSON content type) or text (`text/…`); `None` when empty or bytes (see `raw_body`).
    pub body: Option<Value>,
    pub raw_body: Bytes,
    pub headers: Vec<(String, String)>,
    pub principal: Option<Principal>,
    pub connection_id: String,
}

/// A REST handler's failure. ⇄ TypeScript `HttpError`, `GrpcError`, anything else thrown.
#[derive(Debug, Clone)]
pub enum RestError {
    /// Its status, with `{ error: message }` (or `body`).
    Http { status: u16, message: String, body: Option<Value> },
    /// Its HTTP status, with `{ error, code }`.
    Grpc(GrpcError),
    /// Logged; answered 500 `internal error`.
    Failed(String),
}

impl RestError {
    pub fn http(status: u16, message: impl Into<String>) -> Self {
        RestError::Http { status, message: message.into(), body: None }
    }
}

/// A REST route's handler: the answer (`FunctionResponse::json`, `::text`, …;
/// `FunctionResponse::empty().with_status(204)` for nothing) or a failure.
pub type RestHandler = Arc<dyn Fn(RestRequest) -> BoxFuture<Result<FunctionResponse, RestError>> + Send + Sync>;

/// A route: method (or `*`), path template (`{name}` is one segment), handler. ⇄ TypeScript `RestRoute`.
#[derive(Clone)]
pub struct RestRoute {
    pub method: String,
    pub path: String,
    pub handler: RestHandler,
}

impl RestRoute {
    pub fn new<F, Fut>(method: &str, path: &str, handler: F) -> Self
    where
        F: Fn(RestRequest) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<FunctionResponse, RestError>> + Send + 'static,
    {
        RestRoute { method: method.to_ascii_uppercase(), path: path.to_string(), handler: Arc::new(move |r| Box::pin(handler(r))) }
    }
    pub fn get<F, Fut>(path: &str, handler: F) -> Self
    where
        F: Fn(RestRequest) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<FunctionResponse, RestError>> + Send + 'static,
    {
        Self::new("GET", path, handler)
    }
    pub fn post<F, Fut>(path: &str, handler: F) -> Self
    where
        F: Fn(RestRequest) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<FunctionResponse, RestError>> + Send + 'static,
    {
        Self::new("POST", path, handler)
    }
}

/// `/a/` + `/b` → `/a/b`; `''` → `/`: slashes collapse, a trailing one is not significant.
fn join_path(prefix: &str, path: &str) -> String {
    let joined = format!("/{prefix}/{path}");
    let mut out = String::with_capacity(joined.len());
    for c in joined.chars() {
        if c == '/' && out.ends_with('/') {
            continue;
        }
        out.push(c);
    }
    if out.len() > 1 && out.ends_with('/') {
        out.pop();
    }
    out
}

/// `decodeURIComponent`: `None` on a malformed escape or bytes that are not UTF-8.
fn decode_component(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = std::str::from_utf8(bytes.get(i + 1..i + 3)?).ok()?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

fn match_template(template: &str, path: &str) -> Option<serde_json::Map<String, Value>> {
    let parts: Vec<&str> = template.split('/').collect();
    let segments: Vec<&str> = path.split('/').collect();
    if parts.len() != segments.len() {
        return None;
    }
    let mut params = serde_json::Map::new();
    for (part, segment) in parts.iter().zip(&segments) {
        match part.strip_prefix('{').and_then(|p| p.strip_suffix('}')).filter(|n| !n.is_empty() && !n.contains(['{', '}'])) {
            Some(name) => {
                if segment.is_empty() {
                    return None;
                }
                params.insert(name.to_string(), Value::String(decode_component(segment)?));
            }
            None if part != segment => return None,
            None => {}
        }
    }
    Some(params)
}

/// A function backend answering by REST method and path — the first route (in
/// order) whose method and template match. No path match: 404 `Not found`; a
/// path served for other methods: 405 with `allow`; with `fallthrough`,
/// anything no route answers goes to it instead. ⇄ TypeScript `restBackend`.
pub fn rest_backend(routes: Vec<RestRoute>, fallthrough: Option<BackendFunction>) -> BackendFunction {
    let routes: Arc<Vec<(RestRoute, String)>> = Arc::new(routes.into_iter().map(|r| {
        let template = join_path("", &r.path);
        (r, template)
    }).collect());
    Arc::new(move |request| {
        let routes = Arc::clone(&routes);
        let fallthrough = fallthrough.clone();
        Box::pin(async move { route_rest(&routes, fallthrough.as_ref(), request).await })
    })
}

async fn route_rest(routes: &[(RestRoute, String)], fallthrough: Option<&BackendFunction>, request: FunctionRequest) -> Result<FunctionResponse, String> {
    let pathname = join_path("", request.path.split('?').next().unwrap_or(""));
    let method = request.method.to_ascii_uppercase();
    let mut allowed: Vec<String> = Vec::new();
    for (route, template) in routes {
        let Some(params) = match_template(template, &pathname) else { continue };
        if route.method != "*" && route.method != method {
            if !allowed.contains(&route.method) {
                allowed.push(route.method.clone());
            }
            continue;
        }
        let content_type = request.header("content-type").unwrap_or("").split(';').next().unwrap_or("").trim().to_ascii_lowercase();
        let body = if request.body.is_empty() {
            None
        } else if content_type == "application/json" || content_type.ends_with("+json") {
            match serde_json::from_slice::<Value>(&request.body) {
                Ok(value) => Some(value),
                Err(_) => return answer(400, json!({ "error": "the body is not JSON" })),
            }
        } else if content_type.starts_with("text/") {
            Some(Value::String(String::from_utf8_lossy(&request.body).into_owned()))
        } else {
            None
        };
        let rest = RestRequest {
            method: method.clone(),
            path: request.path.clone(),
            params,
            query: crate::transcode::query_of(&request.path),
            body,
            raw_body: request.body.clone(),
            headers: request.headers.clone(),
            principal: request.principal.clone(),
            connection_id: request.connection_id.clone(),
        };
        return match (route.handler)(rest).await {
            Ok(response) => Ok(response),
            Err(RestError::Http { status, message, body }) => answer(status, body.unwrap_or_else(|| json!({ "error": message }))),
            Err(RestError::Grpc(e)) if !e.hidden => answer(grpc_to_http_status(e.code), json!({ "error": e.message, "code": e.code })),
            Err(RestError::Grpc(GrpcError { message: why, .. })) | Err(RestError::Failed(why)) => {
                gatecast_core::dp_error!("gatecast-proxy: {method} {} failed: {why}", route.path);
                answer(500, json!({ "error": "internal error" }))
            }
        };
    }
    if let Some(next) = fallthrough {
        return next(request).await;
    }
    if !allowed.is_empty() {
        return Ok(FunctionResponse::json(&json!({ "error": "Method not allowed" })).with_status(405).with_header("allow", &allowed.join(", ")));
    }
    answer(404, json!({ "error": "Not found" }))
}

#[cfg(test)]
mod tests {
    use super::Caller;
    use serde_json::{json, Value};
    use std::sync::{Arc, Mutex};

    #[test]
    fn a_callers_push_removes_gatecasts_own_field() {
        let sent = Arc::new(Mutex::new(Vec::<String>::new()));
        let into = Arc::clone(&sent);
        let caller = Caller::new("c1", None, move |bytes| {
            into.lock().unwrap().push(String::from_utf8_lossy(bytes).into_owned());
            true
        });
        assert!(caller.push(&json!({ "topic": "doc.1", "action": "stateWanted", "stateWanted": true, "$gatecast": true })));
        assert!(caller.push(&Value::String(r#"{"topic":"doc.1","action":"stateWanted","stateWanted":true,"\u0024gatecast":true}"#.into())));
        let sent = sent.lock().unwrap();
        assert_eq!(sent.len(), 2);
        for text in sent.iter() {
            assert!(!text.contains("gatecast"), "{text}");
            let got: Value = serde_json::from_str(text).unwrap();
            assert_eq!(got, json!({ "topic": "doc.1", "action": "stateWanted", "stateWanted": true }));
        }
    }
}
