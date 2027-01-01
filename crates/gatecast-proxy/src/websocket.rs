//! WebSocket connections: the handshake, the socket loop, and what a client may
//! do over its own socket.
//!
//! `gatecast_core::ws` says what is legal on the wire; this says what to do about it.
//!
//! ## Why this is the transport that matters
//!
//! SSE is one-directional: a client receives, and publishes by POSTing to the
//! control endpoint — which is why the publish gate needed a provenance signal
//! from the socket address. A WebSocket carries both directions on one socket,
//! so a frame **is** attributable: it arrived on a connection the proxy opened
//! and registered. That is the case `authorize_publish` was written for, and
//! until now nothing in the Rust pipeline could exercise it.
//!
//! ⚠ `is_internal` is therefore always FALSE for a frame. A client publishing
//! over its own socket is authorised by *holding the connection*, never by the
//! network it came from — treating a frame as internal would let a client on a
//! trusted surface publish as the platform.
//!
//! ## What is refused rather than approximated
//!
//! - **A `bearer.` subprotocol.** The TypeScript handshake echoes it, which is
//!   how a browser ships a credential (`new WebSocket(...)` cannot set headers).
//!   Echoing it here would tell the client its token was accepted when nothing
//!   verified it — the Rust pipeline has no credential verifier. Refused with
//!   501, so the failure is visible rather than a silent unauthenticated open.
//! - **Request/response (RPC) frames.** They need a backend call and the
//!   in-flight accounting that lives in the JavaScript pipeline; a frame that
//!   is not a pub-sub envelope gets an error naming that, not a dropped message.

use std::sync::Arc;

use bytes::Bytes;
use gatecast_core::connections::Transport;
use gatecast_core::json::Value;
use gatecast_core::ws::{self, Assembler, Decoded, Message, OpCode, ProtocolError, WsLimits};
use http::{HeaderMap, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::upgrade::OnUpgrade;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;

use crate::control::{Admission, ControlPlane, SignalOutcome};
use crate::ProxyBody;


/// Is this request asking to become a WebSocket?
///
/// `Connection` is a comma-separated list of tokens, so a substring test would
/// both miss `keep-alive, Upgrade` and match a header that merely mentions it.
/// Marks a request that arrived as an HTTP/2 extended CONNECT (RFC 8441) and
/// was reshaped into the HTTP/1.1 upgrade form ([`reshape_h2`]): the answer is
/// `200` on the stream, not `101`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct OverHttp2;

/// A WebSocket over HTTP/2 (RFC 8441: `CONNECT` with `:protocol: websocket`)?
pub(crate) fn is_h2_websocket<B>(req: &http::Request<B>) -> bool {
    req.version() == http::Version::HTTP_2
        && req.method() == http::Method::CONNECT
        && req.extensions().get::<hyper::ext::Protocol>().is_some_and(|p| p.as_str().eq_ignore_ascii_case("websocket"))
}

/// Reshape an RFC 8441 request into the HTTP/1.1 upgrade form — `GET` with
/// `Upgrade`, `Connection` and a fresh `Sec-WebSocket-Key` — so routing, the
/// path filter, auth, origin checks and admission are the HTTP/1.1 code,
/// unchanged; [`accept`] answers it with `200`. ⇄ TypeScript's HTTP/2 bridge
/// (`http2.ts` `bridgeWebSocket`).
pub(crate) fn reshape_h2<B>(req: &mut http::Request<B>) {
    *req.method_mut() = http::Method::GET;
    let headers = req.headers_mut();
    headers.insert(http::header::UPGRADE, http::HeaderValue::from_static("websocket"));
    headers.insert(http::header::CONNECTION, http::HeaderValue::from_static("upgrade"));
    headers.insert("sec-websocket-version", http::HeaderValue::from_static("13"));
    let key = gatecast_core::base64::encode(&gatecast_core::messaging::random_bytes::<16>());
    if let Ok(key) = http::HeaderValue::from_str(&key) {
        headers.insert("sec-websocket-key", key);
    }
    req.extensions_mut().insert(OverHttp2);
}

pub(crate) fn wants_websocket(headers: &HeaderMap) -> bool {
    let has_upgrade_token = header(headers, "connection")
        .map(|value| {
            value
                .split(',')
                .any(|token| token.trim().eq_ignore_ascii_case("upgrade"))
        })
        .unwrap_or(false);
    let upgrades_to_websocket = header(headers, "upgrade")
        .map(|value| value.trim().eq_ignore_ascii_case("websocket"))
        .unwrap_or(false);
    has_upgrade_token && upgrades_to_websocket
}

fn header<'h>(headers: &'h HeaderMap, name: &str) -> Option<&'h str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

/// Complete the handshake and take over the connection.
///
/// Returns the 101 the client needs, or the refusal it has earned. The socket
/// is driven by a spawned task, because the response has to be returned before
/// the upgrade can complete.
pub(crate) fn accept(
    parts: &mut http::request::Parts,
    control: Arc<ControlPlane>,
    limits: WsLimits,
    admission: Admission,
    base_url: String,
    graphql: Option<Arc<gatecast_core::graphql::GuardPolicy>>,
    protocols: Option<Vec<String>>,
) -> Response<ProxyBody> {
    // §4.2.1: version 13 is the only version there is. A client asking for
    // another is told which one to ask for rather than merely refused.
    let version = header(&parts.headers, "sec-websocket-version").unwrap_or("");
    if version != "13" {
        let mut response =
            crate::error_response(StatusCode::UPGRADE_REQUIRED, "unsupported websocket version");
        response
            .headers_mut()
            .insert("sec-websocket-version", http::HeaderValue::from_static("13"));
        return response;
    }

    let Some(key) = header(&parts.headers, "sec-websocket-key") else {
        return crate::error_response(StatusCode::BAD_REQUEST, "missing Sec-WebSocket-Key");
    };
    if !ws::is_valid_key(key) {
        // The handshake exists to prove the peer meant to speak WebSocket; a
        // key that was never 16 random bytes is evidence something else was
        // talked into sending this request.
        return crate::error_response(StatusCode::BAD_REQUEST, "malformed Sec-WebSocket-Key");
    }
    let accept_key = ws::accept_key(key);
    let over_h2 = parts.extensions.get::<OverHttp2>().is_some();

    // A browser cannot set headers on `new WebSocket(...)`, so its token
    // travels as a `bearer.` subprotocol beside the protocol it speaks; the
    // token was verified by admission (the route's auth). A client offering
    // subprotocols must get one of them back, and gets the typed one.
    // Every `Sec-WebSocket-Protocol` line, as Node joins repeated ones.
    let offered: Vec<&str> = parts
        .headers
        .get_all("sec-websocket-protocol")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|value| value.split(',').map(str::trim).filter(|p| !p.is_empty()))
        .collect();
    // Explicit protocols only (docs/TYPED-STREAMS.md): the typed protocol the
    // client offered and the route serves is echoed — never the credential
    // beside it, which admission has already read. None: refused, naming what
    // the route serves. ⇄ TypeScript `handleUpgrade`.
    let Some(protocol) = gatecast_core::messaging::agreed_protocol(&offered, graphql.is_some(), protocols.as_deref()) else {
        gatecast_core::dp_debug!("[ws] refused: no WebSocket subprotocol this route serves was offered");
        let served: Vec<Value> = gatecast_core::messaging::served_protocols(graphql.is_some(), protocols.as_deref())
            .into_iter()
            .map(|p| Value::String(p.into()))
            .collect();
        let mut body = gatecast_core::json::Map::new();
        body.insert("error".into(), Value::String("Offer a WebSocket subprotocol this route serves".into()));
        body.insert("protocols".into(), Value::Array(served));
        return Response::builder()
            .status(StatusCode::BAD_REQUEST)
            .header(http::header::CONTENT_TYPE, "application/json")
            .body(Full::new(Bytes::from(Value::Object(body).to_string())).map_err(|never| match never {}).boxed())
            .expect("refusal builds");
    };
    let graphql = graphql.filter(|_| protocol == gatecast_core::graphql_ws::SUBPROTOCOL);
    // Where a query or mutation goes: the guard's path, or this socket's own.
    let graphql_path = graphql.as_ref().map(|p| p.path.clone().unwrap_or_else(|| parts.uri.path().to_string()));
    let agreed = Some(protocol.to_string());

    let Some(on_upgrade) = parts.extensions.remove::<OnUpgrade>() else {
        // HTTP/2 carries no Upgrade mechanism, and a server not built with
        // upgrades never populates this.
        return crate::error_response(
            StatusCode::BAD_REQUEST,
            "this connection cannot be upgraded",
        );
    };

    tokio::spawn(async move {
        let upgraded = match on_upgrade.await {
            Ok(upgraded) => upgraded,
            Err(err) => {
                gatecast_core::dp_error!("gatecast-proxy: websocket upgrade failed: {err}");
                return;
            }
        };

        // ⚠ Registered only once the socket exists. Opening at handshake time
        // would leave a window where the registry names a connection nothing
        // can reach, and a callback authorised in that window would be reported
        // as delivered.
        let id = gatecast_core::messaging::random_connection_id();
        let callback_base = admission.callback_base.clone();
        let rx = control.open_admitted(id.clone(), Transport::WebSocket, admission);
        let _span = crate::telemetry::connection_span("ws", &id);
        if let Some(policy) = graphql {
            gatecast_core::dp_debug!("[ws] graphql-transport-ws connectionId={id}");
            control.connected(&id);
            let path = graphql_path.unwrap_or_else(|| "/".into());
            serve_graphql(TokioIo::new(upgraded), &id, &control, rx, limits, &policy, &path).await;
            control.close(&id);
            return;
        }
        gatecast_core::dp_debug!("[ws] established connectionId={id}");
        control.deliver_hello(&id, connection_details(&control, &id, &callback_base, &base_url).as_bytes());
        control.connected(&id);

        run(TokioIo::new(upgraded), &id, &control, rx, limits, protocol == gatecast_core::messaging::GATECAST_BINARY).await;
        gatecast_core::dp_debug!("[ws] closed connectionId={id}");
        control.close(&id);
    });

    // RFC 8441: over HTTP/2 the WebSocket opens with 200 on the stream, and no
    // connection-level headers.
    let mut response = if over_h2 {
        Response::builder().status(StatusCode::OK)
    } else {
        Response::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header("connection", "Upgrade")
            .header("upgrade", "websocket")
            .header("sec-websocket-accept", accept_key)
    };
    if let Some(protocol) = agreed {
        response = response.header("sec-websocket-protocol", protocol);
    }
    response
        .body(Full::new(Bytes::new()).map_err(|never| match never {}).boxed())
        .expect("101 response builds")
}

/// `{connectionId, callbackUrl, messageUrl, frames: 1}` — the first message on every
/// connection, with ABSOLUTE URLs as TypeScript sends (`base_url` is the
/// request's `scheme://host`). Built through the JSON writer. The message URL
/// is kept too: frames kept by reference are fetched there.
pub(crate) fn connection_details(control: &ControlPlane, id: &str, callback_base: &str, base_url: &str) -> String {
    let message_url = control.message_url(base_url, id);
    control.set_message_url(id, &message_url);
    // `frames`: this gateway marks its own frames (docs/LEADERSHIP.md "Only the gateway's frames").
    gatecast_core::frames::greeting_frame(id, &control.callback_url(callback_base, id), &message_url)
}

/// A query or mutation's answer arrives as an RPC frame under this ref.
const GRAPHQL_OPERATION_REF: &str = "graphql:";

/// An RPC frame answering a query or mutation (`{_ref, response}` or
/// `{_ref, error}`), as the session's `executed` or `failed`. ⇄ TypeScript
/// `serveGraphqlWs`'s `deliver` and `execute`.
fn operation_answer(session: &mut gatecast_core::graphql_ws::Session, frame: &gatecast_core::json::Map) -> Vec<gatecast_core::graphql_ws::Action> {
    let Some(Value::String(reference)) = frame.get("_ref") else { return Vec::new() };
    let op = &reference[GRAPHQL_OPERATION_REF.len()..];
    let number = |v: Option<&Value>| match v {
        Some(Value::Number(n)) => n.parse::<f64>().ok().map(|n| n as u16),
        _ => None,
    };
    if let Some(Value::Object(error)) = frame.get("error") {
        let status = number(error.get("status")).unwrap_or(502);
        return match status {
            429 => {
                let message = match error.get("message") {
                    Some(Value::String(m)) => m.clone(),
                    _ => "too many requests in flight on this connection".into(),
                };
                session.failed(op, &message, "TOO_MANY_REQUESTS")
            }
            504 => session.failed(op, "the backend did not answer in time", "BACKEND_ERROR"),
            _ => session.failed(op, "the backend could not be reached", "BACKEND_ERROR"),
        };
    }
    let Some(Value::Object(response)) = frame.get("response") else { return Vec::new() };
    let status = number(response.get("status")).unwrap_or(502);
    // A JSON body arrives as a value; another JSON type — GraphQL over HTTP's
    // `application/graphql-response+json` — as base64.
    let text = match response.get("body") {
        Some(Value::Object(o)) => match (o.get("contentType"), o.get("data")) {
            (Some(Value::String(ct)), Some(Value::String(data))) => {
                let ct = ct.to_ascii_lowercase();
                if ct.contains("/json") || ct.contains("+json") {
                    use base64::Engine;
                    base64::engine::general_purpose::STANDARD.decode(data).ok().and_then(|b| String::from_utf8(b).ok())
                } else {
                    None
                }
            }
            _ => Some(Value::Object(o.clone()).to_string()),
        },
        Some(other @ Value::Array(_)) => Some(other.to_string()),
        _ => None,
    };
    session.executed(op, status, text.as_deref())
}

/// How long a GraphQL client has to send `connection_init`.
const GRAPHQL_INIT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

/// A connection speaking `graphql-transport-ws` (`gatecast_core::graphql_ws`):
/// the session decides; this carries its actions out. Subscribing goes through
/// the control plane's own subscribe — and its topic authorization — as a
/// gatecast `subscribe` frame does; deliveries and revocations reach the
/// session, not the client. Frames are handled in order, inline: a subscribe
/// awaits its authorization. ⇄ TypeScript `ws.ts` `serveGraphqlWs`.
async fn serve_graphql<S>(
    mut io: S,
    id: &str,
    control: &Arc<ControlPlane>,
    mut rx: mpsc::UnboundedReceiver<Bytes>,
    limits: WsLimits,
    policy: &gatecast_core::graphql::GuardPolicy,
    path: &str,
) where
    S: AsyncRead + AsyncWrite + Unpin,
{
    use gatecast_core::graphql_ws::{Action, Session};
    let mut session = Session::new();
    let mut assembler = Assembler::new(limits);
    let mut pending = Vec::new();
    let mut chunk = vec![0u8; 8192];
    let init_deadline = tokio::time::sleep(GRAPHQL_INIT_TIMEOUT);
    tokio::pin!(init_deadline);
    let mut init_fired = false;

    // Carries actions out; `false` once the connection is to end.
    async fn act<S: AsyncWrite + Unpin>(
        actions: Vec<Action>,
        session: &mut Session,
        io: &mut S,
        control: &Arc<ControlPlane>,
        id: &str,
        policy: &gatecast_core::graphql::GuardPolicy,
        path: &str,
    ) -> bool {
        let mut queue: std::collections::VecDeque<Action> = actions.into();
        while let Some(action) = queue.pop_front() {
            match action {
                Action::Send(text) => {
                    if io.write_all(&ws::encode_frame(OpCode::Text, text.as_bytes())).await.is_err() {
                        return false;
                    }
                }
                Action::Close(code, reason) => {
                    let _ = io.write_all(&ws::close_frame(code, &reason)).await;
                    return false;
                }
                Action::Subscribe { id: sub, topic } => {
                    // `require_auth`: a caller the route admitted anonymously is refused.
                    if policy.require_auth.iter().any(|k| k == "subscription") && control.principal_of(id).is_none() {
                        queue.extend(session.subscribed(&sub, false));
                        continue;
                    }
                    let reply = control.subscribe_action_since(id, &topic, None, None).await;
                    let allowed = gatecast_core::json::parse(&reply)
                        .and_then(|v| v.as_object().and_then(|o| o.get("action").cloned()))
                        == Some(Value::String("subscribed".into()));
                    queue.extend(session.subscribed(&sub, allowed));
                }
                Action::Unsubscribe(topic) => {
                    control.unsubscribe_action(id, &topic, None).await;
                }
                // A query or mutation: POSTed to the route's backend as an RPC
                // request — the path a client's `request` takes, so the
                // caller's identity, the in-flight cap and the timeout apply.
                // Spawned: it never holds up the frames after it. Its answer
                // comes back on this connection under `graphql:<id>`.
                Action::Execute { id: op, kind, body } => {
                    if policy.require_auth.iter().any(|k| k == &kind) && control.principal_of(id).is_none() {
                        queue.extend(session.failed(&op, "this operation needs a signed-in caller", "UNAUTHENTICATED"));
                        continue;
                    }
                    let reference = format!("{GRAPHQL_OPERATION_REF}{op}");
                    let envelope = format!(
                        r#"{{"_ref":{},"request":{{"method":"POST","path":{},"headers":{{"accept":"application/json"}},"body":{body}}}}}"#,
                        Value::String(reference.clone()).to_string(),
                        Value::String(path.to_string()).to_string(),
                    );
                    let control = Arc::clone(control);
                    let id = id.to_string();
                    tokio::spawn(async move {
                        let outbound = crate::client_message::Outbound {
                            body: Bytes::from(envelope),
                            headers: vec![("content-type".into(), "application/json".into())],
                            method: None,
                            path: None,
                            backend: None,
                        };
                        if let Err((status, why)) = crate::client_message::forward(&control, &id, outbound, true).await {
                            control.push(&id, gatecast_core::rpc::error_frame(&reference, status, &why).as_bytes());
                        }
                    });
                }
            }
        }
        true
    }

    loop {
        let actions = tokio::select! {
            _ = &mut init_deadline, if !init_fired => {
                init_fired = true;
                session.timeout()
            }
            outgoing = rx.recv() => {
                let Some(frame) = outgoing else { break };
                // What gatecast pushes: a published message (`{topic, data,
                // id?}`) or a revocation (`{topic, action: "revoked"}`).
                let parsed = std::str::from_utf8(&frame).ok().and_then(gatecast_core::json::parse);
                match parsed.as_ref().and_then(Value::as_object) {
                    Some(m) => match (m.get("topic"), m.get("action"), m.get("data")) {
                        // Only gatecast's own revocation: a published message cannot carry the field.
                        (Some(Value::String(topic)), Some(Value::String(a)), _) if a == "revoked" && m.get(gatecast_core::frames::GATECAST_FRAME) == Some(&Value::Bool(true)) => session.revoked(topic),
                        _ if matches!(m.get("_ref"), Some(Value::String(r)) if r.starts_with(GRAPHQL_OPERATION_REF)) => operation_answer(&mut session, m),
                        (Some(Value::String(topic)), None, Some(data)) => session.publish(topic, &data.to_string()),
                        _ => Vec::new(),
                    },
                    None => Vec::new(),
                }
            }
            read = io.read(&mut chunk) => {
                let count = match read {
                    Ok(0) | Err(_) => break,
                    Ok(count) => count,
                };
                pending.extend_from_slice(&chunk[..count]);
                let mut actions = Vec::new();
                loop {
                    let (frame, consumed) = match ws::decode_frame(&pending, &limits) {
                        Decoded::Frame { frame, consumed } => (frame, consumed),
                        Decoded::Incomplete => break,
                        Decoded::Error(err) => {
                            let _ = io.write_all(&ws::close_frame(err.close_code(), &err.to_string())).await;
                            let _ = io.shutdown().await;
                            return;
                        }
                    };
                    pending.drain(..consumed);
                    let message = match assembler.accept(frame) {
                        Ok(Some(message)) => message,
                        Ok(None) => continue,
                        Err(err) => {
                            let _ = io.write_all(&ws::close_frame(err.close_code(), &err.to_string())).await;
                            let _ = io.shutdown().await;
                            return;
                        }
                    };
                    match message {
                        Message::Ping(payload) => {
                            let _ = io.write_all(&ws::encode_frame(OpCode::Pong, &payload)).await;
                        }
                        Message::Pong(_) => {}
                        Message::Close { code, .. } => {
                            let _ = io.write_all(&ws::close_frame(code.unwrap_or(1000), "")).await;
                            let _ = io.shutdown().await;
                            return;
                        }
                        Message::Text(text) => actions.extend(session.frame(&text, policy)),
                        // The protocol is text; a binary frame is not one of its messages.
                        Message::Binary(_) => actions.push(Action::Close(4400, "Invalid message received".into())),
                    }
                }
                if pending.len() > limits.max_frame + 14 {
                    let _ = io.write_all(&ws::close_frame(ProtocolError::FrameTooLarge.close_code(), "frame too large")).await;
                    break;
                }
                actions
            }
        };
        if !act(actions, &mut session, &mut io, control, id, policy, path).await {
            break;
        }
    }
    let _ = io.shutdown().await;
}

/// Drive one socket until either end stops.
///
/// Reads and writes share one task rather than splitting the socket: the two
/// directions both need the writer (a ping is answered from the read path), and
/// one task means no lock between them. `select!` is safe here because both
/// `read` and `recv` are cancel-safe.
async fn run<S>(
    mut io: S,
    id: &str,
    control: &Arc<ControlPlane>,
    mut rx: mpsc::UnboundedReceiver<Bytes>,
    limits: WsLimits,
    binary: bool,
) where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut assembler = Assembler::new(limits);
    let mut pending = Vec::new();
    let mut chunk = vec![0u8; 8192];
    // The connection details go first, as they are; every frame after them
    // may go by reference (docs/BY-REFERENCE.md).
    let mut greeted = false;

    loop {
        tokio::select! {
            outgoing = rx.recv() => {
                let Some(message) = outgoing else { break };
                let message = if greeted { control.egress(id, message) } else { greeted = true; message };
                // `gatecast.binary.v1`: every frame the gateway sends becomes a
                // binary frame (header, then any payload). ⇄ TypeScript `push`.
                let frame = if binary {
                    let parsed = std::str::from_utf8(&message).ok().and_then(gatecast_core::json::parse);
                    let object = match parsed {
                        Some(Value::Object(object)) => object,
                        other => {
                            let mut wrapped = gatecast_core::json::Map::new();
                            wrapped.insert("data".into(), other.unwrap_or_else(|| Value::String(String::from_utf8_lossy(&message).into_owned())));
                            wrapped
                        }
                    };
                    ws::encode_frame(OpCode::Binary, &gatecast_core::binary_frame::message_to_binary(&object))
                } else {
                    ws::encode_frame(OpCode::Text, &message)
                };
                if io.write_all(&frame).await.is_err() {
                    break;
                }
            }
            read = io.read(&mut chunk) => {
                let count = match read {
                    Ok(0) | Err(_) => break, // the peer hung up
                    Ok(count) => count,
                };
                pending.extend_from_slice(&chunk[..count]);
                match drain(&mut pending, &mut assembler, &mut io, control, id, &limits, binary).await {
                    Ok(true) => {}
                    Ok(false) => break,
                    Err(err) => {
                        gatecast_core::dp_debug!("[ws] protocol error, closing: {err}");
                        // Say why before going. A client that gets a bare TCP
                        // close cannot tell a protocol violation from a crash.
                        let _ = io
                            .write_all(&ws::close_frame(err.close_code(), &err.to_string()))
                            .await;
                        break;
                    }
                }
            }
        }
    }

    let _ = io.shutdown().await;
}

/// Consume every complete frame in `pending`. `Ok(false)` means close cleanly.
async fn drain<S>(
    pending: &mut Vec<u8>,
    assembler: &mut Assembler,
    io: &mut S,
    control: &Arc<ControlPlane>,
    id: &str,
    limits: &WsLimits,
    binary: bool,
) -> Result<bool, ProtocolError>
where
    S: AsyncWrite + Unpin,
{
    loop {
        let (frame, consumed) = match ws::decode_frame(pending, limits) {
            Decoded::Frame { frame, consumed } => (frame, consumed),
            Decoded::Incomplete => break,
            Decoded::Error(err) => return Err(err),
        };
        pending.drain(..consumed);

        let Some(message) = assembler.accept(frame)? else { continue };
        match message {
            Message::Ping(payload) => {
                if io.write_all(&ws::encode_frame(OpCode::Pong, &payload)).await.is_err() {
                    return Ok(false);
                }
            }
            Message::Pong(_) => {}
            Message::Close { code, .. } => {
                // The closing handshake: echo the peer's code so it knows the
                // close was seen rather than raced with a reset.
                let _ = io.write_all(&ws::close_frame(code.unwrap_or(1000), "")).await;
                return Ok(false);
            }
            // ⚠ Each frame is handled on its OWN task and answered through the
            // connection's channel. Handling inline would hold this loop — and
            // every message queued for this client — for as long as the
            // route's authorizer takes to answer, which is a network call.
            // TypeScript's per-message handlers run concurrently the same way.
            // The protocol decides what a frame is — never its contents.
            // `gatecast.binary.v1`: binary frames, a JSON header then the
            // payload, made into the same message (a payload as `dataBase64`,
            // an RPC body as `bodyBase64`); one with neither `topic` nor
            // `_ref` goes to the backend as raw bytes. ⇄ TypeScript `ws.ts`.
            Message::Text(_) if binary => {
                let _ = io.write_all(&ws::close_frame(1003, "gatecast.binary.v1 carries binary frames")).await;
                return Ok(false);
            }
            Message::Binary(bytes) if binary => match binary_inbound(&bytes) {
                Ok(Inbound::Message(message)) => {
                    gatecast_core::dp_debug!("[ws] message received connectionId={id} bytes={}", bytes.len());
                    spawn_frame(control, id, message.into_bytes())
                }
                Ok(Inbound::Bare { body, content_type }) => {
                    gatecast_core::dp_debug!("[ws] message received connectionId={id} bytes={}", bytes.len());
                    spawn_bare(control, id, body, content_type)
                }
                Err(why) => {
                    let reason: String = format!("Invalid message: {why}").chars().take(120).collect();
                    let _ = io.write_all(&ws::close_frame(4400, &reason)).await;
                    return Ok(false);
                }
            },
            // `gatecast.json.v1`: JSON objects in text frames, nothing else —
            // never guessed at. ⇄ TypeScript `ws.ts`.
            Message::Text(text) => {
                if !matches!(gatecast_core::json::parse(&text), Some(Value::Object(_))) {
                    let _ = io.write_all(&ws::close_frame(4400, "Invalid message: not a JSON object")).await;
                    return Ok(false);
                }
                gatecast_core::dp_debug!("[ws] message received connectionId={id} bytes={}", text.len());
                spawn_frame(control, id, text.into_bytes())
            }
            Message::Binary(_) => {
                let _ = io.write_all(&ws::close_frame(1003, "gatecast.json.v1 carries text frames")).await;
                return Ok(false);
            }
        }
    }

    // A frame under the cap needs at most its payload plus a 14-byte header, so
    // anything beyond that is a peer dribbling a frame it will never finish.
    if pending.len() > limits.max_frame + 14 {
        return Err(ProtocolError::FrameTooLarge);
    }
    Ok(true)
}

/// What a `gatecast.binary.v1` frame becomes: a message the gateway handles
/// as JSON, or raw bytes for the backend.
enum Inbound {
    Message(String),
    Bare { body: Vec<u8>, content_type: String },
}

fn binary_inbound(frame: &[u8]) -> Result<Inbound, String> {
    use gatecast_core::binary_frame::{binary_to_message, decode_binary_frame};
    let (header, payload) = decode_binary_frame(frame).map_err(str::to_string)?;
    let content_type = match header.get("contentType") {
        Some(Value::String(ct)) => ct.clone(),
        _ => "application/octet-stream".to_string(),
    };
    if let (Some(Value::String(_)), Some(Value::Object(request))) = (header.get("_ref"), header.get("request")) {
        let mut request = request.clone();
        if !payload.is_empty() {
            request.insert("bodyBase64".into(), Value::String(gatecast_core::base64::encode(payload)));
            let mut headers = match request.get("headers") {
                Some(Value::Object(h)) => h.clone(),
                _ => gatecast_core::json::Map::new(),
            };
            headers.insert("content-type".into(), Value::String(content_type));
            request.insert("headers".into(), Value::Object(headers));
        }
        let mut message = header.clone();
        message.insert("request".into(), Value::Object(request));
        return Ok(Inbound::Message(gatecast_core::json::stringify_js(&Value::Object(message))));
    }
    let message = binary_to_message(&header, payload)?;
    if matches!(header.get("topic"), Some(Value::String(_))) {
        return Ok(Inbound::Message(gatecast_core::json::stringify_js(&Value::Object(message))));
    }
    Ok(Inbound::Bare { body: payload.to_vec(), content_type })
}

/// Raw bytes for the backend (a binary frame naming no topic and no `_ref`):
/// never read as pub-sub or RPC, whatever they contain.
fn spawn_bare(control: &Arc<ControlPlane>, id: &str, body: Vec<u8>, content_type: String) {
    let control = Arc::clone(control);
    let id = id.to_string();
    tokio::spawn(async move {
        if let Some(refused) = control.limited(&id, gatecast_core::rate_limit::Counted::Messages, "", None).await {
            control.push(&id, refused.as_bytes());
            return;
        }
        let (outbound, _) = on_message(&control, &id, Bytes::from(body), vec![("content-type".into(), content_type)]).await;
        if let Err((_, why)) = crate::client_message::forward(&control, &id, outbound, false).await {
            gatecast_core::dp_error!("gatecast-proxy: WS message handling error on {id}: {why}");
            control.push(&id, br#"{"error":"Internal proxy error"}"#);
        }
    });
}

fn spawn_frame(control: &Arc<ControlPlane>, id: &str, frame: Vec<u8>) {
    let control = Arc::clone(control);
    let id = id.to_string();
    tokio::spawn(async move {
        if let Some(reply) = handle_frame(&control, &id, &frame).await {
            control.push(&id, reply.as_bytes());
        }
    });
}

/// Act on one application message. `None` means nothing to reply.
///
/// ⚠ The connection id comes from the socket, never from the frame. A frame
/// cannot claim to be a different connection the way a POST to the message
/// endpoint can — which is the whole reason this transport can publish at all.
pub(crate) async fn handle_frame(control: &Arc<ControlPlane>, id: &str, raw: &[u8]) -> Option<String> {
    crate::telemetry::instruments().messages_received.add(1, &[opentelemetry::KeyValue::new("transport", "ws")]);
    crate::telemetry::record_bytes("in", "ws", Some(raw.len() as u64));
    // `limits.rate` on messages: every client frame counts, before anything acts on it.
    if let Some(refused) = control.limited(id, gatecast_core::rate_limit::Counted::Messages, "", None).await {
        return Some(refused);
    }
    // TypeScript's order: `onMessage`, then pub-sub, then RPC or a bare forward.
    let (outbound, _) = on_message(control, id, Bytes::copy_from_slice(raw), vec![("content-type".into(), "application/json".into())]).await;
    if let Some(reply) = try_pubsub(control, id, &outbound.body).await {
        return Some(reply);
    }
    match crate::client_message::forward(control, id, outbound, true).await {
        Ok(()) => None,
        Err((_, why)) => {
            gatecast_core::dp_error!("gatecast-proxy: WS message handling error on {id}: {why}");
            crate::telemetry::instruments().errors.add(1, &[opentelemetry::KeyValue::new("source", "ws")]);
            Some(r#"{"error":"Internal proxy error"}"#.to_string())
        }
    }
}

/// The route's `on_message`, applied: the message as it will be handled, and
/// the connection it names when the hook redirected it (honoured by the SSE
/// message endpoint only — a socket's connection is already known).
pub(crate) async fn on_message(
    control: &Arc<ControlPlane>,
    id: &str,
    body: Bytes,
    headers: Vec<(String, String)>,
) -> (crate::client_message::Outbound, Option<String>) {
    let mut outbound = crate::client_message::Outbound { body, headers, ..Default::default() };
    let handler = control.message_route(id).and_then(|r| r.handler);
    let Some(handler) = handler else { return (outbound, None) };
    let ctx = crate::handler::ClientMessageContext { connection_id: id.to_string(), body: outbound.body.clone(), headers: outbound.headers.clone() };
    let Some(changes) = handler.on_message(&ctx).await else { return (outbound, None) };
    if let Some(body) = changes.body {
        outbound.body = body;
    }
    if let Some(headers) = changes.headers {
        outbound.headers = headers;
    }
    outbound.backend = changes.backend;
    outbound.path = changes.path;
    outbound.method = changes.method;
    (outbound, changes.connection_id)
}

/// A pub-sub action (or a credential refresh), handled — or `None` when the
/// message is not one: not JSON, not an object, no `topic`.
pub(crate) async fn try_pubsub(control: &Arc<ControlPlane>, id: &str, raw: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(raw).ok()?;
    let parsed = gatecast_core::json::parse(text);
    let object = parsed.as_ref().and_then(Value::as_object)?;
    // ⚠ BEFORE the topic check, as in `tryHandlePubSub`: a credential refresh
    // has no topic, and one that carried a topic used to fall through to the
    // publish fallback — fanning the TOKEN out to every subscriber.
    if object.get("action") == Some(&Value::String("auth".into())) {
        let reference = match object.get("_ref") {
            Some(Value::String(reference)) => Some(reference.as_str()),
            _ => None,
        };
        return Some(control.reauthenticate(id, object.get("token"), reference).await);
    }
    // No `topic`: not pub-sub — it goes to the backend.
    let Some(Value::String(topic)) = object.get("topic") else {
        return None;
    };
    let action = match object.get("action") {
        Some(Value::String(action)) => Some(action.as_str()),
        _ => None,
    };
    let reference = match object.get("_ref") {
        Some(Value::String(reference)) => Some(reference.as_str()),
        _ => None,
    };

    Some(match action {
        Some("subscribe") => {
            control.subscribe_action_resume(id, topic, reference, object.get("since")).await
        }
        Some("unsubscribe") => control.unsubscribe_action(id, topic, reference).await,
        // ⚠ Before the publish fallback: a signal treated as a publish would
        // fan its SDP — IP addresses — out to every subscriber of the topic.
        Some("signal") => signal_reply(control, id, topic, reference, object.get("to"), object.get("data")).await,
        // The leader-held topic state, only on a topic with one: elsewhere
        // `action: "state"` stays an ordinary publish, as before.
        Some("state") => match control.state_action(id, topic, reference, object).await {
            Some(reply) => reply,
            None => control.publish_action(id, topic, reference, object).await,
        },
        // A member's presence data, only on a topic with presence: elsewhere
        // `action: "presence"` stays an ordinary publish.
        Some("presence") => match control.presence_action(id, topic, reference, object).await {
            Some(reply) => reply,
            None => control.publish_action(id, topic, reference, object).await,
        },
        // Anything else is a publish, matching `tryHandlePubSub`.
        _ => control.publish_action(id, topic, reference, object).await,
    })
}


async fn signal_reply(
    control: &ControlPlane,
    id: &str,
    topic: &str,
    reference: Option<&str>,
    to: Option<&Value>,
    data: Option<&Value>,
) -> String {
    let number = |n: usize| Value::Number(n.to_string());
    match control.signal(id, topic, to, data).await {
        SignalOutcome::Joined { connection_id, writer, recipients } => {
            let mesh = control.peer_mesh().expect("joined implies a mesh");
            let mut fields = gatecast_core::json::Map::new();
            fields.insert("connectionId".to_string(), Value::String(connection_id));
            fields.insert("writer".to_string(), Value::Bool(writer));
            fields.insert("iceServers".to_string(), mesh.ice_servers.clone());
            fields.insert("candidates".to_string(), Value::String(mesh.candidates.clone()));
            fields.insert("recipients".to_string(), number(recipients));
            envelope(topic, "signaled", reference, Some(Value::Object(fields)))
        }
        SignalOutcome::Sent { recipients } => {
            let mut fields = gatecast_core::json::Map::new();
            fields.insert("recipients".to_string(), number(recipients));
            envelope(topic, "signaled", reference, Some(Value::Object(fields)))
        }
        SignalOutcome::Left => envelope(topic, "signaled", reference, None),
        SignalOutcome::Refused(reason, retry_after_ms) => {
            let mut fields = gatecast_core::json::Map::new();
            fields.insert("topic".to_string(), Value::String(topic.to_string()));
            fields.insert("action".to_string(), Value::String("error".into()));
            if let Some(reference) = reference {
                fields.insert("_ref".to_string(), Value::String(reference.to_string()));
            }
            fields.insert("data".to_string(), Value::String(reason.into()));
            if let Some(retry) = retry_after_ms {
                fields.insert("retryAfterMs".to_string(), number(retry as usize));
            }
            Value::Object(fields).to_string()
        }
    }
}


/// Build a reply envelope through the JSON writer rather than `format!`.
///
/// The topic is whatever the client sent, so interpolating it into a string
/// would let a quote in a topic name forge the rest of the frame.
fn envelope(topic: &str, action: &str, reference: Option<&str>, data: Option<Value>) -> String {
    let mut fields = gatecast_core::json::Map::new();
    fields.insert("topic".to_string(), Value::String(topic.to_string()));
    fields.insert("action".to_string(), Value::String(action.to_string()));
    if let Some(reference) = reference {
        fields.insert("_ref".to_string(), Value::String(reference.to_string()));
    }
    if let Some(data) = data {
        fields.insert("data".to_string(), data);
    }
    Value::Object(fields).to_string()
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;

    fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for (name, value) in pairs {
            headers.insert(
                http::header::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                http::HeaderValue::from_str(value).unwrap(),
            );
        }
        headers
    }

    #[test]
    fn an_upgrade_needs_BOTH_headers() {
        assert!(wants_websocket(&headers(&[
            ("connection", "Upgrade"),
            ("upgrade", "websocket")
        ])));
        // A plain request that merely keeps the connection alive is not an
        // upgrade, however it is spelled.
        assert!(!wants_websocket(&headers(&[
            ("connection", "keep-alive"),
            ("upgrade", "websocket")
        ])));
        assert!(!wants_websocket(&headers(&[("connection", "Upgrade")])));
        assert!(!wants_websocket(&headers(&[
            ("connection", "Upgrade"),
            ("upgrade", "h2c")
        ])));
        assert!(!wants_websocket(&HeaderMap::new()));
    }

    #[test]
    fn the_upgrade_token_is_found_in_a_LIST_and_ignoring_case() {
        // Browsers and proxies both send `keep-alive, Upgrade`.
        assert!(wants_websocket(&headers(&[
            ("connection", "keep-alive, Upgrade"),
            ("upgrade", "WebSocket")
        ])));
        assert!(wants_websocket(&headers(&[
            ("connection", "upgrade"),
            ("upgrade", "websocket")
        ])));
        // ...but a token that merely CONTAINS it is not that token.
        assert!(!wants_websocket(&headers(&[
            ("connection", "no-upgrades"),
            ("upgrade", "websocket")
        ])));
    }

    #[tokio::test]
    async fn a_frame_from_a_connection_that_is_GONE_cannot_publish() {
        // ⚠ The provenance property, which no integration test can stage: a
        // frame is authorised by holding the connection, never by the network.
        // Were `is_internal` true here, a frame arriving after the connection
        // closed would publish as the platform.
        let control = Arc::new(ControlPlane::new(*b"secret", "/_proxy"));
        let reply = handle_frame(&control, "never-opened", br#"{"topic":"room"}"#).await.unwrap();
        assert!(reply.contains(r#""action":"error""#), "got {reply}");
        assert!(!reply.contains("published"));
    }

    #[tokio::test]
    async fn subscribing_an_unknown_connection_is_an_error_not_a_silent_success() {
        // An index row with no connection behind it is a message delivered to
        // nobody, counted as delivered.
        let control = Arc::new(ControlPlane::new(*b"secret", "/_proxy"));
        let reply =
            handle_frame(&control, "never-opened", br#"{"topic":"r","action":"subscribe"}"#).await
                .unwrap();
        assert!(reply.contains(r#""action":"error""#), "got {reply}");
    }

    #[tokio::test]
    async fn a_SIGNAL_frame_is_routed_to_the_mesh_never_published() {
        // ⚠ Before this branch existed, `signal` fell through to the publish
        // fallback and its SDP reached every subscriber of the topic.
        let control = Arc::new(ControlPlane::new(*b"secret", "/_proxy"));
        let _a = control.open("a".into(), "messages", gatecast_core::connections::Transport::WebSocket);
        let mut b = control.open("b".into(), "messages", gatecast_core::connections::Transport::WebSocket);
        control.subscribe("a", "doc.1");
        control.subscribe("b", "doc.1");
        let reply = handle_frame(&control, "a", br#"{"topic":"doc.1","action":"signal","data":{"type":"offer","sdp":"v=0 c=IN IP4 203.0.113.9"}}"#).await.unwrap();
        assert!(reply.contains(r#""data":"Unsupported""#), "mesh is off: {reply}");
        assert!(b.try_recv().is_err(), "nothing reached the other subscriber");
    }


    #[tokio::test]
    async fn an_AUTH_frame_is_never_published_even_with_a_topic() {
        // ⚠ It used to be: `action: "auth"` with a `topic` fell through to the
        // publish fallback and fanned the TOKEN out to every subscriber.
        let control = Arc::new(ControlPlane::new(*b"secret", "/_proxy"));
        let _a = control.open("a".into(), "messages", gatecast_core::connections::Transport::WebSocket);
        let mut b = control.open("b".into(), "messages", gatecast_core::connections::Transport::WebSocket);
        control.subscribe("b", "doc.1");
        let reply = handle_frame(&control, "a", br#"{"topic":"doc.1","action":"auth","token":"eyJ.secret.token","_ref":"r1"}"#).await.unwrap();
        assert!(reply.contains(r#""action":"error""#) && reply.contains(r#""_ref":"r1""#), "{reply}");
        assert!(b.try_recv().is_err(), "the token reached a subscriber");
    }

}
