//! Keeping gatecast's own frames its own (docs/LEADERSHIP.md "Only the
//! gateway's frames"): every frame the gateway makes for a client — `leader`,
//! `state`, `stateWanted`, `presence`, `byRef`, `revoked`, `expired`,
//! `signal` — carries `"$gatecast": true`, last, and nothing anyone else sends
//! may carry it. Every topic message, whatever path published it, passes
//! [`content_message`] (in `ControlPlane::record`), which also drops the
//! publisher's `_ref`; every backend body pushed to a connection passes
//! [`content_push`] (in `rpc::format_for_push`). The greeting says so
//! (`frames: 1`), and the browser client then reads those frames only with the
//! field. ⇄ TypeScript `src/frames.ts`; both held to
//! `test/fixtures/frames.json`.

use crate::json::{parse, stringify_js, Map, Value};

/// The field only the gateway sets. ⇄ TypeScript `GATECAST_FRAME`.
pub const GATECAST_FRAME: &str = "$gatecast";

/// The greeting's `frames`: this gateway marks its own frames. A client that
/// is not told so (an older gateway) reads `revoked`, `expired` and `signal`
/// frames without the field, as before. ⇄ TypeScript `FRAMES_MARKED`.
pub const FRAMES_MARKED: u32 = 1;

/// The first message on every connection: `{connectionId, callbackUrl,
/// messageUrl, frames}`. ⇄ TypeScript `greetingFrame`.
pub fn greeting_frame(connection_id: &str, callback_url: &str, message_url: &str) -> String {
    let mut frame = Map::new();
    frame.insert("connectionId".to_string(), Value::String(connection_id.to_string()));
    frame.insert("callbackUrl".to_string(), Value::String(callback_url.to_string()));
    frame.insert("messageUrl".to_string(), Value::String(message_url.to_string()));
    frame.insert("frames".to_string(), Value::Number(FRAMES_MARKED.to_string()));
    Value::Object(frame).to_string()
}

/// `frame` as gatecast's own: `"$gatecast": true` added last. ⇄ TypeScript `gatecastFrame`.
pub fn gatecast_frame(mut frame: Map) -> String {
    frame.shift_remove(GATECAST_FRAME);
    frame.insert(GATECAST_FRAME.to_string(), Value::Bool(true));
    stringify_js(&Value::Object(frame))
}

/// A text frame as gatecast's own (a signal, built here or carried from
/// another instance): an object gets the field last; anything else is
/// returned as it is.
pub fn gatecast_text(text: &str) -> String {
    match parse(text) {
        Some(Value::Object(object)) => gatecast_frame(object),
        _ => text.to_string(),
    }
}

/// A callback body that is a peer-mesh signal (`action: "signal"` with a
/// topic), as gatecast's own frame: a directed transport delivers a topic's
/// signals to each member's callback URL, and the gateway has already refused
/// one the connection may not receive. The same cheap test as that refusal
/// (`{` first, `"signal"` spelled out), so a body one skips the other skips
/// too. Anything else: `None`. ⇄ TypeScript `signalFrame`.
pub fn signal_frame(text: &str) -> Option<String> {
    if !text.starts_with('{') || !text.contains("\"signal\"") {
        return None;
    }
    let Some(Value::Object(message)) = parse(text) else { return None };
    if message.get("action") != Some(&Value::String("signal".into())) || !matches!(message.get("topic"), Some(Value::String(_))) {
        return None;
    }
    Some(gatecast_frame(message))
}

/// A revoked subscription, as its connection is told. ⇄ TypeScript `revokedFrame`.
pub fn revoked_frame(topic: &str) -> String {
    let mut frame = Map::new();
    frame.insert("topic".into(), Value::String(topic.to_string()));
    frame.insert("action".into(), Value::String("revoked".into()));
    gatecast_frame(frame)
}

/// A credential past its `exp`, as its connection is told. ⇄ TypeScript `expiredFrame`.
pub fn expired_frame() -> String {
    let mut frame = Map::new();
    frame.insert("action".into(), Value::String("expired".into()));
    frame.insert("data".into(), Value::String(crate::messaging_rules::EXPIRED_DATA.into()));
    gatecast_frame(frame)
}

/// A published message as subscribers get it: without gatecast's field and
/// without the publisher's `_ref` (the publisher's own, never theirs).
/// ⇄ TypeScript `contentMessage`.
pub fn content_message(mut message: Map) -> Map {
    message.shift_remove(GATECAST_FRAME);
    message.shift_remove("_ref");
    message
}

/// The message-id field (`mid`): `<connectionId>.<seq>` on every client
/// publish. ⇄ TypeScript `MID_FIELD`.
pub const MID_FIELD: &str = "mid";

/// A message id's parts (`sender`, `seq`), or `None` when `mid` is not one: a
/// string whose part after the LAST `.` is a sequence number (1 …
/// 2^53 − 1, no leading zero, at most 16 digits) and whose part before it is
/// not empty. ⇄ TypeScript `parseMid`.
pub fn parse_mid(mid: &Value) -> Option<(&str, u64)> {
    let Value::String(mid) = mid else { return None };
    let dot = mid.rfind('.')?;
    if dot == 0 {
        return None;
    }
    let digits = &mid[dot + 1..];
    let well_formed = !digits.is_empty()
        && digits.len() <= 16
        && digits.bytes().all(|b| b.is_ascii_digit())
        && !digits.starts_with('0');
    if !well_formed {
        return None;
    }
    let seq: u64 = digits.parse().ok()?;
    (seq < (1u64 << 53)).then_some((&mid[..dot], seq))
}

/// The `mid` a publish from `connection_id` keeps: the one it sent when that
/// names `connection_id` itself, else none. ⇄ TypeScript `publishMid`.
pub fn publish_mid<'a>(mid: &'a Value, connection_id: &str) -> Option<&'a str> {
    match parse_mid(mid) {
        Some((sender, _)) if sender == connection_id => match mid {
            Value::String(s) => Some(s.as_str()),
            _ => None,
        },
        _ => None,
    }
}

/// A connection's publish, its message id checked ([`publish_mid`]): the `mid`
/// it sent, moved last, when it names `connection_id` itself; else the message
/// without one. Only a client publish passes here: a backend's and another
/// instance's messages keep theirs. ⇄ TypeScript `stampMid`.
pub fn stamp_mid(mut message: Map, connection_id: &str) -> Map {
    let sent = message.shift_remove(MID_FIELD);
    if let Some(mid) = sent.as_ref().and_then(|m| publish_mid(m, connection_id)) {
        message.insert(MID_FIELD.to_string(), Value::String(mid.to_string()));
    }
    message
}

/// The copy of its own publish an `echo: true` publisher gets: the message as
/// delivered, with its `_ref` last. ⇄ TypeScript `echoCopy`.
pub fn echo_copy(mut message: Map, reference: Option<&str>) -> Map {
    if let Some(reference) = reference {
        message.shift_remove("_ref");
        message.insert("_ref".to_string(), Value::String(reference.to_string()));
    }
    message
}

/// A JSON body pushed to a connection, without gatecast's field at its top
/// level. Only text that could spell the field (`gatecast`, or any `\u`
/// escape) is parsed; anything else is returned as it is. A body the gateway
/// cannot parse that could spell it is sent the way a non-JSON body is:
/// `{ contentType, data }`, its bytes in base64. ⇄ TypeScript `contentPush`.
pub fn content_push(text: &str) -> String {
    if !text.contains("gatecast") && !text.contains("\\u") {
        return text.to_string();
    }
    match parse(text) {
        None => {
            let mut wrapped = Map::new();
            wrapped.insert("contentType".to_string(), Value::String("application/json".into()));
            wrapped.insert("data".to_string(), Value::String(crate::base64::encode(text.as_bytes())));
            Value::Object(wrapped).to_string()
        }
        Some(Value::Object(mut object)) if object.contains_key(GATECAST_FRAME) => {
            object.shift_remove(GATECAST_FRAME);
            stringify_js(&Value::Object(object))
        }
        Some(_) => text.to_string(),
    }
}
