//! `gatecast.binary.v1` frames (`docs/TYPED-STREAMS.md`): `uint32 big-endian
//! H`, then `H` bytes of a JSON header, then the payload as bytes — and the
//! two conversions at a binary socket's edge, between a frame and the message
//! the gateway handles (a payload as `dataBase64`). ⇄ TypeScript
//! `browser/protocols.ts`, held to the shared corpus
//! `packages/gatecast/test/fixtures/binary-frames.json`.

use crate::json::{self, Map, Value};

/// The longest header a binary frame may carry. ⇄ TypeScript `MAX_BINARY_HEADER`.
pub const MAX_BINARY_HEADER: usize = 64 * 1024;

const MAX_TEXT_FIELD: usize = 1024;

/// One binary frame: the header (a JSON object) and the payload.
pub fn encode_binary_frame(header: &Map, payload: &[u8]) -> Vec<u8> {
    let head = json::stringify_js(&Value::Object(header.clone()));
    let mut frame = Vec::with_capacity(4 + head.len() + payload.len());
    frame.extend_from_slice(&(head.len() as u32).to_be_bytes());
    frame.extend_from_slice(head.as_bytes());
    frame.extend_from_slice(payload);
    frame
}

/// A binary frame's header and payload, or why it is not one.
pub fn decode_binary_frame(frame: &[u8]) -> Result<(Map, &[u8]), &'static str> {
    if frame.len() < 4 {
        return Err("a binary frame starts with its header length");
    }
    let length = u32::from_be_bytes([frame[0], frame[1], frame[2], frame[3]]) as usize;
    if length > MAX_BINARY_HEADER {
        return Err("the header is longer than 65536 bytes");
    }
    if 4 + length > frame.len() {
        return Err("the header runs past the frame");
    }
    let text = std::str::from_utf8(&frame[4..4 + length]).map_err(|_| "the header is not JSON")?;
    match json::parse(text) {
        Some(Value::Object(header)) => Ok((header, &frame[4 + length..])),
        Some(_) => Err("the header is not a JSON object"),
        None => Err("the header is not JSON"),
    }
}

/// Why a message's binary metadata is malformed, or `None`.
pub fn metadata_error(message: &Map) -> Option<String> {
    for field in ["contentType", "filename", "correlationId"] {
        match message.get(field) {
            None => {}
            Some(Value::String(v))
                if !v.is_empty() && v.encode_utf16().count() <= MAX_TEXT_FIELD && !v.chars().any(|c| (c as u32) < 0x20 || c as u32 == 0x7f) => {}
            Some(_) => {
                return Some(format!(
                    "{field} must be a non-empty string of at most {MAX_TEXT_FIELD} characters, without control characters"
                ))
            }
        }
    }
    if matches!(message.get("meta"), Some(v) if !matches!(v, Value::Object(_))) {
        return Some("meta must be a JSON object".into());
    }
    if message.contains_key("dataBase64") && message.contains_key("data") {
        return Some("a message carries data or dataBase64, not both".into());
    }
    None
}

/// A client's binary frame as the message the gateway handles: the header,
/// with a payload as `dataBase64` (`contentType` defaulting to
/// `application/octet-stream`). `Err`: why the frame is refused.
pub fn binary_to_message(header: &Map, payload: &[u8]) -> Result<Map, String> {
    if header.contains_key("dataBase64") || header.contains_key("data") {
        return Err("the payload follows the header; the header carries no data or dataBase64".into());
    }
    let mut message = header.clone();
    if !payload.is_empty() {
        // TypeScript's `??=`: absent or null.
        if matches!(message.get("contentType"), None | Some(Value::Null)) {
            message.insert("contentType".into(), Value::String("application/octet-stream".into()));
        }
        message.insert("dataBase64".into(), Value::String(crate::base64::encode(payload)));
    }
    match metadata_error(&message) {
        Some(why) => Err(why),
        None => Ok(message),
    }
}

/// A message the gateway sends, as a binary frame: `dataBase64` becomes the
/// payload; a raw reply (`{contentType, data}`) its bytes; an RPC answer's
/// body the payload, its content type in `response.contentType`; anything else
/// is a header alone.
pub fn message_to_binary(message: &Map) -> Vec<u8> {
    if let Some(Value::String(encoded)) = message.get("dataBase64") {
        if let Some(bytes) = crate::base64::decode(encoded) {
            let mut header = message.clone();
            header.shift_remove("dataBase64");
            return encode_binary_frame(&header, &bytes);
        }
    }
    if message.len() == 2 {
        if let (Some(Value::String(content_type)), Some(Value::String(data))) = (message.get("contentType"), message.get("data")) {
            if let Some(bytes) = crate::base64::decode(data) {
                let mut header = Map::new();
                header.insert("contentType".into(), Value::String(content_type.clone()));
                return encode_binary_frame(&header, &bytes);
            }
        }
    }
    if let (Some(Value::String(_)), Some(Value::Object(response))) = (message.get("_ref"), message.get("response")) {
        if let Some(body) = response.get("body") {
            let declared = match response.get("headers").and_then(|h| h.as_object()).and_then(|h| h.get("content-type")) {
                Some(Value::String(ct)) => Some(ct.clone()),
                _ => None,
            };
            let wrapped = match body {
                Value::Object(o) if o.len() == 2 => match (o.get("contentType"), o.get("data")) {
                    (Some(Value::String(ct)), Some(Value::String(data))) => Some((ct.clone(), data.clone())),
                    _ => None,
                },
                _ => None,
            };
            let (payload, content_type) = match (wrapped, body) {
                (Some((ct, data)), _) => (crate::base64::decode(&data).unwrap_or_default(), ct),
                (None, Value::String(text)) => (text.as_bytes().to_vec(), declared.unwrap_or_else(|| "text/plain".into())),
                (None, other) => (json::stringify_js(other).into_bytes(), "application/json".into()),
            };
            let mut rest = response.clone();
            rest.shift_remove("body");
            rest.insert("contentType".into(), Value::String(content_type));
            let mut header = message.clone();
            header.insert("response".into(), Value::Object(rest));
            return encode_binary_frame(&header, &payload);
        }
    }
    encode_binary_frame(message, &[])
}
