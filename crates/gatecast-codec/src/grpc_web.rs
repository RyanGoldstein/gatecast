//! gRPC-Web framing — TypeScript's `src/schema/grpc-web.ts`.
//!
//! A browser cannot read HTTP trailers, so gRPC-Web moves `grpc-status` into
//! the body as a final frame flagged `0x80`. `application/grpc-web-text` is
//! the same frames base64-encoded as ONE run.

use crate::grpc::{frame_grpc_message, status, unframe_grpc_message, GrpcStatus};
use crate::uri::{decode_uri_component, encode_uri_component};

/// Set in a frame's first byte to mark it as trailers rather than a message.
pub const TRAILER_FLAG: u8 = 0x80;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GrpcWebEncoding {
    Binary,
    Text,
}

pub fn grpc_web_content_type(encoding: GrpcWebEncoding) -> &'static str {
    match encoding {
        GrpcWebEncoding::Text => "application/grpc-web-text",
        GrpcWebEncoding::Binary => "application/grpc-web+proto",
    }
}

/// Recognise a gRPC-Web request by its content type.
pub fn parse_grpc_web_content_type(content_type: Option<&str>) -> Option<GrpcWebEncoding> {
    let value = content_type?.split(';').next().unwrap_or("").trim().to_ascii_lowercase();
    match value.as_str() {
        "application/grpc-web-text" => Some(GrpcWebEncoding::Text),
        "application/grpc-web" | "application/grpc-web+proto" => Some(GrpcWebEncoding::Binary),
        _ => None,
    }
}

/// The trailer frame that ends a gRPC-Web response: `name:value\r\n` lines.
/// Omitting it is the classic bug — the browser receives every message and
/// then hangs, because the call never completes.
pub fn frame_trailers(code: GrpcStatus, message: Option<&str>, extra: &[(String, String)]) -> Vec<u8> {
    let mut lines = vec![format!("grpc-status:{code}")];
    if let Some(message) = message.filter(|m| !m.is_empty()) {
        // Percent-encoded: a newline would end the header block early.
        lines.push(format!("grpc-message:{}", encode_uri_component(message)));
    }
    for (name, value) in extra {
        lines.push(format!("{}:{value}", name.to_lowercase()));
    }
    let payload = format!("{}\r\n", lines.join("\r\n")).into_bytes();
    let mut frame = Vec::with_capacity(5 + payload.len());
    frame.push(TRAILER_FLAG);
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(&payload);
    frame
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrpcWebTrailers {
    pub status: GrpcStatus,
    pub message: Option<String>,
    /// In arrival order, lower-case names; a repeated name keeps the last.
    pub metadata: Vec<(String, String)>,
}

/// `Err` where TypeScript throws: a `grpc-message` with a malformed escape.
pub fn parse_trailers(payload: &[u8]) -> Result<GrpcWebTrailers, String> {
    let text = String::from_utf8_lossy(payload);
    let mut trailers = GrpcWebTrailers { status: status::UNKNOWN, message: None, metadata: Vec::new() };
    for line in text.split('\n').map(|l| l.strip_suffix('\r').unwrap_or(l)) {
        if line.is_empty() {
            continue;
        }
        let Some(at) = line.find(':') else { continue };
        let name = line[..at].trim().to_lowercase();
        let value = line[at + 1..].trim();
        match name.as_str() {
            // Only an explicit integer counts — `Number('')` is 0, which would
            // report SUCCESS for a call that failed — and only one that fits a
            // status code.
            "grpc-status" => {
                trailers.status = if !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()) {
                    value.parse::<u32>().unwrap_or(status::UNKNOWN)
                } else {
                    status::UNKNOWN
                }
            }
            "grpc-message" => trailers.message = Some(decode_uri_component(value)?),
            _ => match trailers.metadata.iter_mut().find(|(n, _)| *n == name) {
                Some(slot) => slot.1 = value.to_string(),
                None => trailers.metadata.push((name, value.to_string())),
            },
        }
    }
    Ok(trailers)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrpcWebResponse {
    /// Message frames, in order. A unary call has exactly one.
    pub messages: Vec<Vec<u8>>,
    /// `None` when the stream was cut short — which is itself the diagnosis.
    pub trailers: Option<GrpcWebTrailers>,
}

/// Split a gRPC-Web body into message frames and trailers, tolerating a
/// truncated tail (a network event, not a protocol violation).
pub fn parse_response(body: &[u8]) -> Result<GrpcWebResponse, String> {
    let mut response = GrpcWebResponse { messages: Vec::new(), trailers: None };
    let mut rest = body;
    while rest.len() >= 5 {
        let flag = rest[0];
        let length = u32::from_be_bytes([rest[1], rest[2], rest[3], rest[4]]) as usize;
        if rest.len() < 5 + length {
            break;
        }
        let payload = &rest[5..5 + length];
        if flag & TRAILER_FLAG != 0 {
            response.trailers = Some(parse_trailers(payload)?);
        } else {
            response.messages.push(payload.to_vec());
        }
        rest = &rest[5 + length..];
    }
    Ok(response)
}

/// A complete gRPC-Web response body.
pub fn build_response(messages: &[Vec<u8>], code: GrpcStatus, message: Option<&str>, metadata: &[(String, String)]) -> Vec<u8> {
    let mut body: Vec<u8> = messages.iter().flat_map(|m| frame_grpc_message(m)).collect();
    body.extend(frame_trailers(code, message, metadata));
    body
}

/// `application/grpc-web-text`: the whole frame sequence, ONE base64 run.
pub fn encode_text(body: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(body)
}

/// Node's `Buffer.from(text, 'base64')`: both alphabets, characters outside
/// them skipped, decoding stops at padding, a dangling sextet dropped.
pub fn decode_text(text: &str) -> Vec<u8> {
    let mut sextets: Vec<u8> = Vec::with_capacity(text.len());
    for c in text.bytes() {
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            b'=' => break,
            _ => continue,
        };
        sextets.push(v);
    }
    let mut out = Vec::with_capacity(sextets.len() * 3 / 4);
    for chunk in sextets.chunks(4) {
        let n = chunk.iter().enumerate().fold(0u32, |acc, (i, v)| acc | (u32::from(*v) << (18 - 6 * i)));
        let bytes = n.to_be_bytes();
        let keep = match chunk.len() {
            4 => 3,
            3 => 2,
            2 => 1,
            _ => 0,
        };
        out.extend_from_slice(&bytes[1..1 + keep]);
    }
    out
}

/// Unframe a single gRPC-Web message, for a unary call.
pub fn unframe_single(body: &[u8]) -> Result<Vec<u8>, String> {
    unframe_grpc_message(body).map(|u| u.message.to_vec())
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;

    #[test]
    fn trailers_round_trip_with_an_escaped_message() {
        let frame = frame_trailers(status::NOT_FOUND, Some("no such\ndoc"), &[("X-Id".into(), "7".into())]);
        assert_eq!(frame[0], TRAILER_FLAG);
        let t = parse_trailers(&frame[5..]).unwrap();
        assert_eq!(t.status, status::NOT_FOUND);
        assert_eq!(t.message.as_deref(), Some("no such\ndoc"));
        assert_eq!(t.metadata, vec![("x-id".to_string(), "7".to_string())]);
    }

    #[test]
    fn an_empty_or_malformed_status_is_UNKNOWN_never_OK() {
        assert_eq!(parse_trailers(b"grpc-status:\r\n").unwrap().status, status::UNKNOWN);
        assert_eq!(parse_trailers(b"grpc-status:1x\r\n").unwrap().status, status::UNKNOWN);
        assert_eq!(parse_trailers(b"grpc-status:99999999999\r\n").unwrap().status, status::UNKNOWN);
    }

    #[test]
    fn a_truncated_body_keeps_what_arrived_and_has_no_trailers() {
        let mut body = build_response(&[b"a".to_vec(), b"bc".to_vec()], status::OK, None, &[]);
        let whole = parse_response(&body).unwrap();
        assert_eq!(whole.messages, vec![b"a".to_vec(), b"bc".to_vec()]);
        assert_eq!(whole.trailers.unwrap().status, status::OK);
        body.truncate(body.len() - 3);
        let cut = parse_response(&body).unwrap();
        assert_eq!(cut.messages.len(), 2);
        assert!(cut.trailers.is_none());
    }

    #[test]
    fn text_decoding_is_nodes() {
        assert_eq!(decode_text(&encode_text(b"hello!")), b"hello!");
        assert_eq!(decode_text("aGVsbG8"), b"hello");
        assert_eq!(decode_text("aGV\nsbG8=junk"), b"hello");
        assert_eq!(decode_text("_-8"), vec![0xff, 0xef]);
    }

    #[test]
    fn content_types() {
        assert_eq!(parse_grpc_web_content_type(Some("Application/grpc-web-text; charset=x")), Some(GrpcWebEncoding::Text));
        assert_eq!(parse_grpc_web_content_type(Some("application/grpc")), None);
        assert_eq!(parse_grpc_web_content_type(None), None);
    }
}
