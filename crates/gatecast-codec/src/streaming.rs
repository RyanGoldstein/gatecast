//! Bridging a gRPC stream to a browser's transports — TypeScript's
//! `src/schema/streaming.ts`: server streaming becomes SSE; client and bidi
//! streaming the WebSocket `_ref` envelope.

use crate::grpc::{grpc_to_http_status, status};
use crate::grpc_web::{parse_trailers, GrpcWebTrailers, TRAILER_FLAG};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamedFrame {
    pub payload: Vec<u8>,
    /// True for the gRPC-Web trailer frame that ends a call.
    pub trailer: bool,
}

/// Accumulates bytes and yields whole frames — a frame has no relationship to
/// a TCP chunk: a header can split across reads, and two frames share one.
#[derive(Debug, Default)]
pub struct FrameReader {
    buffer: Vec<u8>,
}

impl FrameReader {
    pub fn new() -> Self {
        Self::default()
    }

    /// Feed a chunk; get back whatever frames are now complete.
    pub fn push(&mut self, chunk: &[u8]) -> Vec<StreamedFrame> {
        self.buffer.extend_from_slice(chunk);
        let mut frames = Vec::new();
        let mut at = 0;
        while self.buffer.len() - at >= 5 {
            let b = &self.buffer[at..];
            let length = u32::from_be_bytes([b[1], b[2], b[3], b[4]]) as usize;
            if b.len() < 5 + length {
                break;
            }
            frames.push(StreamedFrame { payload: b[5..5 + length].to_vec(), trailer: b[0] & TRAILER_FLAG != 0 });
            at += 5 + length;
        }
        // Drained, not sliced: a long stream must not retain every byte it saw.
        self.buffer.drain(..at);
        frames
    }

    /// Bytes held back because they do not yet form a whole frame.
    pub fn pending(&self) -> usize {
        self.buffer.len()
    }
}

/// One SSE event's payload: text as-is, or a JSON value's serialisation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SseData {
    /// A string, sent verbatim (TypeScript's `typeof data === 'string'`).
    Text(String),
    /// Already-serialised JSON (TypeScript's `JSON.stringify(data)`).
    Json(String),
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SseEventOptions {
    pub event: Option<String>,
    pub id: Option<String>,
    pub retry: Option<u64>,
}

/// One SSE event. **Every payload line gets its own `data:` prefix** — a
/// newline in the payload would otherwise end the event early.
pub fn to_sse_event(data: &SseData, options: &SseEventOptions) -> String {
    let mut lines = Vec::new();
    if let Some(id) = &options.id {
        lines.push(format!("id: {id}"));
    }
    if let Some(event) = &options.event {
        lines.push(format!("event: {event}"));
    }
    if let Some(retry) = options.retry {
        lines.push(format!("retry: {retry}"));
    }
    let payload = match data {
        SseData::Text(s) | SseData::Json(s) => s.as_str(),
    };
    for line in split_lines(payload) {
        lines.push(format!("data: {line}"));
    }
    lines.join("\n") + "\n\n"
}

/// `split(/\r\n|\r|\n/)`.
fn split_lines(s: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut start = 0;
    let b = s.as_bytes();
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'\r' => {
                out.push(&s[start..i]);
                i += if b.get(i + 1) == Some(&b'\n') { 2 } else { 1 };
                start = i;
            }
            b'\n' => {
                out.push(&s[start..i]);
                i += 1;
                start = i;
            }
            _ => i += 1,
        }
    }
    out.push(&s[start..]);
    out
}

fn json_string(s: &str) -> String {
    serde_json::Value::String(s.to_string()).to_string()
}

fn event(name: &str) -> SseEventOptions {
    SseEventOptions { event: Some(name.to_string()), ..Default::default() }
}

/// What a finished stream reports. No trailers means the stream was CUT, not
/// that it completed — never "ok".
pub fn sse_end_event(trailers: Option<&GrpcWebTrailers>) -> String {
    let Some(t) = trailers else {
        return to_sse_event(
            &SseData::Json(format!(
                r#"{{"status":{},"httpStatus":500,"message":"stream ended without trailers"}}"#,
                status::UNKNOWN
            )),
            &event("error"),
        );
    };
    let mut json = format!(r#"{{"status":{},"httpStatus":{}"#, t.status, grpc_to_http_status(t.status));
    if let Some(m) = &t.message {
        json.push_str(&format!(r#","message":{}"#, json_string(m)));
    }
    json.push('}');
    to_sse_event(&SseData::Json(json), &event(if t.status == status::OK { "end" } else { "error" }))
}

/// `grpcStreamToSse`, incrementally: push chunks as they arrive, then finish.
pub struct SseBridge<D> {
    reader: FrameReader,
    trailers: Option<GrpcWebTrailers>,
    decode: D,
}

impl<D: FnMut(&[u8]) -> SseData> SseBridge<D> {
    /// `decode` turns one protobuf message into what a REST client expects.
    pub fn new(decode: D) -> Self {
        SseBridge { reader: FrameReader::new(), trailers: None, decode }
    }

    /// `Err` where TypeScript throws (a malformed trailer escape).
    pub fn push(&mut self, chunk: &[u8]) -> Result<Vec<String>, String> {
        let mut events = Vec::new();
        for frame in self.reader.push(chunk) {
            if frame.trailer {
                self.trailers = Some(parse_trailers(&frame.payload)?);
                continue;
            }
            events.push(to_sse_event(&(self.decode)(&frame.payload), &event("message")));
        }
        Ok(events)
    }

    pub fn finish(self) -> String {
        sse_end_event(self.trailers.as_ref())
    }
}

/// `grpcStreamToSse` over a finished sequence of chunks.
pub fn grpc_stream_to_sse<'a>(
    chunks: impl IntoIterator<Item = &'a [u8]>,
    decode: impl FnMut(&[u8]) -> SseData,
) -> Result<Vec<String>, String> {
    let mut bridge = SseBridge::new(decode);
    let mut out = Vec::new();
    for chunk in chunks {
        out.extend(bridge.push(chunk)?);
    }
    out.push(bridge.finish());
    Ok(out)
}

/// One streamed message in the WebSocket `_ref` envelope. `data` is JSON.
pub fn ws_stream_frame(reference: &str, data: &str) -> String {
    format!(r#"{{"_ref":{},"stream":{data}}}"#, json_string(reference))
}

/// The final frame of a stream, carrying the outcome.
pub fn ws_stream_end(reference: &str, trailers: Option<&GrpcWebTrailers>) -> String {
    let r = json_string(reference);
    match trailers {
        None => format!(r#"{{"_ref":{r},"error":{{"status":500,"message":"stream ended without trailers"}}}}"#),
        Some(t) if t.status == status::OK => format!(r#"{{"_ref":{r},"end":{{"status":0}}}}"#),
        Some(t) => {
            let message = t.message.as_deref().map(|m| format!(r#","message":{}"#, json_string(m))).unwrap_or_default();
            format!(
                r#"{{"_ref":{r},"error":{{"status":{}{message},"grpcStatus":{}}}}}"#,
                grpc_to_http_status(t.status),
                t.status
            )
        }
    }
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;
    use crate::grpc::frame_grpc_message;
    use crate::grpc_web::frame_trailers;

    #[test]
    fn frames_reassemble_across_arbitrary_chunk_boundaries() {
        let mut bytes = frame_grpc_message(b"one");
        bytes.extend(frame_grpc_message(b"two"));
        let mut reader = FrameReader::new();
        let mut got = Vec::new();
        for b in &bytes {
            got.extend(reader.push(std::slice::from_ref(b)));
        }
        assert_eq!(got.iter().map(|f| f.payload.clone()).collect::<Vec<_>>(), vec![b"one".to_vec(), b"two".to_vec()]);
        assert_eq!(reader.pending(), 0);
    }

    #[test]
    fn every_payload_line_is_prefixed() {
        let e = to_sse_event(&SseData::Text("a\r\nb\rc\nd".into()), &SseEventOptions { id: Some("1".into()), ..Default::default() });
        assert_eq!(e, "id: 1\ndata: a\ndata: b\ndata: c\ndata: d\n\n");
    }

    #[test]
    fn a_stream_without_trailers_ends_in_ERROR() {
        let mut body = frame_grpc_message(b"m");
        let events = grpc_stream_to_sse([body.as_slice()], |m| SseData::Text(String::from_utf8_lossy(m).into())).unwrap();
        assert_eq!(events.len(), 2);
        assert!(events[1].starts_with("event: error\n"), "{}", events[1]);
        body.extend(frame_trailers(status::OK, None, &[]));
        let events = grpc_stream_to_sse([body.as_slice()], |_| SseData::Json("{}".into())).unwrap();
        assert!(events[1].starts_with("event: end\n"));
    }

    #[test]
    fn websocket_envelopes() {
        assert_eq!(ws_stream_frame("r1", r#"{"a":1}"#), r#"{"_ref":"r1","stream":{"a":1}}"#);
        assert_eq!(ws_stream_end("r1", None), r#"{"_ref":"r1","error":{"status":500,"message":"stream ended without trailers"}}"#);
        let t = GrpcWebTrailers { status: status::NOT_FOUND, message: Some("gone".into()), metadata: vec![] };
        assert_eq!(ws_stream_end("r1", Some(&t)), r#"{"_ref":"r1","error":{"status":404,"message":"gone","grpcStatus":5}}"#);
    }
}
