//! gRPC wire framing and status mapping — TypeScript's `frameGrpcMessage`,
//! `unframeGrpcMessage`, `GrpcStatus`, `grpcToHttpStatus`, `httpToGrpcStatus`
//! (`src/schema/transcode.ts`).

/// A gRPC message on the wire: one byte (compressed?), a **big-endian** u32
/// length, then the payload. Getting the endianness wrong produces a length in
/// the gigabytes and a hang rather than an error.
pub const FRAME_HEADER_BYTES: usize = 5;

pub fn frame_grpc_message(message: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(FRAME_HEADER_BYTES + message.len());
    frame.push(0); // not compressed
    frame.extend_from_slice(&(message.len() as u32).to_be_bytes());
    frame.extend_from_slice(message);
    frame
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnframedMessage<'a> {
    pub message: &'a [u8],
    pub compressed: bool,
    /// Bytes after this message — a stream carries several frames back to back.
    pub rest: &'a [u8],
}

pub fn unframe_grpc_message(frame: &[u8]) -> Result<UnframedMessage<'_>, String> {
    if frame.len() < FRAME_HEADER_BYTES {
        return Err(format!("gRPC frame is {} bytes; the 5-byte header alone needs more", frame.len()));
    }
    let compressed = frame[0] == 1;
    let length = u32::from_be_bytes([frame[1], frame[2], frame[3], frame[4]]) as usize;
    let end = FRAME_HEADER_BYTES + length;
    if frame.len() < end {
        return Err(format!(
            "gRPC frame declares {length} bytes of payload but only {} are present",
            frame.len() - FRAME_HEADER_BYTES
        ));
    }
    Ok(UnframedMessage { message: &frame[FRAME_HEADER_BYTES..end], compressed, rest: &frame[end..] })
}

/// gRPC status codes, as carried in `grpc-status`. A plain number, because a
/// trailer may carry one this list does not name.
pub type GrpcStatus = u32;

pub mod status {
    use super::GrpcStatus;
    pub const OK: GrpcStatus = 0;
    pub const CANCELLED: GrpcStatus = 1;
    pub const UNKNOWN: GrpcStatus = 2;
    pub const INVALID_ARGUMENT: GrpcStatus = 3;
    pub const DEADLINE_EXCEEDED: GrpcStatus = 4;
    pub const NOT_FOUND: GrpcStatus = 5;
    pub const ALREADY_EXISTS: GrpcStatus = 6;
    pub const PERMISSION_DENIED: GrpcStatus = 7;
    pub const RESOURCE_EXHAUSTED: GrpcStatus = 8;
    pub const FAILED_PRECONDITION: GrpcStatus = 9;
    pub const ABORTED: GrpcStatus = 10;
    pub const OUT_OF_RANGE: GrpcStatus = 11;
    pub const UNIMPLEMENTED: GrpcStatus = 12;
    pub const INTERNAL: GrpcStatus = 13;
    pub const UNAVAILABLE: GrpcStatus = 14;
    pub const DATA_LOSS: GrpcStatus = 15;
    pub const UNAUTHENTICATED: GrpcStatus = 16;
}

/// gRPC status → HTTP status, per the canonical mapping. Not symmetric with
/// the reverse: several codes share one HTTP status.
pub fn grpc_to_http_status(code: GrpcStatus) -> u16 {
    use status::*;
    match code {
        OK => 200,
        CANCELLED => 499,
        INVALID_ARGUMENT | FAILED_PRECONDITION | OUT_OF_RANGE => 400,
        DEADLINE_EXCEEDED => 504,
        NOT_FOUND => 404,
        ALREADY_EXISTS | ABORTED => 409,
        PERMISSION_DENIED => 403,
        RESOURCE_EXHAUSTED => 429,
        UNIMPLEMENTED => 501,
        UNAVAILABLE => 503,
        UNAUTHENTICATED => 401,
        _ => 500,
    }
}

/// HTTP status → gRPC status, for a REST backend answering a gRPC client.
pub fn http_to_grpc_status(code: u16) -> GrpcStatus {
    use status::*;
    if (200..300).contains(&code) {
        return OK;
    }
    match code {
        400 => INVALID_ARGUMENT,
        401 => UNAUTHENTICATED,
        403 => PERMISSION_DENIED,
        404 => NOT_FOUND,
        409 => ABORTED,
        429 => RESOURCE_EXHAUSTED,
        499 => CANCELLED,
        501 => UNIMPLEMENTED,
        503 => UNAVAILABLE,
        504 => DEADLINE_EXCEEDED,
        c if c >= 500 => INTERNAL,
        _ => UNKNOWN,
    }
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;

    #[test]
    fn a_frame_round_trips_and_its_length_is_BIG_endian() {
        let frame = frame_grpc_message(b"hello");
        assert_eq!(&frame[..5], &[0, 0, 0, 0, 5]);
        let un = unframe_grpc_message(&frame).unwrap();
        assert_eq!((un.message, un.compressed, un.rest), (&b"hello"[..], false, &b""[..]));
    }

    #[test]
    fn a_short_frame_is_an_error_not_a_hang() {
        assert!(unframe_grpc_message(&[0, 0, 0]).unwrap_err().contains("5-byte header"));
        assert!(unframe_grpc_message(&[0, 0, 0, 0, 9, 1]).unwrap_err().contains("declares 9 bytes"));
    }

    #[test]
    fn statuses_map_canonically() {
        assert_eq!(grpc_to_http_status(status::ABORTED), 409);
        assert_eq!(grpc_to_http_status(99), 500);
        assert_eq!(http_to_grpc_status(204), status::OK);
        assert_eq!(http_to_grpc_status(418), status::UNKNOWN);
        assert_eq!(http_to_grpc_status(502), status::INTERNAL);
    }
}
