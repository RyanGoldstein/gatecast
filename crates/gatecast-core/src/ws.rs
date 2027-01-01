//! WebSocket framing — RFC 6455, and the rules a server must not get wrong.
//!
//! Pure: bytes in, frames out. The socket lives in `gatecast-proxy`; what is *legal*
//! on the wire lives here, because that is the part with the security rules and
//! the part worth testing exhaustively.
//!
//! ## Why a hand-rolled codec rather than a crate
//!
//! The framing layer is ~200 lines of bit twiddling and the port needs it to
//! match the `ws` package's behaviour, not merely to be a valid implementation.
//! The pieces that could go silently wrong — masking, length encoding, message
//! reassembly — are exactly the pieces a dependency would hide.
//!
//! ## The rules that are security rules, not pedantry
//!
//! - ⚠ **Client frames MUST be masked** (§5.1). Masking exists so a hostile
//!   page cannot make a browser emit attacker-chosen bytes on the wire — which
//!   is how you poison a cache or smuggle a request through an intermediary
//!   that thinks it is looking at HTTP. A server that accepts unmasked frames
//!   gives that back. The spec says fail the connection; this returns an error.
//! - ⚠ **Length must be minimally encoded** (§5.2). Two encodings of the same
//!   length mean two parsers can disagree about where a frame ends, which is a
//!   frame-smuggling primitive wherever something else also parses the stream.
//! - ⚠ **The 64-bit length's top bit MUST be 0** (§5.2), so a length can never
//!   be read as negative by an implementation that uses a signed type.
//! - ⚠ **The declared length is checked against the cap BEFORE the payload is
//!   waited for.** Otherwise a client declares 2^60 bytes and the reader grows
//!   its buffer forever waiting for a frame that will never complete — a memory
//!   exhaustion with no packets behind it.
//! - Control frames are never fragmented and never exceed 125 bytes (§5.5), so
//!   a close or ping can always be handled without reassembly state.

use base64::Engine as _;
use sha1::{Digest, Sha1};

/// The constant every WebSocket handshake hashes against (§1.3).
///
/// Its purpose is to prove both ends are speaking WebSocket rather than having
/// been tricked into an upgrade by an attacker who controls a URL — which is
/// why the handshake is a fixed computation and not a nonce echo.
pub const HANDSHAKE_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

/// `Sec-WebSocket-Accept` for a client's `Sec-WebSocket-Key`.
///
/// SHA-1 is not being used as a security primitive here — it is a fixed,
/// specified handshake computation, and substituting anything stronger would
/// simply fail to interoperate with every WebSocket client that exists.
pub fn accept_key(client_key: &str) -> String {
    let mut hasher = Sha1::new();
    hasher.update(client_key.trim().as_bytes());
    hasher.update(HANDSHAKE_GUID.as_bytes());
    base64::engine::general_purpose::STANDARD.encode(hasher.finalize())
}

/// Is this a `Sec-WebSocket-Key` a real client would have sent?
///
/// §4.1 requires base64 of 16 random bytes. Checking it is optional in the
/// spec, and worth doing: the handshake's job is to prove the peer meant to
/// speak WebSocket, and a value that was never 16 bytes is evidence that
/// something else was talked into sending this request.
pub fn is_valid_key(client_key: &str) -> bool {
    base64::engine::general_purpose::STANDARD
        .decode(client_key.trim())
        .map(|bytes| bytes.len() == 16)
        .unwrap_or(false)
}

/// Frame type (§5.2). The gaps in the numbering are reserved and rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpCode {
    Continuation,
    Text,
    Binary,
    Close,
    Ping,
    Pong,
}

impl OpCode {
    fn from_bits(bits: u8) -> Option<OpCode> {
        match bits {
            0x0 => Some(OpCode::Continuation),
            0x1 => Some(OpCode::Text),
            0x2 => Some(OpCode::Binary),
            0x8 => Some(OpCode::Close),
            0x9 => Some(OpCode::Ping),
            0xA => Some(OpCode::Pong),
            _ => None,
        }
    }

    pub fn as_u8(self) -> u8 {
        match self {
            OpCode::Continuation => 0x0,
            OpCode::Text => 0x1,
            OpCode::Binary => 0x2,
            OpCode::Close => 0x8,
            OpCode::Ping => 0x9,
            OpCode::Pong => 0xA,
        }
    }

    /// Control frames may interrupt a fragmented message, which is why they are
    /// the ones forbidden from being fragmented themselves.
    pub fn is_control(self) -> bool {
        matches!(self, OpCode::Close | OpCode::Ping | OpCode::Pong)
    }
}

/// Why a peer's frame was rejected, and what to close with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProtocolError {
    /// ⚠ A client frame arrived unmasked.
    Unmasked,
    /// A server frame arrived masked (§5.1) — read by a client only.
    Masked,
    /// RSV1/2/3 set with no extension negotiated.
    ReservedBitsSet,
    UnknownOpcode(u8),
    FragmentedControlFrame,
    OversizedControlFrame,
    /// A length encoded in more bytes than it needs.
    NonMinimalLength,
    /// The 64-bit length's most significant bit was set.
    LengthTopBitSet,
    FrameTooLarge,
    MessageTooLarge,
    /// A continuation with no message in progress.
    UnexpectedContinuation,
    /// A new data frame while a fragmented message was still open.
    InterleavedDataFrame,
    /// A close frame whose payload is 1 byte, or whose code is reserved.
    InvalidCloseFrame,
    /// A text message (or close reason) that is not valid UTF-8.
    InvalidUtf8,
}

impl ProtocolError {
    /// The close code to send back (§7.4.1).
    pub fn close_code(self) -> u16 {
        match self {
            ProtocolError::FrameTooLarge | ProtocolError::MessageTooLarge => 1009,
            ProtocolError::InvalidUtf8 => 1007,
            _ => 1002,
        }
    }
}

impl std::fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProtocolError::Unmasked => write!(f, "client frame was not masked"),
            ProtocolError::Masked => write!(f, "server frame was masked"),
            ProtocolError::ReservedBitsSet => write!(f, "reserved bits set"),
            ProtocolError::UnknownOpcode(n) => write!(f, "reserved opcode 0x{n:x}"),
            ProtocolError::FragmentedControlFrame => write!(f, "fragmented control frame"),
            ProtocolError::OversizedControlFrame => write!(f, "control frame over 125 bytes"),
            ProtocolError::NonMinimalLength => write!(f, "length not minimally encoded"),
            ProtocolError::LengthTopBitSet => write!(f, "64-bit length has its top bit set"),
            ProtocolError::FrameTooLarge => write!(f, "frame exceeds the configured cap"),
            ProtocolError::MessageTooLarge => write!(f, "message exceeds the configured cap"),
            ProtocolError::UnexpectedContinuation => write!(f, "continuation with nothing to continue"),
            ProtocolError::InterleavedDataFrame => write!(f, "data frame inside a fragmented message"),
            ProtocolError::InvalidCloseFrame => write!(f, "malformed close frame"),
            ProtocolError::InvalidUtf8 => write!(f, "payload is not valid UTF-8"),
        }
    }
}

/// Caps. Both are per-connection and both matter: a single huge frame and a
/// million small fragments are two different ways to ask for the same memory.
#[derive(Debug, Clone, Copy)]
pub struct WsLimits {
    pub max_frame: usize,
    pub max_message: usize,
}

impl Default for WsLimits {
    fn default() -> Self {
        WsLimits { max_frame: 1 << 20, max_message: 8 << 20 }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub opcode: OpCode,
    pub fin: bool,
    pub payload: Vec<u8>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Decoded {
    Frame { frame: Frame, consumed: usize },
    /// Not enough bytes yet. The caller reads more and asks again; nothing has
    /// been allocated on the strength of a length it has not received.
    Incomplete,
    Error(ProtocolError),
}

/// Decode one frame from the front of `buf`.
pub fn decode_frame(buf: &[u8], limits: &WsLimits) -> Decoded {
    decode_frame_as(buf, limits, true)
}

/// Decode one frame a SERVER sent — what a client (a peer dialing another
/// instance) reads. §5.1: a server MUST NOT mask, so a masked frame is a
/// protocol error here, as an unmasked one is in [`decode_frame`].
pub fn decode_server_frame(buf: &[u8], limits: &WsLimits) -> Decoded {
    decode_frame_as(buf, limits, false)
}

fn decode_frame_as(buf: &[u8], limits: &WsLimits, expect_masked: bool) -> Decoded {
    if buf.len() < 2 {
        return Decoded::Incomplete;
    }
    let (b0, b1) = (buf[0], buf[1]);

    let fin = b0 & 0x80 != 0;
    if b0 & 0x70 != 0 {
        // No extension is ever negotiated, so a set RSV bit means the peer is
        // framing to a different grammar than the one being parsed.
        return Decoded::Error(ProtocolError::ReservedBitsSet);
    }
    let Some(opcode) = OpCode::from_bits(b0 & 0x0F) else {
        return Decoded::Error(ProtocolError::UnknownOpcode(b0 & 0x0F));
    };

    // ⚠ §5.1: every client→server frame is masked. Not optional, and not a
    // compatibility knob — see the module header. And no server→client frame is.
    let masked = b1 & 0x80 != 0;
    if expect_masked && !masked {
        return Decoded::Error(ProtocolError::Unmasked);
    }
    if !expect_masked && masked {
        return Decoded::Error(ProtocolError::Masked);
    }

    let (payload_len, header_len): (u64, usize) = match b1 & 0x7F {
        126 => {
            if buf.len() < 4 {
                return Decoded::Incomplete;
            }
            let n = u16::from_be_bytes([buf[2], buf[3]]) as u64;
            if n < 126 {
                return Decoded::Error(ProtocolError::NonMinimalLength);
            }
            (n, 4)
        }
        127 => {
            if buf.len() < 10 {
                return Decoded::Incomplete;
            }
            let mut wide = [0u8; 8];
            wide.copy_from_slice(&buf[2..10]);
            let n = u64::from_be_bytes(wide);
            if n & 0x8000_0000_0000_0000 != 0 {
                return Decoded::Error(ProtocolError::LengthTopBitSet);
            }
            if n <= 0xFFFF {
                return Decoded::Error(ProtocolError::NonMinimalLength);
            }
            (n, 10)
        }
        short => (short as u64, 2),
    };

    if opcode.is_control() {
        // §5.5: a control frame must be deliverable without reassembly state,
        // so a close can be handled even mid-message.
        if !fin {
            return Decoded::Error(ProtocolError::FragmentedControlFrame);
        }
        if payload_len > 125 {
            return Decoded::Error(ProtocolError::OversizedControlFrame);
        }
    }

    // ⚠ BEFORE the availability check. Deciding "too big" only once the bytes
    // have arrived means they have to arrive first, and a declared length of
    // 2^60 would keep the reader buffering forever.
    if payload_len > limits.max_frame as u64 {
        return Decoded::Error(ProtocolError::FrameTooLarge);
    }

    let payload_len = payload_len as usize;
    let key_len = if masked { 4 } else { 0 }; // the masking key
    let total = header_len + key_len + payload_len;
    if buf.len() < total {
        return Decoded::Incomplete;
    }

    let mut payload = buf[header_len + key_len..total].to_vec();
    if masked {
        let mask = &buf[header_len..header_len + 4];
        for (i, byte) in payload.iter_mut().enumerate() {
            *byte ^= mask[i & 3];
        }
    }

    if opcode == OpCode::Close {
        if let Err(err) = validate_close_payload(&payload) {
            return Decoded::Error(err);
        }
    }

    Decoded::Frame { frame: Frame { opcode, fin, payload }, consumed: total }
}

/// §5.5.1: a close payload is empty, or a 2-byte code plus a UTF-8 reason.
fn validate_close_payload(payload: &[u8]) -> Result<(), ProtocolError> {
    if payload.is_empty() {
        return Ok(());
    }
    if payload.len() == 1 {
        return Err(ProtocolError::InvalidCloseFrame);
    }
    let code = u16::from_be_bytes([payload[0], payload[1]]);
    if !is_valid_close_code(code) {
        return Err(ProtocolError::InvalidCloseFrame);
    }
    if std::str::from_utf8(&payload[2..]).is_err() {
        return Err(ProtocolError::InvalidUtf8);
    }
    Ok(())
}

/// §7.4: codes a peer may put on the wire.
///
/// 1005 and 1006 are pointedly excluded — they are what a local API reports
/// when no code was *received*, so seeing one in a frame means the peer is
/// claiming a status only the local end can conclude.
fn is_valid_close_code(code: u16) -> bool {
    matches!(code, 1000..=1003 | 1007..=1011 | 3000..=4999)
}

/// A complete application message, or a control frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    Text(String),
    Binary(Vec<u8>),
    Ping(Vec<u8>),
    Pong(Vec<u8>),
    Close { code: Option<u16>, reason: String },
}

/// Reassembles fragments into messages.
///
/// Holds the only mutable per-connection state in this module, which is why it
/// is a type rather than a free function: the fragmentation rules are all
/// statements about what may follow what.
#[derive(Debug)]
pub struct Assembler {
    limits: WsLimits,
    /// The opcode of the message being assembled, if one is open.
    pending: Option<OpCode>,
    buffer: Vec<u8>,
}

impl Assembler {
    pub fn new(limits: WsLimits) -> Self {
        Assembler { limits, pending: None, buffer: Vec::new() }
    }

    /// Is a fragmented message currently open?
    pub fn is_assembling(&self) -> bool {
        self.pending.is_some()
    }

    /// Feed one decoded frame. `Ok(None)` means "more fragments expected".
    pub fn accept(&mut self, frame: Frame) -> Result<Option<Message>, ProtocolError> {
        // Control frames are delivered immediately and do not disturb a
        // fragmented message in progress — that is what makes a ping answerable
        // while a large upload is still arriving.
        if frame.opcode.is_control() {
            return Ok(Some(match frame.opcode {
                OpCode::Ping => Message::Ping(frame.payload),
                OpCode::Pong => Message::Pong(frame.payload),
                OpCode::Close => {
                    let (code, reason) = if frame.payload.len() >= 2 {
                        (
                            Some(u16::from_be_bytes([frame.payload[0], frame.payload[1]])),
                            String::from_utf8_lossy(&frame.payload[2..]).into_owned(),
                        )
                    } else {
                        (None, String::new())
                    };
                    Message::Close { code, reason }
                }
                _ => unreachable!("is_control covers exactly these three"),
            }));
        }

        match (frame.opcode, self.pending) {
            (OpCode::Continuation, None) => return Err(ProtocolError::UnexpectedContinuation),
            // A second data frame while one is open: the peer never sent the
            // FIN for the first, so the two messages would silently merge.
            (OpCode::Text | OpCode::Binary, Some(_)) => {
                return Err(ProtocolError::InterleavedDataFrame)
            }
            (OpCode::Text | OpCode::Binary, None) => self.pending = Some(frame.opcode),
            (OpCode::Continuation, Some(_)) => {}
            _ => unreachable!("control opcodes returned above"),
        }

        if self.buffer.len() + frame.payload.len() > self.limits.max_message {
            // Reset: the connection is about to be closed, and holding a
            // half-message would keep the memory the cap exists to release.
            self.reset();
            return Err(ProtocolError::MessageTooLarge);
        }
        self.buffer.extend_from_slice(&frame.payload);

        if !frame.fin {
            return Ok(None);
        }

        let opcode = self.pending.take().expect("set above");
        let bytes = std::mem::take(&mut self.buffer);
        match opcode {
            OpCode::Text => match String::from_utf8(bytes) {
                Ok(text) => Ok(Some(Message::Text(text))),
                // §8.1: a text message is UTF-8 by definition. Accepting
                // anything else and lossily converting would hand the
                // application bytes the peer never sent.
                Err(_) => Err(ProtocolError::InvalidUtf8),
            },
            _ => Ok(Some(Message::Binary(bytes))),
        }
    }

    fn reset(&mut self) {
        self.pending = None;
        self.buffer = Vec::new();
    }
}

/// Encode a server→client frame.
///
/// Never masked: §5.1 says a server MUST NOT mask, and a client will fail the
/// connection if one does.
pub fn encode_frame(opcode: OpCode, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(payload.len() + 10);
    out.push(0x80 | opcode.as_u8()); // FIN set: nothing here fragments
    // Minimal encoding, which is the same rule the decoder enforces on input.
    if payload.len() < 126 {
        out.push(payload.len() as u8);
    } else if payload.len() <= 0xFFFF {
        out.push(126);
        out.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    } else {
        out.push(127);
        out.extend_from_slice(&(payload.len() as u64).to_be_bytes());
    }
    out.extend_from_slice(payload);
    out
}

/// Encode a client→server frame: masked with `mask` (§5.3: a fresh random
/// key per frame), FIN set. What a peer dialing another instance writes.
pub fn encode_client_frame(opcode: OpCode, payload: &[u8], mask: [u8; 4]) -> Vec<u8> {
    let mut out = Vec::with_capacity(payload.len() + 14);
    out.push(0x80 | opcode.as_u8());
    if payload.len() < 126 {
        out.push(0x80 | payload.len() as u8);
    } else if payload.len() <= 0xFFFF {
        out.push(0x80 | 126);
        out.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    } else {
        out.push(0x80 | 127);
        out.extend_from_slice(&(payload.len() as u64).to_be_bytes());
    }
    out.extend_from_slice(&mask);
    out.extend(payload.iter().enumerate().map(|(i, b)| b ^ mask[i & 3]));
    out
}

pub fn text_frame(text: &str) -> Vec<u8> {
    encode_frame(OpCode::Text, text.as_bytes())
}

pub fn close_frame(code: u16, reason: &str) -> Vec<u8> {
    let mut payload = code.to_be_bytes().to_vec();
    // Truncated to fit the 125-byte control frame limit, which the encoder must
    // respect even when a caller passes a long reason — emitting an oversized
    // control frame would be the same violation this module rejects on input.
    let room = 125 - 2;
    let reason = if reason.len() > room { &reason[..floor_char_boundary(reason, room)] } else { reason };
    payload.extend_from_slice(reason.as_bytes());
    encode_frame(OpCode::Close, &payload)
}

/// Largest index ≤ `max` that does not split a UTF-8 character.
fn floor_char_boundary(text: &str, max: usize) -> usize {
    let mut index = max.min(text.len());
    while index > 0 && !text.is_char_boundary(index) {
        index -= 1;
    }
    index
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;

    const MASK: [u8; 4] = [0xDE, 0xAD, 0xBE, 0xEF];

    /// Build a client frame the way a browser would: masked.
    fn masked(opcode: OpCode, fin: bool, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        out.push(if fin { 0x80 } else { 0x00 } | opcode.as_u8());
        if payload.len() < 126 {
            out.push(0x80 | payload.len() as u8);
        } else if payload.len() <= 0xFFFF {
            out.push(0x80 | 126);
            out.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        } else {
            out.push(0x80 | 127);
            out.extend_from_slice(&(payload.len() as u64).to_be_bytes());
        }
        out.extend_from_slice(&MASK);
        out.extend(payload.iter().enumerate().map(|(i, b)| b ^ MASK[i & 3]));
        out
    }

    fn decode(bytes: &[u8]) -> Decoded {
        decode_frame(bytes, &WsLimits::default())
    }

    fn frame_of(bytes: &[u8]) -> Frame {
        match decode(bytes) {
            Decoded::Frame { frame, .. } => frame,
            other => panic!("expected a frame, got {other:?}"),
        }
    }

    fn error_of(bytes: &[u8]) -> ProtocolError {
        match decode(bytes) {
            Decoded::Error(err) => err,
            other => panic!("expected an error, got {other:?}"),
        }
    }

    // ── handshake ─────────────────────────────────────────────────────

    #[test]
    fn the_accept_key_matches_the_RFC_6455_worked_example() {
        // §1.3's own vector. Getting this wrong means no client ever completes
        // a handshake, so it is worth pinning to the spec's numbers rather than
        // to our own output.
        assert_eq!(accept_key("dGhlIHNhbXBsZSBub25jZQ=="), "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=");
    }

    #[test]
    fn surrounding_whitespace_in_the_key_does_not_change_the_accept() {
        assert_eq!(accept_key(" dGhlIHNhbXBsZSBub25jZQ== "), accept_key("dGhlIHNhbXBsZSBub25jZQ=="));
    }

    #[test]
    fn a_key_that_was_never_16_bytes_is_not_a_valid_key() {
        // The handshake's job is to prove the peer meant to speak WebSocket.
        assert!(is_valid_key("dGhlIHNhbXBsZSBub25jZQ=="));
        assert!(!is_valid_key("c2hvcnQ="), "7 bytes");
        assert!(!is_valid_key("not base64 at all!"));
        assert!(!is_valid_key(""));
    }

    // ── masking ───────────────────────────────────────────────────────

    #[test]
    fn an_UNMASKED_client_frame_is_refused() {
        // ⚠ The rule masking exists for: without it a hostile page can make a
        // browser put attacker-chosen bytes on the wire.
        let mut bytes = masked(OpCode::Text, true, b"hi");
        bytes[1] &= 0x7F; // clear the mask bit
        assert_eq!(error_of(&bytes), ProtocolError::Unmasked);
    }

    #[test]
    fn our_own_SERVER_frames_are_rejected_by_this_decoder() {
        // Not a quirk — the check that the two directions are not symmetric. A
        // decoder that accepted its own output would be accepting unmasked
        // client frames.
        assert_eq!(error_of(&text_frame("hi")), ProtocolError::Unmasked);
    }

    #[test]
    fn a_masked_payload_round_trips() {
        let frame = frame_of(&masked(OpCode::Text, true, b"hello world"));
        assert_eq!(frame.payload, b"hello world");
        assert_eq!(frame.opcode, OpCode::Text);
        assert!(frame.fin);
    }

    #[test]
    fn unmasking_is_applied_across_the_whole_payload() {
        // The mask repeats every 4 bytes; a payload shorter or longer than the
        // key is where an off-by-one in the index shows up.
        for len in [0usize, 1, 3, 4, 5, 7, 8, 200] {
            let payload: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
            assert_eq!(frame_of(&masked(OpCode::Binary, true, &payload)).payload, payload, "len {len}");
        }
    }

    // ── header validity ───────────────────────────────────────────────

    #[test]
    fn a_RESERVED_BIT_is_refused() {
        // No extension is ever negotiated, so a set RSV bit means the peer is
        // framing to a grammar this parser does not implement.
        for bit in [0x40u8, 0x20, 0x10] {
            let mut bytes = masked(OpCode::Text, true, b"x");
            bytes[0] |= bit;
            assert_eq!(error_of(&bytes), ProtocolError::ReservedBitsSet, "bit {bit:#x}");
        }
    }

    #[test]
    fn a_RESERVED_OPCODE_is_refused() {
        for op in [0x3u8, 0x7, 0xB, 0xF] {
            let mut bytes = masked(OpCode::Text, true, b"x");
            bytes[0] = 0x80 | op;
            assert_eq!(error_of(&bytes), ProtocolError::UnknownOpcode(op), "opcode {op:#x}");
        }
    }

    #[test]
    fn a_FRAGMENTED_control_frame_is_refused() {
        // §5.5: a close must be handleable without reassembly state, or a peer
        // could open a fragmented close and never finish it.
        let mut bytes = masked(OpCode::Ping, true, b"x");
        bytes[0] &= 0x7F; // clear FIN
        assert_eq!(error_of(&bytes), ProtocolError::FragmentedControlFrame);
    }

    #[test]
    fn an_OVERSIZED_control_frame_is_refused() {
        let bytes = masked(OpCode::Ping, true, &[b'x'; 126]);
        assert_eq!(error_of(&bytes), ProtocolError::OversizedControlFrame);
        // 125 is the boundary and is legal.
        assert_eq!(frame_of(&masked(OpCode::Ping, true, &[b'x'; 125])).payload.len(), 125);
    }

    // ── length encoding ───────────────────────────────────────────────

    #[test]
    fn a_NON_MINIMAL_16_bit_length_is_refused() {
        // ⚠ Two encodings of one length let two parsers disagree about where a
        // frame ends, which is how frames get smuggled past an intermediary.
        let mut bytes = vec![0x81, 0x80 | 126, 0x00, 0x02];
        bytes.extend_from_slice(&MASK);
        bytes.extend([b'h' ^ MASK[0], b'i' ^ MASK[1]]);
        assert_eq!(error_of(&bytes), ProtocolError::NonMinimalLength);
    }

    #[test]
    fn a_NON_MINIMAL_64_bit_length_is_refused() {
        let mut bytes = vec![0x81, 0x80 | 127];
        bytes.extend_from_slice(&2u64.to_be_bytes());
        bytes.extend_from_slice(&MASK);
        bytes.extend([b'h' ^ MASK[0], b'i' ^ MASK[1]]);
        assert_eq!(error_of(&bytes), ProtocolError::NonMinimalLength);
    }

    #[test]
    fn a_64_bit_length_with_its_TOP_BIT_set_is_refused() {
        // §5.2 requires it clear so no implementation can read the length as a
        // negative number.
        let mut bytes = vec![0x82, 0x80 | 127];
        bytes.extend_from_slice(&0x8000_0000_0000_0001u64.to_be_bytes());
        bytes.extend_from_slice(&MASK);
        assert_eq!(error_of(&bytes), ProtocolError::LengthTopBitSet);
    }

    #[test]
    fn an_ENORMOUS_declared_length_is_refused_WITHOUT_waiting_for_the_payload() {
        // ⚠ The memory-exhaustion guard. The buffer holds 14 bytes and the
        // frame claims a terabyte: if the size check waited for availability,
        // the reader would buffer forever on a frame that never completes.
        let mut bytes = vec![0x82, 0x80 | 127];
        bytes.extend_from_slice(&(1u64 << 40).to_be_bytes());
        bytes.extend_from_slice(&MASK);
        assert_eq!(bytes.len(), 14);
        assert_eq!(error_of(&bytes), ProtocolError::FrameTooLarge);
    }

    #[test]
    fn a_frame_over_the_cap_is_refused_at_the_cap() {
        let limits = WsLimits { max_frame: 100, max_message: 1000 };
        let ok = masked(OpCode::Binary, true, &[0u8; 100]);
        assert!(matches!(decode_frame(&ok, &limits), Decoded::Frame { .. }), "100 is allowed");

        let too_big = masked(OpCode::Binary, true, &[0u8; 101]);
        assert_eq!(
            decode_frame(&too_big, &limits),
            Decoded::Error(ProtocolError::FrameTooLarge)
        );
    }

    // ── incremental decoding ──────────────────────────────────────────

    #[test]
    fn a_partial_frame_is_INCOMPLETE_rather_than_an_error() {
        let bytes = masked(OpCode::Text, true, b"hello world");
        for cut in 0..bytes.len() {
            assert_eq!(decode(&bytes[..cut]), Decoded::Incomplete, "cut at {cut}");
        }
        assert!(matches!(decode(&bytes), Decoded::Frame { .. }));
    }

    #[test]
    fn consumed_counts_ONE_frame_when_two_arrive_together() {
        // TCP does not preserve message boundaries, so two frames landing in
        // one read is ordinary. A wrong `consumed` desynchronises the stream
        // for the rest of the connection.
        let mut bytes = masked(OpCode::Text, true, b"one");
        let first_len = bytes.len();
        bytes.extend(masked(OpCode::Text, true, b"two"));

        let Decoded::Frame { frame, consumed } = decode(&bytes) else { panic!("expected a frame") };
        assert_eq!(frame.payload, b"one");
        assert_eq!(consumed, first_len);
        assert_eq!(frame_of(&bytes[consumed..]).payload, b"two");
    }

    // ── close frames ──────────────────────────────────────────────────

    #[test]
    fn a_ONE_BYTE_close_payload_is_refused() {
        // §5.5.1: a close carries no code, or a whole 2-byte one.
        assert_eq!(
            error_of(&masked(OpCode::Close, true, &[0x03])),
            ProtocolError::InvalidCloseFrame
        );
    }

    #[test]
    fn an_EMPTY_close_payload_is_fine() {
        assert_eq!(frame_of(&masked(OpCode::Close, true, b"")).opcode, OpCode::Close);
    }

    #[test]
    fn close_codes_only_the_LOCAL_end_can_conclude_are_refused_on_the_wire() {
        // 1005/1006 are what an API reports when no code was received, so a
        // peer sending one is claiming a status it cannot observe.
        for code in [1004u16, 1005, 1006, 1012, 2999, 5000] {
            let payload = code.to_be_bytes();
            assert_eq!(
                error_of(&masked(OpCode::Close, true, &payload)),
                ProtocolError::InvalidCloseFrame,
                "code {code}"
            );
        }
        for code in [1000u16, 1003, 1007, 1011, 3000, 4999] {
            let payload = code.to_be_bytes();
            assert_eq!(frame_of(&masked(OpCode::Close, true, &payload)).opcode, OpCode::Close, "code {code}");
        }
    }

    #[test]
    fn a_close_reason_that_is_not_UTF8_is_refused() {
        let mut payload = 1000u16.to_be_bytes().to_vec();
        payload.push(0xFF);
        assert_eq!(error_of(&masked(OpCode::Close, true, &payload)), ProtocolError::InvalidUtf8);
    }

    // ── reassembly ────────────────────────────────────────────────────

    fn assembler() -> Assembler {
        Assembler::new(WsLimits::default())
    }

    fn feed(a: &mut Assembler, opcode: OpCode, fin: bool, payload: &[u8]) -> Result<Option<Message>, ProtocolError> {
        a.accept(Frame { opcode, fin, payload: payload.to_vec() })
    }

    #[test]
    fn a_fragmented_text_message_is_reassembled() {
        let mut a = assembler();
        assert_eq!(feed(&mut a, OpCode::Text, false, b"hel"), Ok(None));
        assert!(a.is_assembling());
        assert_eq!(feed(&mut a, OpCode::Continuation, false, b"lo "), Ok(None));
        assert_eq!(
            feed(&mut a, OpCode::Continuation, true, b"world"),
            Ok(Some(Message::Text("hello world".into())))
        );
        assert!(!a.is_assembling(), "state is released when the message completes");
    }

    #[test]
    fn a_multi_byte_character_SPLIT_across_fragments_is_still_valid() {
        // ⚠ The classic bug: validating UTF-8 per frame rejects legal input,
        // because a fragment boundary may fall mid-character. Validation
        // belongs to the assembled message.
        let mut a = assembler();
        assert_eq!(feed(&mut a, OpCode::Text, false, &[0xC3]), Ok(None));
        assert_eq!(
            feed(&mut a, OpCode::Continuation, true, &[0xA9]),
            Ok(Some(Message::Text("é".into())))
        );
    }

    #[test]
    fn an_INVALID_UTF8_text_message_is_refused() {
        // Lossy conversion would hand the application bytes the peer never sent.
        let mut a = assembler();
        assert_eq!(feed(&mut a, OpCode::Text, true, &[0xFF, 0xFE]), Err(ProtocolError::InvalidUtf8));
    }

    #[test]
    fn a_BINARY_message_may_hold_anything() {
        let mut a = assembler();
        assert_eq!(
            feed(&mut a, OpCode::Binary, true, &[0xFF, 0xFE]),
            Ok(Some(Message::Binary(vec![0xFF, 0xFE])))
        );
    }

    #[test]
    fn a_CONTINUATION_with_nothing_to_continue_is_refused() {
        let mut a = assembler();
        assert_eq!(feed(&mut a, OpCode::Continuation, true, b"x"), Err(ProtocolError::UnexpectedContinuation));
    }

    #[test]
    fn a_new_DATA_FRAME_inside_a_fragmented_message_is_refused() {
        // The peer never sent the first message's FIN, so accepting this would
        // silently merge two messages into one.
        let mut a = assembler();
        assert_eq!(feed(&mut a, OpCode::Text, false, b"open"), Ok(None));
        assert_eq!(feed(&mut a, OpCode::Text, true, b"other"), Err(ProtocolError::InterleavedDataFrame));
    }

    #[test]
    fn a_control_frame_INTERRUPTS_a_fragmented_message_without_disturbing_it() {
        // Which is the entire reason control frames may not be fragmented: a
        // ping stays answerable while a large upload is still arriving.
        let mut a = assembler();
        assert_eq!(feed(&mut a, OpCode::Text, false, b"hel"), Ok(None));
        assert_eq!(feed(&mut a, OpCode::Ping, true, b"p"), Ok(Some(Message::Ping(b"p".to_vec()))));
        assert!(a.is_assembling(), "the ping did not clear the message in progress");
        assert_eq!(
            feed(&mut a, OpCode::Continuation, true, b"lo"),
            Ok(Some(Message::Text("hello".into())))
        );
    }

    #[test]
    fn a_close_frame_carries_its_code_and_reason() {
        let mut a = assembler();
        let mut payload = 1001u16.to_be_bytes().to_vec();
        payload.extend_from_slice(b"going away");
        assert_eq!(
            feed(&mut a, OpCode::Close, true, &payload),
            Ok(Some(Message::Close { code: Some(1001), reason: "going away".into() }))
        );
        assert_eq!(
            feed(&mut a, OpCode::Close, true, b""),
            Ok(Some(Message::Close { code: None, reason: String::new() }))
        );
    }

    #[test]
    fn a_message_assembled_past_the_cap_is_refused_AND_released() {
        // ⚠ A thousand small fragments ask for the same memory as one huge
        // frame, so the per-frame cap does not cover this.
        let mut a = Assembler::new(WsLimits { max_frame: 1 << 20, max_message: 10 });
        assert_eq!(feed(&mut a, OpCode::Binary, false, &[0u8; 8]), Ok(None));
        assert_eq!(feed(&mut a, OpCode::Continuation, false, &[0u8; 8]), Err(ProtocolError::MessageTooLarge));
        assert!(!a.is_assembling(), "the half-message is dropped, not kept");
    }

    // ── encoding ──────────────────────────────────────────────────────

    #[test]
    fn encoded_lengths_are_MINIMAL_at_every_boundary() {
        // The encoder must satisfy the rule the decoder enforces, or this
        // implementation would reject its own frames coming back from a peer
        // that echoed them.
        assert_eq!(encode_frame(OpCode::Binary, &[0u8; 125])[1], 125);
        assert_eq!(encode_frame(OpCode::Binary, &[0u8; 126])[1], 126);
        assert_eq!(encode_frame(OpCode::Binary, &[0u8; 0xFFFF])[1], 126);
        assert_eq!(encode_frame(OpCode::Binary, &[0u8; 0x1_0000])[1], 127);
    }

    #[test]
    fn an_encoded_frame_is_never_masked_and_always_final() {
        let bytes = text_frame("hi");
        assert_eq!(bytes[0] & 0x80, 0x80, "FIN");
        assert_eq!(bytes[1] & 0x80, 0x00, "a server MUST NOT mask");
    }

    #[test]
    fn a_long_close_reason_is_truncated_to_fit_a_control_frame() {
        // Emitting an oversized control frame would be the same violation this
        // module rejects on input.
        let bytes = close_frame(1011, &"x".repeat(500));
        assert_eq!(bytes.len(), 2 + 125);
        assert_eq!(bytes[1], 125);
    }

    #[test]
    fn truncating_a_close_reason_never_splits_a_character() {
        // A cut mid-character would make the payload invalid UTF-8, and the
        // peer would close on us for the frame we sent to close politely.
        let bytes = close_frame(1011, &"é".repeat(200));
        let payload = &bytes[2..];
        assert!(std::str::from_utf8(&payload[2..]).is_ok());
        assert!(payload.len() <= 125);
    }

    #[test]
    fn close_codes_map_to_the_right_refusal() {
        assert_eq!(ProtocolError::Unmasked.close_code(), 1002);
        assert_eq!(ProtocolError::FrameTooLarge.close_code(), 1009);
        assert_eq!(ProtocolError::MessageTooLarge.close_code(), 1009);
        assert_eq!(ProtocolError::InvalidUtf8.close_code(), 1007);
    }

    #[test]
    fn the_DEFAULT_limits_are_bounded() {
        // Asserting the default itself: every other test supplies limits, so a
        // default of usize::MAX would pass all of them.
        let limits = WsLimits::default();
        assert!(limits.max_frame <= 1 << 20);
        assert!(limits.max_message <= 8 << 20);
    }

    // ── the client side (a peer dialing another instance) ─────────────

    #[test]
    fn a_client_frame_round_trips_through_the_server_decoder() {
        for len in [0usize, 5, 125, 126, 300, 0xFFFF, 0x10000] {
            let payload: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
            let bytes = encode_client_frame(OpCode::Binary, &payload, MASK);
            assert_eq!(bytes, masked(OpCode::Binary, true, &payload), "len {len}");
            match decode_frame(&bytes, &WsLimits { max_frame: 1 << 20, max_message: 1 << 20 }) {
                Decoded::Frame { frame, consumed } => {
                    assert_eq!(consumed, bytes.len());
                    assert!(frame.fin);
                    assert_eq!(frame.opcode, OpCode::Binary);
                    assert_eq!(frame.payload, payload);
                }
                other => panic!("len {len}: {other:?}"),
            }
        }
    }

    #[test]
    fn a_server_frame_round_trips_through_the_client_decoder() {
        for len in [0usize, 5, 125, 126, 300, 0xFFFF, 0x10000] {
            let payload: Vec<u8> = (0..len).map(|i| (i % 253) as u8).collect();
            let bytes = encode_frame(OpCode::Text, &payload);
            match decode_server_frame(&bytes, &WsLimits { max_frame: 1 << 20, max_message: 1 << 20 }) {
                Decoded::Frame { frame, consumed } => {
                    assert_eq!(consumed, bytes.len());
                    assert!(frame.fin);
                    assert_eq!(frame.opcode, OpCode::Text);
                    assert_eq!(frame.payload, payload);
                }
                other => panic!("len {len}: {other:?}"),
            }
        }
        let close = close_frame(4401, "unauthorized");
        match decode_server_frame(&close, &WsLimits::default()) {
            Decoded::Frame { frame, .. } => assert_eq!(frame.opcode, OpCode::Close),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_MASKED_server_frame_is_refused_by_the_client() {
        // §5.1: a client MUST close the connection on a masked server frame.
        let bytes = encode_client_frame(OpCode::Text, b"hi", MASK);
        assert_eq!(decode_server_frame(&bytes, &WsLimits::default()), Decoded::Error(ProtocolError::Masked));
        assert_eq!(ProtocolError::Masked.close_code(), 1002);
        // And the server decoder still refuses what a server would send.
        assert_eq!(decode(&encode_frame(OpCode::Text, b"hi")), Decoded::Error(ProtocolError::Unmasked));
    }

    #[test]
    fn the_client_decoder_waits_for_a_whole_unmasked_frame() {
        let bytes = encode_frame(OpCode::Text, b"hello");
        assert_eq!(decode_server_frame(&bytes[..bytes.len() - 1], &WsLimits::default()), Decoded::Incomplete);
        assert_eq!(decode_server_frame(&bytes[..1], &WsLimits::default()), Decoded::Incomplete);
    }
}
