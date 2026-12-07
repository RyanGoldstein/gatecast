/**
 * The WebSocket subprotocols gatecast speaks (`docs/TYPED-STREAMS.md`). A
 * socket's protocol is fixed when it opens — what the client offers and the
 * route serves — and never guessed from its frames: a socket offering none of
 * the route's protocols is refused at the handshake. Shared by the server and
 * the browser client, so the two cannot drift. ⇄ Rust
 * `gatecast_core::messaging::GATECAST_JSON`.
 */

/** gatecast messaging: JSON envelopes in text frames. */
export const GATECAST_JSON = 'gatecast.json.v1';

/** The subprotocols in a `Sec-WebSocket-Protocol` header, in order. */
export function offeredProtocols(header: string | readonly string[] | undefined): string[] {
  const values = header === undefined ? [] : Array.isArray(header) ? header : [header as string];
  return values.flatMap((v) => v.split(',')).map((p) => p.trim()).filter((p) => p.length > 0);
}

// ── gatecast.binary.v1 ────────────────────────────────────────────────

/**
 * gatecast messaging with payloads as bytes: binary frames, each
 * `uint32 big-endian H` + `H` bytes of a JSON header + the payload
 * (`docs/TYPED-STREAMS.md`).
 */
export const GATECAST_BINARY = 'gatecast.binary.v1';

/** The longest header a binary frame may carry. ⇄ Rust `MAX_BINARY_HEADER`. */
export const MAX_BINARY_HEADER = 64 * 1024;

/**
 * Fields that describe a binary payload, carried on the message itself (both
 * protocols) and passed through to every subscriber unchanged:
 * `contentType`, `filename`, `correlationId` (ties messages together — a JSON
 * message and the binary payloads that belong to it share one) and `meta` (a
 * small object of the application's own).
 */
export interface BinaryMetadata {
  contentType?: string;
  filename?: string;
  correlationId?: string;
  meta?: Record<string, unknown>;
}

const MAX_TEXT_FIELD = 1024;

export function bytesToBase64(bytes: Uint8Array): string {
  if (typeof Buffer !== 'undefined') return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString('base64');
  let text = '';
  for (let i = 0; i < bytes.length; i += 0x8000) text += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
  return btoa(text);
}

/** Base64 to bytes; undefined for text that is not base64. */
export function base64ToBytes(text: string): Uint8Array | undefined {
  if (!/^[A-Za-z0-9+/]*={0,2}$/.test(text) || text.length % 4 !== 0) return undefined;
  if (typeof Buffer !== 'undefined') return new Uint8Array(Buffer.from(text, 'base64'));
  const raw = atob(text);
  const out = new Uint8Array(raw.length);
  for (let i = 0; i < raw.length; i++) out[i] = raw.charCodeAt(i);
  return out;
}

// Made on first use: loading the served script must not need them.
let encoderInstance: TextEncoder | undefined;
let decoderInstance: TextDecoder | undefined;
const encoder = { encode: (text: string) => (encoderInstance ??= new TextEncoder()).encode(text) };
const decoder = { decode: (bytes: Uint8Array) => (decoderInstance ??= new TextDecoder('utf-8', { fatal: true })).decode(bytes) };

/** One binary frame: the header (a JSON object) and the payload. ⇄ Rust `encode_binary_frame`. */
export function encodeBinaryFrame(header: Record<string, unknown>, payload: Uint8Array = new Uint8Array(0)): Uint8Array {
  const head = encoder.encode(JSON.stringify(header));
  const frame = new Uint8Array(4 + head.length + payload.length);
  new DataView(frame.buffer).setUint32(0, head.length, false);
  frame.set(head, 4);
  frame.set(payload, 4 + head.length);
  return frame;
}

/** A binary frame's header and payload, or why it is not one. ⇄ Rust `decode_binary_frame`. */
export function decodeBinaryFrame(frame: Uint8Array): { header: Record<string, unknown>; payload: Uint8Array } | { error: string } {
  if (frame.length < 4) return { error: 'a binary frame starts with its header length' };
  const length = new DataView(frame.buffer, frame.byteOffset, frame.byteLength).getUint32(0, false);
  if (length > MAX_BINARY_HEADER) return { error: 'the header is longer than 65536 bytes' };
  if (4 + length > frame.length) return { error: 'the header runs past the frame' };
  let header: unknown;
  try {
    header = JSON.parse(decoder.decode(frame.subarray(4, 4 + length)));
  } catch {
    return { error: 'the header is not JSON' };
  }
  if (header === null || typeof header !== 'object' || Array.isArray(header)) return { error: 'the header is not a JSON object' };
  return { header: header as Record<string, unknown>, payload: frame.subarray(4 + length) };
}

/** Why a message's binary metadata is malformed, or undefined. ⇄ Rust `metadata_error`. */
export function metadataError(message: Record<string, unknown>): string | undefined {
  for (const field of ['contentType', 'filename', 'correlationId'] as const) {
    const value = message[field];
    if (value === undefined) continue;
    if (typeof value !== 'string' || value.length === 0 || value.length > MAX_TEXT_FIELD || /[\u0000-\u001f\u007f]/.test(value)) {
      return `${field} must be a non-empty string of at most ${MAX_TEXT_FIELD} characters, without control characters`;
    }
  }
  const meta = message.meta;
  if (meta !== undefined && (meta === null || typeof meta !== 'object' || Array.isArray(meta))) return 'meta must be a JSON object';
  if (message.dataBase64 !== undefined && message.data !== undefined) return 'a message carries data or dataBase64, not both';
  return undefined;
}

/**
 * A client's binary frame as the message the gateway handles: the header,
 * with a payload as `dataBase64` (and `contentType` defaulting to
 * `application/octet-stream`). Throws with the reason a frame is refused.
 * ⇄ Rust `binary_to_message`.
 */
export function binaryToMessage(header: Record<string, unknown>, payload: Uint8Array): Record<string, unknown> {
  if ('dataBase64' in header || 'data' in header) throw new Error('the payload follows the header; the header carries no data or dataBase64');
  const message: Record<string, unknown> = { ...header };
  if (payload.length > 0) {
    message.contentType ??= 'application/octet-stream';
    message.dataBase64 = bytesToBase64(payload);
  }
  const error = metadataError(message);
  if (error) throw new Error(error);
  return message;
}

/**
 * A message the gateway sends, as a binary frame: `dataBase64` becomes the
 * payload; an RPC answer's body (`response.body`) becomes the payload, its
 * content type in `response.contentType`; anything else is a header alone.
 * ⇄ Rust `message_to_binary`.
 */
export function messageToBinary(message: Record<string, unknown>): Uint8Array {
  if (typeof message.dataBase64 === 'string') {
    const bytes = base64ToBytes(message.dataBase64);
    if (bytes) {
      const { dataBase64: _bytes, ...header } = message;
      return encodeBinaryFrame(header, bytes);
    }
  }
  // A backend's reply to a raw message, as the gateway wraps one that is not
  // JSON (`{ contentType, data }`, base64): its bytes.
  const keys = Object.keys(message);
  if (keys.length === 2 && typeof message.contentType === 'string' && typeof message.data === 'string') {
    const bytes = base64ToBytes(message.data);
    if (bytes) return encodeBinaryFrame({ contentType: message.contentType }, bytes);
  }
  const response = message.response as { status?: unknown; headers?: Record<string, unknown>; body?: unknown } | undefined;
  if (typeof message._ref === 'string' && response && typeof response === 'object' && 'body' in response) {
    const { body, ...rest } = response;
    const declared = typeof response.headers?.['content-type'] === 'string' ? response.headers['content-type'] as string : undefined;
    let payload: Uint8Array;
    let contentType: string;
    const wrapped = body as { contentType?: unknown; data?: unknown } | null;
    if (wrapped && typeof wrapped === 'object' && typeof wrapped.contentType === 'string' && typeof wrapped.data === 'string' && Object.keys(wrapped).length === 2) {
      payload = base64ToBytes(wrapped.data) ?? new Uint8Array(0);
      contentType = wrapped.contentType;
    } else if (typeof body === 'string') {
      payload = encoder.encode(body);
      contentType = declared ?? 'text/plain';
    } else {
      payload = encoder.encode(JSON.stringify(body ?? null));
      contentType = 'application/json';
    }
    return encodeBinaryFrame({ ...message, response: { ...rest, contentType } }, payload);
  }
  return encodeBinaryFrame(message);
}
