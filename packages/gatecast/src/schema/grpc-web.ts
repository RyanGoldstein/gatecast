import { GrpcStatus, frameGrpcMessage, unframeGrpcMessage } from './transcode.js';

/**
 * gRPC-Web framing.
 *
 * The reason this exists separately from gRPC: **a browser cannot read HTTP
 * trailers.** `fetch` and `XMLHttpRequest` expose headers and a body, and
 * nothing else — so gRPC's `grpc-status` trailer, which is where the call's
 * outcome actually lives, is unreachable. gRPC-Web moves it into the body as a
 * final frame flagged `0x80`, which is the whole difference in the wire format.
 *
 * Two content types carry it:
 *
 * - `application/grpc-web+proto` — the frames as bytes.
 * - `application/grpc-web-text` — the same frames base64-encoded, for transports
 *   that cannot carry arbitrary binary (an `EventSource`, or an XHR without
 *   `responseType: 'arraybuffer'`).
 */

/** Set in a frame's first byte to mark it as trailers rather than a message. */
export const TRAILER_FLAG = 0x80;

export type GrpcWebEncoding = 'binary' | 'text';

export function grpcWebContentType(encoding: GrpcWebEncoding): string {
  return encoding === 'text' ? 'application/grpc-web-text' : 'application/grpc-web+proto';
}

/** Recognise a gRPC-Web request by its content type. */
export function parseGrpcWebContentType(contentType: string | undefined): GrpcWebEncoding | null {
  if (!contentType) return null;
  const value = contentType.split(';')[0].trim().toLowerCase();
  if (value === 'application/grpc-web-text') return 'text';
  if (value === 'application/grpc-web' || value === 'application/grpc-web+proto') return 'binary';
  return null;
}

/**
 * Build the trailer frame that ends a gRPC-Web response.
 *
 * The payload is HTTP/1-style header lines — `name: value\r\n` — not protobuf.
 * Omitting this frame entirely is the classic gRPC-Web bug: the browser client
 * receives every message and then hangs, because the call has no recorded
 * outcome and never completes.
 */
export function frameTrailers(
  status: GrpcStatus,
  message?: string,
  extra: Record<string, string> = {},
): Buffer {
  const lines: string[] = [`grpc-status:${status}`];
  if (message !== undefined && message !== '') {
    // Percent-encoded because a status message may contain anything, and a
    // newline would otherwise terminate the header block early.
    lines.push(`grpc-message:${encodeURIComponent(message)}`);
  }
  for (const [name, value] of Object.entries(extra)) {
    lines.push(`${name.toLowerCase()}:${value}`);
  }

  const payload = Buffer.from(lines.join('\r\n') + '\r\n');
  const frame = Buffer.allocUnsafe(5 + payload.length);
  frame.writeUInt8(TRAILER_FLAG, 0);
  frame.writeUInt32BE(payload.length, 1);
  payload.copy(frame, 5);
  return frame;
}

export interface GrpcWebTrailers {
  status: GrpcStatus;
  message?: string;
  metadata: Record<string, string>;
}

export function parseTrailers(payload: Buffer): GrpcWebTrailers {
  const metadata: Record<string, string> = {};
  let status = GrpcStatus.UNKNOWN;
  let message: string | undefined;

  for (const line of payload.toString('utf-8').split(/\r?\n/)) {
    if (!line) continue;
    const at = line.indexOf(':');
    if (at < 0) continue;
    const name = line.slice(0, at).trim().toLowerCase();
    const value = line.slice(at + 1).trim();
    if (name === 'grpc-status') {
      // `Number('')` is 0, which is OK — so an empty or malformed status would
      // report SUCCESS for a call that failed. Only an explicit integer counts;
      // anything else stays UNKNOWN.
      // And only one that fits a status code (32 bits) — the Rust twin's type.
      status = /^\d+$/.test(value) && Number(value) <= 0xffffffff
        ? (Number(value) as GrpcStatus)
        : GrpcStatus.UNKNOWN;
    }
    else if (name === 'grpc-message') message = decodeURIComponent(value);
    else metadata[name] = value;
  }

  return { status, message, metadata };
}

export interface GrpcWebResponse {
  /** Message frames, in order. A unary call has exactly one. */
  messages: Buffer[];
  /** Absent when the stream was cut short — which is itself the diagnosis. */
  trailers?: GrpcWebTrailers;
}

/**
 * Split a gRPC-Web body into its message frames and trailers.
 *
 * Tolerates a truncated tail rather than throwing: a stream cut mid-frame is a
 * network event, not a protocol violation, and the caller needs the messages
 * that did arrive plus the knowledge that trailers never did.
 */
export function parseResponse(body: Buffer): GrpcWebResponse {
  const messages: Buffer[] = [];
  let trailers: GrpcWebTrailers | undefined;
  let rest = body;

  while (rest.length >= 5) {
    const flag = rest.readUInt8(0);
    const length = rest.readUInt32BE(1);
    if (rest.length < 5 + length) break; // truncated tail

    const payload = rest.subarray(5, 5 + length);
    if ((flag & TRAILER_FLAG) !== 0) trailers = parseTrailers(payload);
    else messages.push(Buffer.from(payload));
    rest = rest.subarray(5 + length);
  }

  return { messages, trailers };
}

/** Assemble a complete gRPC-Web response body. */
export function buildResponse(
  messages: readonly Buffer[],
  status: GrpcStatus,
  message?: string,
  metadata?: Record<string, string>,
): Buffer {
  return Buffer.concat([
    ...messages.map((m) => frameGrpcMessage(m)),
    frameTrailers(status, message, metadata),
  ]);
}

// ── The text encoding ─────────────────────────────────────────────────

/**
 * `application/grpc-web-text` is the whole frame sequence base64-encoded.
 *
 * Encoded as ONE run rather than per frame: base64 pads to a 4-character
 * boundary, so encoding frames separately and concatenating produces padding in
 * the middle that a decoder reads as data.
 */
export function encodeText(body: Buffer): string {
  return body.toString('base64');
}

export function decodeText(text: string): Buffer {
  return Buffer.from(text, 'base64');
}

/** Unframe a single gRPC-Web message, for a unary call. */
export function unframeSingle(body: Buffer): Buffer {
  return unframeGrpcMessage(body).message;
}
