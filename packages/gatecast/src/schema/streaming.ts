import { GrpcStatus, grpcToHttpStatus } from './transcode.js';
import { TRAILER_FLAG, parseTrailers, type GrpcWebTrailers } from './grpc-web.js';

/**
 * Bridging a gRPC stream to the transports a browser actually has.
 *
 * A server-streaming rpc becomes **SSE**; a client- or bidi-streaming rpc
 * becomes the WebSocket envelope from the request/response work, because SSE is
 * one-directional. OpenAPI cannot express any of this, which is why the compiler
 * reads `x-grpc-streaming`.
 */

// ── Reassembling frames from a byte stream ────────────────────────────

export interface StreamedFrame {
  payload: Buffer;
  /** True for the gRPC-Web trailer frame that ends a call. */
  trailer: boolean;
}

/**
 * Accumulates bytes and yields whole frames.
 *
 * Necessary because a frame has no relationship to a TCP chunk: a 5-byte header
 * can arrive split across two reads, and two frames can arrive in one. Parsing
 * each chunk independently works in every test with small payloads and fails the
 * moment a real message crosses a segment boundary.
 */
export class FrameReader {
  private buffer: Buffer = Buffer.alloc(0);

  /** Feed a chunk; get back whatever frames are now complete. */
  push(chunk: Buffer): StreamedFrame[] {
    this.buffer = this.buffer.length === 0 ? chunk : Buffer.concat([this.buffer, chunk]);

    const frames: StreamedFrame[] = [];
    while (this.buffer.length >= 5) {
      const flag = this.buffer.readUInt8(0);
      const length = this.buffer.readUInt32BE(1);
      if (this.buffer.length < 5 + length) break;

      frames.push({
        // Copied, not sliced: a subarray keeps the whole accumulated buffer
        // alive, so a long stream would retain every byte it has ever seen.
        payload: Buffer.from(this.buffer.subarray(5, 5 + length)),
        trailer: (flag & TRAILER_FLAG) !== 0,
      });
      this.buffer = this.buffer.subarray(5 + length);
    }
    return frames;
  }

  /** Bytes held back because they do not yet form a whole frame. */
  get pending(): number {
    return this.buffer.length;
  }
}

// ── Server streaming → SSE ────────────────────────────────────────────

export interface SseEventOptions {
  event?: string;
  id?: string;
  retry?: number;
}

/**
 * Format a value as one SSE event.
 *
 * **Every line of the payload gets its own `data:` prefix.** An SSE event is
 * terminated by a blank line, so a payload containing a newline — which any
 * pretty-printed or multi-line JSON does — would end the event early and leave
 * the remainder to be parsed as a new one. Compact JSON usually has no newlines,
 * which is exactly why this bug survives testing.
 */
export function toSseEvent(data: unknown, options: SseEventOptions = {}): string {
  const lines: string[] = [];
  if (options.id !== undefined) lines.push(`id: ${options.id}`);
  if (options.event !== undefined) lines.push(`event: ${options.event}`);
  if (options.retry !== undefined) lines.push(`retry: ${options.retry}`);

  const payload = typeof data === 'string' ? data : JSON.stringify(data);
  for (const line of (payload ?? '').split(/\r\n|\r|\n/)) {
    lines.push(`data: ${line}`);
  }

  return lines.join('\n') + '\n\n';
}

/** What a finished stream reports to the client. */
export function sseEndEvent(trailers: GrpcWebTrailers | undefined): string {
  if (!trailers) {
    // No trailer frame means the stream was cut, not that it completed. Saying
    // "ok" here would turn a truncated response into a successful one.
    return toSseEvent(
      { status: GrpcStatus.UNKNOWN, httpStatus: 500, message: 'stream ended without trailers' },
      { event: 'error' },
    );
  }
  const httpStatus = grpcToHttpStatus(trailers.status);
  return toSseEvent(
    { status: trailers.status, httpStatus, message: trailers.message },
    { event: trailers.status === GrpcStatus.OK ? 'end' : 'error' },
  );
}

/**
 * Bridge a gRPC byte stream to SSE text.
 *
 * `decode` turns one protobuf message into the JSON a REST client expects —
 * supplied by the caller so this stays independent of any particular descriptor
 * set.
 */
export async function* grpcStreamToSse(
  chunks: AsyncIterable<Buffer>,
  decode: (message: Buffer) => unknown,
): AsyncIterable<string> {
  const reader = new FrameReader();
  let trailers: GrpcWebTrailers | undefined;

  for await (const chunk of chunks) {
    for (const frame of reader.push(chunk)) {
      if (frame.trailer) {
        trailers = parseTrailers(frame.payload);
        continue;
      }
      yield toSseEvent(decode(frame.payload), { event: 'message' });
    }
  }

  yield sseEndEvent(trailers);
}

// ── Client and bidi streaming → the WebSocket envelope ────────────────

/**
 * One streamed message, in the envelope the WebSocket RPC path already uses.
 *
 * Shares `_ref` with request/response rather than inventing a second
 * correlation scheme — a client with a unary call and a stream in flight on one
 * socket needs them to correlate the same way.
 */
export function wsStreamFrame(ref: string, data: unknown): string {
  return JSON.stringify({ _ref: ref, stream: data });
}

/** The final frame of a stream, carrying the outcome. */
export function wsStreamEnd(ref: string, trailers: GrpcWebTrailers | undefined): string {
  if (!trailers) {
    return JSON.stringify({
      _ref: ref,
      error: { status: 500, message: 'stream ended without trailers' },
    });
  }
  if (trailers.status === GrpcStatus.OK) {
    return JSON.stringify({ _ref: ref, end: { status: GrpcStatus.OK } });
  }
  return JSON.stringify({
    _ref: ref,
    error: { status: grpcToHttpStatus(trailers.status), message: trailers.message, grpcStatus: trailers.status },
  });
}
