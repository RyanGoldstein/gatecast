import { describe, it, expect } from 'vitest';
import {
  FrameReader,
  grpcStreamToSse,
  sseEndEvent,
  toSseEvent,
  wsStreamEnd,
  wsStreamFrame,
} from '../src/schema/streaming.js';
import { GrpcStatus, frameGrpcMessage } from '../src/schema/transcode.js';
import { frameTrailers, parseTrailers } from '../src/schema/grpc-web.js';

describe('FrameReader — frames do not respect chunk boundaries', () => {
  it('yields a whole frame from one chunk', () => {
    const reader = new FrameReader();
    const frames = reader.push(frameGrpcMessage(Buffer.from('hello')));
    expect(frames.map((f) => f.payload.toString())).toEqual(['hello']);
    expect(reader.pending).toBe(0);
  });

  it('reassembles a frame split ACROSS chunks', () => {
    // The failure this prevents: parsing each chunk independently works for
    // every small payload and breaks the moment a message crosses a segment
    // boundary.
    const reader = new FrameReader();
    const frame = frameGrpcMessage(Buffer.from('split across reads'));
    expect(reader.push(frame.subarray(0, 3))).toHaveLength(0);
    expect(reader.push(frame.subarray(3, 9))).toHaveLength(0);
    const done = reader.push(frame.subarray(9));
    expect(done.map((f) => f.payload.toString())).toEqual(['split across reads']);
  });

  it('holds back a header split mid-way', () => {
    const reader = new FrameReader();
    expect(reader.push(Buffer.from([0, 0, 0]))).toHaveLength(0);
    expect(reader.pending).toBe(3);
  });

  it('yields SEVERAL frames arriving in one chunk', () => {
    const reader = new FrameReader();
    const both = Buffer.concat([
      frameGrpcMessage(Buffer.from('one')),
      frameGrpcMessage(Buffer.from('two')),
    ]);
    expect(reader.push(both).map((f) => f.payload.toString())).toEqual(['one', 'two']);
  });

  it('flags the trailer frame', () => {
    const reader = new FrameReader();
    const frames = reader.push(
      Buffer.concat([frameGrpcMessage(Buffer.from('m')), frameTrailers(GrpcStatus.OK)]),
    );
    expect(frames.map((f) => f.trailer)).toEqual([false, true]);
    expect(parseTrailers(frames[1].payload).status).toBe(GrpcStatus.OK);
  });

  it('copies payloads rather than keeping a view of the whole stream', () => {
    // A subarray keeps the ENTIRE accumulated buffer alive, so a long stream
    // would retain every byte it has ever seen. Measured above Node's 8 KB
    // buffer pool, since a pooled allocation reports the pool's size either way
    // and would make this assertion meaningless.
    const big = Buffer.alloc(32 * 1024, 7);
    const reader = new FrameReader();
    const stream = Buffer.concat([
      frameGrpcMessage(big),
      frameGrpcMessage(Buffer.alloc(32 * 1024, 9)),
    ]);
    const frames = reader.push(stream);

    expect(frames).toHaveLength(2);
    // An exactly-sized allocation means a copy; anything near `stream.length`
    // would mean a view onto the accumulated buffer.
    expect(frames[0].payload.buffer.byteLength).toBe(frames[0].payload.length);
    expect(frames[0].payload.buffer.byteLength).toBeLessThan(stream.length);
  });
});

describe('SSE formatting', () => {
  it('emits a terminated event', () => {
    expect(toSseEvent({ a: 1 })).toBe('data: {"a":1}\n\n');
  });

  it('prefixes EVERY line of a multi-line payload', () => {
    // An SSE event ends at a blank line, so an embedded newline would terminate
    // it early and leave the rest to be parsed as another event. Compact JSON
    // usually has no newlines, which is exactly why this survives testing.
    const event = toSseEvent('first\nsecond');
    expect(event).toBe('data: first\ndata: second\n\n');
    expect(event.split('\n\n')).toHaveLength(2); // exactly one event
  });

  it('handles CRLF and bare CR the same way', () => {
    expect(toSseEvent('a\r\nb\rc')).toBe('data: a\ndata: b\ndata: c\n\n');
  });

  it('carries event, id and retry', () => {
    expect(toSseEvent({ x: 1 }, { event: 'message', id: '7', retry: 3000 }))
      .toBe('id: 7\nevent: message\nretry: 3000\ndata: {"x":1}\n\n');
  });
});

describe('stream termination', () => {
  it('reports a clean finish as `end`', () => {
    const event = sseEndEvent({ status: GrpcStatus.OK, metadata: {} });
    expect(event).toContain('event: end');
    expect(event).toContain('"httpStatus":200');
  });

  it('reports a failure as `error` with the mapped HTTP status', () => {
    const event = sseEndEvent({ status: GrpcStatus.NOT_FOUND, message: 'gone', metadata: {} });
    expect(event).toContain('event: error');
    expect(event).toContain('"httpStatus":404');
    expect(event).toContain('gone');
  });

  it('treats MISSING trailers as an error, never as success', () => {
    // A stream with no trailer frame was cut, not completed. Reporting `end`
    // would turn a truncated response into a successful one.
    const event = sseEndEvent(undefined);
    expect(event).toContain('event: error');
    expect(event).toContain('without trailers');
  });
});

describe('grpcStreamToSse', () => {
  async function* chunks(...parts: Buffer[]): AsyncIterable<Buffer> {
    for (const part of parts) yield part;
  }
  const decode = (message: Buffer) => ({ value: message.toString() });

  it('emits one event per message and then an end event', async () => {
    const stream = grpcStreamToSse(
      chunks(
        frameGrpcMessage(Buffer.from('a')),
        frameGrpcMessage(Buffer.from('b')),
        frameTrailers(GrpcStatus.OK),
      ),
      decode,
    );
    const out: string[] = [];
    for await (const event of stream) out.push(event);

    expect(out).toHaveLength(3);
    expect(out[0]).toContain('"value":"a"');
    expect(out[1]).toContain('"value":"b"');
    expect(out[2]).toContain('event: end');
  });

  it('works when frames are split across chunks arbitrarily', async () => {
    const whole = Buffer.concat([
      frameGrpcMessage(Buffer.from('first')),
      frameGrpcMessage(Buffer.from('second')),
      frameTrailers(GrpcStatus.OK),
    ]);
    // One byte at a time — the worst case a network can produce.
    const byteByByte = Array.from(whole).map((b) => Buffer.from([b]));
    const out: string[] = [];
    for await (const event of grpcStreamToSse(chunks(...byteByByte), decode)) out.push(event);

    expect(out).toHaveLength(3);
    expect(out[0]).toContain('first');
    expect(out[1]).toContain('second');
  });

  it('still emits an end event when the stream carried nothing', async () => {
    const out: string[] = [];
    for await (const event of grpcStreamToSse(chunks(frameTrailers(GrpcStatus.OK)), decode)) {
      out.push(event);
    }
    expect(out).toHaveLength(1);
    expect(out[0]).toContain('event: end');
  });
});

describe('the WebSocket envelope', () => {
  it('correlates a streamed message with _ref, like a unary call', () => {
    // Sharing `_ref` rather than inventing a second scheme: a client with a
    // unary call and a stream in flight on one socket needs them to correlate
    // the same way.
    expect(JSON.parse(wsStreamFrame('a1', { n: 1 }))).toEqual({ _ref: 'a1', stream: { n: 1 } });
  });

  it('ends a clean stream with `end`', () => {
    expect(JSON.parse(wsStreamEnd('a1', { status: GrpcStatus.OK, metadata: {} })))
      .toEqual({ _ref: 'a1', end: { status: 0 } });
  });

  it('ends a failed stream with `error`, carrying both status systems', () => {
    const frame = JSON.parse(wsStreamEnd('a1', {
      status: GrpcStatus.PERMISSION_DENIED, message: 'nope', metadata: {},
    }));
    expect(frame._ref).toBe('a1');
    expect(frame.error.status).toBe(403);
    expect(frame.error.grpcStatus).toBe(GrpcStatus.PERMISSION_DENIED);
    expect(frame.error.message).toBe('nope');
  });

  it('treats missing trailers as an error here too', () => {
    expect(JSON.parse(wsStreamEnd('a1', undefined)).error.status).toBe(500);
  });
});
