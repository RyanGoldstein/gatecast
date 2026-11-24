import { describe, it, expect } from 'vitest';
import {
  TRAILER_FLAG,
  buildResponse,
  decodeText,
  encodeText,
  frameTrailers,
  grpcWebContentType,
  parseGrpcWebContentType,
  parseResponse,
  parseTrailers,
} from '../src/schema/grpc-web.js';
import { GrpcStatus, frameGrpcMessage } from '../src/schema/transcode.js';

describe('content types', () => {
  it('recognises both gRPC-Web spellings and the text variant', () => {
    expect(parseGrpcWebContentType('application/grpc-web')).toBe('binary');
    expect(parseGrpcWebContentType('application/grpc-web+proto')).toBe('binary');
    expect(parseGrpcWebContentType('application/grpc-web-text')).toBe('text');
  });

  it('ignores parameters and case', () => {
    expect(parseGrpcWebContentType('Application/GRPC-Web-Text; charset=utf-8')).toBe('text');
  });

  it('does NOT claim plain gRPC', () => {
    // Plain gRPC keeps its trailers in HTTP trailers; treating it as gRPC-Web
    // would append a trailer frame the client reads as a message.
    expect(parseGrpcWebContentType('application/grpc')).toBeNull();
    expect(parseGrpcWebContentType('application/json')).toBeNull();
    expect(parseGrpcWebContentType(undefined)).toBeNull();
  });

  it('round-trips its own content type', () => {
    for (const encoding of ['binary', 'text'] as const) {
      expect(parseGrpcWebContentType(grpcWebContentType(encoding))).toBe(encoding);
    }
  });
});

describe('the trailer frame', () => {
  it('is flagged 0x80 so it is not read as a message', () => {
    const frame = frameTrailers(GrpcStatus.OK);
    expect(frame.readUInt8(0)).toBe(TRAILER_FLAG);
  });

  it('carries header LINES, not protobuf', () => {
    const frame = frameTrailers(GrpcStatus.NOT_FOUND, 'no such document');
    const payload = frame.subarray(5).toString();
    expect(payload).toContain('grpc-status:5');
    expect(payload).toContain('grpc-message:');
  });

  it('percent-encodes the message, so a newline cannot end the block early', () => {
    const frame = frameTrailers(GrpcStatus.INTERNAL, 'line one\r\nname:injected');
    const parsed = parseTrailers(frame.subarray(5));
    expect(parsed.message).toBe('line one\r\nname:injected');
    // The injected header must NOT have become metadata.
    expect(parsed.metadata.name).toBeUndefined();
  });

  it('omits grpc-message when there is nothing to say', () => {
    expect(frameTrailers(GrpcStatus.OK).subarray(5).toString()).not.toContain('grpc-message');
  });

  it('carries extra metadata lower-cased', () => {
    const frame = frameTrailers(GrpcStatus.OK, undefined, { 'X-Request-Id': 'abc' });
    expect(parseTrailers(frame.subarray(5)).metadata['x-request-id']).toBe('abc');
  });

  it('does NOT read a malformed status as OK', () => {
    // `Number('')` is 0, which is OK — so an empty or non-numeric status would
    // report SUCCESS for a call that failed. The most dangerous possible default.
    expect(parseTrailers(Buffer.from('grpc-status:\r\n')).status).toBe(GrpcStatus.UNKNOWN);
    expect(parseTrailers(Buffer.from('grpc-status:banana\r\n')).status).toBe(GrpcStatus.UNKNOWN);
    expect(parseTrailers(Buffer.from('grpc-status:-1\r\n')).status).toBe(GrpcStatus.UNKNOWN);
  });

  it('reads a valid status normally', () => {
    expect(parseTrailers(Buffer.from('grpc-status:0\r\n')).status).toBe(GrpcStatus.OK);
    expect(parseTrailers(Buffer.from('grpc-status:5\r\n')).status).toBe(GrpcStatus.NOT_FOUND);
  });

  it('treats ABSENT trailers as unknown, not as success', () => {
    expect(parseTrailers(Buffer.from('')).status).toBe(GrpcStatus.UNKNOWN);
  });
});

describe('response assembly', () => {
  it('puts messages before trailers and parses both back', () => {
    const body = buildResponse([Buffer.from('one'), Buffer.from('two')], GrpcStatus.OK);
    const parsed = parseResponse(body);
    expect(parsed.messages.map((m) => m.toString())).toEqual(['one', 'two']);
    expect(parsed.trailers?.status).toBe(GrpcStatus.OK);
  });

  it('carries a non-OK status and its message', () => {
    const body = buildResponse([], GrpcStatus.PERMISSION_DENIED, 'not yours');
    const parsed = parseResponse(body);
    expect(parsed.trailers?.status).toBe(GrpcStatus.PERMISSION_DENIED);
    expect(parsed.trailers?.message).toBe('not yours');
    expect(parsed.messages).toHaveLength(0);
  });

  it('reports MISSING trailers rather than inventing OK', () => {
    // A response with no trailer frame is the classic gRPC-Web bug: the browser
    // receives every message and then hangs, because the call has no recorded
    // outcome. `trailers: undefined` is the diagnosis, so it must not be faked.
    const body = frameGrpcMessage(Buffer.from('only a message'));
    const parsed = parseResponse(body);
    expect(parsed.messages).toHaveLength(1);
    expect(parsed.trailers).toBeUndefined();
  });

  it('keeps the messages that arrived when the stream was cut mid-frame', () => {
    // A truncated tail is a network event, not a protocol violation — the caller
    // needs what did arrive plus the knowledge that trailers did not.
    const complete = buildResponse([Buffer.from('first')], GrpcStatus.OK);
    const parsed = parseResponse(complete.subarray(0, complete.length - 3));
    expect(parsed.messages.map((m) => m.toString())).toEqual(['first']);
    expect(parsed.trailers).toBeUndefined();
  });
});

describe('the text encoding', () => {
  it('round-trips a whole body', () => {
    const body = buildResponse([Buffer.from('hello')], GrpcStatus.OK);
    expect(decodeText(encodeText(body)).equals(body)).toBe(true);
  });

  it('encodes the frame sequence as ONE run, not frame by frame', () => {
    // base64 pads to a 4-character boundary, so encoding frames separately and
    // concatenating puts padding in the middle that a decoder reads as data.
    const body = buildResponse([Buffer.from('a'), Buffer.from('bb')], GrpcStatus.OK);
    const whole = encodeText(body);
    expect(whole).not.toContain('=='); // no interior padding
    expect(parseResponse(decodeText(whole)).messages.map((m) => m.toString())).toEqual(['a', 'bb']);
  });

  it('survives a decode of what a browser would send back', () => {
    const body = buildResponse([Buffer.from('payload')], GrpcStatus.OK);
    const asText = encodeText(body);
    const parsed = parseResponse(decodeText(asText));
    expect(parsed.messages[0].toString()).toBe('payload');
    expect(parsed.trailers?.status).toBe(GrpcStatus.OK);
  });
});
