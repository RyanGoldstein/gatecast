import { describe, it, expect } from 'vitest';
import { compileOpenApi } from '../src/schema/openapi.js';
import {
  Transcoder,
  frameGrpcMessage,
  unframeGrpcMessage,
  grpcToHttpStatus,
  httpToGrpcStatus,
  GrpcStatus,
} from '../src/schema/transcode.js';

const SPEC = {
  openapi: '3.0.0',
  info: { title: 'api', version: '1' },
  paths: {
    '/v1/documents/{id}': {
      get: {
        operationId: 'getDocument',
        parameters: [
          { name: 'id', in: 'path', required: true, schema: { type: 'string' } },
          { name: 'includeBody', in: 'query', schema: { type: 'string' } },
        ],
        responses: {
          '200': { content: { 'application/json': { schema: { $ref: '#/components/schemas/Document' } } } },
        },
      },
    },
    '/v1/documents': {
      post: {
        operationId: 'createDocument',
        requestBody: { content: { 'application/json': { schema: { $ref: '#/components/schemas/Document' } } } },
        responses: {
          '200': { content: { 'application/json': { schema: { $ref: '#/components/schemas/Document' } } } },
        },
      },
    },
  },
  components: {
    schemas: {
      Document: {
        type: 'object',
        properties: {
          id: { type: 'string' },
          title: { type: 'string' },
          pageCount: { type: 'integer', format: 'int32' },
        },
      },
    },
  },
};

const compiled = compileOpenApi(SPEC);
const transcoder = Transcoder.from(compiled.descriptorSet, compiled.httpRules);

describe('gRPC framing', () => {
  it('round-trips a message', () => {
    const payload = Buffer.from('hello');
    const { message, compressed, rest } = unframeGrpcMessage(frameGrpcMessage(payload));
    expect(message.toString()).toBe('hello');
    expect(compressed).toBe(false);
    expect(rest.length).toBe(0);
  });

  it('writes the length BIG-endian', () => {
    // Little-endian would give a length in the gigabytes and a hang rather than
    // an error, so it is worth pinning the byte order explicitly.
    const frame = frameGrpcMessage(Buffer.alloc(258));
    expect(frame.readUInt8(0)).toBe(0);
    expect([frame[1], frame[2], frame[3], frame[4]]).toEqual([0, 0, 1, 2]);
  });

  it('leaves trailing frames in `rest`, since a stream carries several', () => {
    const two = Buffer.concat([frameGrpcMessage(Buffer.from('a')), frameGrpcMessage(Buffer.from('bb'))]);
    const first = unframeGrpcMessage(two);
    expect(first.message.toString()).toBe('a');
    expect(unframeGrpcMessage(first.rest).message.toString()).toBe('bb');
  });

  it('refuses a frame shorter than its own header', () => {
    expect(() => unframeGrpcMessage(Buffer.alloc(3))).toThrow(/5-byte header/);
  });

  it('refuses a frame whose declared length exceeds what is present', () => {
    // Truncation must be an error, not a silently short read.
    const frame = frameGrpcMessage(Buffer.from('hello'));
    expect(() => unframeGrpcMessage(frame.subarray(0, 7))).toThrow(/only 2 are present/);
  });
});

describe('status mapping', () => {
  it('maps the canonical gRPC codes to HTTP', () => {
    expect(grpcToHttpStatus(GrpcStatus.OK)).toBe(200);
    expect(grpcToHttpStatus(GrpcStatus.NOT_FOUND)).toBe(404);
    expect(grpcToHttpStatus(GrpcStatus.PERMISSION_DENIED)).toBe(403);
    expect(grpcToHttpStatus(GrpcStatus.UNAUTHENTICATED)).toBe(401);
    expect(grpcToHttpStatus(GrpcStatus.RESOURCE_EXHAUSTED)).toBe(429);
    expect(grpcToHttpStatus(GrpcStatus.DEADLINE_EXCEEDED)).toBe(504);
    expect(grpcToHttpStatus(GrpcStatus.UNIMPLEMENTED)).toBe(501);
  });

  it('maps HTTP back to gRPC', () => {
    expect(httpToGrpcStatus(204)).toBe(GrpcStatus.OK);
    expect(httpToGrpcStatus(404)).toBe(GrpcStatus.NOT_FOUND);
    expect(httpToGrpcStatus(401)).toBe(GrpcStatus.UNAUTHENTICATED);
    expect(httpToGrpcStatus(502)).toBe(GrpcStatus.INTERNAL);
  });

  it('is NOT round-trip lossless, and that is inherent', () => {
    // Several gRPC codes share one HTTP status, so the distinction between
    // ABORTED and ALREADY_EXISTS cannot survive a trip through HTTP. Pinned so
    // nobody later "fixes" the table into something wrong.
    expect(grpcToHttpStatus(GrpcStatus.ABORTED)).toBe(409);
    expect(grpcToHttpStatus(GrpcStatus.ALREADY_EXISTS)).toBe(409);
    expect(httpToGrpcStatus(409)).toBe(GrpcStatus.ABORTED);
  });
});

describe('route matching', () => {
  it('matches a path template and extracts the parameter', () => {
    const matched = transcoder.match('GET', '/v1/documents/42');
    expect(matched?.rule.rpc).toBe('GetDocument');
    expect(matched?.pathParams).toEqual({ id: '42' });
  });

  it('does not let a placeholder swallow a slash', () => {
    // `{id}` matching `42/versions/3` would route a request nobody declared.
    expect(transcoder.match('GET', '/v1/documents/42/versions/3')).toBeNull();
  });

  it('distinguishes methods on the same path', () => {
    expect(transcoder.match('POST', '/v1/documents')?.rule.rpc).toBe('CreateDocument');
    expect(transcoder.match('DELETE', '/v1/documents')).toBeNull();
  });

  it('ignores the query string when matching', () => {
    expect(transcoder.match('GET', '/v1/documents/7?includeBody=true')?.pathParams).toEqual({ id: '7' });
  });

  it('percent-decodes a path parameter', () => {
    expect(transcoder.match('GET', '/v1/documents/a%20b')?.pathParams).toEqual({ id: 'a b' });
  });

  it('builds the gRPC path from the service and rpc', () => {
    const matched = transcoder.match('GET', '/v1/documents/1')!;
    expect(transcoder.grpcPath(matched.rule)).toBe('/openapi.Api/GetDocument');
  });
});

describe('REST → gRPC', () => {
  it('assembles path and query parameters into the request message', () => {
    const matched = transcoder.match('GET', '/v1/documents/42')!;
    const { path, frame } = transcoder.restToGrpc(matched, { includeBody: 'true' });
    expect(path).toBe('/openapi.Api/GetDocument');

    const { message } = unframeGrpcMessage(frame);
    expect(message.length).toBeGreaterThan(0);
  });

  it('carries a JSON body through', () => {
    const matched = transcoder.match('POST', '/v1/documents')!;
    const { frame } = transcoder.restToGrpc(matched, {}, { title: 'Draft', pageCount: 3 });
    expect(unframeGrpcMessage(frame).message.length).toBeGreaterThan(0);
  });

  it('lets a path parameter win over the same field in the body', () => {
    // The URL is the more specific statement of intent, and it is what the
    // route matched on — a body claiming a different id must not override it.
    const matched = transcoder.match('GET', '/v1/documents/from-url')!;
    const { frame } = transcoder.restToGrpc(matched, {}, { id: 'from-body' });
    const roundTripped = transcoder.grpcToRest_request('GetDocument', frame);
    expect(roundTripped.path).toContain('from-url');
    expect(roundTripped.path).not.toContain('from-body');
  });
});

describe('gRPC → REST', () => {
  it('puts path parameters back into the URL and out of the body', () => {
    const matched = transcoder.match('GET', '/v1/documents/99')!;
    const { frame } = transcoder.restToGrpc(matched);
    const rest = transcoder.grpcToRest_request('GetDocument', frame);

    expect(rest.method).toBe('GET');
    expect(rest.path).toBe('/v1/documents/99');
    // `id` belongs in the URL; leaving it in the body too would be a second,
    // contradictable source of truth.
    expect(rest.body).toBeUndefined();
  });

  it('moves declared query parameters into the query string', () => {
    const matched = transcoder.match('GET', '/v1/documents/5')!;
    const { frame } = transcoder.restToGrpc(matched, { includeBody: 'yes' });
    const rest = transcoder.grpcToRest_request('GetDocument', frame);
    expect(rest.path).toBe('/v1/documents/5?includeBody=yes');
  });

  it('leaves everything else in the body', () => {
    const matched = transcoder.match('POST', '/v1/documents')!;
    const { frame } = transcoder.restToGrpc(matched, {}, { title: 'T', pageCount: 2 });
    const rest = transcoder.grpcToRest_request('CreateDocument', frame);
    expect(rest.body).toEqual({ title: 'T', pageCount: 2 });
  });

  it('percent-encodes a path parameter on the way back out', () => {
    const matched = transcoder.match('GET', '/v1/documents/a%20b')!;
    const { frame } = transcoder.restToGrpc(matched);
    expect(transcoder.grpcToRest_request('GetDocument', frame).path).toBe('/v1/documents/a%20b');
  });

  it('frames a REST response as gRPC', () => {
    const frame = transcoder.restToGrpcResponse('GetDocument', { result: { id: 'd1', title: 'T' } });
    expect(transcoder.grpcToRest('GetDocument', frame)).toEqual({ result: { id: 'd1', title: 'T' } });
  });
});

describe('refusals name the problem', () => {
  it('rejects an unknown rpc', () => {
    expect(() => transcoder.grpcToRest('Nope', frameGrpcMessage(Buffer.alloc(0))))
      .toThrow(/unknown rpc "Nope"/);
  });

  it('rejects a compressed frame rather than handing gzip to the codec', () => {
    // Otherwise the failure surfaces as a confusing protobuf parse error.
    const frame = frameGrpcMessage(Buffer.from('x'));
    frame.writeUInt8(1, 0);
    expect(() => transcoder.grpcToRest('GetDocument', frame)).toThrow(/compressed/);
  });
});
