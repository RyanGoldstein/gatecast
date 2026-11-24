/**
 * Transcoding, TypeScript (`src/schema/*`) against Rust (`gatecast_codec`): the
 * OpenAPI compiler, the transcoder in all four directions, gRPC-Web, and the
 * stream bridges. The compilers are compared by MEANING — the engine-neutral
 * `describeDescriptorSet` — plus their diagnostics and HTTP rules exactly,
 * refusals included; everything else by exact output.
 */
import { describe, expect, it } from 'vitest';
import { createRequire } from 'node:module';

import { compileOpenApi } from '../../src/schema/openapi.js';
import { DescriptorCodec } from '../../src/schema/codec.js';
import {
  Transcoder, frameGrpcMessage, unframeGrpcMessage, grpcToHttpStatus, httpToGrpcStatus, type GrpcStatus,
} from '../../src/schema/transcode.js';
import {
  grpcWebContentType, parseGrpcWebContentType, frameTrailers, parseTrailers, parseResponse, buildResponse,
  encodeText, decodeText, type GrpcWebTrailers,
} from '../../src/schema/grpc-web.js';
import {
  FrameReader, toSseEvent, sseEndEvent, grpcStreamToSse, wsStreamFrame, wsStreamEnd,
} from '../../src/schema/streaming.js';
import type { CompileOptions, HttpRule } from '../../src/schema/types.js';
import { nativeAvailable } from '../../src/native.js';

interface NativeTranscoder {
  match(method: string, path: string): string | null;
  restToGrpc(matched: string, query: string, body?: string): { path: string; frame: Buffer };
  grpcToRest(rpc: string, frame: Buffer): string;
  grpcToRestRequest(rpc: string, frame: Buffer): string;
  restToGrpcResponse(rpc: string, json: string): Buffer;
}
interface Native {
  describeDescriptorSet(set: Buffer): string;
  compileOpenApiNative(doc: string, packageName?: string, serviceName?: string, strict?: boolean):
    { descriptorSet: Buffer; httpRules: string; diagnostics: string; ok: boolean };
  transcodingReplay(script: string): string;
  TranscoderNative: new (set: Buffer, rules: string) => NativeTranscoder;
  DescriptorCodecNative: new (set: Buffer) => { encode(t: string, json: string): Buffer };
}
const native = (): Native => createRequire(import.meta.url)('@gatecast/native') as Native;

const json = (schema: unknown) => ({ content: { 'application/json': { schema } } });
const ref = (name: string) => ({ $ref: `#/components/schemas/${name}` });

const RICH = {
  openapi: '3.0.0',
  info: { title: 'conformance', version: '1' },
  paths: {
    '/v1/docs/{docId}': {
      parameters: [{ name: 'docId', in: 'path' }, { name: 'trace', in: 'header' }],
      get: {
        operationId: 'getDoc',
        // Same name AND location: replaces the path-level one in place.
        parameters: [{ name: 'docId', in: 'path', schema: { type: 'string' } }, { name: 'view', in: 'query' },
          { name: 'limit', in: 'query', schema: { type: 'integer' } }],
        responses: { '201': json(ref('Created')), '200': json(ref('Doc')), default: json({}) },
      },
      put: {
        operationId: 'save-doc',
        requestBody: json(ref('Doc')),
        responses: { '200': json(ref('Doc')) },
      },
      delete: { responses: { '204': {} } },
    },
    '/v1/docs/{docId}/tags': {
      post: { operationId: 'addTags', requestBody: json({ type: 'array', items: { type: 'string' } }), responses: {} },
    },
    '/v1/watch': {
      get: { operationId: 'watch', 'x-grpc-streaming': 'server', responses: { '200': json(ref('Doc')) } },
      post: { operationId: 'getDoc', responses: {} },
    },
    '/v1/sync': { post: { operationId: 'sync', 'x-grpc-streaming': 'bidi', requestBody: json({ allOf: [ref('Doc'), { properties: { cursor: { type: 'string' } } }] }), responses: { '200': json({ type: 'object', properties: { cursor: { type: 'string' } } }) } } },
  },
  components: {
    schemas: {
      Author: { type: 'object', required: ['displayName'], properties: { displayName: { type: 'string' }, emailAddress: { type: 'string' }, manager: ref('Author') } },
      Doc: {
        type: 'object',
        required: ['id'],
        properties: {
          id: { type: 'string' },
          page_count: { type: 'integer', format: 'int64' },
          revisionNumber: { type: 'integer', format: 'int32' },
          isLocked: { type: 'boolean' },
          score: { type: 'number', format: 'float' },
          weight: { type: 'number' },
          blob: { type: 'string', format: 'byte' },
          updated: { type: 'string', format: 'date-time' },
          tags: { type: 'array', items: { type: 'string' } },
          primaryAuthor: ref('Author'),
          contributors: { type: 'array', items: ref('Author') },
          meta: {},
          either: { oneOf: [{ type: 'string' }, { type: 'integer' }] },
          any: { anyOf: [{ type: 'string' }] },
          grid: { type: 'array', items: { type: 'array', items: { type: 'integer' } } },
          labels: { type: 'object', additionalProperties: { type: 'string' } },
          inline: { type: 'object', properties: { note: { type: 'string' } } },
          rows: { type: 'array', items: { type: 'object', properties: { n: { type: 'integer' } } } },
          nothing: { type: 'null' },
          union: { type: ['string', 'null'] },
          missing: ref('Nope'),
          bad: { $ref: 'other.yaml#/Doc' },
        },
      },
      Created: { allOf: [ref('Doc'), { properties: { id: { type: 'integer' } } }, { properties: { createdBy: { type: 'string' } } }] },
    },
  },
};

const SPECS: { label: string; doc: Record<string, unknown>; options?: CompileOptions }[] = [
  { label: 'rich', doc: RICH },
  { label: 'rich, strict, own names', doc: RICH, options: { strict: true, packageName: 'fd.v1', serviceName: 'Docs' } },
  { label: 'empty', doc: { openapi: '3.0.0', info: { title: 'e', version: '1' }, paths: {} } },
  { label: 'REFUSED: a schema named like the service', doc: { paths: { '/a': { get: { operationId: 'x', responses: { '200': json(ref('Api')) } } } }, components: { schemas: { Api: { type: 'object' } } } } },
  { label: 'REFUSED: one name in path and query', doc: { paths: { '/a/{id}': { parameters: [{ name: 'id', in: 'path' }], get: { operationId: 'x', parameters: [{ name: 'id', in: 'query' }], responses: {} } } } } },
];

function tsCompile(doc: Record<string, unknown>, options?: CompileOptions): unknown {
  try {
    const r = compileOpenApi(doc, options);
    return { rules: JSON.parse(JSON.stringify(r.httpRules)), diagnostics: r.diagnostics, ok: r.ok, set: r.descriptorSet };
  } catch (err) {
    return { error: (err as Error).message };
  }
}

function rustCompile(doc: Record<string, unknown>, options?: CompileOptions): unknown {
  try {
    const r = native().compileOpenApiNative(JSON.stringify(doc), options?.packageName, options?.serviceName, options?.strict);
    return { rules: JSON.parse(r.httpRules), diagnostics: JSON.parse(r.diagnostics), ok: r.ok, set: r.descriptorSet };
  } catch (err) {
    return { error: (err as Error).message };
  }
}

describe.runIf(nativeAvailable())('OpenAPI compiler — TypeScript vs Rust', () => {
  it.each(SPECS)('$label: the same rules, diagnostics, refusals and descriptor MEANING', ({ doc, options }) => {
    const ts = tsCompile(doc, options) as { set?: Buffer };
    const rust = rustCompile(doc, options) as { set?: Buffer };
    const meaning = (r: { set?: Buffer }) => r.set ? { ...r, set: JSON.parse(native().describeDescriptorSet(r.set)) } : r;
    expect(meaning(rust)).toEqual(meaning(ts));
  });

  it('the refusal cases ARE refused', () => {
    for (const spec of SPECS.filter((s) => s.label.startsWith('REFUSED'))) {
      expect(tsCompile(spec.doc, spec.options), spec.label).toHaveProperty('error');
    }
  });

  it('⚠ each engine encodes the same bytes from its OWN compiled artifact', () => {
    const ts = compileOpenApi(RICH);
    const rust = native().compileOpenApiNative(JSON.stringify(RICH));
    const payload = {
      id: 'd1', page_count: '9007199254740993', revisionNumber: 7, isLocked: false, score: 0.5, weight: 2.25,
      blob: 'AAEC', tags: ['a', 'b'], primaryAuthor: { displayName: 'Ada', manager: { displayName: 'Bo' } },
      contributors: [{ displayName: 'C' }], meta: { free: [1, 'x', null, { deep: true }] }, labels: { additional: { k: 'v' } }, inline: { note: 'n' },
      rows: [{ n: 1 }],
    };
    const fromTs = DescriptorCodec.fromDescriptorSet(ts.descriptorSet).encode('openapi.Doc', payload);
    const fromRust = new (native().DescriptorCodecNative)(rust.descriptorSet).encode('openapi.Doc', JSON.stringify(payload));
    expect(fromRust.toString('base64')).toBe(fromTs.toString('base64'));
  });
});

// ── The transcoder ─────────────────────────────────────────────────────

const RULES_SPEC = {
  openapi: '3.0.0',
  info: { title: 't', version: '1' },
  paths: {
    '/v1/docs/{docId}': {
      get: { operationId: 'getDoc', parameters: [{ name: 'docId', in: 'path' }, { name: 'view', in: 'query' }, { name: 'limit', in: 'query', schema: { type: 'integer' } }], responses: { '200': json(ref('Doc')) } },
      put: { operationId: 'saveDoc', parameters: [{ name: 'docId', in: 'path' }], requestBody: json(ref('Doc')), responses: { '200': json(ref('Doc')) } },
    },
    '/v1/docs/{docId}/tags': { post: { operationId: 'addTags', parameters: [{ name: 'docId', in: 'path' }], requestBody: json({ type: 'array', items: { type: 'string' } }), responses: {} } },
    '/files/{name}.json': { get: { operationId: 'file', parameters: [{ name: 'name', in: 'path' }], responses: {} } },
  },
  components: { schemas: { Doc: { type: 'object', properties: { docId: { type: 'string' }, title: { type: 'string' }, page_count: { type: 'integer', format: 'int64' }, tags: { type: 'array', items: { type: 'string' } } } } } },
};

const outcome = (work: () => unknown): unknown => {
  try {
    return { ok: work() };
  } catch {
    // Messages differ between protobufjs and prost-reflect; refusing is the contract.
    return { error: true };
  }
};

describe.runIf(nativeAvailable())('Transcoder — TypeScript vs Rust', () => {
  const compiled = compileOpenApi(RULES_SPEC);
  const ts = Transcoder.from(compiled.descriptorSet, compiled.httpRules);
  const rust = () => new (native().TranscoderNative)(compiled.descriptorSet, JSON.stringify(compiled.httpRules));

  const ROUTES: [string, string][] = [
    ['GET', '/v1/docs/d%2F1?view=full'], ['get', '/v1/docs/42'], ['GET', '/v1/docs/42/versions'], ['PUT', '/v1/docs/x'],
    ['POST', '/v1/docs/7/tags'], ['GET', '/files/a.b.json'], ['GET', '/files/.json'], ['DELETE', '/v1/docs/1'],
    ['GET', '/v1/docs/%zz'], ['GET', '/v1/docs/%C3%BC'],
  ];

  it('⚠ the same route for every request — including a malformed escape refused', () => {
    for (const [method, path] of ROUTES) {
      const a = outcome(() => JSON.parse(JSON.stringify(ts.match(method, path))));
      const b = outcome(() => { const m = rust().match(method, path); return m === null ? null : JSON.parse(m); });
      expect(b, `${method} ${path}`).toEqual(a);
    }
  });

  const REQUESTS: { label: string; method: string; path: string; query?: Record<string, string | string[]>; body?: unknown }[] = [
    { label: 'path + query', method: 'GET', path: '/v1/docs/d1', query: { view: 'full', limit: '5', other: 'x' } },
    { label: 'int query as a number', method: 'GET', path: '/v1/docs/d1', query: { limit: 5 as never } },
    { label: 'non-integer query', method: 'GET', path: '/v1/docs/d1', query: { limit: 'five' } },
    { label: 'body flattened, the URL wins', method: 'PUT', path: '/v1/docs/url', body: { docId: 'body', title: 'T', page_count: '12', tags: ['a'] } },
    { label: 'an unknown body field', method: 'PUT', path: '/v1/docs/d1', body: { nope: 1 } },
    { label: 'an int64 that is not an integer', method: 'PUT', path: '/v1/docs/d1', body: { page_count: 'twelve' } },
    { label: 'a non-object body keeps its field', method: 'POST', path: '/v1/docs/7/tags', body: ['x', 'y'] },
    { label: 'no body', method: 'PUT', path: '/v1/docs/d1' },
  ];

  it.each(REQUESTS)('REST → gRPC: $label', ({ method, path, query, body }) => {
    const matched = ts.match(method, path)!;
    const a = outcome(() => { const r = ts.restToGrpc(matched, query ?? {}, body); return { path: r.path, frame: r.frame.toString('base64') }; });
    const b = outcome(() => {
      const r = rust().restToGrpc(JSON.stringify(matched), JSON.stringify(query ?? {}), body === undefined ? undefined : JSON.stringify(body));
      return { path: r.path, frame: r.frame.toString('base64') };
    });
    expect(b).toEqual(a);
  });

  it('gRPC → REST, both ways, and the response framing', () => {
    const codec = DescriptorCodec.fromDescriptorSet(compiled.descriptorSet);
    const response = frameGrpcMessage(codec.encode('openapi.GetDocResponse', { result: { docId: 'd1', page_count: '3', tags: ['a'] } }));
    expect(JSON.parse(rust().grpcToRest('GetDoc', response))).toEqual(ts.grpcToRest('GetDoc', response));

    for (const [rpc, type, message] of [
      ['GetDoc', 'openapi.GetDocRequest', { docId: 'a b/c', view: 'full', limit: 5 }],
      ['SaveDoc', 'openapi.SaveDocRequest', { docId: 'd1', title: 'T', tags: ['x', 'y'] }],
      ['SaveDoc', 'openapi.SaveDocRequest', {}],
    ] as const) {
      const frame = frameGrpcMessage(codec.encode(type, message));
      expect(JSON.parse(rust().grpcToRestRequest(rpc, frame)), rpc).toEqual(JSON.parse(JSON.stringify(ts.grpcToRest_request(rpc, frame))));
    }

    const back = { result: { docId: 'd1', title: 'T' } };
    expect(rust().restToGrpcResponse('GetDoc', JSON.stringify(back)).toString('base64'))
      .toBe(ts.restToGrpcResponse('GetDoc', back).toString('base64'));

    for (const [rpc, frame] of [['Nope', response], ['GetDoc', Buffer.from([1, 0, 0, 0, 0])], ['GetDoc', Buffer.from([0, 0])]] as const) {
      expect(outcome(() => rust().grpcToRest(rpc, frame)), rpc).toEqual(outcome(() => ts.grpcToRest(rpc, frame)));
    }
  });
});

// ── Wire functions ─────────────────────────────────────────────────────

const b = (s: string | Buffer) => Buffer.from(s).toString('base64');
const unb = (s: string) => Buffer.from(s, 'base64');
const trailersOut = (t: GrpcWebTrailers) => ({ status: t.status, metadata: t.metadata, ...(t.message !== undefined ? { message: t.message } : {}) });

async function tsStreamToSse(chunks: Buffer[]): Promise<string[]> {
  async function* gen() { for (const c of chunks) yield c; }
  const out: string[] = [];
  for await (const e of grpcStreamToSse(gen(), (m) => m.toString('utf-8'))) out.push(e);
  return out;
}

type Step = Record<string, unknown> & { op: string };

async function tsStep(s: Step): Promise<unknown> {
  const pairs = (v: unknown) => Object.fromEntries((v as [string, string][] | undefined) ?? []);
  switch (s.op) {
    case 'frame': return b(frameGrpcMessage(unb(s.message as string)));
    case 'unframe': { const u = unframeGrpcMessage(unb(s.frame as string)); return { message: b(u.message), compressed: u.compressed, rest: b(u.rest) }; }
    case 'grpcToHttp': return grpcToHttpStatus(s.status as GrpcStatus);
    case 'httpToGrpc': return httpToGrpcStatus(s.status as number);
    case 'contentType': return grpcWebContentType(s.encoding as 'text' | 'binary');
    case 'parseContentType': return parseGrpcWebContentType((s.value as string | null) ?? undefined);
    case 'frameTrailers': return b(frameTrailers(s.status as GrpcStatus, s.message as string | undefined, pairs(s.extra)));
    case 'parseTrailers': return trailersOut(parseTrailers(unb(s.payload as string)));
    case 'parseResponse': { const r = parseResponse(unb(s.body as string)); return { messages: r.messages.map(b), ...(r.trailers ? { trailers: trailersOut(r.trailers) } : {}) }; }
    case 'buildResponse': return b(buildResponse((s.messages as string[]).map(unb), s.status as GrpcStatus, s.message as string | undefined, pairs(s.metadata)));
    case 'encodeText': return encodeText(unb(s.body as string));
    case 'decodeText': return b(decodeText(s.text as string));
    case 'frameReader': { const r = new FrameReader(); const pushes = (s.chunks as string[]).map((c) => r.push(unb(c)).map((f) => ({ payload: b(f.payload), trailer: f.trailer }))); return { pushes, pending: r.pending }; }
    case 'sseEvent': return toSseEvent(s.json ? JSON.parse(s.data as string) : s.data, s.options as never);
    case 'sseEnd': return sseEndEvent(s.trailers as GrpcWebTrailers | undefined);
    case 'streamToSse': return tsStreamToSse((s.chunks as string[]).map(unb));
    case 'wsFrame': return wsStreamFrame(s.ref as string, JSON.parse(s.data as string));
    case 'wsEnd': return wsStreamEnd(s.ref as string, s.trailers as GrpcWebTrailers | undefined);
    default: throw new Error(`unknown op ${s.op}`);
  }
}

const frames = Buffer.concat([frameGrpcMessage(Buffer.from('one')), frameGrpcMessage(Buffer.from('two')), frameTrailers(0)]);
const notFound = frameTrailers(5, 'no such\ndoc ü', { 'X-Request-Id': 'r1' });
const SCRIPT: Step[] = [
  { op: 'frame', message: b('hello') }, { op: 'frame', message: b('') },
  { op: 'unframe', frame: b(Buffer.concat([frameGrpcMessage(Buffer.from('ab')), Buffer.from('rest')])) },
  { op: 'unframe', frame: b(Buffer.from([1, 0, 0, 0, 1, 9])) }, { op: 'unframe', frame: b(Buffer.from([0, 0, 0])) },
  { op: 'unframe', frame: b(Buffer.from([0, 0, 0, 0, 9, 1])) },
  ...[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 99].map((status) => ({ op: 'grpcToHttp', status })),
  ...[200, 204, 299, 300, 400, 401, 403, 404, 409, 418, 429, 499, 500, 501, 502, 503, 504, 599].map((status) => ({ op: 'httpToGrpc', status })),
  { op: 'contentType', encoding: 'text' }, { op: 'contentType', encoding: 'binary' },
  ...['application/grpc-web-text', 'Application/GRPC-WEB+proto; charset=utf-8', 'application/grpc-web', 'application/grpc', '', null]
    .map((value) => ({ op: 'parseContentType', value })),
  { op: 'frameTrailers', status: 0 }, { op: 'frameTrailers', status: 5, message: 'no such\ndoc ü', extra: [['X-Request-Id', 'r1']] },
  { op: 'frameTrailers', status: 13, message: '' },
  { op: 'parseTrailers', payload: b(notFound.subarray(5)) },
  ...['grpc-status:', 'grpc-status: 7 \r\nfoo: bar\nFoo:baz\n\nnocolon', 'grpc-status:1x', 'grpc-status:99999999999', 'grpc-message:%zz', 'grpc-status:4\r\ngrpc-message:a%20b']
    .map((text) => ({ op: 'parseTrailers', payload: b(text) })),
  { op: 'parseResponse', body: b(frames) }, { op: 'parseResponse', body: b(frames.subarray(0, frames.length - 2)) },
  { op: 'parseResponse', body: b(Buffer.concat([frameGrpcMessage(Buffer.from('x')), notFound])) },
  { op: 'buildResponse', messages: [b('a'), b('bc')], status: 0 }, { op: 'buildResponse', messages: [], status: 3, message: 'bad', metadata: [['k', 'v']] },
  { op: 'encodeText', body: b(frames) }, { op: 'encodeText', body: b('') },
  ...['aGVsbG8=', 'aGVsbG8', 'aGV\nsbG8=junk', '_-8', 'a', '!!!', ''].map((text) => ({ op: 'decodeText', text })),
  { op: 'frameReader', chunks: [b(frames.subarray(0, 3)), b(frames.subarray(3, 9)), b(frames.subarray(9))] },
  { op: 'frameReader', chunks: [b(frames.subarray(0, 4))] },
  { op: 'sseEvent', data: 'plain', json: false, options: {} },
  { op: 'sseEvent', data: 'a\r\nb\rc\nd', json: false, options: { id: '1', event: 'x', retry: 5 } },
  { op: 'sseEvent', data: '{"a":[1,2],"b":"x\\ny"}', json: true, options: { event: 'message' } },
  { op: 'sseEnd' }, { op: 'sseEnd', trailers: { status: 0, metadata: {} } },
  { op: 'sseEnd', trailers: { status: 5, message: 'gone "x"', metadata: {} } }, { op: 'sseEnd', trailers: { status: 14, metadata: {} } },
  { op: 'streamToSse', chunks: [b(frames.subarray(0, 7)), b(frames.subarray(7))] },
  { op: 'streamToSse', chunks: [b(frameGrpcMessage(Buffer.from('only')))] },
  { op: 'streamToSse', chunks: [b(Buffer.concat([frameGrpcMessage(Buffer.from('m')), notFound]))] },
  { op: 'wsFrame', ref: 'r"1', data: '{"a":1}' }, { op: 'wsEnd', ref: 'r1' },
  { op: 'wsEnd', ref: 'r1', trailers: { status: 0, metadata: {} } }, { op: 'wsEnd', ref: 'r1', trailers: { status: 7, message: 'no', metadata: {} } },
  { op: 'wsEnd', ref: 'r1', trailers: { status: 7, metadata: {} } },
];

describe.runIf(nativeAvailable())('gRPC wire, gRPC-Web and streaming — TypeScript vs Rust', () => {
  it('⚠ every operation answers identically, failures included', async () => {
    const rust = JSON.parse(native().transcodingReplay(JSON.stringify(SCRIPT))) as unknown[];
    const ts: unknown[] = [];
    for (const step of SCRIPT) {
      try {
        ts.push({ ok: await tsStep(step) });
      } catch (err) {
        ts.push({ error: (err as Error).message });
      }
    }
    SCRIPT.forEach((step, i) => expect(rust[i], JSON.stringify(step)).toEqual(JSON.parse(JSON.stringify(ts[i]))));
  });
});

// ── Codec acceptance: what canonical proto3 JSON admits, both engines ──

const NUMBERS_SPEC = {
  openapi: '3.0.0',
  info: { title: 'n', version: '1' },
  // The compiler builds only schemas an operation references.
  paths: { '/n': { get: { operationId: 'n', responses: { '200': json(ref('N')) } } } },
  components: {
    schemas: {
      N: {
        type: 'object',
        properties: {
          i32: { type: 'integer' }, i64: { type: 'integer', format: 'int64' }, f: { type: 'number', format: 'float' },
          d: { type: 'number' }, b: { type: 'boolean' }, s: { type: 'string' }, bytes: { type: 'string', format: 'byte' },
          ids: { type: 'array', items: { type: 'integer', format: 'int64' } }, counts: { type: 'array', items: { type: 'integer' } },
          m: { type: 'object', additionalProperties: { type: 'integer' } }, free: {},
        },
      },
    },
  },
};

const VALUES: [string, Record<string, unknown>][] = [
  ['int32 as a string', { i32: '5' }], ['int32 negative string', { i32: '-7' }], ['int32 exponent string', { i32: '1e2' }],
  ['int32 padded string', { i32: ' 5' }], ['int32 fraction', { i32: 1.5 }], ['int32 over range', { i32: 3000000000 }],
  ['int32 at max', { i32: 2147483647 }], ['int32 below min', { i32: -2147483649 }], ['int32 as true', { i32: true }],
  ['int64 as a number', { i64: 42 }], ['int64 string', { i64: '-9007199254740993' }], ['int64 fraction string', { i64: '1.5' }],
  ['double as a string', { d: '2.5' }], ['double exponent string', { d: '1e3' }], ['double NaN', { d: 'NaN' }],
  ['double -Infinity', { d: '-Infinity' }], ['double junk', { d: 'abc' }], ['float as a number', { f: 0.25 }],
  ['bool as a string', { b: 'true' }], ['string as a number', { s: 5 }], ['bytes base64', { bytes: 'AAEC' }],
  ['repeated int64 strings', { ids: ['1', '2'] }], ['repeated int32 strings', { counts: ['3', 4] }],
  ['repeated int32 junk', { counts: ['x'] }], ['map of ints', { m: { additional: { a: 1, b: '2' } } }],
  ['map with junk', { m: { additional: { a: 'x' } } }], ['free-form everything', { free: { a: [1, 'x', null, { b: false }], c: null } }],
  ['free-form scalar', { free: 5 }], ['unknown field', { nope: 1 }], ['null scalar is absent', { i32: null, s: null }],
  ['proto name accepted', { i64: '3' }],
];

describe.runIf(nativeAvailable())('codec acceptance — TypeScript vs Rust', () => {
  it('⚠ the valid cases ARE accepted (not two engines agreeing to refuse everything)', () => {
    const codec = DescriptorCodec.fromDescriptorSet(compileOpenApi(NUMBERS_SPEC).descriptorSet);
    for (const label of ['int32 as a string', 'int64 string', 'double NaN', 'map of ints', 'free-form everything', 'null scalar is absent']) {
      const payload = VALUES.find(([l]) => l === label)![1];
      expect(() => codec.encode('openapi.N', payload), label).not.toThrow();
    }
  });

  const compiled = compileOpenApi(NUMBERS_SPEC);
  const ts = DescriptorCodec.fromDescriptorSet(compiled.descriptorSet);
  const rust = () => new (native().DescriptorCodecNative)(compiled.descriptorSet) as unknown as {
    encode(t: string, json: string): Buffer; decode(t: string, bytes: Buffer): string;
  };

  it.each(VALUES)('%s: accepted or refused by both — and the bytes interchangeable', (label, payload) => {
    const a = outcome(() => ts.encode('openapi.N', payload).toString('base64'));
    const b = outcome(() => rust().encode('openapi.N', JSON.stringify(payload)).toString('base64'));
    expect('ok' in (b as object), 'rust accepted').toBe('ok' in (a as object));
    if (!('ok' in (a as object))) return;
    const fromTs = Buffer.from((a as { ok: string }).ok, 'base64');
    const fromRust = Buffer.from((b as { ok: string }).ok, 'base64');
    // Map entry order on the wire is unspecified by protobuf, so a map (or a
    // Struct, which is one) may differ in bytes; everything else must not.
    if (!label.startsWith('map') && !label.startsWith('free-form')) expect(fromRust.toString('base64')).toBe(fromTs.toString('base64'));
    const decoded = ts.decode('openapi.N', fromTs);
    expect(ts.decode('openapi.N', fromRust), 'ts decodes rust').toEqual(decoded);
    expect(JSON.parse(rust().decode('openapi.N', fromTs)), 'rust decodes ts').toEqual(decoded);
    expect(JSON.parse(rust().decode('openapi.N', fromRust)), 'rust decodes rust').toEqual(decoded);
  });
});
