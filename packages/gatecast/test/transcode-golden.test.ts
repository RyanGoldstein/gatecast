/**
 * The transcoding golden corpus (`test/fixtures/transcode-golden/`): inputs and
 * the exact bytes expected for them, checked in. This engine must reproduce
 * every expectation on its own; the Rust twin is
 * `crates/gatecast-codec/tests/golden.rs`. A change that moved both engines
 * at once fails here and there — regenerate with
 * `scripts/gen-transcode-golden.mjs` only for an intended wire change.
 */
import { describe, it, expect } from 'vitest';
import { readFileSync } from 'node:fs';
import { compileOpenApi } from '../src/schema/openapi.js';
import { Transcoder } from '../src/schema/transcode.js';
import { compileTranscode, withCodecEngine, type RouteTranscode } from '../src/route-transcode.js';
import { fileURLToPath } from 'node:url';
import { nativeBindings } from '../src/native.js';

const DIR = new URL('./fixtures/transcode-golden/', import.meta.url);
const corpus = JSON.parse(readFileSync(new URL('corpus.json', DIR), 'utf8'));
const compiled = compileOpenApi(JSON.parse(readFileSync(new URL('spec.json', DIR), 'utf8')), corpus.options);
const transcoder = Transcoder.from(compiled.descriptorSet, compiled.httpRules);
const hex = (b: Buffer) => b.toString('hex');

describe('transcoding golden corpus — TypeScript', () => {
  it.each(corpus.restToGrpc)('REST → gRPC: $name', (c: { method: string; path: string; query: Record<string, string | string[]>; body?: unknown; expect: { grpcPath: string; frame: string } }) => {
    const out = transcoder.restToGrpc(transcoder.match(c.method, c.path)!, c.query, c.body);
    expect({ grpcPath: out.path, frame: hex(out.frame) }).toEqual(c.expect);
  });

  it.each(corpus.grpcToRestRequest)('gRPC → REST request: $name', (c: { rpc: string; frame: string; expect: { method: string; path: string; body: unknown } }) => {
    const out = transcoder.grpcToRest_request(c.rpc, Buffer.from(c.frame, 'hex'));
    expect({ method: out.method, path: out.path, body: out.body ?? null }).toEqual(c.expect);
    // Key order too: the body is what a backend receives.
    expect(JSON.stringify(out.body ?? null)).toBe(JSON.stringify(c.expect.body));
  });

  it.each(corpus.restToGrpcResponse)('REST → gRPC response: $name', (c: { rpc: string; json: unknown; expect: { frame: string } }) => {
    expect(hex(transcoder.restToGrpcResponse(c.rpc, c.json))).toBe(c.expect.frame);
  });

  it.each(corpus.grpcToRest)('gRPC → REST: $name', (c: { rpc: string; frame: string; expect: { json: unknown } }) => {
    const json = transcoder.grpcToRest(c.rpc, Buffer.from(c.frame, 'hex'));
    expect(JSON.stringify(json)).toBe(JSON.stringify(c.expect.json));
  });
});

/**
 * The `codec` stage's two calls, through each engine a route can run them in
 * (`route-transcode.ts` `Codec`): the JavaScript codec and the Rust one through
 * the addon, each held to the same expected bytes — so choosing
 * `engine: { codec: 'native' }` cannot change what a client or backend sees.
 */
const route: RouteTranscode = compileTranscode('golden', { spec: fileURLToPath(new URL('spec.json', DIR)), expose: 'grpc', ...corpus.options });
const native = nativeBindings()?.TranscoderNative ? withCodecEngine(route, 'native').codec : undefined;
const codecs = [['js', route.codec] as const, ...(native ? [['native', native] as const] : [])];

describe.each(codecs)('the codec stage, %s engine', (_engine, codec) => {
  it.each(corpus.grpcToRestRequest)('gRPC → REST request: $name', (c: { rpc: string; frame: string; expect: { method: string; path: string; body: unknown } }) => {
    const out = codec.grpcToRestRequest(c.rpc, Buffer.from(c.frame, 'hex'));
    expect({ method: out.method, path: out.path, body: out.body ?? null }).toEqual(c.expect);
    expect(JSON.stringify(out.body ?? null)).toBe(JSON.stringify(c.expect.body));
  });

  it.each(corpus.restToGrpcResponse)('REST → gRPC response: $name', (c: { rpc: string; json: unknown; expect: { frame: string } }) => {
    expect(hex(codec.restToGrpcResponse(c.rpc, c.json))).toBe(c.expect.frame);
  });
});

it('⚠ the native codec is really tested here when the addon is built', () => {
  // Without the addon the native rows are skipped; the gate builds it first.
  if (nativeBindings()) expect(codecs.map(([engine]) => engine)).toEqual(['js', 'native']);
});
