import { describe, it, expect } from 'vitest';
import { compileOpenApi } from '../../src/schema/openapi.js';
import { DescriptorCodec } from '../../src/schema/codec.js';
import { nativeAvailable } from '../../src/native.js';
import { createRequire } from 'node:module';

/**
 * The TypeScript and Rust codecs, on the same descriptor set.
 *
 * Both implement protobuf's canonical proto3 JSON mapping — the TypeScript one
 * by hand over protobufjs (because protobufjs's own object mapping silently
 * drops camelCase fields), the Rust one through `prost-reflect`'s serde support.
 * Two independent implementations agreeing is the only evidence either is right.
 *
 * The property that matters most is **cross-decode**: bytes produced by one
 * engine must decode correctly in the other. Byte equality is stronger and
 * asserted where it holds, but protobuf encoding is not canonical, so
 * interoperability is the real requirement.
 */

interface NativeCodec {
  encode(typeName: string, json: string): Buffer;
  decode(typeName: string, bytes: Buffer): string;
  messageNames(): string[];
}

function loadNativeCodec(descriptorSet: Buffer): NativeCodec {
  const require = createRequire(import.meta.url);
  const native = require('@gatecast/native') as {
    DescriptorCodecNative: new (set: Buffer) => NativeCodec;
  };
  return new native.DescriptorCodecNative(descriptorSet);
}

const SPEC = {
  openapi: '3.0.0',
  info: { title: 'conformance', version: '1' },
  paths: {
    '/d': {
      post: {
        operationId: 'saveDocument',
        requestBody: {
          content: { 'application/json': { schema: { $ref: '#/components/schemas/Document' } } },
        },
        responses: {
          '200': { content: { 'application/json': { schema: { $ref: '#/components/schemas/Document' } } } },
        },
      },
    },
  },
  components: {
    schemas: {
      Author: {
        type: 'object',
        properties: { displayName: { type: 'string' }, emailAddress: { type: 'string' } },
      },
      Document: {
        type: 'object',
        required: ['id'],
        properties: {
          id: { type: 'string' },
          pageCount: { type: 'integer', format: 'int64' },
          revisionNumber: { type: 'integer', format: 'int32' },
          isLocked: { type: 'boolean' },
          score: { type: 'number', format: 'double' },
          tags: { type: 'array', items: { type: 'string' } },
          primaryAuthor: { $ref: '#/components/schemas/Author' },
          contributors: { type: 'array', items: { $ref: '#/components/schemas/Author' } },
        },
      },
    },
  },
};

const compiled = compileOpenApi(SPEC);
const TYPE = 'openapi.Document';

/** Payloads exercising every mapping rule the two engines have to share. */
const PAYLOADS: [string, Record<string, unknown>][] = [
  ['minimal', { id: 'd1' }],
  ['camelCase scalar', { id: 'd1', pageCount: '42' }],
  ['int32 alongside int64', { id: 'd1', revisionNumber: 7, pageCount: '8' }],
  ['boolean', { id: 'd1', isLocked: true }],
  ['double', { id: 'd1', score: 0.5 }],
  ['repeated string', { id: 'd1', tags: ['alpha', 'beta'] }],
  ['nested message', { id: 'd1', primaryAuthor: { displayName: 'Ada', emailAddress: 'a@b.c' } }],
  ['repeated nested', { id: 'd1', contributors: [{ displayName: 'A' }, { displayName: 'B' }] }],
  ['int64 beyond 2^53', { id: 'd1', pageCount: '9007199254740993' }],
  ['everything at once', {
    id: 'd1', pageCount: '900', revisionNumber: 3, isLocked: false, score: 1.25,
    tags: ['x'], primaryAuthor: { displayName: 'Ada' },
    contributors: [{ displayName: 'B', emailAddress: 'b@c.d' }],
  }],
];

describe('codec conformance — descriptor set compiles for both engines', () => {
  it('the compiler produced a usable artifact', () => {
    expect(compiled.ok).toBe(true);
    expect(compiled.descriptorSet.length).toBeGreaterThan(0);
  });

  it.runIf(nativeAvailable())('both engines see the same message types', () => {
    const js = DescriptorCodec.fromDescriptorSet(compiled.descriptorSet);
    const rust = loadNativeCodec(compiled.descriptorSet);
    expect(rust.messageNames()).toContain(TYPE);
    // The JS side has no enumeration API; proving it can address the type is
    // the equivalent assertion.
    expect(() => js.encode(TYPE, { id: 'x' })).not.toThrow();
  });
});

describe.runIf(nativeAvailable())('codec conformance — js vs rust', () => {
  // ⚠ vitest still RUNS a skipped describe's body to collect its tests, so the
  // addon must not be loaded here eagerly: without a loadable binary for this
  // platform (a Mac before the darwin packages are published) the require throws
  // and fails the whole file instead of skipping it.
  const js = DescriptorCodec.fromDescriptorSet(compiled.descriptorSet);
  let loaded: NativeCodec | undefined;
  const rust = {
    decode: (typeName: string, bytes: Buffer): string =>
      (loaded ??= loadNativeCodec(compiled.descriptorSet)).decode(typeName, bytes),
    encode: (typeName: string, json: string): Buffer =>
      (loaded ??= loadNativeCodec(compiled.descriptorSet)).encode(typeName, json),
    messageNames: (): string[] => (loaded ??= loadNativeCodec(compiled.descriptorSet)).messageNames(),
  };

  it.each(PAYLOADS)('%s — rust decodes what js encoded', (_label, payload) => {
    const bytes = js.encode(TYPE, payload);
    const backThroughRust = JSON.parse(rust.decode(TYPE, bytes)) as Record<string, unknown>;
    expect(backThroughRust).toEqual(payload);
  });

  it.each(PAYLOADS)('%s — js decodes what rust encoded', (_label, payload) => {
    const bytes = rust.encode(TYPE, JSON.stringify(payload));
    const backThroughJs = js.decode(TYPE, bytes) as Record<string, unknown>;
    expect(backThroughJs).toEqual(payload);
  });

  it.each(PAYLOADS)('%s — both produce identical bytes', (_label, payload) => {
    // Stronger than interop and not guaranteed by the spec (protobuf encoding
    // is not canonical), but it holds for these shapes — and a divergence here
    // is worth knowing about even when both sides remain interoperable.
    const fromJs = js.encode(TYPE, payload);
    const fromRust = rust.encode(TYPE, JSON.stringify(payload));
    expect(fromJs.toString('base64')).toBe(fromRust.toString('base64'));
  });

  it('both refuse an unknown message type', () => {
    expect(() => js.encode('openapi.Nope', {})).toThrow(/openapi\.Nope/);
    expect(() => rust.encode('openapi.Nope', '{}')).toThrow(/openapi\.Nope/);
  });

  it('both keep an absent field absent rather than materialising a default', () => {
    const bytes = js.encode(TYPE, { id: 'd1' });
    expect(js.decode(TYPE, bytes)).toEqual({ id: 'd1' });
    expect(JSON.parse(rust.decode(TYPE, bytes))).toEqual({ id: 'd1' });
  });

  it('neither loses precision on an int64 past 2^53', () => {
    const exact = '9007199254740993';
    expect(Number(exact).toString()).not.toBe(exact); // the reason this matters
    const viaJs = js.decode(TYPE, js.encode(TYPE, { id: 'd', pageCount: exact }));
    const viaRust = JSON.parse(rust.decode(TYPE, rust.encode(TYPE, JSON.stringify({ id: 'd', pageCount: exact }))));
    expect((viaJs as Record<string, unknown>).pageCount).toBe(exact);
    expect(viaRust.pageCount).toBe(exact);
  });
});
