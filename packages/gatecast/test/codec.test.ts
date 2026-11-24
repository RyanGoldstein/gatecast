import { describe, it, expect } from 'vitest';
import { compileOpenApi } from '../src/schema/openapi.js';
import { DescriptorCodec } from '../src/schema/codec.js';

/**
 * The codec's job is to survive the REST↔proto name gap without losing data.
 *
 * The failure it exists to prevent is silent: protobufjs's `fromObject` keys on
 * the proto field name and `verify()` ignores unknown properties, so a REST
 * payload using the JSON spelling encodes to nothing and arrives at the backend
 * with the field simply absent. Nothing errors. Most of these tests are about
 * that.
 */

function codecFor(schemas: Record<string, unknown>, extraPaths: Record<string, unknown> = {}) {
  const result = compileOpenApi({
    openapi: '3.0.0',
    info: { title: 't', version: '1' },
    paths: {
      '/x': {
        post: {
          operationId: 'x',
          responses: { '200': { content: { 'application/json': { schema: { type: 'object' } } } } },
        },
      },
      ...extraPaths,
    },
    components: { schemas },
  });
  return DescriptorCodec.fromDescriptorSet(result.descriptorSet);
}

const DOC = {
  Document: {
    type: 'object',
    required: ['id'],
    properties: {
      id: { type: 'string' },
      pageCount: { type: 'integer', format: 'int32' },
      isLocked: { type: 'boolean' },
      tags: { type: 'array', items: { type: 'string' } },
    },
  },
};

// A schema is only compiled if something references it.
const REF = {
  '/doc': {
    post: {
      operationId: 'doc',
      requestBody: { content: { 'application/json': { schema: { $ref: '#/components/schemas/Document' } } } },
      responses: { '200': { content: { 'application/json': { schema: { $ref: '#/components/schemas/Document' } } } } },
    },
  },
};

describe('camelCase REST payloads survive the round trip', () => {
  it('does NOT drop a camelCase field — the bug this exists for', () => {
    const codec = codecFor(DOC, REF);
    const rest = { id: 'd1', pageCount: 42, isLocked: true };
    const bytes = codec.encode('openapi.Document', rest);
    expect(codec.decode('openapi.Document', bytes)).toEqual(rest);
  });

  it('really encodes the field, rather than round-tripping through nothing', () => {
    // Guards against a codec that loses the value symmetrically and so looks
    // correct: the encoded form must actually be larger.
    const codec = codecFor(DOC, REF);
    const withField = codec.encode('openapi.Document', { id: 'd1', pageCount: 42 });
    const without = codec.encode('openapi.Document', { id: 'd1' });
    expect(withField.length).toBeGreaterThan(without.length);
  });

  it('accepts the proto spelling too, so a gRPC-native caller is not refused', () => {
    const codec = codecFor(DOC, REF);
    const bytes = codec.encode('openapi.Document', { id: 'd1', page_count: 7 });
    expect(codec.decode('openapi.Document', bytes)).toEqual({ id: 'd1', pageCount: 7 });
  });

  it('always emits the REST spelling when decoding', () => {
    const codec = codecFor(DOC, REF);
    const decoded = codec.decode(
      'openapi.Document',
      codec.encode('openapi.Document', { id: 'd1', pageCount: 7 }),
    ) as Record<string, unknown>;
    expect(Object.keys(decoded)).toContain('pageCount');
    expect(Object.keys(decoded)).not.toContain('page_count');
  });

  it('carries repeated fields through', () => {
    const codec = codecFor(DOC, REF);
    const rest = { id: 'd1', tags: ['a', 'b', 'c'] };
    expect(codec.decode('openapi.Document', codec.encode('openapi.Document', rest))).toEqual(rest);
  });
});

describe('nesting', () => {
  const NESTED = {
    Inner: { type: 'object', properties: { innerValue: { type: 'string' } } },
    Outer: {
      type: 'object',
      properties: {
        outerName: { type: 'string' },
        child: { $ref: '#/components/schemas/Inner' },
        children: { type: 'array', items: { $ref: '#/components/schemas/Inner' } },
      },
    },
  };
  const NESTED_REF = {
    '/o': {
      post: {
        operationId: 'o',
        requestBody: { content: { 'application/json': { schema: { $ref: '#/components/schemas/Outer' } } } },
        responses: { '200': { content: { 'application/json': { schema: { $ref: '#/components/schemas/Outer' } } } } },
      },
    },
  };

  it('renames keys inside a nested message', () => {
    const codec = codecFor(NESTED, NESTED_REF);
    const rest = { outerName: 'o', child: { innerValue: 'v' } };
    expect(codec.decode('openapi.Outer', codec.encode('openapi.Outer', rest))).toEqual(rest);
  });

  it('renames keys inside a REPEATED nested message', () => {
    // The nesting is carried by the list, so renaming has to follow it — a
    // message inside an array still needs its keys mapped.
    const codec = codecFor(NESTED, NESTED_REF);
    const rest = { outerName: 'o', children: [{ innerValue: 'a' }, { innerValue: 'b' }] };
    expect(codec.decode('openapi.Outer', codec.encode('openapi.Outer', rest))).toEqual(rest);
  });
});

describe('numeric fidelity', () => {
  const BIG = {
    Big: { type: 'object', properties: { bigValue: { type: 'integer', format: 'int64' } } },
  };
  const BIG_REF = {
    '/b': {
      post: {
        operationId: 'b',
        requestBody: { content: { 'application/json': { schema: { $ref: '#/components/schemas/Big' } } } },
        responses: { '200': { content: { 'application/json': { schema: { $ref: '#/components/schemas/Big' } } } } },
      },
    },
  };

  it('REJECTS a non-integer string on a 64-bit field', () => {
    // `fromObject` would turn this into a perfectly valid `0` — a value that
    // looks fine and carries nothing of what the caller sent. Garbage that
    // encodes cleanly is worse than garbage that is refused.
    const codec = codecFor(BIG, BIG_REF);
    expect(() => codec.encode('openapi.Big', { bigValue: 'notanumber' }))
      .toThrow(/not an integer/);
  });

  it('names the REST key in that error, not the proto one', () => {
    // The caller sent `bigValue`; telling them about `big_value` would send
    // them looking for a field they never wrote.
    const codec = codecFor(BIG, BIG_REF);
    expect(() => codec.encode('openapi.Big', { bigValue: 'x' })).toThrow(/bigValue/);
  });

  it('returns int64 as a STRING rather than losing precision', () => {
    // 2^53 + 1 is not representable as a JS number. Protobuf's canonical JSON
    // mapping specifies a string for 64-bit ints for exactly this reason.
    const codec = codecFor(BIG, BIG_REF);
    const exact = '9007199254740993';
    const decoded = codec.decode(
      'openapi.Big',
      codec.encode('openapi.Big', { bigValue: exact }),
    ) as Record<string, unknown>;
    expect(decoded.bigValue).toBe(exact);
  });
});

describe('errors name what went wrong', () => {
  it('rejects an unknown message type by name', () => {
    const codec = codecFor(DOC, REF);
    expect(() => codec.encode('openapi.Nope', {})).toThrow(/unknown message type "openapi\.Nope"/);
  });

  it('rejects a value of the wrong type rather than encoding nonsense', () => {
    const codec = codecFor(DOC, REF);
    expect(() => codec.encode('openapi.Document', { id: 42 })).toThrow(/openapi\.Document/);
  });
});

describe('explicit presence — a deliberate false is not an absent field', () => {
  it('round-trips isLocked: false', () => {
    // Without proto3 explicit presence, `false` is the default and therefore
    // indistinguishable from unset — so a REST API that means "the user turned
    // this off" cannot say so. Found by the js/rust conformance test
    // disagreeing about this exact payload.
    const codec = codecFor(DOC, REF);
    const rest = { id: 'd1', isLocked: false };
    expect(codec.decode('openapi.Document', codec.encode('openapi.Document', rest))).toEqual(rest);
  });

  it('round-trips a zero and an empty string', () => {
    const codec = codecFor(DOC, REF);
    const rest = { id: '', pageCount: 0 };
    expect(codec.decode('openapi.Document', codec.encode('openapi.Document', rest))).toEqual(rest);
  });

  it('still omits a field that was never set', () => {
    // Presence must distinguish "set to the default" from "absent" in BOTH
    // directions — otherwise every response carries every field.
    const codec = codecFor(DOC, REF);
    const decoded = codec.decode(
      'openapi.Document',
      codec.encode('openapi.Document', { id: 'd1' }),
    ) as Record<string, unknown>;
    expect(Object.keys(decoded)).toEqual(['id']);
  });

  it('does not give a REQUIRED field presence', () => {
    // `id` is required, so it has no synthetic oneof — and an explicit empty
    // string is still carried, because the field is always written.
    const codec = codecFor(DOC, REF);
    const decoded = codec.decode(
      'openapi.Document',
      codec.encode('openapi.Document', { id: '' }),
    ) as Record<string, unknown>;
    expect(decoded).toEqual({ id: '' });
  });
});
