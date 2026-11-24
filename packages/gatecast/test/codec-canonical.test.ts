/**
 * The codec speaks canonical proto3 JSON — each case here was a silent loss
 * or a cross-engine disagreement found by `transcoding.conformance.test.ts`,
 * pinned without needing the native addon.
 */
import { describe, expect, it } from 'vitest';
import descriptorExt from 'protobufjs/ext/descriptor/index.js';

import { compileOpenApi } from '../src/schema/openapi.js';
import { DescriptorCodec } from '../src/schema/codec.js';

const json = (schema: unknown) => ({ content: { 'application/json': { schema } } });
const SPEC = {
  openapi: '3.0.0',
  info: { title: 'c', version: '1' },
  paths: { '/n/{id}': { parameters: [{ name: 'id', in: 'path' }], get: { operationId: 'n', parameters: [{ name: 'id', in: 'path', schema: { type: 'integer' } }], responses: { '200': json({ $ref: '#/components/schemas/N' }) } } } },
  components: {
    schemas: {
      N: {
        type: 'object',
        properties: {
          page_count: { type: 'integer', format: 'int64' }, i32: { type: 'integer' }, d: { type: 'number' },
          m: { type: 'object', additionalProperties: { type: 'integer' } }, free: {},
        },
      },
    },
  },
};

const compiled = compileOpenApi(SPEC);
const codec = DescriptorCodec.fromDescriptorSet(compiled.descriptorSet);
const roundTrip = (value: Record<string, unknown>) => codec.decode('openapi.N', codec.encode('openapi.N', value));

describe('the compiled artifact', () => {
  const files = (descriptorExt as unknown as { FileDescriptorSet: { decode(b: Uint8Array): { file: { name: string; package?: string; dependency?: string[]; messageType?: { name: string; field?: { name: string; jsonName?: string }[] }[] }[] } } })
    .FileDescriptorSet.decode(compiled.descriptorSet).file;

  it('⚠ imports the file that holds Struct — a strict reader refuses it otherwise', () => {
    const ours = files.find((f) => f.package === 'openapi')!;
    const wkt = files.find((f) => f.messageType?.some((m) => m.name === 'Struct'))!;
    expect(ours.dependency).toContain(wkt.name);
  });

  it('stamps jsonName on EVERY field, snake_case properties included', () => {
    const n = files.find((f) => f.package === 'openapi')!.messageType!.find((m) => m.name === 'N')!;
    expect(n.field!.find((f) => f.name === 'page_count')!.jsonName).toBe('page_count');
  });

  it('spells Struct fields as the official struct.proto does', () => {
    const value = files.find((f) => f.messageType?.some((m) => m.name === 'Struct'))!.messageType!.find((m) => m.name === 'Value')!;
    expect(value.field!.map((f) => [f.name, f.jsonName])).toContainEqual(['null_value', 'nullValue']);
  });

  it('an operation parameter REPLACES the path-level one of the same name and location', () => {
    expect(compiled.ok).toBe(true);
    expect(compiled.httpRules[0]!.pathParams).toEqual(['id']);
  });
});

describe('the codec', () => {
  it('⚠ refuses an unknown field instead of dropping it', () => {
    expect(() => codec.encode('openapi.N', { nope: 1 })).toThrow(/unknown field "nope"/);
  });

  it('⚠ carries a map and a free-form Struct through intact', () => {
    const value = { m: { additional: { a: 1, b: 2 } }, free: { list: [1, 'x', null, { deep: true }], none: null } };
    expect(roundTrip(value)).toEqual(value);
  });

  it('accepts canonical numeric strings and refuses what does not fit', () => {
    expect(roundTrip({ i32: '5', d: '2.5' })).toEqual({ i32: 5, d: 2.5 });
    expect(() => codec.encode('openapi.N', { i32: 3000000000 })).toThrow(/within int32 range/);
    expect(() => codec.encode('openapi.N', { i32: '1e2' })).toThrow(/not an integer/);
    expect(() => codec.encode('openapi.N', { d: 'abc' })).toThrow(/not a number/);
  });

  it('spells a non-finite double as a STRING, as canonical JSON does', () => {
    expect(roundTrip({ d: 'NaN' })).toEqual({ d: 'NaN' });
    expect(roundTrip({ d: '-Infinity' })).toEqual({ d: '-Infinity' });
  });

  it('reads null as absent', () => {
    expect(roundTrip({ i32: null, page_count: '3' })).toEqual({ page_count: '3' });
  });
});
