import { describe, it, expect } from 'vitest';
import { compileOpenApi, pascal, snake } from '../src/schema/openapi.js';
import protobuf from 'protobufjs';
import descriptorExt from 'protobufjs/ext/descriptor/index.js';

/**
 * The compiler's job is to produce a descriptor set BOTH engines can read, and
 * to report every construct protobuf cannot express rather than dropping it.
 * These tests are about the second half as much as the first — a silent loss is
 * the failure mode that matters, because it surfaces as wrong data at runtime.
 */

const doc = (extra: Record<string, unknown> = {}) => ({
  openapi: '3.0.0',
  info: { title: 'test', version: '1' },
  paths: {},
  components: { schemas: {} },
  ...extra,
});

/** Field type numbers from descriptor.proto, for readable assertions. */
const FIELD_TYPE = { INT64: 3, STRING: 9, MESSAGE: 11, INT32: 5, BOOL: 8 } as const;
const LABEL = { OPTIONAL: 1, REQUIRED: 2, REPEATED: 3 } as const;

interface RawField {
  name: string;
  jsonName?: string;
  type: number;
  label: number;
}

/** Pull one message's fields straight out of the encoded descriptor set. */
function documentFields(descriptorSet: Buffer, message = 'Document'): Map<string, RawField> {
  const decoded = decode(descriptorSet) as unknown as {
    file: { messageType?: { name: string; field?: RawField[] }[] }[];
  };
  for (const file of decoded.file) {
    for (const type of file.messageType ?? []) {
      if (type.name === message) {
        return new Map((type.field ?? []).map((f) => [f.name, f]));
      }
    }
  }
  throw new Error(`message ${message} not found in descriptor set`);
}

/** Decode the emitted set back, so assertions are on the real artifact. */
function decode(descriptorSet: Buffer) {
  const ext = descriptorExt as unknown as {
    FileDescriptorSet: { decode(buf: Uint8Array): unknown };
  };
  return ext.FileDescriptorSet.decode(descriptorSet) as {
    file: { messageType?: { name: string; field?: { name: string; type: string }[] }[];
            service?: { name: string; method?: { name: string; inputType: string }[] }[] }[];
  };
}

describe('compileOpenApi — the happy path', () => {
  const spec = doc({
    paths: {
      '/v1/documents/{id}': {
        get: {
          operationId: 'getDocument',
          parameters: [
            { name: 'id', in: 'path', required: true, schema: { type: 'string' } },
            { name: 'includeBody', in: 'query', schema: { type: 'boolean' } },
          ],
          responses: {
            '200': {
              content: {
                'application/json': { schema: { $ref: '#/components/schemas/Document' } },
              },
            },
          },
        },
      },
    },
    components: {
      schemas: {
        Document: {
          type: 'object',
          required: ['id'],
          properties: {
            id: { type: 'string' },
            title: { type: 'string' },
            pageCount: { type: 'integer', format: 'int64' },
            tags: { type: 'array', items: { type: 'string' } },
          },
        },
      },
    },
  });

  it('emits a decodable FileDescriptorSet', () => {
    const result = compileOpenApi(spec);
    expect(result.ok).toBe(true);
    expect(result.descriptorSet.length).toBeGreaterThan(0);
    const decoded = decode(result.descriptorSet);
    expect(decoded.file.length).toBeGreaterThan(0);
  });

  it('turns a path+method into an rpc with a merged request message', () => {
    const result = compileOpenApi(spec);
    const rule = result.httpRules[0];
    expect(rule.rpc).toBe('GetDocument');
    expect(rule.method).toBe('GET');
    expect(rule.path).toBe('/v1/documents/{id}');
    // Path and query params merge into ONE message, mirroring gRPC-Gateway's
    // `body: "*"` rule — the rpc takes a single input.
    expect(rule.pathParams).toEqual(['id']);
    expect(rule.queryParams).toEqual(['includeBody']);
  });

  it('maps scalar formats to the right protobuf types', () => {
    // Asserted on the RAW descriptor, not a protobufjs round-trip: that applies
    // its own naming conventions and erases the very distinction being checked.
    // The descriptor is what the Rust side reads.
    const fields = documentFields(compileOpenApi(spec).descriptorSet);
    expect(fields.get('page_count')?.type).toBe(FIELD_TYPE.INT64);
    expect(fields.get('id')?.type).toBe(FIELD_TYPE.STRING);
    expect(fields.get('tags')?.label).toBe(LABEL.REPEATED);
  });

  it('keeps the REST spelling as jsonName while the field is snake_case', () => {
    const fields = documentFields(compileOpenApi(spec).descriptorSet);
    // The wire is protobuf, but the REST side still sends `pageCount`.
    expect(fields.get('page_count')?.jsonName).toBe('pageCount');
    // Left EMPTY when it would equal the field name — standard descriptor
    // practice, and why a reader must fall back to the field name rather than
    // trusting jsonName to be populated.
    expect(fields.get('id')?.jsonName || 'id').toBe('id');
  });

  it('resolves a $ref once, even when several operations share it', () => {
    const shared = doc({
      paths: {
        '/a': { get: { operationId: 'a', responses: { '200': { content: { 'application/json': { schema: { $ref: '#/components/schemas/S' } } } } } } },
        '/b': { get: { operationId: 'b', responses: { '200': { content: { 'application/json': { schema: { $ref: '#/components/schemas/S' } } } } } } },
      },
      components: { schemas: { S: { type: 'object', properties: { x: { type: 'string' } } } } },
    });
    const result = compileOpenApi(shared);
    const decoded = decode(result.descriptorSet);
    const names = decoded.file.flatMap((f) => (f.messageType ?? []).map((m) => m.name));
    expect(names.filter((n) => n === 'S')).toHaveLength(1);
  });

  it('terminates on a self-referential schema', () => {
    // A message registered before its fields are built is what stops this
    // recursing forever.
    const recursive = doc({
      components: {
        schemas: {
          Node: {
            type: 'object',
            properties: { child: { $ref: '#/components/schemas/Node' } },
          },
        },
      },
      paths: {
        '/n': { get: { operationId: 'n', responses: { '200': { content: { 'application/json': { schema: { $ref: '#/components/schemas/Node' } } } } } } },
      },
    });
    const result = compileOpenApi(recursive);
    expect(result.ok).toBe(true);
  });
});

describe('compileOpenApi — reports what protobuf cannot express', () => {
  const codes = (spec: Record<string, unknown>) =>
    compileOpenApi(spec).diagnostics.map((d) => d.code);

  it('erases anyOf and says so', () => {
    const spec = doc({
      components: { schemas: { S: { type: 'object', properties: { v: { anyOf: [{ type: 'string' }, { type: 'integer' }] } } } } },
      paths: { '/s': { get: { operationId: 's', responses: { '200': { content: { 'application/json': { schema: { $ref: '#/components/schemas/S' } } } } } } } },
    });
    expect(codes(spec)).toContain('anyof-erased');
  });

  it('treats an allOf conflict as an ERROR, not a warning', () => {
    // Picking one definition silently would corrupt every message carrying the
    // field — so this is the one loss that fails the compile.
    const spec = doc({
      components: {
        schemas: {
          A: { type: 'object', properties: { v: { type: 'string' } } },
          B: { type: 'object', properties: { v: { type: 'integer' } } },
          C: { allOf: [{ $ref: '#/components/schemas/A' }, { $ref: '#/components/schemas/B' }] },
        },
      },
      paths: { '/c': { get: { operationId: 'c', responses: { '200': { content: { 'application/json': { schema: { $ref: '#/components/schemas/C' } } } } } } } },
    });
    const result = compileOpenApi(spec);
    expect(result.diagnostics.some((d) => d.code === 'allof-conflict' && d.severity === 'error')).toBe(true);
    expect(result.ok).toBe(false);
  });

  it('merges a compatible allOf without complaint', () => {
    const spec = doc({
      components: {
        schemas: {
          A: { type: 'object', properties: { a: { type: 'string' } } },
          B: { type: 'object', properties: { b: { type: 'string' } } },
          C: { allOf: [{ $ref: '#/components/schemas/A' }, { $ref: '#/components/schemas/B' }] },
        },
      },
      paths: { '/c': { get: { operationId: 'c', responses: { '200': { content: { 'application/json': { schema: { $ref: '#/components/schemas/C' } } } } } } } },
    });
    const result = compileOpenApi(spec);
    expect(result.diagnostics.filter((d) => d.code === 'allof-conflict')).toHaveLength(0);
    expect(result.ok).toBe(true);
  });

  it('warns that a map key was stringified', () => {
    const spec = doc({
      components: { schemas: { S: { type: 'object', additionalProperties: { type: 'integer' } } } },
      paths: { '/s': { get: { operationId: 's', responses: { '200': { content: { 'application/json': { schema: { $ref: '#/components/schemas/S' } } } } } } } },
    });
    expect(codes(spec)).toContain('map-key-stringified');
  });

  it('warns when an operation has no operationId', () => {
    const spec = doc({
      paths: { '/thing': { get: { responses: { '200': { content: { 'application/json': { schema: { type: 'object' } } } } } } } },
    });
    const result = compileOpenApi(spec);
    expect(result.diagnostics.some((d) => d.code === 'missing-operation-id')).toBe(true);
    // Named from the path, which is why it is worth warning about: the rpc name
    // changes whenever the path does.
    expect(result.httpRules[0].rpc).toBe('GetThing');
  });

  it('fails on two operations producing the same rpc name', () => {
    const spec = doc({
      paths: {
        '/a': { get: { operationId: 'dup', responses: {} } },
        '/b': { get: { operationId: 'dup', responses: {} } },
      },
    });
    const result = compileOpenApi(spec);
    expect(result.diagnostics.some((d) => d.code === 'duplicate-rpc')).toBe(true);
    expect(result.ok).toBe(false);
  });

  it('strict mode promotes a documented loss to a failure', () => {
    const spec = doc({
      components: { schemas: { S: { type: 'object', properties: { v: { anyOf: [{ type: 'string' }] } } } } },
      paths: { '/s': { get: { operationId: 's', responses: { '200': { content: { 'application/json': { schema: { $ref: '#/components/schemas/S' } } } } } } } },
    });
    expect(compileOpenApi(spec).ok).toBe(true);
    expect(compileOpenApi(spec, { strict: true }).ok).toBe(false);
  });

  it('records a JSON pointer so a diagnostic can be located in the document', () => {
    const spec = doc({
      paths: { '/thing': { get: { responses: {} } } },
    });
    const result = compileOpenApi(spec);
    expect(result.diagnostics[0].pointer).toBe('#/paths/~1thing/get');
  });
});

describe('streaming, which OpenAPI cannot express', () => {
  it('reads the x-grpc-streaming extension', () => {
    const spec = doc({
      paths: {
        '/events': {
          get: {
            operationId: 'watch',
            'x-grpc-streaming': 'server',
            responses: { '200': { content: { 'application/json': { schema: { type: 'object' } } } } },
          },
        },
      },
    });
    const result = compileOpenApi(spec);
    expect(result.httpRules[0].streaming).toBe('server');
  });

  it('defaults to none, and ignores a value it does not recognise', () => {
    const spec = doc({
      paths: {
        '/e': { get: { operationId: 'e', 'x-grpc-streaming': 'sideways', responses: {} } },
      },
    });
    expect(compileOpenApi(spec).httpRules[0].streaming).toBe('none');
  });
});

describe('naming helpers', () => {
  it('pascal-cases identifiers', () => {
    expect(pascal('getDocument')).toBe('GetDocument');
    expect(pascal('get_document')).toBe('GetDocument');
    expect(pascal('get-document/v1')).toBe('GetDocumentV1');
  });

  it('snake-cases field names', () => {
    expect(snake('pageCount')).toBe('page_count');
    expect(snake('HTTPStatus')).toBe('httpstatus');
    expect(snake('already_snake')).toBe('already_snake');
  });
});
