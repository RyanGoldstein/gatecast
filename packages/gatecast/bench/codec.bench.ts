import { bench, describe } from 'vitest';
import { compileOpenApi } from '../src/schema/openapi.js';
import { DescriptorCodec } from '../src/schema/codec.js';
import { nativeAvailable } from '../src/native.js';
import { createRequire } from 'node:module';

/**
 * REST JSON ↔ protobuf, both engines.
 *
 * The transcoder runs this twice per proxied call — once each way — so it sits
 * directly on the request path for any gRPC-backed route.
 */

const compiled = compileOpenApi({
  openapi: '3.0.0',
  info: { title: 'bench', version: '1' },
  paths: {
    '/d': {
      post: {
        operationId: 'saveDoc',
        requestBody: { content: { 'application/json': { schema: { $ref: '#/components/schemas/Document' } } } },
        responses: { '200': { content: { 'application/json': { schema: { $ref: '#/components/schemas/Document' } } } } },
      },
    },
  },
  components: {
    schemas: {
      Author: { type: 'object', properties: { displayName: { type: 'string' }, emailAddress: { type: 'string' } } },
      Document: {
        type: 'object',
        required: ['id'],
        properties: {
          id: { type: 'string' },
          pageCount: { type: 'integer', format: 'int64' },
          isLocked: { type: 'boolean' },
          tags: { type: 'array', items: { type: 'string' } },
          primaryAuthor: { $ref: '#/components/schemas/Author' },
        },
      },
    },
  },
});

const TYPE = 'openapi.Document';
const PAYLOAD = {
  id: 'doc-1',
  pageCount: '128',
  isLocked: false,
  tags: ['draft', 'shared'],
  primaryAuthor: { displayName: 'Ada', emailAddress: 'ada@example.com' },
};
const PAYLOAD_JSON = JSON.stringify(PAYLOAD);

const js = DescriptorCodec.fromDescriptorSet(compiled.descriptorSet);
const ENCODED = js.encode(TYPE, PAYLOAD);

interface NativeCodec {
  encode(typeName: string, json: string): Buffer;
  decode(typeName: string, bytes: Buffer): string;
}
const native: NativeCodec | null = nativeAvailable()
  ? new (createRequire(import.meta.url)('@gatecast/native') as {
      DescriptorCodecNative: new (set: Buffer) => NativeCodec;
    }).DescriptorCodecNative(compiled.descriptorSet)
  : null;

describe('encode — REST JSON to protobuf', () => {
  bench('js', () => {
    js.encode(TYPE, PAYLOAD);
  });

  if (native) {
    bench('rust (napi)', () => {
      native.encode(TYPE, PAYLOAD_JSON);
    });
  }
});

describe('decode — protobuf to REST JSON', () => {
  bench('js', () => {
    js.decode(TYPE, ENCODED);
  });

  if (native) {
    bench('rust (napi)', () => {
      native.decode(TYPE, ENCODED);
    });
  }
});

describe('compile — OpenAPI to descriptor set', () => {
  // Once at boot, not per request — measured so a regression that makes startup
  // slow is visible rather than felt.
  bench('compileOpenApi', () => {
    compileOpenApi({
      openapi: '3.0.0',
      info: { title: 'x', version: '1' },
      paths: { '/a': { get: { operationId: 'a', responses: {} } } },
      components: { schemas: {} },
    });
  });
});
