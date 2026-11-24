/**
 * `google.api.http` annotations, TypeScript (`src/schema/annotate.ts`) against
 * Rust (`gatecast_codec::annotate`): the SAME unannotated descriptor set and
 * rules in, the same bytes out. Each compiler starts from its own encoding of
 * the descriptor, so the annotation step is what is compared here; the Rust
 * suite decodes the result and reads every rule back.
 */
import { describe, expect, it } from 'vitest';
import { createRequire } from 'node:module';
import descriptorExt from 'protobufjs/ext/descriptor/index.js';
import { annotateHttpRules, encodeHttpRule } from '../../src/schema/annotate.js';
import { GOOGLE_API_DESCRIPTORS } from '../../src/schema/google-api-descriptors.js';
import type { HttpRule } from '../../src/schema/types.js';
import { nativeAvailable } from '../../src/native.js';

const native = () =>
  createRequire(import.meta.url)('@gatecast/native') as { annotateHttpRulesNative(set: Buffer, rules: string): Buffer };

const ext = descriptorExt as unknown as {
  FileDescriptorSet: { encode(m: object): { finish(): Uint8Array }; decode(b: Uint8Array): { file: Array<{ name: string; dependency?: string[] }> } };
};

const method = (name: string) => ({ name, inputType: `.shop.${name}Request`, outputType: '.shop.Order' });
const PLAIN = Buffer.from(ext.FileDescriptorSet.encode({
  file: [{
    name: 'shop.proto', package: 'shop', syntax: 'proto3',
    service: [{ name: 'Orders', method: ['GetOrder', 'PatchOrder', 'Probe', 'Untouched'].map(method) }],
  }],
}).finish());

const rule = (rpc: string, verb: string, path: string, pathParams: string[], body?: string): HttpRule => ({
  rpc, service: 'shop.Orders', method: verb, path, body, pathParams, queryParams: [],
  requestType: `shop.${rpc}Request`, responseType: 'shop.Order', streaming: 'none',
});
const RULES: HttpRule[] = [
  rule('GetOrder', 'GET', '/v1/orders/{orderId}', ['orderId']),
  rule('PatchOrder', 'PATCH', '/v1/orders/{orderId}/items/{itemId}', ['orderId', 'itemId'], '*'),
  rule('Probe', 'HEAD', '/v1/orders', []),
];

describe('annotateHttpRules (TypeScript)', () => {
  it('prepends the vendored google files and adds the dependency once', () => {
    const out = annotateHttpRules(PLAIN, RULES);
    expect(out.subarray(0, GOOGLE_API_DESCRIPTORS.length).equals(GOOGLE_API_DESCRIPTORS)).toBe(true);
    const files = ext.FileDescriptorSet.decode(out).file;
    expect(files.map((f) => f.name)).toEqual([
      'google/protobuf/descriptor.proto', 'google/api/http.proto', 'google/api/annotations.proto', 'shop.proto',
    ]);
    expect(files[3].dependency).toEqual(['google/api/annotations.proto']);
  });

  it('is a no-op on an annotated set, and without rules', () => {
    const once = annotateHttpRules(PLAIN, RULES);
    expect(annotateHttpRules(once, RULES).equals(once)).toBe(true);
    expect(annotateHttpRules(PLAIN, []).equals(PLAIN)).toBe(true);
  });

  it('renames path variables to request fields', () => {
    expect(encodeHttpRule(RULES[1]).toString('latin1')).toContain('/v1/orders/{order_id}/items/{item_id}');
  });
});

describe.runIf(nativeAvailable())('google.api.http annotations — TypeScript vs Rust', () => {
  it('⚠ the same input gives the same bytes', () => {
    const ts = annotateHttpRules(PLAIN, RULES);
    const rust = native().annotateHttpRulesNative(PLAIN, JSON.stringify(RULES));
    expect(rust.toString('base64')).toBe(ts.toString('base64'));
  });
});
