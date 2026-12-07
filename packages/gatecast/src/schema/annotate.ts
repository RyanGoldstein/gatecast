/**
 * `google.api.http` annotations in a compiled descriptor set — Rust's
 * `gatecast_codec::annotate`, byte for byte.
 *
 * The compilers return their HTTP rules beside the descriptor; tools such as
 * Envoy's transcoder, gRPC-Gateway and `buf` read them only from the standard
 * place, the `google.api.http` option (field 72295728) on each method. Neither
 * protobufjs nor prost can hold that extension in a typed `MethodOptions`, so
 * this works on the ENCODED set: it appends an `options` field to each annotated
 * method (a second `options` merges with any first, so appending is valid
 * protobuf), adds the `google/api/annotations.proto` dependency to the file, and
 * puts the vendored `google/*` files ahead of it.
 */
import { GOOGLE_API_DESCRIPTORS } from './google-api-descriptors.js';
import { snake } from './openapi.js';
import type { HttpRule } from './types.js';

/** The `google.api.http` extension's field number on `MethodOptions`. */
export const HTTP_RULE_FIELD = 72_295_728;
const ANNOTATIONS_PROTO = 'google/api/annotations.proto';

// ── Minimal protobuf wire handling ───────────────────────────────────────

function varint(value: number): number[] {
  const out: number[] = [];
  let v = value;
  while (v >= 0x80) {
    out.push((v % 0x80) | 0x80);
    v = Math.floor(v / 0x80);
  }
  out.push(v);
  return out;
}

function lenField(field: number, bytes: Uint8Array): Buffer {
  return Buffer.concat([Buffer.from(varint(field * 8 + 2)), Buffer.from(varint(bytes.length)), bytes]);
}

export function readVarint(buf: Uint8Array, at: { i: number }): number | undefined {
  let v = 0;
  let mul = 1;
  for (let n = 0; n < 10; n++) {
    const b = buf[at.i];
    if (b === undefined) return undefined;
    at.i += 1;
    v += (b & 0x7f) * mul;
    if (b < 0x80) return v;
    mul *= 0x80;
  }
  return undefined;
}

export interface Field {
  number: number;
  raw: Uint8Array;
  payload?: Uint8Array;
}

/** The fields of an encoded message, in order; undefined when it is malformed. */
export function fields(buf: Uint8Array): Field[] | undefined {
  const out: Field[] = [];
  const at = { i: 0 };
  while (at.i < buf.length) {
    const start = at.i;
    const key = readVarint(buf, at);
    if (key === undefined) return undefined;
    let payload: Uint8Array | undefined;
    switch (key % 8) {
      case 0:
        if (readVarint(buf, at) === undefined) return undefined;
        break;
      case 1:
        at.i += 8;
        break;
      case 2: {
        const len = readVarint(buf, at);
        if (len === undefined || at.i + len > buf.length) return undefined;
        payload = buf.subarray(at.i, at.i + len);
        at.i += len;
        break;
      }
      case 5:
        at.i += 4;
        break;
      default:
        return undefined;
    }
    if (at.i > buf.length) return undefined;
    out.push({ number: Math.floor(key / 8), raw: buf.subarray(start, at.i), payload });
  }
  return out;
}

function stringField(buf: Uint8Array, number: number): string | undefined {
  const found = fields(buf)?.find((f) => f.number === number && f.payload !== undefined);
  return found?.payload ? Buffer.from(found.payload).toString('utf8') : undefined;
}

// ── The annotation ───────────────────────────────────────────────────────

/** The rule's path with each `{param}` renamed to its request FIELD (`{docId}` → `{doc_id}`). */
function template(rule: HttpRule): string {
  let path = rule.path;
  for (const param of rule.pathParams) path = path.split(`{${param}}`).join(`{${snake(param)}}`);
  return path;
}

const PATTERN: Readonly<Record<string, number>> = { GET: 2, PUT: 3, POST: 4, DELETE: 5, PATCH: 6 };

/** One `google.api.HttpRule`, encoded. */
export function encodeHttpRule(rule: HttpRule): Buffer {
  const path = Buffer.from(template(rule));
  const parts: Buffer[] = [];
  const pattern = PATTERN[rule.method];
  if (pattern !== undefined) {
    parts.push(lenField(pattern, path));
  } else {
    parts.push(lenField(8, Buffer.concat([lenField(1, Buffer.from(rule.method)), lenField(2, path)])));
  }
  if (rule.body) parts.push(lenField(7, Buffer.from(rule.body)));
  return Buffer.concat(parts);
}

function annotateService(service: Uint8Array, rules: readonly HttpRule[]): Buffer | undefined {
  const parsed = fields(service);
  if (!parsed) return undefined;
  const parts: Uint8Array[] = [];
  for (const f of parsed) {
    if (f.number === 2 && f.payload) {
      const name = stringField(f.payload, 1) ?? '';
      const rule = rules.find((r) => r.rpc === name);
      if (rule) {
        const options = lenField(HTTP_RULE_FIELD, encodeHttpRule(rule));
        parts.push(lenField(2, Buffer.concat([f.payload, lenField(4, options)])));
        continue;
      }
    }
    parts.push(f.raw);
  }
  return Buffer.concat(parts);
}

function annotateFile(file: Uint8Array, serviceName: string, rules: readonly HttpRule[]): Buffer | undefined {
  const parsed = fields(file);
  if (!parsed) return undefined;
  const parts: Uint8Array[] = [];
  let hasDependency = false;
  for (const f of parsed) {
    if (f.number === 3 && f.payload && Buffer.from(f.payload).toString('utf8') === ANNOTATIONS_PROTO) {
      hasDependency = true;
    } else if (f.number === 6 && f.payload && stringField(f.payload, 1) === serviceName) {
      const service = annotateService(f.payload, rules);
      if (!service) return undefined;
      parts.push(lenField(6, service));
      continue;
    }
    parts.push(f.raw);
  }
  if (!hasDependency) parts.push(lenField(3, Buffer.from(ANNOTATIONS_PROTO)));
  return Buffer.concat(parts);
}

/**
 * The descriptor set with every rule as a `google.api.http` option on its
 * method, and the files that option needs. Unchanged when there are no rules or
 * the set cannot be read.
 */
export function annotateHttpRules(set: Uint8Array, rules: readonly HttpRule[]): Buffer {
  const first = rules[0];
  if (!first) return Buffer.from(set);
  const dot = first.service.lastIndexOf('.');
  const pkg = dot < 0 ? '' : first.service.slice(0, dot);
  const serviceName = dot < 0 ? first.service : first.service.slice(dot + 1);
  const files = fields(set);
  if (!files) return Buffer.from(set);
  // Idempotent: a set that already carries the annotations file was annotated.
  if (files.some((f) => f.number === 1 && f.payload && stringField(f.payload, 1) === ANNOTATIONS_PROTO)) {
    return Buffer.from(set);
  }
  const parts: Uint8Array[] = [GOOGLE_API_DESCRIPTORS];
  for (const f of files) {
    if (f.number === 1 && f.payload && (stringField(f.payload, 2) ?? '') === pkg) {
      const annotated = annotateFile(f.payload, serviceName, rules);
      if (!annotated) return Buffer.from(set);
      parts.push(lenField(1, annotated));
      continue;
    }
    parts.push(f.raw);
  }
  return Buffer.concat(parts);
}
