/**
 * `.proto` source from a compiled descriptor (docs/TRANSCODING.md, "Printing
 * .proto"): `descriptorSetToProto` against the shared corpus
 * (`fixtures/proto-print.json`, also run by `crates/gatecast-codec/tests/print.rs`),
 * and each printed file parsed back (protobufjs) to the same messages, fields,
 * enums, rpcs and `google.api.http` rules as the descriptor it came from.
 * `GATECAST_REGEN=1` rewrites the corpus from the specs and the hand-built set.
 */
import { describe, expect, it } from 'vitest';
import { readFileSync, writeFileSync } from 'node:fs';
import { compileOpenApi } from '../src/schema/openapi.js';
import { descriptorSetToProto } from '../src/schema/proto-print.js';
import { descriptorExt, pb } from '../src/schema/protobuf.js';
import { fields } from '../src/schema/annotate.js';

const CORPUS = new URL('./fixtures/proto-print.json', import.meta.url);

const varint = (v: number): number[] => { const o: number[] = []; while (v >= 0x80) { o.push((v % 0x80) | 0x80); v = Math.floor(v / 0x80); } o.push(v); return o; };
const len = (field: number, bytes: Uint8Array) => Buffer.concat([Buffer.from(varint(field * 8 + 2)), Buffer.from(varint(bytes.length)), bytes]);
const s = (field: number, text: string) => len(field, Buffer.from(text));

/** A set with what the OpenAPI compile never produces. */
function synthetic(): Buffer {
  const ext = descriptorExt() as { FileDescriptorSet: { fromObject(o: unknown): unknown; encode(m: unknown): { finish(): Uint8Array } } };
  const set = ext.FileDescriptorSet.fromObject({ file: [
    { name: 'google/protobuf/timestamp.proto', package: 'google.protobuf', syntax: 'proto3', messageType: [{ name: 'Timestamp', field: [{ name: 'seconds', number: 1, label: 1, type: 3 }, { name: 'nanos', number: 2, label: 1, type: 5 }] }] },
    { name: 'shapes/v1/shapes.proto', package: 'shapes.v1', syntax: 'proto3', dependency: ['google/protobuf/timestamp.proto'],
      messageType: [
        { name: 'Shape',
          field: [
            { name: 'shape_id', number: 1, label: 1, type: 9, jsonName: 'shapeId' },
            { name: 'display_name', number: 2, label: 1, type: 9, jsonName: 'title' },
            { name: 'circle', number: 3, label: 1, type: 11, typeName: '.shapes.v1.Shape.Circle', oneofIndex: 0, jsonName: 'circle' },
            { name: 'square', number: 4, label: 1, type: 11, typeName: '.shapes.v1.Square', oneofIndex: 0, jsonName: 'square' },
            { name: 'labels', number: 5, label: 3, type: 11, typeName: '.shapes.v1.Shape.LabelsEntry', jsonName: 'labels' },
            { name: 'kind', number: 6, label: 1, type: 14, typeName: '.shapes.v1.Shape.Kind', jsonName: 'kind' },
            { name: 'created', number: 7, label: 1, type: 11, typeName: '.google.protobuf.Timestamp', jsonName: 'created' },
            { name: 'note', number: 8, label: 1, type: 9, oneofIndex: 1, proto3Optional: true, jsonName: 'note' },
            { name: 'by_id', number: 9, label: 3, type: 11, typeName: '.shapes.v1.Shape.ByIdEntry', jsonName: 'byId' },
            { name: 'outer', number: 10, label: 1, type: 11, typeName: '.shapes.v1.Point', jsonName: 'outer' },
            { name: 'blob', number: 11, label: 3, type: 12, jsonName: 'blob' },
          ],
          nestedType: [
            { name: 'Circle', field: [{ name: 'radius', number: 1, label: 1, type: 1, jsonName: 'radius' }] },
            { name: 'LabelsEntry', field: [{ name: 'key', number: 1, label: 1, type: 9, jsonName: 'key' }, { name: 'value', number: 2, label: 1, type: 9, jsonName: 'value' }], options: { mapEntry: true } },
            { name: 'ByIdEntry', field: [{ name: 'key', number: 1, label: 1, type: 3, jsonName: 'key' }, { name: 'value', number: 2, label: 1, type: 11, typeName: '.shapes.v1.Square', jsonName: 'value' }], options: { mapEntry: true } },
            // Shadows the top-level Point: a reference to that one must stay qualified here.
            { name: 'Point', field: [{ name: 'z', number: 1, label: 1, type: 5, jsonName: 'z' }] },
          ],
          enumType: [{ name: 'Kind', value: [{ name: 'KIND_UNSPECIFIED', number: 0 }, { name: 'KIND_ROUND', number: 1 }, { name: 'KIND_LEGACY', number: -1 }] }],
          oneofDecl: [{ name: 'form' }, { name: '_note' }],
        },
        { name: 'Square', field: [{ name: 'side', number: 1, label: 1, type: 2, jsonName: 'side' }] },
        { name: 'Point', field: [{ name: 'x', number: 1, label: 1, type: 17, jsonName: 'x' }, { name: 'y', number: 2, label: 1, type: 17, jsonName: 'y' }] },
        { name: 'GetShapeRequest', field: [{ name: 'shape_id', number: 1, label: 1, type: 9, jsonName: 'shapeId' }] },
      ],
      enumType: [{ name: 'Color', value: [{ name: 'COLOR_UNSPECIFIED', number: 0 }, { name: 'COLOR_RED', number: 1 }] }],
      service: [{ name: 'Shapes', method: [
        { name: 'GetShape', inputType: '.shapes.v1.GetShapeRequest', outputType: '.shapes.v1.Shape' },
        { name: 'WatchShapes', inputType: '.shapes.v1.GetShapeRequest', outputType: '.shapes.v1.Shape', serverStreaming: true },
        { name: 'Draw', inputType: '.shapes.v1.Point', outputType: '.shapes.v1.Shape', clientStreaming: true, serverStreaming: true },
        { name: 'Erase', inputType: '.shapes.v1.GetShapeRequest', outputType: '.google.protobuf.Timestamp' },
      ] }],
    },
  ] });
  const raw = Buffer.from(ext.FileDescriptorSet.encode(set).finish());
  return withHttp(raw, {
    GetShape: Buffer.concat([s(2, '/v1/shapes/{shape_id}'), s(12, 'display_name'), len(11, Buffer.concat([s(4, '/v1/shapes:get'), s(7, '*')]))]),
    Erase: Buffer.concat([len(8, Buffer.concat([s(1, 'PURGE'), s(2, '/v1/shapes/{shape_id}/"quoted"\\é')]))]),
  });
}

/** Append `google.api.http` options to the named methods, as annotate.ts does. */
function withHttp(set: Buffer, rules: Record<string, Buffer>): Buffer {
  // Re-encode by hand: walk file → service → method with the wire reader.
  const rebuild = (buf: Uint8Array, at: (f: { number: number; payload?: Uint8Array; raw: Uint8Array }) => Buffer | undefined): Buffer =>
    Buffer.concat(fields(buf)!.map((f) => at(f) ?? Buffer.from(f.raw)));
  const nameOf = (buf: Uint8Array) => { const f = fields(buf)!.find((x) => x.number === 1 && x.payload); return f ? Buffer.from(f.payload!).toString() : ''; };
  return rebuild(set, (file) => file.number !== 1 || !file.payload ? undefined : len(1, rebuild(file.payload, (svc) => svc.number !== 6 || !svc.payload ? undefined : len(6, rebuild(svc.payload, (m) => {
    if (m.number !== 2 || !m.payload) return undefined;
    const rule = rules[nameOf(m.payload)];
    return rule ? len(2, Buffer.concat([Buffer.from(m.payload), len(4, len(72295728, rule))])) : undefined;
  })))));
}


interface Corpus { cases: { name: string; descriptorSetBase64: string; files: Record<string, string> }[] }

if (process.env.GATECAST_REGEN) {
  const spec = (p: string) => JSON.parse(readFileSync(new URL(p, import.meta.url), 'utf8')) as Record<string, unknown>;
  const inputs: [string, Buffer][] = [
    ['the petstore spec (packageName petstore, serviceName PetStore)', Buffer.from(compileOpenApi(spec('./fixtures/openapi/petstore.json'), { packageName: 'petstore', serviceName: 'PetStore' }).descriptorSet)],
    ['the transcode golden spec (packageName golden, serviceName Items)', Buffer.from(compileOpenApi(spec('./fixtures/transcode-golden/spec.json'), { packageName: 'golden', serviceName: 'Items' }).descriptorSet)],
    ['a hand-built set: nested types, oneofs, maps, json_name, streaming, every http rule form, shadowing, a well-known type, a negative enum value', synthetic()],
  ];
  const cases = inputs.map(([name, bytes]) => ({ name, descriptorSetBase64: bytes.toString('base64'), files: descriptorSetToProto(bytes) }));
  writeFileSync(CORPUS, JSON.stringify({ about: "descriptorSetToProto (TypeScript) and gatecast_codec::print::descriptor_set_to_proto (Rust): each set's .proto files, byte for byte. GATECAST_REGEN=1 vitest run test/proto-print.test.ts rewrites it.", cases }, null, 2) + '\n');
}
const corpus = JSON.parse(readFileSync(CORPUS, 'utf8')) as Corpus;

type PbRoot = InstanceType<ReturnType<typeof pb>['Root']>;
type PbType = InstanceType<ReturnType<typeof pb>['Type']>;

/** The printed files of one set, parsed into one root beside the well-known types. */
function parsePrinted(files: Record<string, string>): PbRoot {
  const P = pb();
  const root = new P.Root();
  for (const name of ['google/protobuf/struct.proto', 'google/protobuf/timestamp.proto']) {
    const common = (P.common as unknown as { get(n: string): { nested: Record<string, unknown> } | null }).get(name);
    if (common) root.addJSON(common.nested as never);
  }
  for (const text of Object.values(files)) P.parse(text, root, { keepCase: true });
  root.resolveAll();
  return root;
}

const SCALAR: Record<number, string> = { 1: 'double', 2: 'float', 3: 'int64', 4: 'uint64', 5: 'int32', 6: 'fixed64', 7: 'fixed32', 8: 'bool', 9: 'string', 12: 'bytes', 13: 'uint32', 15: 'sfixed32', 16: 'sfixed64', 17: 'sint32', 18: 'sint64' };

/** The descriptor as plain objects (protobufjs's own reading, which keeps everything but the http option). */
function decodeSet(bytes: Buffer): { file: { name: string; package?: string; messageType?: RawMsg[]; enumType?: RawEnum[]; service?: { name: string; method: { name: string; inputType: string; outputType: string; clientStreaming?: boolean; serverStreaming?: boolean }[] }[] }[] } {
  const ext = descriptorExt() as { FileDescriptorSet: { decode(b: Uint8Array): unknown; toObject(m: unknown, o: unknown): unknown } };
  return ext.FileDescriptorSet.toObject(ext.FileDescriptorSet.decode(bytes), { defaults: false }) as never;
}
interface RawField { name: string; number: number; label: number; type: number; typeName?: string; jsonName?: string; oneofIndex?: number; proto3Optional?: boolean }
interface RawMsg { name: string; field?: RawField[]; nestedType?: RawMsg[]; enumType?: RawEnum[]; oneofDecl?: { name: string }[]; options?: { mapEntry?: boolean } }
interface RawEnum { name: string; value?: { name: string; number: number }[] }

/** google.api.http rules per method name, read from the bytes (protobufjs drops them). */
function httpRules(bytes: Buffer): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  const all = (buf: Uint8Array, n: number) => fields(buf)!.filter((f) => f.number === n && f.payload).map((f) => f.payload!);
  const str = (buf: Uint8Array, n: number) => { const p = all(buf, n)[0]; return p ? Buffer.from(p).toString() : undefined; };
  const rule = (buf: Uint8Array): Record<string, unknown> => {
    const r: Record<string, unknown> = {};
    for (const [n, k] of [[2, 'get'], [3, 'put'], [4, 'post'], [5, 'delete'], [6, 'patch'], [7, 'body'], [12, 'response_body']] as const) { const v = str(buf, n); if (v !== undefined) r[k] = v; }
    const custom = all(buf, 8)[0];
    if (custom) r.custom = { kind: str(custom, 1), path: str(custom, 2) };
    const extra = all(buf, 11).map(rule);
    if (extra.length) r.additional_bindings = extra.length === 1 ? extra[0] : extra;
    return r;
  };
  for (const file of all(bytes, 1)) for (const svc of all(file, 6)) for (const m of all(svc, 2)) {
    const http = all(m, 4).flatMap((o) => all(o, 72295728)).at(-1);
    if (http) out[str(m, 1)!] = rule(http);
  }
  return out;
}

describe('descriptorSetToProto', () => {
  for (const c of corpus.cases) {
    const bytes = Buffer.from(c.descriptorSetBase64, 'base64');

    it(`the shared corpus: ${c.name}`, () => {
      expect(descriptorSetToProto(bytes)).toEqual(c.files);
    });

    it(`parses back to the same descriptor: ${c.name}`, () => {
      const root = parsePrinted(c.files);
      const set = decodeSet(bytes);
      const printed = new Set(Object.keys(c.files));
      const rules = httpRules(bytes);
      for (const file of set.file.filter((f) => printed.has(f.name))) {
        const pkg = file.package ? `.${file.package}` : '';
        const checkEnum = (e: RawEnum, scope: string) => {
          const parsed = root.lookupEnum(`${scope}.${e.name}`);
          expect(parsed.values).toEqual(Object.fromEntries((e.value ?? []).map((v) => [v.name, v.number])));
        };
        const checkMessage = (m: RawMsg, scope: string) => {
          const full = `${scope}.${m.name}`;
          const parsed = root.lookupType(full) as PbType;
          const entries = new Map((m.nestedType ?? []).filter((n) => n.options?.mapEntry).map((n) => [`${full}.${n.name}`, n]));
          expect(Object.keys(parsed.fields).sort(), full).toEqual((m.field ?? []).map((f) => f.name).sort());
          for (const f of m.field ?? []) {
            const p = parsed.fields[f.name] as unknown as { id: number; type: string; repeated: boolean; map?: boolean; keyType?: string; resolvedType: { fullName: string } | null; partOf: { name: string } | null; options?: Record<string, unknown>; proto3Optional?: boolean };
            const where = `${full}.${f.name}`;
            expect(p.id, where).toBe(f.number);
            const entry = f.typeName ? entries.get(f.typeName) : undefined;
            // A relative type name (protobufjs writes them) resolves from the message's scope, as protoc resolves it.
            const typeOf = (x: RawField) => SCALAR[x.type] ?? (x.typeName!.startsWith('.') ? x.typeName : parsed.lookup(x.typeName!)?.fullName);
            const parsedType = (t: string, resolved: { fullName: string } | null) => resolved ? resolved.fullName : t;
            if (entry) {
              const [k, v] = [entry.field!.find((x) => x.number === 1)!, entry.field!.find((x) => x.number === 2)!];
              expect(p.map, where).toBe(true);
              expect(p.keyType, where).toBe(typeOf(k));
              expect(parsedType(p.type, p.resolvedType), where).toBe(typeOf(v));
              continue;
            }
            expect(parsedType(p.type, p.resolvedType), where).toBe(typeOf(f));
            expect(p.repeated, where).toBe(f.label === 3);
            const realOneof = f.oneofIndex !== undefined && !f.proto3Optional ? m.oneofDecl![f.oneofIndex].name : undefined;
            if (realOneof) expect(p.partOf?.name, where).toBe(realOneof);
            if (f.proto3Optional) expect(p.options?.proto3_optional === true || p.proto3Optional === true || p.partOf?.name === `_${f.name}`, where).toBe(true);
            const defaultJson = f.name.replace(/_(.)/g, (_, ch: string) => ch.toUpperCase());
            if (f.jsonName && f.jsonName !== defaultJson) expect(p.options?.json_name, where).toBe(f.jsonName);
          }
          for (const n of m.nestedType ?? []) if (!n.options?.mapEntry) checkMessage(n, full);
          for (const e of m.enumType ?? []) checkEnum(e, full);
        };
        for (const m of file.messageType ?? []) checkMessage(m, pkg);
        for (const e of file.enumType ?? []) checkEnum(e, pkg);
        for (const s of file.service ?? []) {
          const svc = root.lookupService(`${pkg}.${s.name}`);
          for (const m of s.method) {
            const p = svc.methods[m.name] as unknown as { resolvedRequestType: { fullName: string }; resolvedResponseType: { fullName: string }; requestStream?: boolean; responseStream?: boolean; parsedOptions?: Record<string, unknown>[] };
            p.resolve();
            const resolve = (t: string) => (t.startsWith('.') ? t : svc.lookup(t)?.fullName);
            expect(p.resolvedRequestType.fullName).toBe(resolve(m.inputType));
            expect(p.resolvedResponseType.fullName).toBe(resolve(m.outputType));
            expect(Boolean(p.requestStream)).toBe(Boolean(m.clientStreaming));
            expect(Boolean(p.responseStream)).toBe(Boolean(m.serverStreaming));
            const http = (p.parsedOptions ?? []).find((o) => '(google.api.http)' in o)?.['(google.api.http)'];
            // protobufjs's reader of aggregate options (`{ … }`) drops an escaped `\"`
            // (protoc keeps it); the printed escape itself is pinned by the corpus.
            const asProtobufjsReadsIt = JSON.parse(JSON.stringify(rules[m.name] ?? null).replace(/\\"/g, '')) as unknown;
            expect(http ?? null, `${s.name}.${m.name}`).toEqual(asProtobufjsReadsIt);
          }
        }
      }
    });
  }
});
