/**
 * `.proto` source from a compiled descriptor set — what `compileOpenApi`
 * returns as `descriptorSet`, or any `FileDescriptorSet` (docs/TRANSCODING.md,
 * "Printing .proto"). ⇄ Rust `gatecast_codec::print`, byte for byte (shared
 * corpus `test/fixtures/proto-print.json`).
 *
 * Read from the ENCODED set, as `annotate.ts` writes it: protobufjs drops the
 * `google.api.http` option (an extension on `MethodOptions`), and the rules
 * are the point. Prints, per file: `syntax`, `package`, its imports; messages
 * (nested messages and enums inside, `map<K, V>` for map entries, `optional`
 * for proto3 optional fields, `oneof` for real ones, `[json_name = "…"]` where
 * it differs from protoc's default); top-level enums; services with
 * `stream` and each rpc's `option (google.api.http)`. Files of well-known
 * types are imported by their standard names, not printed. Field
 * options other than `json_name` and file or message options are not printed.
 */
import { fields, readVarint, type Field } from './annotate.js';

const utf8 = (b: Uint8Array | undefined): string => (b ? Buffer.from(b).toString('utf8') : '');

function varintOf(f: Field): number {
  const at = { i: 0 };
  readVarint(f.raw, at); // the key
  return readVarint(f.raw, at) ?? 0;
}

function parse(buf: Uint8Array): Field[] {
  const out = fields(buf);
  if (!out) throw new Error('descriptorSetToProto: the descriptor set is malformed');
  return out;
}

const str = (fs: Field[], n: number): string | undefined => {
  const f = fs.find((x) => x.number === n && x.payload !== undefined);
  return f ? utf8(f.payload) : undefined;
};
const num = (fs: Field[], n: number): number | undefined => {
  const f = fs.find((x) => x.number === n && x.payload === undefined);
  return f ? varintOf(f) : undefined;
};
const all = (fs: Field[], n: number): Field[][] => fs.filter((x) => x.number === n && x.payload).map((x) => parse(x.payload!));

// ── Descriptor shapes (only what is printed) ────────────────────────

interface FieldDesc { name: string; number: number; label: number; type: number; typeName: string; jsonName?: string; oneofIndex?: number; proto3Optional: boolean }
interface EnumDesc { name: string; values: { name: string; number: number }[] }
interface MessageDesc { name: string; fields: FieldDesc[]; nested: MessageDesc[]; enums: EnumDesc[]; oneofs: string[]; mapEntry: boolean }
interface HttpRuleDesc { pattern?: [string, string]; body?: string; responseBody?: string; additional: HttpRuleDesc[] }
interface MethodDesc { name: string; input: string; output: string; clientStreaming: boolean; serverStreaming: boolean; http?: HttpRuleDesc }
interface FileDesc { name: string; pkg: string; deps: string[]; messages: MessageDesc[]; enums: EnumDesc[]; services: { name: string; methods: MethodDesc[] }[]; syntax: string }

function readEnum(fs: Field[]): EnumDesc {
  return { name: str(fs, 1) ?? '', values: all(fs, 2).map((v) => ({ name: str(v, 1) ?? '', number: int32(v, 2) })) };
}

/**
 * An int32 field: a negative value is ten bytes of 64-bit two's complement,
 * beyond a double's precision, so it is read exactly here.
 */
function int32(fs: Field[], n: number): number {
  const f = fs.find((x) => x.number === n && x.payload === undefined);
  if (!f) return 0;
  let at = 0;
  while (f.raw[at] >= 0x80) at++; // past the key
  at++;
  let v = 0n;
  let shift = 0n;
  for (; at < f.raw.length; at++, shift += 7n) {
    v |= BigInt(f.raw[at] & 0x7f) << shift;
    if (f.raw[at] < 0x80) break;
  }
  return Number(BigInt.asIntN(32, v));
}

function readMessage(fs: Field[]): MessageDesc {
  const options = all(fs, 7)[0];
  return {
    name: str(fs, 1) ?? '',
    fields: all(fs, 2).map((f) => {
      const options = all(f, 8)[0];
      void options;
      const jsonName = str(f, 10);
      const oneofIndex = num(f, 9);
      return {
        name: str(f, 1) ?? '', number: num(f, 3) ?? 0, label: num(f, 4) ?? 1, type: num(f, 5) ?? 0, typeName: str(f, 6) ?? '',
        ...(jsonName !== undefined ? { jsonName } : {}), ...(oneofIndex !== undefined ? { oneofIndex } : {}), proto3Optional: num(f, 17) === 1,
      };
    }),
    nested: all(fs, 3).map(readMessage),
    enums: all(fs, 4).map(readEnum),
    oneofs: all(fs, 8).map((o) => str(o, 1) ?? ''),
    mapEntry: options !== undefined && num(options, 7) === 1,
  };
}

const PATTERNS: Record<number, string> = { 2: 'get', 3: 'put', 4: 'post', 5: 'delete', 6: 'patch' };

function readHttpRule(fs: Field[]): HttpRuleDesc {
  const rule: HttpRuleDesc = { additional: [] };
  for (const f of fs) {
    if (!f.payload) continue;
    if (PATTERNS[f.number]) rule.pattern = [PATTERNS[f.number], utf8(f.payload)];
    else if (f.number === 8) { const c = parse(f.payload); rule.pattern = [`custom:${str(c, 1) ?? ''}`, str(c, 2) ?? '']; }
    else if (f.number === 7) rule.body = utf8(f.payload);
    else if (f.number === 12) rule.responseBody = utf8(f.payload);
    else if (f.number === 11) rule.additional.push(readHttpRule(parse(f.payload)));
  }
  return rule;
}

/** The `google.api.http` extension's field number on `MethodOptions`. */
const HTTP_RULE_FIELD = 72_295_728;

function readMethod(fs: Field[]): MethodDesc {
  // `options` may repeat (annotate.ts appends one); repeated messages merge.
  const http = all(fs, 4).flatMap((o) => all(o, HTTP_RULE_FIELD)).at(-1);
  return {
    name: str(fs, 1) ?? '', input: str(fs, 2) ?? '', output: str(fs, 3) ?? '',
    clientStreaming: num(fs, 5) === 1, serverStreaming: num(fs, 6) === 1,
    ...(http ? { http: readHttpRule(http) } : {}),
  };
}

function readFile(fs: Field[]): FileDesc {
  return {
    name: str(fs, 1) ?? '', pkg: str(fs, 2) ?? '',
    deps: fs.filter((f) => f.number === 3 && f.payload).map((f) => utf8(f.payload)),
    messages: all(fs, 4).map(readMessage), enums: all(fs, 5).map(readEnum),
    services: all(fs, 6).map((s) => ({ name: str(s, 1) ?? '', methods: all(s, 2).map(readMethod) })),
    syntax: str(fs, 12) ?? 'proto2',
  };
}

// ── Printing ────────────────────────────────────────────────────────

const SCALARS: Record<number, string> = {
  1: 'double', 2: 'float', 3: 'int64', 4: 'uint64', 5: 'int32', 6: 'fixed64', 7: 'fixed32', 8: 'bool', 9: 'string',
  12: 'bytes', 13: 'uint32', 15: 'sfixed32', 16: 'sfixed64', 17: 'sint32', 18: 'sint64',
};

/** A string literal: `"` and `\` escaped, control characters as octal; other text (UTF-8 included) as itself. */
function quote(text: string): string {
  let out = '"';
  for (const c of text) {
    const code = c.codePointAt(0)!;
    if (c === '"') out += '\\"';
    else if (c === '\\') out += '\\\\';
    else if (code < 0x20 || code === 0x7f) out += '\\' + code.toString(8).padStart(3, '0');
    else out += c;
  }
  return out + '"';
}

/** protoc's default `json_name`: underscores dropped, the letter after each capitalised. */
function defaultJsonName(name: string): string {
  let out = '';
  let upper = false;
  for (const c of name) {
    if (c === '_') { upper = true; continue; }
    out += upper ? c.toUpperCase() : c;
    upper = false;
  }
  return out;
}

/**
 * A type reference as written in `scope` (the enclosing messages' nested
 * names, innermost last): relative to the file's package when that resolves
 * to the same type, else fully qualified with a leading dot.
 */
function typeRef(full: string, pkg: string, scope: Set<string>[]): string {
  const prefix = pkg ? `.${pkg}.` : '.';
  if (!full.startsWith(prefix)) return full.replace(/^\./, '');
  const relative = full.slice(prefix.length);
  const first = relative.split('.')[0];
  // A nested name in an enclosing message would capture the first component.
  return scope.some((names) => names.has(first)) ? full : relative;
}

function printHttpRule(rule: HttpRuleDesc, indent: string): string[] {
  const out: string[] = [];
  if (rule.pattern) {
    const [kind, path] = rule.pattern;
    if (kind.startsWith('custom:')) out.push(`${indent}custom { kind: ${quote(kind.slice(7))} path: ${quote(path)} }`);
    else out.push(`${indent}${kind}: ${quote(path)}`);
  }
  if (rule.body !== undefined) out.push(`${indent}body: ${quote(rule.body)}`);
  if (rule.responseBody !== undefined) out.push(`${indent}response_body: ${quote(rule.responseBody)}`);
  for (const extra of rule.additional) {
    out.push(`${indent}additional_bindings {`, ...printHttpRule(extra, indent + '  '), `${indent}}`);
  }
  return out;
}

function printEnum(e: EnumDesc, indent: string): string[] {
  return [`${indent}enum ${e.name} {`, ...e.values.map((v) => `${indent}  ${v.name} = ${v.number};`), `${indent}}`];
}

function printMessage(m: MessageDesc, indent: string, file: FileDesc, scope: Set<string>[]): string[] {
  const inner = [...scope, new Set([...m.nested.map((n) => n.name), ...m.enums.map((e) => e.name)])];
  const entries = new Map(m.nested.filter((n) => n.mapEntry).map((n) => [n.name, n]));
  const proto3 = file.syntax === 'proto3';
  const fieldLine = (f: FieldDesc, pad: string): string => {
    const entryName = f.typeName.split('.').at(-1) ?? '';
    const entry = f.type === 11 && f.label === 3 ? entries.get(entryName) : undefined;
    let type: string;
    let label = '';
    if (entry) {
      const key = entry.fields.find((x) => x.number === 1)!;
      const value = entry.fields.find((x) => x.number === 2)!;
      const t = (x: FieldDesc) => SCALARS[x.type] ?? typeRef(x.typeName, file.pkg, inner);
      type = `map<${t(key)}, ${t(value)}>`;
    } else {
      type = SCALARS[f.type] ?? typeRef(f.typeName, file.pkg, inner);
      if (f.label === 3) label = 'repeated ';
      else if (f.label === 2) label = 'required ';
      else if (proto3 ? f.proto3Optional : f.oneofIndex === undefined) label = 'optional ';
    }
    const json = f.jsonName !== undefined && f.jsonName !== defaultJsonName(f.name) ? ` [json_name = ${quote(f.jsonName)}]` : '';
    return `${pad}${label}${type} ${f.name} = ${f.number}${json};`;
  };
  const out = [`${indent}message ${m.name} {`];
  // A proto3 optional field's oneof is synthetic: not printed.
  const real = m.oneofs.map((_, i) => !m.fields.some((f) => f.oneofIndex === i && f.proto3Optional));
  const printedOneofs = new Set<number>();
  for (const f of m.fields) {
    if (f.oneofIndex !== undefined && real[f.oneofIndex]) {
      if (printedOneofs.has(f.oneofIndex)) continue;
      printedOneofs.add(f.oneofIndex);
      const index = f.oneofIndex;
      out.push(`${indent}  oneof ${m.oneofs[index]} {`, ...m.fields.filter((x) => x.oneofIndex === index).map((x) => fieldLine(x, indent + '    ')), `${indent}  }`);
      continue;
    }
    out.push(fieldLine(f, indent + '  '));
  }
  for (const n of m.nested) if (!n.mapEntry) out.push(...printMessage(n, indent + '  ', file, inner));
  for (const e of m.enums) out.push(...printEnum(e, indent + '  '));
  out.push(`${indent}}`);
  return out;
}

/** The file each well-known type is defined in, as protoc and buf know them. */
const WELL_KNOWN: Record<string, string> = {
  Struct: 'struct', Value: 'struct', ListValue: 'struct', NullValue: 'struct',
  Timestamp: 'timestamp', Duration: 'duration', Empty: 'empty', Any: 'any', FieldMask: 'field_mask',
  DoubleValue: 'wrappers', FloatValue: 'wrappers', Int64Value: 'wrappers', UInt64Value: 'wrappers', Int32Value: 'wrappers',
  UInt32Value: 'wrappers', BoolValue: 'wrappers', StringValue: 'wrappers', BytesValue: 'wrappers',
};

/** Every type name a file refers to (fields, nested, rpcs). */
function referenced(file: FileDesc): string[] {
  const out: string[] = [];
  const walk = (m: MessageDesc) => { for (const f of m.fields) if (f.typeName) out.push(f.typeName); m.nested.forEach(walk); };
  file.messages.forEach(walk);
  for (const s of file.services) for (const m of s.methods) out.push(m.input, m.output);
  return out;
}

/** A file of well-known types (`google.*`): imported by the others, never printed. */
const isWellKnown = (file: FileDesc): boolean => file.name.startsWith('google/') || file.pkg === 'google' || file.pkg.startsWith('google.');

/**
 * The file's imports: its dependencies that are printed or are the standard
 * `google/…` files, then the standard file of each well-known type it uses
 * (protobufjs names its own copy `google_protobuf.proto`).
 */
function importsOf(file: FileDesc, skipped: Set<string>): string[] {
  const out = file.deps.filter((d) => !skipped.has(d) || d.startsWith('google/'));
  // `option (google.api.http)` is declared there.
  if (file.services.some((s) => s.methods.some((m) => m.http)) && !out.includes('google/api/annotations.proto')) out.push('google/api/annotations.proto');
  for (const name of referenced(file)) {
    const m = /^\.?google\.protobuf\.([A-Za-z0-9]+)$/.exec(name);
    const home = m ? WELL_KNOWN[m[1]] : undefined;
    if (home && !out.includes(`google/protobuf/${home}.proto`)) out.push(`google/protobuf/${home}.proto`);
  }
  return out;
}

function printFile(file: FileDesc, skipped: Set<string>): string {
  const out = [`// ${file.name}: printed by gatecast from a compiled descriptor (descriptorSetToProto).`, '', `syntax = ${quote(file.syntax)};`];
  if (file.pkg) out.push('', `package ${file.pkg};`);
  const imports = importsOf(file, skipped);
  if (imports.length > 0) out.push('', ...imports.map((d) => `import ${quote(d)};`));
  for (const m of file.messages) out.push('', ...printMessage(m, '', file, []));
  for (const e of file.enums) out.push('', ...printEnum(e, ''));
  for (const s of file.services) {
    out.push('', `service ${s.name} {`);
    for (const m of s.methods) {
      const input = `${m.clientStreaming ? 'stream ' : ''}${typeRef(m.input, file.pkg, [])}`;
      const output = `${m.serverStreaming ? 'stream ' : ''}${typeRef(m.output, file.pkg, [])}`;
      if (!m.http) { out.push(`  rpc ${m.name}(${input}) returns (${output});`); continue; }
      out.push(`  rpc ${m.name}(${input}) returns (${output}) {`, '    option (google.api.http) = {', ...printHttpRule(m.http, '      '), '    };', '  }');
    }
    out.push('}');
  }
  return out.join('\n') + '\n';
}

/**
 * `.proto` source for each file of an encoded `FileDescriptorSet`, by file
 * name, in the set's order. Files of well-known types (a `google.*` package,
 * or under `google/`) are left out: the others import the standard file of
 * each well-known type they use. Throws on a malformed set.
 */
export function descriptorSetToProto(descriptorSet: Uint8Array): Record<string, string> {
  const files = all(parse(descriptorSet), 1).map(readFile);
  const skipped = new Set(files.filter(isWellKnown).map((f) => f.name));
  const out: Record<string, string> = {};
  for (const file of files) if (!skipped.has(file.name)) out[file.name] = printFile(file, skipped);
  return out;
}
