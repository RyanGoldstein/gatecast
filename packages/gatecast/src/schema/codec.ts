import protobuf from 'protobufjs';
import descriptorExt from 'protobufjs/ext/descriptor/index.js';

/**
 * Converting between REST JSON and protobuf wire bytes, driven by a descriptor
 * set.
 *
 * ## Why this does its own field-name mapping
 *
 * protobufjs's `fromObject`/`toObject` key on the **proto** field name, and
 * `verify()` ignores properties it does not recognise. So a REST payload of
 * `{ pageCount: 7 }` against a `page_count` field verifies clean, encodes to
 * nothing, and arrives at the backend with the field **missing** — no error at
 * any layer. That is precisely the silent data loss the compiler's diagnostics
 * exist to prevent, so the codec cannot delegate this.
 *
 * The mapping is built from the RAW descriptor rather than from protobufjs's
 * reconstruction of it, because `jsonName` is what the REST side actually sends
 * and nothing guarantees a round-trip through `Root.fromDescriptor` preserves it.
 */

interface RawField {
  name: string;
  jsonName?: string;
  type?: string | number;
  typeName?: string;
  label?: string | number;
}
interface RawMessage {
  name: string;
  options?: { mapEntry?: boolean };
  field?: RawField[];
  nestedType?: RawMessage[];
}
interface RawFile {
  package?: string;
  messageType?: RawMessage[];
}
interface RawDescriptorSet {
  file: RawFile[];
}

/**
 * `Root.fromDescriptor` is added by the descriptor extension at import time and
 * has no typings. Declared narrowly rather than cast to `any`, so a change in
 * either shape stays a compile error.
 */
interface DescriptorRootStatic {
  fromDescriptor(descriptor: unknown): protobuf.Root;
}

/** Both directions of the name mapping for one message. */
interface NameMap {
  /** REST spelling → proto field name. */
  toProto: Map<string, string>;
  /** proto field name → REST spelling. */
  toJson: Map<string, string>;
}

export class DescriptorCodec {
  private constructor(
    private readonly root: protobuf.Root,
    private readonly names: Map<string, NameMap>,
    /**
     * Map-entry messages (`FooEntry`), by full name. ⚠ protobufjs's
     * `fromDescriptor` does NOT rebuild a `MapField`: a map comes back as a
     * repeated field of its entry message, so `{ k: 'v' }` has to become
     * `[{ key: 'k', value: 'v' }]` here — it used to be dropped silently.
     */
    private readonly mapEntries: Set<string>,
  ) {}

  /** Build a codec from an encoded `FileDescriptorSet`. */
  static fromDescriptorSet(descriptorSet: Buffer): DescriptorCodec {
    const ext = descriptorExt as unknown as {
      FileDescriptorSet: { decode(buf: Uint8Array): unknown };
    };
    const decoded = ext.FileDescriptorSet.decode(descriptorSet);
    const root = (protobuf.Root as unknown as DescriptorRootStatic).fromDescriptor(decoded);

    const names = new Map<string, NameMap>();
    const mapEntries = new Set<string>();
    const raw = decoded as RawDescriptorSet;

    const walk = (message: RawMessage, prefix: string): void => {
      const fullName = prefix ? `${prefix}.${message.name}` : message.name;
      const toProto = new Map<string, string>();
      const toJson = new Map<string, string>();
      for (const field of message.field ?? []) {
        // An empty jsonName means "same as the field name" — the descriptor
        // omits it when they match, so a reader must fall back rather than
        // trusting it to be populated.
        const jsonName = field.jsonName && field.jsonName.length > 0 ? field.jsonName : field.name;
        toProto.set(jsonName, field.name);
        // Accept the proto spelling too: a gRPC-native caller sends that, and
        // refusing it would make the codec directional when it need not be.
        toProto.set(field.name, field.name);
        toJson.set(field.name, jsonName);
      }
      names.set(fullName, { toProto, toJson });
      if (message.options?.mapEntry) mapEntries.add(fullName);
      for (const nested of message.nestedType ?? []) walk(nested, fullName);
    };

    for (const file of raw.file ?? []) {
      for (const message of file.messageType ?? []) {
        walk(message, file.package ?? '');
      }
    }

    return new DescriptorCodec(root, names, mapEntries);
  }

  /** The message type, or a clear error naming what was asked for. */
  private lookup(typeName: string): protobuf.Type {
    try {
      return this.root.lookupType(typeName);
    } catch {
      throw new Error(`unknown message type "${typeName}" in this descriptor set`);
    }
  }

  /**
   * REST JSON → protobuf wire bytes.
   *
   * Validated with `verify()` rather than left to `fromObject`, which is
   * permissive to the point of danger: it turns `{ big: "notanumber" }` into a
   * perfectly valid `0` and `{ id: 42 }` into `"42"`, both silently. Garbage
   * that encodes cleanly is worse than garbage that is rejected.
   */
  encode(typeName: string, json: unknown): Buffer {
    const type = this.lookup(typeName);
    const renamed = this.toProtoShape(type, json);
    const err = type.verify(renamed as Record<string, unknown>);
    if (err) throw new Error(`${typeName}: ${err}`);
    return canonical(type, Buffer.from(type.encode(type.fromObject(renamed as Record<string, unknown>)).finish()));
  }

  /**
   * The kind of the field a REST key names on `typeName`, and whether it
   * repeats — for query values, which arrive as text (⇄ Rust `Codec::field_shape`).
   */
  fieldShape(typeName: string, key: string): { bool: boolean; repeated: boolean } | undefined {
    const field = this.protoField(this.lookup(typeName), key);
    return field ? { bool: field.type === 'bool', repeated: field.repeated } : undefined;
  }

  /** protobuf wire bytes → REST JSON. */
  decode(typeName: string, bytes: Buffer): unknown {
    const type = this.lookup(typeName);
    const message = type.decode(bytes);
    const plain = type.toObject(message, {
      // int64 as a JS number loses precision past 2^53; a string is lossless and
      // is what protobuf's canonical JSON mapping specifies.
      longs: String,
      bytes: String,
      enums: String,
      // Absent stays absent. With `defaults`/`arrays`/`objects` on, an unset
      // repeated field decodes as `[]` and an unset message as `{}` — which a
      // REST client cannot distinguish from "explicitly empty", and which makes
      // every response carry every field the schema has ever mentioned.
      defaults: false,
      arrays: false,
      objects: false,
    });
    return this.toJsonShape(type, plain);
  }

  /** The entry message, when `field` is a map that arrived as repeated entries. */
  private mapEntry(field: protobuf.Field): { key: protobuf.Field; value: protobuf.Field } | undefined {
    field.resolve();
    const entry = field.resolvedType;
    if (!field.repeated || !(entry instanceof protobuf.Type)) return undefined;
    if (!this.mapEntries.has(entry.fullName.replace(/^\./, ''))) return undefined;
    const key = entry.fieldsArray.find((f) => f.id === 1);
    const value = entry.fieldsArray.find((f) => f.id === 2);
    return key && value ? { key, value } : undefined;
  }

  /** `{ k: v }` → `[{ key: k, value: v' }]` for a map stored as entries. */
  private mapToProto(field: protobuf.Field, value: unknown, restKey: string): unknown {
    const entry = this.mapEntry(field);
    if (!entry || value === null || typeof value !== 'object' || Array.isArray(value)) return undefined;
    return Object.entries(value as Record<string, unknown>).map(([k, v]) => ({
      [entry.key.name]: k,
      [entry.value.name]: this.convert(entry.value, this.coerce(entry.value, v, `${restKey}.${k}`), 'toProto'),
    }));
  }

  /** The reverse — an absent value is the value type's default, as canonical JSON. */
  private mapToJson(field: protobuf.Field, value: unknown): unknown {
    const entry = this.mapEntry(field);
    if (!entry || !Array.isArray(value)) return undefined;
    entry.value.resolve();
    const fallback = (): unknown => {
      if (entry.value.resolvedType instanceof protobuf.Type) return this.convert(entry.value, {}, 'toJson');
      if (SIXTY_FOUR_BIT.has(entry.value.type)) return '0';
      if (entry.value.type === 'bytes') return '';
      return entry.value.typeDefault;
    };
    return Object.fromEntries(
      (value as Record<string, unknown>[]).map((e) => [
        e[entry.key.name] ?? '',
        e[entry.value.name] === undefined ? fallback() : this.convert(entry.value, e[entry.value.name], 'toJson'),
      ]),
    );
  }

  /** The proto field a JSON key names on `typeName`, if any. */
  private protoField(type: protobuf.Type, key: string): protobuf.Field | undefined {
    const fieldName = this.names.get(type.fullName.replace(/^\./, ''))?.toProto.get(key) ?? key;
    return Object.prototype.hasOwnProperty.call(type.fields, fieldName) ? type.fields[fieldName] : undefined;
  }

  /**
   * Rename REST keys to proto field names, recursively — and REFUSE a key the
   * message does not have.
   *
   * `verify()` ignores unknown properties, so `{ labels: { k: 'v' } }` against
   * a message with no `k` encoded to nothing and arrived without it: the
   * silent loss this codec exists to prevent. The canonical proto3 JSON parser
   * rejects unknown fields by default, and so does the Rust codec.
   */
  private toProtoShape(type: protobuf.Type, value: unknown): unknown {
    const special = this.wellKnownToProto(type, value);
    if (special !== NOT_WELL_KNOWN) return special;
    if (value === null || typeof value !== 'object') return value;
    if (Array.isArray(value)) return value;

    const out: Record<string, unknown> = {};
    for (const [key, raw] of Object.entries(value as Record<string, unknown>)) {
      const field = this.protoField(type, key);
      if (!field) {
        throw new Error(`${type.fullName.replace(/^\./, '')}: unknown field "${key}"`);
      }
      const entries = this.mapToProto(field, raw, key);
      out[field.name] = entries !== undefined ? entries : this.convert(field, this.coerce(field, raw, key), 'toProto');
    }
    return out;
  }

  /** Rename proto field names back to REST keys, recursively. */
  private toJsonShape(type: protobuf.Type, value: unknown): unknown {
    const special = this.wellKnownToJson(type, value);
    if (special !== NOT_WELL_KNOWN) return special;
    if (value === null || typeof value !== 'object') return value;
    if (Array.isArray(value)) return value;

    const map = this.names.get(type.fullName.replace(/^\./, ''));
    const out: Record<string, unknown> = {};

    for (const [key, raw] of Object.entries(value as Record<string, unknown>)) {
      const field = type.fields[key];
      const jsonName = map?.toJson.get(key) ?? key;
      const entries = field ? this.mapToJson(field, raw) : undefined;
      out[jsonName] = entries !== undefined ? entries : field ? this.convert(field, raw, 'toJson') : raw;
    }
    return out;
  }

  // ── google.protobuf.Struct / Value / ListValue ───────────────────────
  //
  // Their canonical JSON is the free-form value ITSELF — `{ "a": [1, "x"] }`,
  // not `{ fields: { a: { listValue: … } } }`. protobufjs treats them as
  // ordinary messages, so a free-form OpenAPI field (`meta: {}`, `oneOf`, a
  // reply with no schema — everything the compiler maps to Struct) used to
  // lose its content. Field names are looked up through the descriptor, which
  // spells them `null_value` or `nullValue` depending on who compiled it.

  private wellKnownToProto(type: protobuf.Type, value: unknown): unknown {
    switch (type.fullName) {
      case '.google.protobuf.Struct': {
        if (value === null || typeof value !== 'object' || Array.isArray(value)) {
          throw new Error(`google.protobuf.Struct: expected an object, got ${JSON.stringify(value)}`);
        }
        const fields = this.protoField(type, 'fields')!;
        return { [fields.name]: this.mapToProto(fields, value, 'fields') ?? this.convert(fields, value, 'toProto') };
      }
      case '.google.protobuf.ListValue': {
        if (!Array.isArray(value)) throw new Error(`google.protobuf.ListValue: expected an array, got ${JSON.stringify(value)}`);
        const valueType = this.lookup('google.protobuf.Value');
        return { [this.protoField(type, 'values')!.name]: value.map((v) => this.wellKnownToProto(valueType, v)) };
      }
      case '.google.protobuf.Value': {
        const kind = (json: string, v: unknown): Record<string, unknown> => ({ [this.protoField(type, json)!.name]: v });
        if (value === null) return kind('nullValue', 0);
        if (typeof value === 'number') return kind('numberValue', value);
        if (typeof value === 'string') return kind('stringValue', value);
        if (typeof value === 'boolean') return kind('boolValue', value);
        if (Array.isArray(value)) return kind('listValue', this.wellKnownToProto(this.lookup('google.protobuf.ListValue'), value));
        return kind('structValue', this.wellKnownToProto(this.lookup('google.protobuf.Struct'), value));
      }
      default:
        return NOT_WELL_KNOWN;
    }
  }

  private wellKnownToJson(type: protobuf.Type, value: unknown): unknown {
    const get = (json: string): unknown =>
      (value as Record<string, unknown> | null | undefined)?.[this.protoField(type, json)!.name];
    switch (type.fullName) {
      case '.google.protobuf.Struct': {
        const fields = this.protoField(type, 'fields')!;
        const raw = get('fields') ?? [];
        return this.mapToJson(fields, raw) ?? this.convert(fields, raw, 'toJson');
      }
      case '.google.protobuf.ListValue': {
        const valueType = this.lookup('google.protobuf.Value');
        return ((get('values') ?? []) as unknown[]).map((v) => this.wellKnownToJson(valueType, v));
      }
      case '.google.protobuf.Value': {
        if (get('nullValue') !== undefined) return null;
        if (get('numberValue') !== undefined) return get('numberValue');
        if (get('stringValue') !== undefined) return get('stringValue');
        if (get('boolValue') !== undefined) return get('boolValue');
        if (get('listValue') !== undefined) return this.wellKnownToJson(this.lookup('google.protobuf.ListValue'), get('listValue'));
        if (get('structValue') !== undefined) return this.wellKnownToJson(this.lookup('google.protobuf.Struct'), get('structValue'));
        return null;
      }
      default:
        return NOT_WELL_KNOWN;
    }
  }

  /**
   * Accept the canonical string forms of numbers — and refuse what does not
   * fit, rather than letting `fromObject` coerce it.
   *
   * - **64-bit integers** arrive as STRINGS (`2^53 + 1` is not a JavaScript
   *   number); converted to a `Long` so the value survives `verify()` intact.
   * - **32-bit integers and floats** MAY arrive as strings too — and a query
   *   parameter always does, so `?limit=5` must be `5`.
   * - A 32-bit integer out of range THROWS: `verify()` checks only that it is
   *   an integer, and encoding would silently truncate it.
   *
   * A string that is not a number THROWS. `fromObject` would turn
   * `"notanumber"` into `0` — valid-looking, carrying nothing the caller sent.
   * Repeated and map values are checked element by element.
   */
  private coerce(field: protobuf.Field, value: unknown, restKey: string): unknown {
    field.resolve();
    if (Array.isArray(value) && field.repeated) return value.map((v) => this.coerceOne(field, v, restKey));
    if (field.map && value !== null && typeof value === 'object' && !Array.isArray(value)) {
      return Object.fromEntries(Object.entries(value as Record<string, unknown>).map(([k, v]) => [k, this.coerceOne(field, v, restKey)]));
    }
    return this.coerceOne(field, value, restKey);
  }

  private coerceOne(field: protobuf.Field, value: unknown, restKey: string): unknown {
    const type = field.type;
    const refuse = (what: string): never => {
      throw new Error(`field "${restKey}" is ${type} but received ${JSON.stringify(value)}, which is not ${what}`);
    };
    if (typeof value === 'string') {
      if (SIXTY_FOUR_BIT.has(type)) {
        if (!/^-?\d+$/.test(value)) refuse('an integer');
        // `protobuf.util.Long` is typed as a constructor; its static
        // `fromString` is present at runtime but absent from the typings.
        const Long = protobuf.util.Long as unknown as
          | { fromString(value: string, unsigned?: boolean): unknown }
          | undefined;
        return Long ? Long.fromString(value, type.startsWith('u')) : Number(value);
      }
      if (THIRTY_TWO_BIT.has(type)) {
        if (!/^-?\d+$/.test(value)) refuse('an integer');
        return this.coerceOne(field, Number(value), restKey);
      }
      if (type === 'double' || type === 'float') {
        if (value === 'NaN' || value === 'Infinity' || value === '-Infinity') return Number(value);
        if (!/^-?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?$/.test(value)) refuse('a number');
        return Number(value);
      }
      return value;
    }
    if (typeof value === 'number' && THIRTY_TWO_BIT.has(type)) {
      if (!Number.isInteger(value)) refuse('an integer');
      const unsigned = type === 'uint32' || type === 'fixed32';
      const [min, max] = unsigned ? [0, 0xffffffff] : [-0x80000000, 0x7fffffff];
      if (value < min || value > max) refuse(`within ${type} range`);
    }
    return value;
  }

  /**
   * Recurse into a field's value.
   *
   * Repeated and map fields carry the nesting, so renaming has to follow them —
   * a message inside a list still needs its keys mapped.
   */
  private convert(field: protobuf.Field, value: unknown, direction: 'toProto' | 'toJson'): unknown {
    field.resolve();
    const nested = field.resolvedType;
    if (!(nested instanceof protobuf.Type)) {
      // Canonical JSON spells a non-finite float as a STRING — JSON has no
      // NaN or Infinity, so the bare number would serialise as `null`.
      if (direction === 'toJson' && (field.type === 'double' || field.type === 'float')) {
        const spell = (v: unknown): unknown => (typeof v === 'number' && !Number.isFinite(v) ? String(v) : v);
        return Array.isArray(value) ? value.map(spell) : spell(value);
      }
      return value;
    }

    const step = (item: unknown): unknown =>
      direction === 'toProto' ? this.toProtoShape(nested, item) : this.toJsonShape(nested, item);

    if (field.repeated && Array.isArray(value)) return value.map(step);
    if (field.map && value !== null && typeof value === 'object') {
      return Object.fromEntries(
        Object.entries(value as Record<string, unknown>).map(([k, v]) => [k, step(v)]),
      );
    }
    // `null` is "absent" in proto3 JSON — for every field EXCEPT a Value,
    // where it is the null value itself.
    if (value === null && nested.fullName !== '.google.protobuf.Value') return value;
    return step(value);
  }
}

/** Returned by the well-known-type mappers for an ordinary message. */
const NOT_WELL_KNOWN = Symbol('not a well-known type');

/** 32-bit integer types: a number, or the string of one, in range. */
const THIRTY_TWO_BIT = new Set(['int32', 'uint32', 'sint32', 'fixed32', 'sfixed32']);

/** Protobuf types whose canonical JSON form is a STRING, not a number. */
const SIXTY_FOUR_BIT = new Set(['int64', 'uint64', 'sint64', 'fixed64', 'sfixed64']);

// ── Deterministic serialization ──────────────────────────────────────────

function varint(buf: Buffer, at: number): [bigint, number] {
  let value = 0n;
  let shift = 0n;
  for (;;) {
    if (at >= buf.length) throw new Error('truncated varint');
    const byte = buf[at++];
    value |= BigInt(byte & 0x7f) << shift;
    if ((byte & 0x80) === 0) return [value, at];
    shift += 7n;
  }
}

function writeVarint(value: bigint): Buffer {
  const out: number[] = [];
  let v = value;
  do {
    let byte = Number(v & 0x7fn);
    v >>= 7n;
    if (v !== 0n) byte |= 0x80;
    out.push(byte);
  } while (v !== 0n);
  return Buffer.from(out);
}

/** A map key, ordered as protobuf's deterministic mode orders them (⇄ Rust `SortKey`). */
function sortKey(keyType: string, entry: Buffer): bigint | Buffer {
  let scalar = 0n;
  let payload: Buffer = Buffer.alloc(0);
  for (let at = 0; at < entry.length;) {
    const [tag, next] = varint(entry, at);
    at = next;
    const number = tag >> 3n;
    let value = 0n;
    let bytes: Buffer = Buffer.alloc(0);
    switch (Number(tag & 7n)) {
      case 0: [value, at] = varint(entry, at); break;
      case 1: value = entry.readBigUInt64LE(at); at += 8; break;
      case 5: value = BigInt(entry.readUInt32LE(at)); at += 4; break;
      case 2: { const [len, from] = varint(entry, at); bytes = entry.subarray(from, from + Number(len)); at = from + Number(len); break; }
      default: throw new Error('unsupported wire type in a map entry');
    }
    if (number === 1n) { scalar = value; payload = bytes; }
  }
  switch (keyType) {
    case 'string': case 'bytes': return payload;
    case 'int32': case 'int64': case 'sfixed64': return BigInt.asIntN(64, scalar);
    case 'sint32': case 'sint64': return (scalar >> 1n) ^ -(scalar & 1n);
    case 'sfixed32': return BigInt.asIntN(32, scalar);
    default: return scalar;
  }
}

function compareKeys(a: bigint | Buffer, b: bigint | Buffer): number {
  if (typeof a === 'bigint' && typeof b === 'bigint') return a < b ? -1 : a > b ? 1 : 0;
  return Buffer.compare(a as Buffer, b as Buffer);
}

/**
 * Deterministic serialization: every map's entries sorted by key, at every
 * depth, everything else copied as encoded. protobufjs writes a map in object
 * key order — insertion order, except that JavaScript puts integer-like keys
 * first — and the Rust codec in hash order, so the same message could encode
 * differently; both canonicalize the same way (⇄ Rust `canonical`).
 */
function canonical(type: protobuf.Type, bytes: Buffer): Buffer {
  const out: Buffer[] = [];
  let run: { number: bigint; entries: { key: bigint | Buffer; bytes: Buffer }[] } | undefined;
  const flush = () => {
    if (!run) return;
    run.entries.sort((a, b) => compareKeys(a.key, b.key));
    for (const entry of run.entries) out.push(writeVarint((run.number << 3n) | 2n), writeVarint(BigInt(entry.bytes.length)), entry.bytes);
    run = undefined;
  };
  for (let at = 0; at < bytes.length;) {
    const start = at;
    const [tag, next] = varint(bytes, at);
    at = next;
    const number = tag >> 3n;
    const field = type.fieldsById[Number(number)];
    const wire = Number(tag & 7n);
    if (wire === 2) {
      const [len, from] = varint(bytes, at);
      const payload = bytes.subarray(from, from + Number(len));
      at = from + Number(len);
      // A map: a MapField, or — as a descriptor set loads one — a repeated
      // field of a nested entry message marked `map_entry`.
      const entryType = field?.resolvedType instanceof protobuf.Type
        && (field.resolvedType.options as Record<string, unknown> | undefined)?.map_entry === true
        ? field.resolvedType
        : undefined;
      const mapField = field instanceof protobuf.MapField ? field : undefined;
      if (mapField || entryType) {
        const entry = entryType ? canonical(entryType, payload) : canonicalEntry(mapField!, payload);
        const keyType = entryType ? entryType.fieldsById[1].type : mapField!.keyType;
        if (run && run.number !== number) flush();
        run ??= { number, entries: [] };
        run.entries.push({ key: sortKey(keyType, entry), bytes: entry });
        continue;
      }
      // A message field, singular or repeated (one element per occurrence).
      if (field && field.resolvedType instanceof protobuf.Type) {
        flush();
        const inner = canonical(field.resolvedType, payload);
        out.push(writeVarint(tag), writeVarint(BigInt(inner.length)), inner);
        continue;
      }
    } else if (wire === 0) {
      [, at] = varint(bytes, at);
    } else if (wire === 1) {
      at += 8;
    } else if (wire === 5) {
      at += 4;
    } else {
      throw new Error(`wire type ${wire} is not supported`);
    }
    flush();
    out.push(bytes.subarray(start, at));
  }
  flush();
  return Buffer.concat(out);
}

/** A map entry with its message value (if any) canonicalized. */
function canonicalEntry(field: protobuf.MapField, entry: Buffer): Buffer {
  const valueType = field.resolvedType instanceof protobuf.Type ? field.resolvedType : undefined;
  if (!valueType) return entry;
  const out: Buffer[] = [];
  for (let at = 0; at < entry.length;) {
    const start = at;
    const [tag, next] = varint(entry, at);
    at = next;
    const wire = Number(tag & 7n);
    if (wire === 2) {
      const [len, from] = varint(entry, at);
      const payload = entry.subarray(from, from + Number(len));
      at = from + Number(len);
      if (tag >> 3n === 2n) {
        const inner = canonical(valueType, payload);
        out.push(writeVarint(tag), writeVarint(BigInt(inner.length)), inner);
        continue;
      }
    } else if (wire === 0) {
      [, at] = varint(entry, at);
    } else if (wire === 1) {
      at += 8;
    } else if (wire === 5) {
      at += 4;
    }
    out.push(entry.subarray(start, at));
  }
  return Buffer.concat(out);
}
