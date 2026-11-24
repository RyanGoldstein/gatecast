import protobuf from 'protobufjs';
import descriptorExt from 'protobufjs/ext/descriptor/index.js';
import { annotateHttpRules } from './annotate.js';

/**
 * The descriptor extension patches `Root.prototype.toDescriptor` at import time
 * and ships no typings for it. Declared narrowly here rather than cast to `any`,
 * so a change in either shape is still a compile error.
 */
interface DescriptorRoot {
  toDescriptor(syntax: string): FileDescriptorSetLike;
}
interface FileDescriptorSetLike {
  file: DescriptorFile[];
}
interface DescriptorFile {
  name?: string;
  package?: string;
  dependency?: string[];
  messageType?: DescriptorMessage[];
  service?: { method?: { inputType?: string; outputType?: string }[] }[];
}
interface DescriptorMessage {
  name: string;
  field?: DescriptorField[];
  nestedType?: DescriptorMessage[];
  oneofDecl?: { name: string }[];
}
interface DescriptorField {
  name: string;
  typeName?: string;
  jsonName?: string;
  proto3Optional?: boolean;
  oneofIndex?: number;
}
interface DescriptorExtension {
  FileDescriptorSet: {
    encode(message: FileDescriptorSetLike): { finish(): Uint8Array };
  };
}
import type {
  CompileOptions,
  CompileResult,
  Diagnostic,
  DiagnosticCode,
  HttpRule,
} from './types.js';

/**
 * Compile an OpenAPI 3.x document into a protobuf `FileDescriptorSet`.
 *
 * ## Why the HTTP rules are returned beside the descriptor, not inside it
 *
 * The standard place is `google.api.http` method annotations, which is what
 * Envoy and gRPC-Gateway read. Emitting those means shipping `annotations.proto`
 * and its dependency chain, and extension fields protobufjs does not build
 * ergonomically. Returned separately for now — the pairing is still a single
 * compile step, so the two cannot drift. **To revisit:** emitting real
 * `google.api.http` annotations would let other tools consume the output.
 */
export function compileOpenApi(
  doc: Record<string, unknown>,
  options: CompileOptions = {},
): CompileResult {
  const packageName = options.packageName ?? 'openapi';
  const serviceName = options.serviceName ?? 'Api';
  const diagnostics: Diagnostic[] = [];

  const report = (
    severity: 'error' | 'warning',
    code: DiagnosticCode,
    pointer: string,
    message: string,
  ): void => {
    // In strict mode a documented loss is still a loss; the caller has said the
    // spec is meant to round-trip faithfully, so surface it as a failure.
    const effective = options.strict && severity === 'warning' ? 'error' : severity;
    diagnostics.push({ severity: effective, code, pointer, message });
  };

  const root = new protobuf.Root();

  // `google.protobuf.Struct` is the landing place for every construct protobuf
  // cannot express exactly (anyOf, free-form objects), so it has to be resolvable
  // — a field referencing an undefined type makes the whole descriptor fail to
  // build, not just that field.
  const wellKnown = protobuf.common.get('google/protobuf/struct.proto') as { nested: Record<string, protobuf.AnyNestedObject> };
  root.addJSON(wellKnown.nested);

  const ns = root.define(packageName);
  const schemas = (getIn(doc, ['components', 'schemas']) ?? {}) as Record<string, unknown>;

  // Messages already built, keyed by OpenAPI schema name, so a $ref cycle
  // terminates and a shared schema produces one message rather than N copies.
  const built = new Map<string, protobuf.Type>();

  /**
   * `message.field` → the spelling the REST side uses.
   *
   * Applied to the descriptor after generation rather than through
   * `field.options.json_name`: protobufjs 7.6.6 silently drops that option, and
   * an earlier version did not. Setting it on the emitted descriptor is
   * independent of which version is installed — and jsonName is load-bearing,
   * because it is how the transcoder knows a proto `page_count` is `pageCount`
   * on the wire.
   */
  const jsonNames = new Map<string, string>();
  const recordJsonName = (typeName: string, fieldName: string, jsonName: string): void => {
    // ALWAYS, even when it equals the field name. A field with no jsonName in
    // the descriptor gets the DEFAULT one from a reader — lowerCamelCase — so
    // an OpenAPI property already spelled `page_count` came back from the Rust
    // codec as `pageCount` while this codec answered `page_count`.
    jsonNames.set(`${typeName}.${fieldName}`, jsonName);
  };

  /**
   * Fields needing proto3 EXPLICIT PRESENCE, as `message.field`.
   *
   * Without it, `false`, `0` and `""` are indistinguishable from absent — so a
   * REST API that means "the user set this to false" cannot say so. Applied to
   * the descriptor afterwards for the same reason as `jsonName`: protobufjs
   * drops `options.proto3_optional` silently, which was found by the two engines
   * disagreeing about whether `isLocked: false` survived a round trip.
   */
  const optionalFields = new Set<string>();

  // ── Schema → message ──────────────────────────────────────────────

  function messageName(name: string): string {
    return pascal(name);
  }

  function ensureSchemaMessage(name: string, pointer: string): protobuf.Type {
    const existing = built.get(name);
    if (existing) return existing;

    const type = new protobuf.Type(messageName(name));
    // Registered BEFORE its fields are built, so a schema referring to itself
    // resolves to this instance instead of recursing forever.
    built.set(name, type);
    ns.add(type);

    const schema = schemas[name] as Record<string, unknown> | undefined;
    if (!schema) {
      report('error', 'unresolved-ref', pointer, `schema "${name}" is not defined`);
      return type;
    }
    populate(type, schema, `${pointer}`);
    return type;
  }

  /** Fill a message from an object schema. */
  function populate(type: protobuf.Type, schema: Record<string, unknown>, pointer: string): void {
    const flattened = flattenAllOf(schema, pointer);
    const properties = (flattened.properties ?? {}) as Record<string, unknown>;
    const required = new Set((flattened.required as string[] | undefined) ?? []);

    let index = 1;
    for (const [propName, rawProp] of Object.entries(properties)) {
      const prop = rawProp as Record<string, unknown>;
      const propPointer = `${pointer}/properties/${propName}`;
      const resolved = resolveType(prop, propPointer, `${type.name}_${pascal(propName)}`);

      const fieldName = snake(propName);
      const field = new protobuf.Field(fieldName, index++, resolved.type, resolved.rule);
      // proto field names are snake_case by convention; the JSON name keeps the
      // spelling the REST side actually sends.
      recordJsonName(type.name, fieldName, propName);
      field.options = field.options ?? {};

      if (!required.has(propName) && resolved.rule !== 'repeated') {
        // proto3 needs explicit presence to tell "absent" from "default" — which
        // is exactly what a nullable/optional OpenAPI property means.
        optionalFields.add(`${type.name}.${fieldName}`);
      }
      type.add(field);
    }

    // A dictionary becomes a map, but only string keys exist in proto.
    const additional = flattened.additionalProperties;
    if (additional && typeof additional === 'object') {
      const valueType = resolveType(
        additional as Record<string, unknown>,
        `${pointer}/additionalProperties`,
        `${type.name}_Value`,
      );
      const mapField = new protobuf.MapField(snake('additional'), index++, 'string', valueType.type);
      type.add(mapField);
      report(
        'warning',
        'map-key-stringified',
        pointer,
        'additionalProperties became map<string, V>: protobuf maps only admit string keys',
      );
    }
  }

  /**
   * Merge `allOf` members into one schema.
   *
   * protobuf has no composition, so the members are flattened. A property
   * defined twice with different types cannot be flattened and is an ERROR
   * rather than a warning — picking one silently would corrupt every message
   * carrying that field.
   */
  function flattenAllOf(
    schema: Record<string, unknown>,
    pointer: string,
  ): Record<string, unknown> {
    const allOf = schema.allOf as Record<string, unknown>[] | undefined;
    if (!Array.isArray(allOf)) return schema;

    const merged: Record<string, unknown> = { ...schema };
    delete merged.allOf;
    const properties: Record<string, unknown> = { ...((merged.properties as object) ?? {}) };
    const required = new Set(((merged.required as string[]) ?? []));

    for (const [i, member] of allOf.entries()) {
      const resolvedMember = derefSchema(member, `${pointer}/allOf/${i}`) ?? member;
      const flat = flattenAllOf(resolvedMember, `${pointer}/allOf/${i}`);
      for (const [key, value] of Object.entries((flat.properties ?? {}) as object)) {
        const existing = properties[key] as Record<string, unknown> | undefined;
        if (existing && JSON.stringify(existing) !== JSON.stringify(value)) {
          report(
            'error',
            'allof-conflict',
            `${pointer}/allOf/${i}/properties/${key}`,
            `allOf members disagree on "${key}" — protobuf cannot express the union, ` +
              'so one definition would have to be discarded',
          );
          continue;
        }
        properties[key] = value;
      }
      for (const name of ((flat.required as string[]) ?? [])) required.add(name);
    }

    merged.properties = properties;
    if (required.size > 0) merged.required = [...required];
    return merged;
  }

  function derefSchema(
    schema: Record<string, unknown>,
    pointer: string,
  ): Record<string, unknown> | undefined {
    const ref = schema.$ref;
    if (typeof ref !== 'string') return undefined;
    const name = refName(ref);
    if (!name) {
      report('error', 'unresolved-ref', pointer, `cannot resolve $ref "${ref}"`);
      return undefined;
    }
    return schemas[name] as Record<string, unknown> | undefined;
  }

  interface Resolved {
    type: string;
    rule?: 'repeated';
  }

  /** Map one OpenAPI schema to a protobuf field type. */
  function resolveType(
    schema: Record<string, unknown>,
    pointer: string,
    inlineName: string,
  ): Resolved {
    if (typeof schema.$ref === 'string') {
      const name = refName(schema.$ref);
      if (!name) {
        report('error', 'unresolved-ref', pointer, `cannot resolve $ref "${schema.$ref}"`);
        return { type: 'google.protobuf.Struct' };
      }
      ensureSchemaMessage(name, `#/components/schemas/${name}`);
      return { type: `${packageName}.${messageName(name)}` };
    }

    if (Array.isArray(schema.oneOf)) {
      // proto has `oneof`, but only as a container of FIELDS inside a message —
      // not as a field type. Expressing it needs a synthesised wrapper message,
      // which is a larger change than this compiler makes today.
      report(
        'warning',
        'anyof-erased',
        pointer,
        'oneOf became Struct: proto `oneof` is a field grouping, not a type, so ' +
          'expressing it needs a synthesised wrapper message',
      );
      return { type: 'google.protobuf.Struct' };
    }

    if (Array.isArray(schema.anyOf)) {
      report(
        'warning',
        'anyof-erased',
        pointer,
        'anyOf became Struct: protobuf has no equivalent, so the variant types are lost',
      );
      return { type: 'google.protobuf.Struct' };
    }

    const type = schema.type;

    if (type === 'array') {
      const items = (schema.items ?? {}) as Record<string, unknown>;
      const inner = resolveType(items, `${pointer}/items`, `${inlineName}Item`);
      if (inner.rule === 'repeated') {
        // proto has no repeated-repeated; a nested array needs a wrapper message.
        report(
          'warning',
          'unsupported-type',
          pointer,
          'array of arrays became Struct: protobuf has no nested repeated field',
        );
        return { type: 'google.protobuf.Struct' };
      }
      return { type: inner.type, rule: 'repeated' };
    }

    if (type === 'object' || schema.properties) {
      const inline = new protobuf.Type(inlineName);
      ns.add(inline);
      populate(inline, schema, pointer);
      return { type: `${packageName}.${inlineName}` };
    }

    if (type === undefined) {
      report(
        'warning',
        'freeform-erased',
        pointer,
        'schema has no `type` and became Struct: the shape is unconstrained, so ' +
          'nothing more specific can be generated',
      );
      return { type: 'google.protobuf.Struct' };
    }

    const scalar = scalarType(type as string, schema.format as string | undefined);
    if (!scalar) {
      report('warning', 'unsupported-type', pointer, `unsupported type "${String(type)}" became Struct`);
      return { type: 'google.protobuf.Struct' };
    }
    return { type: scalar };
  }

  // ── Operations → rpcs ─────────────────────────────────────────────

  const service = new protobuf.Service(serviceName);
  ns.add(service);
  const httpRules: HttpRule[] = [];
  const seenRpc = new Set<string>();

  const paths = (doc.paths ?? {}) as Record<string, unknown>;
  const METHODS = ['get', 'put', 'post', 'delete', 'patch', 'head', 'options'];

  for (const [pathTemplate, rawItem] of Object.entries(paths)) {
    const item = rawItem as Record<string, unknown>;
    for (const method of METHODS) {
      const rawOp = item[method];
      if (!rawOp || typeof rawOp !== 'object') continue;
      const op = rawOp as Record<string, unknown>;
      const pointer = `#/paths/${escapePointer(pathTemplate)}/${method}`;

      let rpcName = typeof op.operationId === 'string' ? pascal(op.operationId) : '';
      if (!rpcName) {
        rpcName = pascal(`${method}_${pathTemplate.replace(/[{}\/]/g, '_')}`);
        report(
          'warning',
          'missing-operation-id',
          pointer,
          `no operationId; the rpc was named "${rpcName}" from the path, which ` +
            'changes whenever the path does',
        );
      }
      if (seenRpc.has(rpcName)) {
        report('error', 'duplicate-rpc', pointer, `two operations produce the rpc "${rpcName}"`);
        continue;
      }
      seenRpc.add(rpcName);

      // Request: path params + query params + body, merged into one message —
      // mirroring gRPC-Gateway's `body: "*"` rule.
      const requestType = new protobuf.Type(`${rpcName}Request`);
      ns.add(requestType);
      let index = 1;
      const pathParams: string[] = [];
      const queryParams: string[] = [];

      // An operation-level parameter with the same name AND location
      // REPLACES the path-level one, in place (OpenAPI §4.8.10). Concatenating
      // them made a valid override a "duplicate name" crash.
      const parameters: Record<string, unknown>[] = [
        ...(((item.parameters as unknown[]) ?? []) as Record<string, unknown>[]),
      ];
      for (const param of ((op.parameters as unknown[]) ?? []) as Record<string, unknown>[]) {
        const at = parameters.findIndex((p) => p.name === param.name && p.in === param.in);
        if (at >= 0) parameters[at] = param;
        else parameters.push(param);
      }
      for (const param of parameters) {
        const name = param.name as string;
        if (!name) continue;
        const schema = (param.schema ?? { type: 'string' }) as Record<string, unknown>;
        const resolved = resolveType(schema, `${pointer}/parameters/${name}`, `${rpcName}_${pascal(name)}`);
        const fieldName = snake(name);
        const field = new protobuf.Field(fieldName, index++, resolved.type, resolved.rule);
        recordJsonName(requestType.name, fieldName, name);
        requestType.add(field);
        if (param.in === 'path') pathParams.push(name);
        else if (param.in === 'query') queryParams.push(name);
      }

      let bodyField: string | undefined;
      const bodySchema = getIn(op, ['requestBody', 'content', 'application/json', 'schema']) as
        | Record<string, unknown>
        | undefined;
      if (bodySchema) {
        // An OBJECT body is flattened into the request message — gRPC-Gateway's
        // `body: "*"` rule, where the whole HTTP body maps to the whole request.
        // The rpc takes one input, so nesting it under a `body` field would make
        // every REST caller wrap their payload in something the REST API never
        // asked for.
        const dereferenced = derefSchema(bodySchema, `${pointer}/requestBody`) ?? bodySchema;
        const flattened = flattenAllOf(dereferenced, `${pointer}/requestBody`);
        const bodyProperties = (flattened.properties ?? {}) as Record<string, unknown>;

        if (Object.keys(bodyProperties).length > 0) {
          const bodyRequired = new Set((flattened.required as string[] | undefined) ?? []);
          for (const [propName, rawProp] of Object.entries(bodyProperties)) {
            const fieldName = snake(propName);
            // A path or query parameter already claimed this slot; the URL is
            // the more specific statement of intent and wins.
            if (requestType.fields[fieldName]) continue;
            const resolved = resolveType(
              rawProp as Record<string, unknown>,
              `${pointer}/requestBody/properties/${propName}`,
              `${rpcName}_${pascal(propName)}`,
            );
            const field = new protobuf.Field(fieldName, index++, resolved.type, resolved.rule);
            recordJsonName(requestType.name, fieldName, propName);
            requestType.add(field);
            if (!bodyRequired.has(propName) && resolved.rule !== 'repeated') {
              optionalFields.add(`${requestType.name}.${fieldName}`);
            }
          }
          bodyField = '*';
        } else {
          // A non-object body — an array, or a bare scalar — has nothing to
          // flatten, so it keeps a field of its own.
          const resolved = resolveType(bodySchema, `${pointer}/requestBody`, `${rpcName}Body`);
          requestType.add(new protobuf.Field('body', index++, resolved.type, resolved.rule));
          recordJsonName(requestType.name, 'body', 'body');
          bodyField = 'body';
        }
      }

      // Response: the first 2xx with a JSON schema.
      const responses = (op.responses ?? {}) as Record<string, unknown>;
      const successCode = Object.keys(responses).find((code) => /^2\d\d$/.test(code));
      let responseTypeName = 'google.protobuf.Struct';
      if (successCode) {
        const schema = getIn(responses[successCode] as object, ['content', 'application/json', 'schema']) as
          | Record<string, unknown>
          | undefined;
        if (schema) {
          const wrapper = new protobuf.Type(`${rpcName}Response`);
          ns.add(wrapper);
          const resolved = resolveType(schema, `${pointer}/responses/${successCode}`, `${rpcName}Result`);
          wrapper.add(new protobuf.Field('result', 1, resolved.type, resolved.rule));
          recordJsonName(wrapper.name, 'result', 'result');
          responseTypeName = `${packageName}.${rpcName}Response`;
        }
      } else {
        report(
          'warning',
          'no-success-response',
          pointer,
          'no 2xx response with a JSON schema; the reply type became Struct',
        );
      }

      // OpenAPI cannot express streaming at all — hence the extension.
      const streamingRaw = op['x-grpc-streaming'];
      const streaming =
        streamingRaw === 'server' || streamingRaw === 'client' || streamingRaw === 'bidi'
          ? streamingRaw
          : 'none';

      service.add(
        new protobuf.Method(
          rpcName,
          'rpc',
          `${packageName}.${rpcName}Request`,
          responseTypeName,
          streaming === 'client' || streaming === 'bidi',
          streaming === 'server' || streaming === 'bidi',
        ),
      );

      httpRules.push({
        rpc: rpcName,
        service: `${packageName}.${serviceName}`,
        method: method.toUpperCase(),
        path: pathTemplate,
        body: bodyField,
        pathParams,
        queryParams,
        requestType: `${packageName}.${rpcName}Request`,
        responseType: responseTypeName,
        streaming,
      });
    }
  }

  // Resolve before emitting. Fields are added with unresolved type NAMES, and
  // `toDescriptor` walks resolved references — without this it trips over the
  // well-known types' own internal references ("illegal type: Value").
  root.resolveAll();

  const fds = (root as unknown as DescriptorRoot).toDescriptor('proto3');
  applyJsonNames(fds, jsonNames);
  applyExplicitPresence(fds, optionalFields);
  applyDependencies(fds);
  applyOfficialWellKnownNames(fds);
  // The rules as `google.api.http` options too, so other tools can read them
  // (`annotate.ts`; byte-identical to Rust's `annotate_http_rules`).
  const descriptorSet = annotateHttpRules(
    (descriptorExt as unknown as DescriptorExtension).FileDescriptorSet.encode(fds).finish(),
    httpRules,
  );

  return {
    descriptorSet,
    httpRules,
    diagnostics,
    ok: !diagnostics.some((d) => d.severity === 'error'),
  };
}

// ── Helpers ────────────────────────────────────────────────────────────

function scalarType(type: string, format?: string): string | undefined {
  switch (type) {
    case 'string':
      if (format === 'byte') return 'bytes';
      if (format === 'date-time' || format === 'date') return 'string';
      return 'string';
    case 'integer':
      return format === 'int64' ? 'int64' : 'int32';
    case 'number':
      return format === 'float' ? 'float' : 'double';
    case 'boolean':
      return 'bool';
    default:
      return undefined;
  }
}

function refName(ref: string): string | undefined {
  const match = /^#\/components\/schemas\/(.+)$/.exec(ref);
  return match?.[1];
}

function getIn(obj: unknown, keys: string[]): unknown {
  let current: unknown = obj;
  for (const key of keys) {
    if (typeof current !== 'object' || current === null) return undefined;
    current = (current as Record<string, unknown>)[key];
  }
  return current;
}

function escapePointer(segment: string): string {
  return segment.replace(/~/g, '~0').replace(/\//g, '~1');
}

export function pascal(input: string): string {
  return input
    .replace(/[^A-Za-z0-9]+/g, ' ')
    .trim()
    .split(/\s+/)
    .map((word) => word.charAt(0).toUpperCase() + word.slice(1))
    .join('');
}

export function snake(input: string): string {
  return input
    .replace(/([a-z0-9])([A-Z])/g, '$1_$2')
    .replace(/[^A-Za-z0-9]+/g, '_')
    .toLowerCase()
    .replace(/^_+|_+$/g, '');
}


/**
 * Stamp `jsonName` onto every field the compiler recorded one for.
 *
 * Done here rather than via `field.options.json_name` because protobufjs's
 * handling of that option changed between versions — 7.6.6 drops it silently.
 * A silently-dropped jsonName means the transcoder maps `pageCount` to nothing,
 * so it is not somewhere to depend on a library's incidental behaviour.
 */
function applyJsonNames(fds: FileDescriptorSetLike, jsonNames: Map<string, string>): void {
  const visit = (message: DescriptorMessage): void => {
    for (const field of message.field ?? []) {
      const jsonName = jsonNames.get(`${message.name}.${field.name}`);
      if (jsonName) field.jsonName = jsonName;
    }
    for (const nested of message.nestedType ?? []) visit(nested);
  };
  for (const file of fds.file) {
    for (const message of file.messageType ?? []) visit(message);
  }
}


/**
 * Give optional fields proto3 explicit presence.
 *
 * A `proto3_optional` field is represented in a descriptor as a SYNTHETIC ONEOF
 * containing only that field — that is the wire-level encoding of presence, not
 * a mere flag, and a reader that sees the flag without the oneof (or vice versa)
 * will disagree with one that does not.
 *
 * Done as a post-pass because protobufjs drops `options.proto3_optional`
 * silently. Caught by the js/rust conformance test: `isLocked: false` survived
 * in neither engine, because without presence a `false` is indistinguishable
 * from an absent field and both sides quite correctly dropped it.
 *
 * Synthetic oneofs must follow any real ones, which is why they are appended.
 */
function applyExplicitPresence(fds: FileDescriptorSetLike, optional: Set<string>): void {
  const visit = (message: DescriptorMessage): void => {
    const oneofs = message.oneofDecl ?? [];
    for (const field of message.field ?? []) {
      if (!optional.has(`${message.name}.${field.name}`)) continue;
      oneofs.push({ name: `_${field.name}` });
      field.oneofIndex = oneofs.length - 1;
      field.proto3Optional = true;
    }
    if (oneofs.length > 0) message.oneofDecl = oneofs;
    for (const nested of message.nestedType ?? []) visit(nested);
  };
  for (const file of fds.file) {
    for (const message of file.messageType ?? []) visit(message);
  }
}


/**
 * Declare each file's imports.
 *
 * protobufjs splits the set by package — `google_protobuf.proto` holding
 * `Struct`, and ours — but declares no dependency between them. A strict
 * reader (Rust's `prost-reflect`, `protoc`) refuses a reference into a file
 * that was not imported, so every artifact using `Struct` (a free-form field,
 * `oneOf`, a reply with no schema) was unreadable by the Rust engine. Found by
 * the transcoding conformance test.
 */
function applyDependencies(fds: FileDescriptorSetLike): void {
  // protobufjs writes a FIELD's type as `google.protobuf.Struct` and a
  // method's as `.google.protobuf.Struct`; both are fully qualified here.
  const owner = (typeName: string | undefined): DescriptorFile | undefined => {
    if (!typeName) return undefined;
    const qualified = typeName.startsWith('.') ? typeName : `.${typeName}`;
    return fds.file
      .filter((file) => file.package && qualified.startsWith(`.${file.package}.`))
      // The most specific package: `google.protobuf` over `google`.
      .sort((a, b) => (b.package?.length ?? 0) - (a.package?.length ?? 0))[0];
  };
  for (const file of fds.file) {
    const referenced = new Set<DescriptorFile>();
    const visit = (message: DescriptorMessage): void => {
      for (const field of message.field ?? []) {
        const target = owner(field.typeName);
        if (target) referenced.add(target);
      }
      for (const nested of message.nestedType ?? []) visit(nested);
    };
    for (const message of file.messageType ?? []) visit(message);
    for (const service of file.service ?? []) {
      for (const method of service.method ?? []) {
        for (const name of [method.inputType, method.outputType]) {
          const target = owner(name);
          if (target) referenced.add(target);
        }
      }
    }
    referenced.delete(file);
    const names = [...referenced].map((target) => target.name).filter((name): name is string => !!name);
    if (names.length > 0) file.dependency = [...new Set([...(file.dependency ?? []), ...names])];
  }
}


/**
 * Spell the well-known types' fields as `google/protobuf/struct.proto` does.
 *
 * protobufjs bundles its own copy of `Struct`/`Value` with camelCase field
 * NAMES (`nullValue`); the official definition — and every other toolchain,
 * the Rust compiler included — has `null_value` with `nullValue` as its json
 * name. The wire is the same; the descriptor should be too.
 */
function applyOfficialWellKnownNames(fds: FileDescriptorSetLike): void {
  const visit = (message: DescriptorMessage): void => {
    for (const field of message.field ?? []) {
      if (/[A-Z]/.test(field.name)) {
        field.jsonName = field.name;
        field.name = snake(field.name);
      }
    }
    for (const nested of message.nestedType ?? []) visit(nested);
  };
  for (const file of fds.file) {
    if (file.package !== 'google.protobuf') continue;
    for (const message of file.messageType ?? []) visit(message);
  }
}
