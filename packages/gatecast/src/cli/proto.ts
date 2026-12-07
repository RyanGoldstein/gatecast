/**
 * `gatecast proto`: an OpenAPI document's gRPC service — the `.proto` source
 * (`descriptorSetToProto`) and the binary descriptor set (`compileOpenApi`),
 * as `transcode`, `grpcBackend` and `grpc_backend` compile it.
 */
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { compileOpenApi } from '../schema/openapi.js';
import { descriptorSetToProto } from '../schema/proto-print.js';
import { checkFlags, has, one, parseArgs, UsageError } from './args.js';

export const PROTO_USAGE = `gatecast proto <openapi.json> [--package <name>] [--service <name>]
                [--out <dir>] [--descriptor <file.binpb>] [--strict]`;

const VALUE = new Set(['package', 'service', 'out', 'descriptor']);

/** Exit status: 0 written, 1 the spec does not compile. */
export function proto(argv: readonly string[], out = process.stdout, err = process.stderr): number {
  const p = parseArgs(argv, VALUE);
  checkFlags(p, new Set([...VALUE, 'strict']));
  const [file, extra] = p.positional;
  if (!file || extra) throw new UsageError('give one OpenAPI document (JSON)');
  let doc: Record<string, unknown>;
  try {
    doc = JSON.parse(readFileSync(file, 'utf8')) as Record<string, unknown>;
  } catch (e) {
    throw new UsageError(`${file}: ${e instanceof Error ? e.message : String(e)}`);
  }
  const result = compileOpenApi(doc, { packageName: one(p, 'package'), serviceName: one(p, 'service'), strict: has(p, 'strict') });
  for (const d of result.diagnostics) err.write(`${d.severity === 'error' ? '✖' : '▲'} ${d.message}\n`);
  if (!result.ok) {
    err.write(`${file} does not compile\n`);
    return 1;
  }
  const files = descriptorSetToProto(result.descriptorSet);
  const descriptor = one(p, 'descriptor');
  if (descriptor) {
    mkdirSync(dirname(descriptor), { recursive: true });
    writeFileSync(descriptor, result.descriptorSet);
    err.write(`wrote ${descriptor} (${result.descriptorSet.length} bytes, google.api.http rules included)\n`);
  }
  const dir = one(p, 'out');
  if (dir) {
    for (const [name, source] of Object.entries(files)) {
      const path = join(dir, name);
      mkdirSync(dirname(path), { recursive: true });
      writeFileSync(path, source);
      err.write(`wrote ${path}\n`);
    }
  } else {
    const names = Object.keys(files);
    for (const [name, source] of Object.entries(files)) {
      if (names.length > 1) out.write(`// ==> ${name}\n`);
      out.write(source);
    }
  }
  err.write(`${result.httpRules.length} rpc${result.httpRules.length === 1 ? '' : 's'}: ${result.httpRules.map((r) => r.rpc).join(', ')}\n`);
  return 0;
}
