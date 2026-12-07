import { DescriptorCodec } from './codec.js';
import { getInstruments } from '../telemetry.js';
import type { HttpRule } from './types.js';

/**
 * REST ↔ gRPC transcoding, driven by the compiled descriptor set and its HTTP
 * rules.
 *
 * Four directions, and only two need work:
 *
 * | Client | Backend | What happens |
 * |---|---|---|
 * | REST | gRPC | match the rule, assemble the message, frame it |
 * | gRPC | REST | unframe, decode, rebuild a REST request |
 * | REST | REST | untouched — the proxy's existing path |
 * | gRPC | gRPC | framing passes through; the descriptor is only needed to inspect |
 */

// ── gRPC wire framing ─────────────────────────────────────────────────

/**
 * A gRPC message on the wire is a 5-byte prefix and then the payload:
 * one byte saying whether it is compressed, then a **big-endian** uint32 length.
 * Getting the endianness wrong produces a length in the gigabytes and a hang
 * rather than an error, which is why it is worth stating.
 */
const FRAME_HEADER_BYTES = 5;

export function frameGrpcMessage(message: Buffer): Buffer {
  const frame = Buffer.allocUnsafe(FRAME_HEADER_BYTES + message.length);
  frame.writeUInt8(0, 0); // not compressed
  frame.writeUInt32BE(message.length, 1);
  message.copy(frame, FRAME_HEADER_BYTES);
  return frame;
}

export interface UnframedMessage {
  message: Buffer;
  compressed: boolean;
  /** Bytes after this message — a stream carries several frames back to back. */
  rest: Buffer;
}

export function unframeGrpcMessage(frame: Buffer): UnframedMessage {
  if (frame.length < FRAME_HEADER_BYTES) {
    throw new Error(
      `gRPC frame is ${frame.length} bytes; the 5-byte header alone needs more`,
    );
  }
  const compressed = frame.readUInt8(0) === 1;
  const length = frame.readUInt32BE(1);
  const end = FRAME_HEADER_BYTES + length;
  if (frame.length < end) {
    throw new Error(
      `gRPC frame declares ${length} bytes of payload but only ` +
        `${frame.length - FRAME_HEADER_BYTES} are present`,
    );
  }
  return {
    message: frame.subarray(FRAME_HEADER_BYTES, end),
    compressed,
    rest: frame.subarray(end),
  };
}

// ── Status mapping ────────────────────────────────────────────────────

/** gRPC status codes, as carried in the `grpc-status` trailer. */
export enum GrpcStatus {
  OK = 0,
  CANCELLED = 1,
  UNKNOWN = 2,
  INVALID_ARGUMENT = 3,
  DEADLINE_EXCEEDED = 4,
  NOT_FOUND = 5,
  ALREADY_EXISTS = 6,
  PERMISSION_DENIED = 7,
  RESOURCE_EXHAUSTED = 8,
  FAILED_PRECONDITION = 9,
  ABORTED = 10,
  OUT_OF_RANGE = 11,
  UNIMPLEMENTED = 12,
  INTERNAL = 13,
  UNAVAILABLE = 14,
  DATA_LOSS = 15,
  UNAUTHENTICATED = 16,
}

/**
 * gRPC status → HTTP status, per the canonical mapping.
 *
 * Not symmetric with the reverse direction, and cannot be: several gRPC codes
 * map onto one HTTP status, so a round trip through HTTP loses the distinction
 * between, say, `ABORTED` and `ALREADY_EXISTS`.
 */
export function grpcToHttpStatus(status: GrpcStatus): number {
  switch (status) {
    case GrpcStatus.OK: return 200;
    case GrpcStatus.CANCELLED: return 499;
    case GrpcStatus.INVALID_ARGUMENT:
    case GrpcStatus.FAILED_PRECONDITION:
    case GrpcStatus.OUT_OF_RANGE: return 400;
    case GrpcStatus.DEADLINE_EXCEEDED: return 504;
    case GrpcStatus.NOT_FOUND: return 404;
    case GrpcStatus.ALREADY_EXISTS:
    case GrpcStatus.ABORTED: return 409;
    case GrpcStatus.PERMISSION_DENIED: return 403;
    case GrpcStatus.RESOURCE_EXHAUSTED: return 429;
    case GrpcStatus.UNIMPLEMENTED: return 501;
    case GrpcStatus.UNAVAILABLE: return 503;
    case GrpcStatus.UNAUTHENTICATED: return 401;
    case GrpcStatus.UNKNOWN:
    case GrpcStatus.INTERNAL:
    case GrpcStatus.DATA_LOSS:
    default: return 500;
  }
}

/** HTTP status → gRPC status, for a REST backend answering a gRPC client. */
export function httpToGrpcStatus(status: number): GrpcStatus {
  if (status >= 200 && status < 300) return GrpcStatus.OK;
  switch (status) {
    case 400: return GrpcStatus.INVALID_ARGUMENT;
    case 401: return GrpcStatus.UNAUTHENTICATED;
    case 403: return GrpcStatus.PERMISSION_DENIED;
    case 404: return GrpcStatus.NOT_FOUND;
    case 409: return GrpcStatus.ABORTED;
    case 429: return GrpcStatus.RESOURCE_EXHAUSTED;
    case 499: return GrpcStatus.CANCELLED;
    case 501: return GrpcStatus.UNIMPLEMENTED;
    case 503: return GrpcStatus.UNAVAILABLE;
    case 504: return GrpcStatus.DEADLINE_EXCEEDED;
    default: return status >= 500 ? GrpcStatus.INTERNAL : GrpcStatus.UNKNOWN;
  }
}

// ── Route matching ────────────────────────────────────────────────────

interface CompiledRule {
  rule: HttpRule;
  pattern: RegExp;
  /** Capture-group order, so a match can be turned back into named params. */
  names: string[];
}

export interface MatchedRoute {
  rule: HttpRule;
  /** Values pulled out of the path template. */
  pathParams: Record<string, string>;
}

/**
 * Turn `/v1/documents/{id}` into an anchored pattern.
 *
 * A placeholder matches one segment — it stops at `/`, so `{id}` cannot swallow
 * `42/versions/3` and route a request somewhere nobody declared.
 */
function compileTemplate(path: string): { pattern: RegExp; names: string[] } {
  const names: string[] = [];
  let source = '';
  for (const part of path.split(/(\{[^}]+\})/)) {
    if (!part) continue;
    const placeholder = /^\{([^}]+)\}$/.exec(part);
    if (placeholder) {
      names.push(placeholder[1]);
      source += '([^/]+)';
    } else {
      source += part.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    }
  }
  return { pattern: new RegExp(`^${source}$`), names };
}

export class Transcoder {
  private constructor(
    private readonly codec: DescriptorCodec,
    private readonly rules: CompiledRule[],
    private readonly byRpc: Map<string, HttpRule>,
  ) {}

  static from(descriptorSet: Buffer, httpRules: readonly HttpRule[]): Transcoder {
    const compiled = httpRules.map((rule) => {
      const { pattern, names } = compileTemplate(rule.path);
      return { rule, pattern, names };
    });
    return new Transcoder(
      DescriptorCodec.fromDescriptorSet(descriptorSet),
      compiled,
      new Map(httpRules.map((rule) => [rule.rpc, rule])),
    );
  }

  /** Find the rpc a REST request addresses, or null if none does. */
  match(method: string, path: string): MatchedRoute | null {
    const pathname = path.split('?')[0];
    for (const { rule, pattern, names } of this.rules) {
      if (rule.method !== method.toUpperCase()) continue;
      const found = pattern.exec(pathname);
      if (!found) continue;
      const pathParams: Record<string, string> = {};
      names.forEach((name, i) => {
        pathParams[name] = decodeURIComponent(found[i + 1]);
      });
      return { rule, pathParams };
    }
    return null;
  }

  /** The gRPC path an rpc is reached at: `/package.Service/Method`. */
  grpcPath(rule: HttpRule): string {
    return `/${rule.service}/${rule.rpc}`;
  }

  // ── REST → gRPC ─────────────────────────────────────────────────────

  /**
   * A query value — text, or several texts for a repeated key — shaped for the
   * field it names, as gRPC-Gateway does: `true`/`false` become booleans (proto3
   * JSON accepts nothing else for a bool, and a query string has no other way to
   * say it), and a repeated field takes one value or several. Numbers, enums and
   * strings pass as text; the codec judges them. (⇄ Rust `Transcoder::query_value`.)
   */
  private queryValue(typeName: string, name: string, raw: unknown): unknown {
    const shape = this.codec.fieldShape(typeName, name);
    if (!shape) return raw;
    const one = (v: unknown): unknown => (shape.bool && v === 'true' ? true : shape.bool && v === 'false' ? false : v);
    if (shape.repeated) return (Array.isArray(raw) ? raw : [raw]).map(one);
    return Array.isArray(raw) ? raw : one(raw);
  }

  /**
   * Assemble a gRPC request from a REST one.
   *
   * Path parameters, query parameters and the body merge into ONE message,
   * mirroring gRPC-Gateway's `body: "*"` rule — the rpc takes a single input, so
   * there is nowhere else for them to go.
   */
  restToGrpc(
    matched: MatchedRoute,
    query: Record<string, string | string[]> = {},
    body?: unknown,
  ): { path: string; frame: Buffer } {
    const { rule, pathParams } = matched;

    const message: Record<string, unknown> = {};
    // Body first, so an explicit path or query parameter wins — the URL is the
    // more specific statement of intent, and it is what the route matched on.
    if (rule.body === '*' && body !== null && typeof body === 'object' && !Array.isArray(body)) {
      Object.assign(message, body);
    } else if (body !== undefined && rule.body) {
      // A non-object body keeps a field of its own; there is nothing to flatten.
      message[rule.body] = body;
    }
    for (const name of rule.queryParams) {
      if (name in query) message[name] = this.queryValue(rule.requestType, name, query[name]);
    }
    Object.assign(message, pathParams);

    return {
      path: this.grpcPath(rule),
      frame: frameGrpcMessage(this.timed('rest_to_grpc', rule.rpc, () =>
        this.codec.encode(rule.requestType, message),
      )),
    };
  }

  /** Decode a gRPC response frame into the JSON a REST client expects. */
  grpcToRest(rpc: string, frame: Buffer): unknown {
    const rule = this.byRpc.get(rpc);
    if (!rule) throw new Error(`unknown rpc "${rpc}"`);
    const { message, compressed } = unframeGrpcMessage(frame);
    if (compressed) {
      // Accepting a compressed frame without decompressing it would hand the
      // codec gzip bytes and produce a confusing parse error instead.
      throw new Error('compressed gRPC frames are not supported yet');
    }
    return this.timed('grpc_to_rest', rule.rpc, () =>
      this.codec.decode(rule.responseType, message),
    );
  }

  /**
   * Time one transcoding operation and record its outcome.
   *
   * A failure is counted too: a rising `outcome=error` rate on one rpc points at
   * a schema that no longer matches what the backend sends, which is otherwise
   * only visible as clients complaining.
   */
  private timed<T>(direction: string, rpc: string, work: () => T): T {
    const started = performance.now();
    try {
      const result = work();
      getInstruments().transcodeOperations.add(1, { direction, rpc, outcome: 'ok' });
      return result;
    } catch (err) {
      getInstruments().transcodeOperations.add(1, { direction, rpc, outcome: 'error' });
      throw err;
    } finally {
      getInstruments().transcodeDuration.record(performance.now() - started, { direction });
    }
  }

  // ── gRPC → REST ─────────────────────────────────────────────────────

  /** Rebuild a REST request from an inbound gRPC call. */
  grpcToRest_request(rpc: string, frame: Buffer): {
    method: string;
    path: string;
    body: unknown;
  } {
    const rule = this.byRpc.get(rpc);
    if (!rule) throw new Error(`unknown rpc "${rpc}"`);

    const { message } = unframeGrpcMessage(frame);
    const decoded = this.codec.decode(rule.requestType, message) as Record<string, unknown>;

    // Path parameters come out of the message and back into the URL, leaving
    // only what the REST endpoint expects in the body.
    let path = rule.path;
    const body: Record<string, unknown> = { ...decoded };
    for (const name of rule.pathParams) {
      const value = decoded[name];
      path = path.replace(`{${name}}`, encodeURIComponent(String(value ?? '')));
      delete body[name];
    }

    const query = new URLSearchParams();
    for (const name of rule.queryParams) {
      const value = body[name];
      if (value !== undefined) {
        // A repeated field is one parameter per element: `tags=a&tags=b`.
        for (const one of Array.isArray(value) ? value : [value]) query.append(name, String(one));
        delete body[name];
      }
    }
    const queryString = query.toString();

    return {
      method: rule.method,
      path: queryString ? `${path}?${queryString}` : path,
      body: Object.keys(body).length > 0 ? body : undefined,
    };
  }

  // ── Whole messages (function backends, `functions.ts`) ──────────────

  /** The rule of an rpc, or undefined. */
  rule(rpc: string): HttpRule | undefined {
    return this.byRpc.get(rpc);
  }

  /** `rpc`'s request message as JSON, from its bytes (unframed). ⇄ Rust `Transcoder::decode_request`. */
  decodeRequest(rpc: string, message: Buffer): unknown {
    const rule = this.byRpc.get(rpc);
    if (!rule) throw new Error(`unknown rpc "${rpc}"`);
    return this.codec.decode(rule.requestType, message);
  }

  /** `rpc`'s request message as bytes (unframed), from JSON — validated. ⇄ Rust `Transcoder::encode_request`. */
  encodeRequest(rpc: string, json: unknown): Buffer {
    const rule = this.byRpc.get(rpc);
    if (!rule) throw new Error(`unknown rpc "${rpc}"`);
    return this.codec.encode(rule.requestType, json);
  }

  /** Frame a REST response as a gRPC one. */
  restToGrpcResponse(rpc: string, json: unknown): Buffer {
    const rule = this.byRpc.get(rpc);
    if (!rule) throw new Error(`unknown rpc "${rpc}"`);
    return frameGrpcMessage(this.codec.encode(rule.responseType, json));
  }
}
