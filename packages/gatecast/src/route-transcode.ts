/**
 * Route-level transcoding: a REST backend served to gRPC and gRPC-Web clients.
 *
 * A route with `transcode: { spec, expose: 'grpc' }` compiles its OpenAPI
 * document ONCE at start-up (a bad spec fails the start, naming the route). On
 * each request, a gRPC-Web call to `/<package>.<Service>/<Method>` is turned
 * into the REST call the spec describes, forwarded to the route's backend as
 * usual, and the JSON answer is framed back as a gRPC-Web response. Anything
 * that is not gRPC-Web passes through untouched, so the same route serves REST
 * clients and gRPC-Web clients against one backend.
 *
 * Native gRPC (`application/grpc`, HTTP/2 with the status in trailers) is
 * served the same way: a framed message and `grpc-status: 0` in trailers, or —
 * for an error — a trailers-only answer with the status in the headers.
 *
 * Unary only: a streaming rpc answers UNIMPLEMENTED (⇄ `gatecast_proxy::transcode`).
 */
import type { IncomingMessage } from 'node:http';
import { readFileSync } from 'node:fs';
import { compileOpenApi } from './schema/openapi.js';
import { nativeBindings } from './native.js';
import { frameGrpcMessage, GrpcStatus, grpcToHttpStatus, httpToGrpcStatus, Transcoder, unframeGrpcMessage } from './schema/transcode.js';
import { buildResponse, decodeText, encodeText, grpcWebContentType, parseGrpcWebContentType, type GrpcWebEncoding } from './schema/grpc-web.js';
import type { HttpRule } from './schema/types.js';
import { incomingOf, localOf, next, respond, setLocal, type Module } from './module.js';
import { recordRefusal } from './telemetry.js';

/** How the call arrived: gRPC-Web (binary or text), or native gRPC. */
type Wire = { kind: 'web'; encoding: GrpcWebEncoding } | { kind: 'native' };

function wireOf(contentType: string | undefined): Wire | undefined {
  const encoding = parseGrpcWebContentType(contentType);
  if (encoding) return { kind: 'web', encoding };
  const base = contentType?.split(';')[0]?.trim().toLowerCase();
  return base === 'application/grpc' || base === 'application/grpc+proto' ? { kind: 'native' } : undefined;
}

/** `grpc-message` is percent-encoded (gRPC over HTTP/2) — as Rust's `percent_encode`. */
function percentEncode(text: string): string {
  let out = '';
  for (const byte of Buffer.from(text, 'utf8')) {
    out += byte >= 0x20 && byte < 0x7f && byte !== 0x25 ? String.fromCharCode(byte) : `%${byte.toString(16).toUpperCase().padStart(2, '0')}`;
  }
  return out;
}

/** A route's `transcode` option. */
export interface TranscodeOption {
  /** The OpenAPI 3 document: an object, or a path to a JSON file. */
  spec: string | Record<string, unknown>;
  /**
   * What clients see. `grpc`: gRPC and gRPC-Web clients, a REST backend.
   * `rest`: REST (JSON) clients, a gRPC backend implementing the service the
   * spec compiles to, reached over HTTP/2.
   */
  expose: 'grpc' | 'rest';
  /** Proto package for the generated service. Default: `openapi`. */
  packageName?: string;
  /** Service name. Default: `Api`. ⚠ Must not equal a schema name in the spec. */
  serviceName?: string;
  /** Largest request or response body transcoded, in bytes. Default 4 MiB (gRPC's own default). */
  maxBodyBytes?: number;
}

/**
 * The `codec` stage's work, in either engine — what `transcodeStage` calls for
 * each request. JavaScript (`schema/transcode.ts`) or Rust (`gatecast_codec`,
 * through the addon); both are held to `test/fixtures/transcode-golden` byte
 * for byte. A malformed request is refused with the same status by either;
 * the `grpc-message` text is the engine's own decoder's.
 */
export interface Codec {
  readonly engine: 'js' | 'native';
  grpcToRestRequest(rpc: string, frame: Buffer): { method: string; path: string; body?: unknown };
  /** A FRAMED message. */
  restToGrpcResponse(rpc: string, json: unknown): Buffer;
}

/** A compiled `transcode` option. */
export interface RouteTranscode {
  /** Which way: gRPC clients and a REST backend, or REST clients and a gRPC backend. */
  expose: 'grpc' | 'rest';
  /** Paths and rules — and the JavaScript codec. */
  transcoder: Transcoder;
  /** The codec this route runs: the JavaScript one unless its plan chose native (`withCodecEngine`). */
  codec: Codec;
  /** `/<package>.<Service>/<Method>` → its rule. */
  byPath: Map<string, HttpRule>;
  maxBodyBytes: number;
  /** What the native codec is built from. */
  descriptorSet: Buffer;
  httpRules: readonly HttpRule[];
}

function jsCodec(transcoder: Transcoder): Codec {
  return {
    engine: 'js',
    grpcToRestRequest: (rpc, frame) => transcoder.grpcToRest_request(rpc, frame),
    restToGrpcResponse: (rpc, json) => transcoder.restToGrpcResponse(rpc, json),
  };
}

/** The Rust codec, or undefined when the addon is absent or predates it. */
export function nativeCodec(descriptorSet: Buffer, httpRules: readonly HttpRule[]): Codec | undefined {
  const Native = nativeBindings()?.TranscoderNative;
  if (!Native) return undefined;
  const native = new Native(descriptorSet, JSON.stringify(httpRules));
  return {
    engine: 'native',
    grpcToRestRequest: (rpc, frame) => JSON.parse(native.grpcToRestRequest(rpc, frame)) as { method: string; path: string; body?: unknown },
    restToGrpcResponse: (rpc, json) => native.restToGrpcResponse(rpc, JSON.stringify(json)),
  };
}

/** The same route, running its `codec` stage in `engine` — refusing an engine that is not available. */
export function withCodecEngine(transcode: RouteTranscode, engine: 'js' | 'native'): RouteTranscode {
  if (engine === transcode.codec.engine) return transcode;
  if (engine === 'js') return { ...transcode, codec: jsCodec(transcode.transcoder) };
  const codec = nativeCodec(transcode.descriptorSet, transcode.httpRules);
  if (!codec) throw new Error('codec: native requested, but the native addon has no TranscoderNative');
  return { ...transcode, codec };
}

export const DEFAULT_TRANSCODE_MAX_BODY = 4 * 1024 * 1024;

const compiled = new WeakMap<object, RouteTranscode>();

/** Compile a route's option. Throws, naming the route, when it cannot be served. */
export function compileTranscode(routeName: string, option: TranscodeOption): RouteTranscode {
  if (option.expose !== 'grpc' && option.expose !== 'rest') {
    throw new Error(`route ${routeName}: transcode.expose must be "grpc" or "rest" (got ${JSON.stringify(option.expose)})`);
  }
  const doc = typeof option.spec === 'string'
    ? JSON.parse(readFileSync(option.spec, 'utf8')) as Record<string, unknown>
    : option.spec;
  let result;
  try {
    result = compileOpenApi(doc, { packageName: option.packageName, serviceName: option.serviceName });
  } catch (err) {
    throw new Error(`route ${routeName}: transcode spec does not compile: ${err instanceof Error ? err.message : String(err)}`);
  }
  if (!result.ok) {
    const errors = result.diagnostics.filter((d) => d.severity === 'error').map((d) => d.message).join('; ');
    throw new Error(`route ${routeName}: transcode spec does not compile: ${errors}`);
  }
  const transcoder = Transcoder.from(result.descriptorSet, result.httpRules);
  const byPath = new Map(result.httpRules.map((rule) => [transcoder.grpcPath(rule), rule] as const));
  return {
    expose: option.expose,
    transcoder,
    codec: jsCodec(transcoder),
    byPath,
    maxBodyBytes: option.maxBodyBytes ?? DEFAULT_TRANSCODE_MAX_BODY,
    descriptorSet: result.descriptorSet,
    httpRules: result.httpRules,
  };
}

/** Remember a handler's compiled option (start-up), and find it (per request). */
export function setRouteTranscode(handler: object, transcode: RouteTranscode): void {
  compiled.set(handler, transcode);
}
export function routeTranscode(handler: object): RouteTranscode | undefined {
  return compiled.get(handler);
}

/** Read the request body, refusing once it passes `limit` bytes. */
export function readBounded(req: IncomingMessage, limit: number): Promise<Buffer | 'too-large'> {
  return new Promise((resolve, reject) => {
    const declared = Number(req.headers['content-length']);
    if (Number.isFinite(declared) && declared > limit) {
      resolve('too-large');
      return;
    }
    const chunks: Buffer[] = [];
    let size = 0;
    req.on('data', (chunk: Buffer) => {
      size += chunk.length;
      if (size > limit) {
        req.removeAllListeners('data');
        req.resume();
        resolve('too-large');
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

/** The answer to a call in its wire form. */
function answer(wire: Wire, message: Buffer | undefined, status: GrpcStatus, text?: string):
  { body: Buffer; headers: Record<string, string>; trailers?: Record<string, string> } {
  if (wire.kind === 'web') {
    const body = buildResponse(message ? [message] : [], status, text);
    return {
      body: wire.encoding === 'text' ? Buffer.from(encodeText(body)) : body,
      headers: { 'content-type': grpcWebContentType(wire.encoding) },
    };
  }
  const statusHeaders: Record<string, string> = { 'grpc-status': String(status) };
  if (text !== undefined) statusHeaders['grpc-message'] = percentEncode(text);
  // A message, then trailers; an error is trailers-only — the status rides in the headers.
  return message
    ? { body: frameGrpcMessage(message), headers: { 'content-type': 'application/grpc' }, trailers: statusHeaders }
    : { body: Buffer.alloc(0), headers: { 'content-type': 'application/grpc', ...statusHeaders } };
}

/** `grpc-message` is percent-encoded (gRPC over HTTP/2). */
function percentDecode(text: string): string {
  try { return decodeURIComponent(text); } catch { return text; }
}

/** A query string as the transcoder takes it: a repeated key, a list. */
export function queryOf(path: string): Record<string, string | string[]> {
  const at = path.indexOf('?');
  const out: Record<string, string | string[]> = {};
  if (at < 0) return out;
  for (const [name, value] of new URLSearchParams(path.slice(at + 1))) {
    const prior = out[name];
    out[name] = prior === undefined ? value : [...(Array.isArray(prior) ? prior : [prior]), value];
  }
  return out;
}

const json = (status: number, value: unknown) => respond(status, Buffer.from(JSON.stringify(value)), { 'content-type': 'application/json' });

/**
 * `expose: 'rest'`: REST in → gRPC to the backend → JSON out. A request
 * matching an operation of the spec becomes its rpc's message (path, query
 * and body merged, as gRPC-Gateway does) and goes to the backend as native
 * gRPC over HTTP/2 (the forwarder: `grpc-upstream.ts`); the answer comes back
 * as the operation's JSON — unwrapped from `<Rpc>Response { result }` — with
 * a non-OK `grpc-status` as its HTTP status. Anything matching no operation
 * is 404: a gRPC backend has no REST paths. The JavaScript codec, whatever
 * the route's `codec` engine. ⇄ Rust `RestExposeModule`.
 */
function restExposeStage(transcode: RouteTranscode, local?: number): Module {
  return {
    name: 'transcode',
    engine: 'js',
    hasResponsePhase: true,
    local,
    async onRequest(ctx) {
      const matched = transcode.transcoder.match(ctx.method, ctx.path);
      if (!matched) return json(404, { error: 'Not found' });
      if (matched.rule.streaming !== 'none') return json(501, { error: 'streaming rpcs are not served to REST clients' });
      let body: unknown;
      if (ctx.method !== 'GET' && ctx.method !== 'HEAD' && ctx.method !== 'DELETE') {
        const raw = await readBounded(incomingOf(ctx, 'transcode'), transcode.maxBodyBytes);
        if (raw === 'too-large') {
          recordRefusal('body_too_large');
          return json(413, { error: 'request too large' });
        }
        if (raw.length > 0) {
          try { body = JSON.parse(raw.toString('utf8')); } catch { return json(400, { error: 'the body is not JSON' }); }
        }
      }
      let grpc;
      try {
        grpc = transcode.transcoder.restToGrpc(matched, queryOf(ctx.path), body);
      } catch (err) {
        return json(400, { error: err instanceof Error ? err.message : 'invalid request' });
      }
      // What the response phase needs — which operation this was — kept for
      // this request as the method and path it matched (the module is shared).
      setLocal(ctx, local, `${ctx.method} ${ctx.path}`);
      ctx.method = 'POST';
      ctx.path = grpc.path;
      const headers = { ...ctx.headers };
      for (const name of ['content-type', 'content-length', 'accept', 'accept-encoding']) delete headers[name];
      ctx.headers = headers;
      ctx.setBody(grpc.frame);
      return next;
    },
    async onResponse(ctx) {
      const matchedBy = localOf(ctx, local);
      if (matchedBy === undefined || ctx.respondedBy !== 'forward' || !ctx.response) return next;
      const space = matchedBy.indexOf(' ');
      const call = transcode.transcoder.match(matchedBy.slice(0, space), matchedBy.slice(space + 1))?.rule;
      if (call === undefined) return next;
      const response = ctx.response;
      const body = response.body ?? Buffer.alloc(0);
      const trailers = response.trailers ?? {};
      const header = (name: string) => trailers[name] ?? (response.headers[name] as string | undefined);
      const grpcStatus = header('grpc-status');
      let status: number;
      let value: unknown;
      if (response.status !== 200 || grpcStatus === undefined) {
        status = 502;
        value = { error: `the backend did not answer as gRPC (HTTP ${response.status})` };
      } else if (Number(grpcStatus) !== GrpcStatus.OK) {
        const code = Number(grpcStatus) as GrpcStatus;
        status = grpcToHttpStatus(code);
        value = { error: percentDecode(header('grpc-message') ?? '') || GrpcStatus[code] || 'error', code };
      } else {
        try {
          const decoded = transcode.transcoder.grpcToRest(call.rpc, body);
          // The compiler wraps a schema'd answer as `<Rpc>Response { result }`.
          const wrapped = call.responseType.endsWith(`.${call.rpc}Response`) && decoded !== null && typeof decoded === 'object';
          status = 200;
          value = wrapped ? ((decoded as { result?: unknown }).result ?? null) : decoded;
        } catch (err) {
          status = 502;
          value = { error: `backend answer not transcodable: ${err instanceof Error ? err.message : String(err)}` };
        }
      }
      response.status = status;
      response.headers = { 'content-type': 'application/json' };
      response.body = Buffer.from(JSON.stringify(value));
      delete response.trailers;
      delete response.bodyStream;
      return next;
    },
  };
}

/** The pipeline stage: gRPC in → REST to the backend → gRPC out (or, `expose: 'rest'`, the other way). */
export function transcodeStage(transcode: RouteTranscode, local?: number): Module {
  if (transcode.expose === 'rest') return restExposeStage(transcode, local);
  const fail = (wire: Wire, status: GrpcStatus, message: string) => {
    const reply = answer(wire, undefined, status, message);
    return respond(200, reply.body, reply.headers);
  };
  return {
    name: 'transcode',
    engine: transcode.codec.engine,
    hasResponsePhase: true,
    local,
    async onRequest(ctx) {
      const wire = wireOf(ctx.request?.header('content-type'));
      if (!wire) return next;   // a REST client: untouched
      const rule = transcode.byPath.get(ctx.path.split('?')[0]);
      if (!rule) return fail(wire, GrpcStatus.UNIMPLEMENTED, `unknown method ${ctx.path}`);
      if (rule.streaming !== 'none') return fail(wire, GrpcStatus.UNIMPLEMENTED, 'streaming rpcs are not transcoded');
      const raw = await readBounded(incomingOf(ctx, 'transcode'), transcode.maxBodyBytes);
      if (raw === 'too-large') {
        recordRefusal('body_too_large');
        return fail(wire, GrpcStatus.RESOURCE_EXHAUSTED, 'request too large');
      }
      const frame = wire.kind === 'web' && wire.encoding === 'text' ? decodeText(raw.toString('latin1')) : raw;
      if (frame.length >= 1 && (frame[0] & 1) === 1) {
        return fail(wire, GrpcStatus.UNIMPLEMENTED, 'compressed messages are not supported');
      }
      let rest;
      try {
        rest = transcode.codec.grpcToRestRequest(rule.rpc, frame);
      } catch (err) {
        return fail(wire, GrpcStatus.INVALID_ARGUMENT, err instanceof Error ? err.message : 'invalid request');
      }
      // What the response phase needs — which rpc this was — kept for this
      // request (the module is shared); the wire is the client's own
      // `content-type`, which the handle still reports.
      setLocal(ctx, local, ctx.path.split('?')[0]);
      ctx.method = rest.method;
      ctx.path = rest.path;
      const headers = { ...ctx.headers };
      for (const name of ['content-type', 'content-length', 'accept', 'te', 'x-grpc-web', 'x-user-agent', 'grpc-timeout', 'grpc-accept-encoding', 'grpc-encoding']) delete headers[name];
      headers['content-type'] = 'application/json';
      headers['accept'] = 'application/json';
      ctx.headers = headers;
      ctx.setBody(rest.body === undefined ? Buffer.alloc(0) : Buffer.from(JSON.stringify(rest.body)));
      return next;
    },
    async onResponse(ctx) {
      // Only over the backend's answer to a call this stage translated.
      const translated = localOf(ctx, local);
      if (translated === undefined || ctx.respondedBy !== 'forward' || !ctx.response) return next;
      const rule = transcode.byPath.get(translated);
      const wire = wireOf(ctx.request?.header('content-type'));
      if (rule === undefined || wire === undefined) return next;
      const call = { rule, wire };
      const response = ctx.response;
      let body: Buffer;
      if (response.bodyStream) {
        const chunks: Buffer[] = [];
        let size = 0;
        for await (const chunk of response.bodyStream as AsyncIterable<Buffer>) {
          size += chunk.length;
          if (size > transcode.maxBodyBytes) break;
          chunks.push(Buffer.from(chunk));
        }
        body = Buffer.concat(chunks);
        delete response.bodyStream;
      } else {
        body = response.body ?? Buffer.alloc(0);
      }
      let reply;
      if (response.status >= 200 && response.status < 300) {
        try {
          const json = body.length ? JSON.parse(body.toString('utf8')) as unknown : {};
          // The compiler wraps a schema'd answer as `<Rpc>Response { result }`
          // (an answer without a schema is a bare Struct).
          const wrapped = call.rule.responseType.endsWith(`.${call.rule.rpc}Response`) ? { result: json } : json;
          // restToGrpcResponse returns a FRAMED message; `answer` frames its own.
          const message = unframeGrpcMessage(transcode.codec.restToGrpcResponse(call.rule.rpc, wrapped)).message;
          reply = answer(call.wire, message, GrpcStatus.OK);
        } catch (err) {
          reply = answer(call.wire, undefined, GrpcStatus.INTERNAL, `backend answer not transcodable: ${err instanceof Error ? err.message : String(err)}`);
        }
      } else {
        reply = answer(call.wire, undefined, httpToGrpcStatus(response.status), `backend answered HTTP ${response.status}`);
      }
      response.status = 200;
      response.headers = reply.headers;
      response.body = reply.body;
      response.trailers = reply.trailers;
      return next;
    },
  };
}
