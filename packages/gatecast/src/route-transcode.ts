/**
 * Route-level transcoding: a REST backend served to gRPC-Web clients.
 *
 * A route with `transcode: { spec, expose: 'grpc' }` compiles its OpenAPI
 * document ONCE at start-up (a bad spec fails the start, naming the route). On
 * each request, a gRPC-Web call to `/<package>.<Service>/<Method>` is turned
 * into the REST call the spec describes, forwarded to the route's backend as
 * usual, and the JSON answer is framed back as a gRPC-Web response. Anything
 * that is not gRPC-Web passes through untouched, so the same route serves REST
 * clients and gRPC-Web clients against one backend.
 *
 * Unary only: a streaming rpc answers UNIMPLEMENTED. Native gRPC (HTTP/2 with
 * trailers) is not transcoded here yet — the listener serves HTTP/2, the stage
 * does not; the Rust pipeline serves both (⇄ `gatecast_proxy::transcode`).
 */
import type { IncomingMessage } from 'node:http';
import { readFileSync } from 'node:fs';
import { compileOpenApi } from './schema/openapi.js';
import { GrpcStatus, httpToGrpcStatus, Transcoder, unframeGrpcMessage } from './schema/transcode.js';
import { buildResponse, decodeText, encodeText, grpcWebContentType, parseGrpcWebContentType, type GrpcWebEncoding } from './schema/grpc-web.js';
import type { HttpRule } from './schema/types.js';
import { next, respond, type Module } from './module.js';

/** A route's `transcode` option. */
export interface TranscodeOption {
  /** The OpenAPI 3 document: an object, or a path to a JSON file. */
  spec: string | Record<string, unknown>;
  /** What clients see. `grpc`: gRPC-Web clients, a REST backend. */
  expose: 'grpc';
  /** Proto package for the generated service. Default: `openapi`. */
  packageName?: string;
  /** Service name. Default: `Api`. ⚠ Must not equal a schema name in the spec. */
  serviceName?: string;
  /** Largest request or response body transcoded, in bytes. Default 4 MiB (gRPC's own default). */
  maxBodyBytes?: number;
}

/** A compiled `transcode` option. */
export interface RouteTranscode {
  transcoder: Transcoder;
  /** `/<package>.<Service>/<Method>` → its rule. */
  byPath: Map<string, HttpRule>;
  maxBodyBytes: number;
}

export const DEFAULT_TRANSCODE_MAX_BODY = 4 * 1024 * 1024;

const compiled = new WeakMap<object, RouteTranscode>();

/** Compile a route's option. Throws, naming the route, when it cannot be served. */
export function compileTranscode(routeName: string, option: TranscodeOption): RouteTranscode {
  if (option.expose !== 'grpc') {
    throw new Error(`route ${routeName}: transcode.expose must be "grpc" (got ${JSON.stringify(option.expose)})`);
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
  return { transcoder, byPath, maxBodyBytes: option.maxBodyBytes ?? DEFAULT_TRANSCODE_MAX_BODY };
}

/** Remember a handler's compiled option (start-up), and find it (per request). */
export function setRouteTranscode(handler: object, transcode: RouteTranscode): void {
  compiled.set(handler, transcode);
}
export function routeTranscode(handler: object): RouteTranscode | undefined {
  return compiled.get(handler);
}

/** Read the request body, refusing once it passes `limit` bytes. */
function readBounded(req: IncomingMessage, limit: number): Promise<Buffer | 'too-large'> {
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

function grpcWebAnswer(encoding: GrpcWebEncoding, messages: Buffer[], status: GrpcStatus, message?: string) {
  const body = buildResponse(messages, status, message);
  return {
    body: encoding === 'text' ? Buffer.from(encodeText(body)) : body,
    headers: { 'content-type': grpcWebContentType(encoding) },
  };
}

/** The pipeline stage: gRPC-Web in → REST to the backend → gRPC-Web out. */
export function transcodeStage(req: IncomingMessage, transcode: RouteTranscode): Module {
  let call: { rule: HttpRule; encoding: GrpcWebEncoding } | undefined;
  const fail = (encoding: GrpcWebEncoding, status: GrpcStatus, message: string) => {
    const answer = grpcWebAnswer(encoding, [], status, message);
    return respond(200, answer.body, answer.headers);
  };
  return {
    name: 'transcode',
    engine: 'js',
    hasResponsePhase: true,
    async onRequest(ctx) {
      const encoding = parseGrpcWebContentType(req.headers['content-type']);
      if (!encoding) return next;   // a REST client: untouched
      const rule = transcode.byPath.get(ctx.path.split('?')[0]);
      if (!rule) return fail(encoding, GrpcStatus.UNIMPLEMENTED, `unknown method ${ctx.path}`);
      if (rule.streaming !== 'none') return fail(encoding, GrpcStatus.UNIMPLEMENTED, 'streaming rpcs are not transcoded');
      const raw = await readBounded(req, transcode.maxBodyBytes);
      if (raw === 'too-large') return fail(encoding, GrpcStatus.RESOURCE_EXHAUSTED, 'request too large');
      const frame = encoding === 'text' ? decodeText(raw.toString('latin1')) : raw;
      if (frame.length >= 1 && (frame[0] & 1) === 1) {
        return fail(encoding, GrpcStatus.UNIMPLEMENTED, 'compressed messages are not supported');
      }
      let rest;
      try {
        rest = transcode.transcoder.grpcToRest_request(rule.rpc, frame);
      } catch (err) {
        return fail(encoding, GrpcStatus.INVALID_ARGUMENT, err instanceof Error ? err.message : 'invalid request');
      }
      call = { rule, encoding };
      ctx.method = rest.method;
      ctx.path = rest.path;
      const headers = { ...ctx.headers };
      for (const name of ['content-type', 'content-length', 'accept', 'te', 'x-grpc-web', 'x-user-agent', 'grpc-timeout']) delete headers[name];
      headers['content-type'] = 'application/json';
      headers['accept'] = 'application/json';
      ctx.headers = headers;
      ctx.setBody(rest.body === undefined ? Buffer.alloc(0) : Buffer.from(JSON.stringify(rest.body)));
      return next;
    },
    async onResponse(ctx) {
      // Only over the backend's answer to a call this stage translated.
      if (!call || ctx.respondedBy !== 'forward' || !ctx.response) return next;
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
      let answer;
      if (response.status >= 200 && response.status < 300) {
        try {
          const json = body.length ? JSON.parse(body.toString('utf8')) as unknown : {};
          // The compiler wraps a schema'd answer as `<Rpc>Response { result }`
          // (an answer without a schema is a bare Struct).
          const wrapped = call.rule.responseType.endsWith(`.${call.rule.rpc}Response`) ? { result: json } : json;
          // restToGrpcResponse returns a FRAMED message; buildResponse frames its own.
          const message = unframeGrpcMessage(transcode.transcoder.restToGrpcResponse(call.rule.rpc, wrapped)).message;
          answer = grpcWebAnswer(call.encoding, [message], GrpcStatus.OK);
        } catch (err) {
          answer = grpcWebAnswer(call.encoding, [], GrpcStatus.INTERNAL, `backend answer not transcodable: ${err instanceof Error ? err.message : String(err)}`);
        }
      } else {
        answer = grpcWebAnswer(call.encoding, [], httpToGrpcStatus(response.status), `backend answered HTTP ${response.status}`);
      }
      response.status = 200;
      response.headers = answer.headers;
      response.body = answer.body;
      return next;
    },
  };
}
