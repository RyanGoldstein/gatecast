/**
 * Function backends: a backend that is a function in this process
 * (`docs/FUNCTIONS.md`). A socket RPC, a bare client message or an SSE
 * client's message naming one calls it directly — no HTTP request, no port —
 * and its answer goes back on the same socket like any backend's, through the
 * route's `onResponse`. Two ready-made ones:
 *
 * - `appBackend(app)`: a Node request listener (Express, Nest's adapter), as
 *   an ordinary HTTP/1.1 request over a private in-memory connection — the
 *   app's middleware, guards and pipes run as for any request, without the
 *   loopback hop.
 * - `grpcBackend({ spec, methods })`: the rpcs of the service an OpenAPI spec
 *   compiles to (as `transcode` compiles it), each bound to a function taking
 *   the request message and returning the operation's answer. Reached by the
 *   rpc's gRPC path (`/<package>.<Service>/<Method>`, protobuf bytes or JSON)
 *   or its REST method and path.
 *
 * ⇄ Rust `gatecast_proxy::functions` (`grpc_backend`; a Rust host calls its
 * own service from a function, so there is no `appBackend`).
 */
import { request as httpRequest, createServer as createHttpServer, type IncomingHttpHeaders, type RequestListener } from 'node:http';
import { readFileSync } from 'node:fs';
import { duplexPair, type Duplex } from 'node:stream';
import { AsyncLocalStorage } from 'node:async_hooks';
import { logError, logPrefix } from './log.js';
import { getConnection } from './connections.js';
import { contentPush } from './frames.js';
import { compileOpenApi } from './schema/openapi.js';
import { frameGrpcMessage, GrpcStatus, grpcToHttpStatus, httpToGrpcStatus, Transcoder, unframeGrpcMessage } from './schema/transcode.js';
import type { HttpRule } from './schema/types.js';
import { DEFAULT_TRANSCODE_MAX_BODY, queryOf } from './route-transcode.js';

/** What a function backend is given: the request a backend would get. */
export interface FunctionRequest {
  method: string;
  /** Path and query, as the client gave them. */
  path: string;
  /** Lower-case names. The principal header is the gateway's, as for any backend. */
  headers: Record<string, string | string[] | undefined>;
  body: Buffer;
  /** The caller the connection was authorized as, on an RPC; none on a bare message. */
  principal?: { id: string; claims?: Record<string, unknown> };
  connectionId: string;
}

/**
 * A function backend's answer. `body`: bytes (`application/octet-stream`
 * unless `headers` says), a string (`text/plain; charset=utf-8`), nothing,
 * or any other value (JSON, `application/json`). `status` defaults to 200.
 */
export interface FunctionResponse {
  status?: number;
  headers?: Record<string, string | string[]>;
  body?: unknown;
}

export type BackendFunction = (request: FunctionRequest) => FunctionResponse | Promise<FunctionResponse>;

/** A function's answer as the forwarder handles any backend's. */
export interface FunctionAnswer {
  statusCode: number;
  headers: Record<string, string | string[]>;
  body: Buffer;
}

/** The status and the content type a function's answer carries. ⇄ Rust `FunctionResponse::{bytes, text, json}`. */
export function normaliseAnswer(response: FunctionResponse | undefined): FunctionAnswer {
  const headers: Record<string, string | string[]> = {};
  for (const [name, value] of Object.entries(response?.headers ?? {})) headers[name.toLowerCase()] = value;
  const body = response?.body;
  let bytes: Buffer;
  let type: string | undefined;
  if (body === undefined || body === null) bytes = Buffer.alloc(0);
  else if (Buffer.isBuffer(body)) { bytes = body; type = 'application/octet-stream'; }
  else if (body instanceof Uint8Array) { bytes = Buffer.from(body.buffer, body.byteOffset, body.byteLength); type = 'application/octet-stream'; }
  else if (typeof body === 'string') { bytes = Buffer.from(body, 'utf8'); type = 'text/plain; charset=utf-8'; }
  else { bytes = Buffer.from(JSON.stringify(body), 'utf8'); type = 'application/json'; }
  if (type && headers['content-type'] === undefined) headers['content-type'] = type;
  return { statusCode: response?.status ?? 200, headers, body: bytes };
}

/**
 * Call a function backend, bounded by `timeoutMs` (the RPC timeout; none for
 * a bare message). A timeout fails with 504; anything the function throws is
 * logged and fails with 500 — its message stays in the log, not on the wire.
 */
export async function callFunction(name: string, fn: BackendFunction, request: FunctionRequest, timeoutMs?: number): Promise<FunctionAnswer> {
  let timer: NodeJS.Timeout | undefined;
  try {
    // `caller()` answers inside the function, for a call from a connection.
    const call = Promise.resolve().then(() => (request.connectionId
      ? callers.run(contextOf(request), () => fn(request))
      : fn(request)));
    const answer = timeoutMs === undefined ? await call : await Promise.race([
      call,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(Object.assign(new Error(`backend function "${name}" did not respond within ${timeoutMs}ms`), { statusCode: 504 })), timeoutMs);
      }),
    ]);
    return normaliseAnswer(answer);
  } catch (err) {
    if ((err as { statusCode?: number }).statusCode === 504) throw err;
    logError(`${logPrefix()}: backend function "${name}" failed:`, err);
    throw Object.assign(new Error(`backend function "${name}" failed`), { statusCode: 500 });
  } finally {
    clearTimeout(timer);
  }
}

// ── appBackend ──────────────────────────────────────────────────────

/** Request headers that describe one hop, never the message. */
const HOP_BY_HOP = new Set(['connection', 'keep-alive', 'proxy-connection', 'transfer-encoding', 'upgrade', 'te', 'trailer', 'host', 'content-length']);

/** What Node's HTTP server and client call on a socket; meaningless in memory. */
function inMemory(socket: Duplex): Duplex {
  return Object.assign(socket as Duplex & Record<string, unknown>, {
    remoteAddress: '127.0.0.1',
    remotePort: 0,
    remoteFamily: 'IPv4',
    localAddress: '127.0.0.1',
    localPort: 0,
    encrypted: false,
    setTimeout(this: Duplex, _ms: number, cb?: () => void) { if (cb) this.once('timeout', cb); return this; },
    setNoDelay(this: Duplex) { return this; },
    setKeepAlive(this: Duplex) { return this; },
    ref(this: Duplex) { return this; },
    unref(this: Duplex) { return this; },
    address: () => ({ address: '127.0.0.1', family: 'IPv4', port: 0 }),
  });
}

/**
 * The gatecast connection an in-process request came from (`appBackend`):
 * the caller's connection id, the principal it was authorized as (on an RPC),
 * and `push`, which sends a message to that connection — to answer later, or
 * more than once. Undefined for a request that came over HTTP.
 */
export interface GatecastRequestContext {
  connectionId: string;
  principal?: FunctionRequest['principal'];
  /** Send a message (JSON; a string as is) to the caller's connection. False when it has closed. */
  push(message: unknown): boolean;
}

/** The caller of the function call in progress (`callFunction`). */
const callers = new AsyncLocalStorage<GatecastRequestContext>();

/**
 * The gatecast connection the function call in progress came from: its id,
 * principal (on an RPC) and `push`. Undefined outside a function call. Read
 * it in any function backend; inside an `appBackend` app use
 * `gatecastContext(req)`. ⇄ Rust `gatecast_proxy::functions::caller`.
 */
export function caller(): GatecastRequestContext | undefined {
  return callers.getStore();
}

/** A function request's connection, as `caller()` and `gatecastContext(req)` give it. */
function contextOf(req: FunctionRequest): GatecastRequestContext {
  const connectionId = req.connectionId;
  return {
    connectionId,
    ...(req.principal ? { principal: req.principal } : {}),
    push: (message) => {
      const entry = getConnection(connectionId);
      if (!entry) return false;
      // As a backend's pushed body: nothing the app sends may carry gatecast's own field.
      entry.push(contentPush(typeof message === 'string' ? message : JSON.stringify(message)));
      return true;
    },
  };
}

/** Each `appBackend` request's context: kept on the request object, never in a header, so HTTP traffic cannot claim one. */
const requestContexts = new WeakMap<object, GatecastRequestContext>();

/**
 * The gatecast connection a request handled by `appBackend` came from; undefined
 * for any other request. Under Nest:
 * `createParamDecorator((_, ctx) => gatecastContext(ctx.switchToHttp().getRequest()))`.
 */
export function gatecastContext(req: object): GatecastRequestContext | undefined {
  return requestContexts.get(req);
}

/**
 * A Node request listener — an Express app, `app.getHttpAdapter().getInstance()`
 * under Nest — as a function backend. Each call is one HTTP/1.1 request over
 * a private in-memory connection into a server that never listens, so the app
 * handles it exactly as it handles any request (its own routing, middleware,
 * guards and validation), and nothing goes over the network. The request
 * comes from 127.0.0.1, with the gateway's principal header as an HTTP
 * backend gets it; `gatecastContext(req)` gives the handler the caller's
 * connection.
 */
export function appBackend(listener: RequestListener): BackendFunction {
  const bySocket = new WeakMap<object, GatecastRequestContext>();
  const server = createHttpServer((req, res) => {
    const context = bySocket.get(req.socket);
    if (context) requestContexts.set(req, context);
    listener(req, res);
  });
  return (req) => new Promise<FunctionResponse>((resolve, reject) => {
    const [inner, outer] = duplexPair();
    inMemory(inner);
    inMemory(outer);
    bySocket.set(inner, contextOf(req));
    const headers: Record<string, string | string[]> = {};
    for (const [name, value] of Object.entries(req.headers)) {
      if (value !== undefined && !HOP_BY_HOP.has(name)) headers[name] = value;
    }
    headers.host = 'localhost';
    headers['content-length'] = String(req.body.length);
    const done = () => { inner.destroy(); outer.destroy(); };
    const call = httpRequest({ method: req.method, path: req.path.startsWith('/') ? req.path : `/${req.path}`, headers, createConnection: () => outer }, (res) => {
      const chunks: Buffer[] = [];
      res.on('data', (c: Buffer) => chunks.push(c));
      res.on('end', () => {
        done();
        const out: Record<string, string | string[]> = {};
        for (const [name, value] of Object.entries(res.headers as IncomingHttpHeaders)) {
          if (value !== undefined && !HOP_BY_HOP.has(name)) out[name] = value;
        }
        resolve({ status: res.statusCode ?? 502, headers: out, body: Buffer.concat(chunks) });
      });
      res.on('error', (err) => { done(); reject(err); });
    });
    call.on('error', (err) => { done(); reject(err); });
    server.emit('connection', inner);
    call.end(req.body);
  });
}

// ── grpcBackend ─────────────────────────────────────────────────────

/** A failure with a gRPC status: answered with its HTTP status and `{ error, code }`. */
export class GrpcError extends Error {
  constructor(readonly code: GrpcStatus, message: string) {
    super(message);
    this.name = 'GrpcError';
  }
}

/** Who is calling an rpc. */
export interface GrpcCall {
  rpc: string;
  principal?: FunctionRequest['principal'];
  headers: FunctionRequest['headers'];
  connectionId: string;
}

/** An rpc's function: the request message (JSON, REST spelling) in, the operation's answer out. */
export type GrpcMethod = (message: Record<string, unknown>, call: GrpcCall) => unknown;

export interface GrpcBackendOptions {
  /** The OpenAPI 3 document: an object, or a path to a JSON file — as `transcode.spec`. */
  spec: string | Record<string, unknown>;
  /** Proto package for the generated service. Default: `openapi`. */
  packageName?: string;
  /** Service name. Default: `Api`. */
  serviceName?: string;
  /** Each rpc's function, by rpc name (the operation's `operationId`). */
  methods?: Record<string, GrpcMethod>;
  /**
   * Where an rpc without a function goes, as the REST call its operation
   * describes — `appBackend(app)`, so a gRPC client reaches the app's own
   * endpoints with no code per rpc. A gRPC-path message is transcoded (its
   * message becomes the method, path, query and body; the JSON answer becomes
   * the rpc's response, protobuf or JSON as asked; a status ≥ 300 its `{ error,
   * code }`); anything else — REST paths, inside the spec or not — is passed
   * to it unchanged.
   */
  rest?: BackendFunction;
  /** Largest request body, in bytes. Default 4 MiB. */
  maxBodyBytes?: number;
}

/** The content types read (and answered) as protobuf bytes. */
const PROTOBUF_TYPES = new Set(['application/x-protobuf', 'application/protobuf']);
const PROTOBUF = 'application/x-protobuf';

const answer = (status: number, value: unknown): FunctionResponse => ({ status, headers: { 'content-type': 'application/json' }, body: Buffer.from(JSON.stringify(value)) });

function contentTypeOf(headers: FunctionRequest['headers']): string {
  const raw = headers['content-type'];
  return String(Array.isArray(raw) ? raw[0] : raw ?? '').split(';')[0].trim().toLowerCase();
}

/**
 * Bind functions to the rpcs of the service an OpenAPI spec compiles to. A
 * message reaches an rpc by its gRPC path — protobuf bytes in
 * (`application/x-protobuf`), protobuf bytes out; JSON in, JSON out — or by
 * its REST method and path, path parameters, query and body merged into the
 * message as `transcode` merges them. The function gets the message as JSON
 * and returns the operation's answer; `<Rpc>Response { result }` wrapping is
 * gatecast's. Throw `GrpcError` for a status; anything else thrown is 500.
 * A name in `methods` that is not an rpc of the spec fails here.
 */
export function grpcBackend(options: GrpcBackendOptions): BackendFunction {
  const doc = typeof options.spec === 'string' ? JSON.parse(readFileSync(options.spec, 'utf8')) as Record<string, unknown> : options.spec;
  const compiled = compileOpenApi(doc, { packageName: options.packageName, serviceName: options.serviceName });
  if (!compiled.ok) {
    throw new Error(`grpcBackend: the spec does not compile: ${compiled.diagnostics.filter((d) => d.severity === 'error').map((d) => d.message).join('; ')}`);
  }
  const transcoder = Transcoder.from(compiled.descriptorSet, compiled.httpRules);
  const byPath = new Map(compiled.httpRules.map((rule) => [transcoder.grpcPath(rule), rule] as const));
  const rpcs = new Set(compiled.httpRules.map((rule) => rule.rpc));
  const methods = options.methods ?? {};
  const rest = options.rest;
  const unknown = Object.keys(methods).filter((name) => !rpcs.has(name));
  if (unknown.length > 0) throw new Error(`grpcBackend: not an rpc of the spec: ${unknown.join(', ')} (rpcs: ${[...rpcs].join(', ')})`);
  const maxBody = options.maxBodyBytes ?? DEFAULT_TRANSCODE_MAX_BODY;

  return async (req) => {
    if (req.body.length > maxBody) return answer(413, { error: 'request too large' });
    const pathname = req.path.split('?')[0];
    let rule: HttpRule | undefined = byPath.get(pathname);
    // A REST path whose rpc has no function, or no rpc at all: the REST
    // backend's, unchanged (its own validation answers for it).
    if (!rule && rest) {
      const matched = transcoder.match(req.method, req.path);
      if (!matched || !methods[matched.rule.rpc]) return rest(req);
    }
    let message: unknown;
    let protobuf = false;
    try {
      if (rule) {
        protobuf = PROTOBUF_TYPES.has(contentTypeOf(req.headers));
        if (protobuf) message = transcoder.decodeRequest(rule.rpc, req.body);
        else {
          let json: unknown = {};
          if (req.body.length > 0) {
            try { json = JSON.parse(req.body.toString('utf8')); } catch { return answer(400, { error: 'the body is not JSON' }); }
          }
          message = transcoder.decodeRequest(rule.rpc, transcoder.encodeRequest(rule.rpc, json));
        }
      } else {
        const matched = transcoder.match(req.method, req.path);
        if (!matched) return answer(404, { error: 'Not found' });
        rule = matched.rule;
        let body: unknown;
        if (req.body.length > 0) {
          try { body = JSON.parse(req.body.toString('utf8')); } catch { return answer(400, { error: 'the body is not JSON' }); }
        }
        const { frame } = transcoder.restToGrpc(matched, queryOf(req.path), body);
        message = transcoder.decodeRequest(rule.rpc, unframeGrpcMessage(frame).message);
      }
    } catch (err) {
      return answer(400, { error: err instanceof Error ? err.message : 'invalid request' });
    }
    if (rule.streaming !== 'none') return answer(501, { error: `rpc ${rule.rpc} streams: streaming rpcs are not served as messages`, code: GrpcStatus.UNIMPLEMENTED });
    const method = methods[rule.rpc];
    if (!method && rest) return viaRest(rule, protobuf ? req.body : transcoder.encodeRequest(rule.rpc, message), protobuf, req);
    if (!method) return answer(501, { error: `rpc ${rule.rpc} is not implemented`, code: GrpcStatus.UNIMPLEMENTED });

    let value: unknown;
    try {
      value = await method(message as Record<string, unknown>, { rpc: rule.rpc, principal: req.principal, headers: req.headers, connectionId: req.connectionId });
    } catch (err) {
      if (err instanceof GrpcError) return answer(grpcToHttpStatus(err.code), { error: err.message, code: err.code });
      logError(`${logPrefix()}: rpc ${rule.rpc} failed:`, err);
      return answer(500, { error: 'internal error', code: GrpcStatus.INTERNAL });
    }
    // The compiler wraps a schema'd answer as `<Rpc>Response { result }`.
    const wrapped = rule.responseType.endsWith(`.${rule.rpc}Response`);
    let frame: Buffer;
    try {
      frame = transcoder.restToGrpcResponse(rule.rpc, wrapped ? { result: value ?? null } : value);
    } catch (err) {
      logError(`${logPrefix()}: rpc ${rule.rpc} answered something its response type does not describe:`, err);
      return answer(500, { error: 'internal error', code: GrpcStatus.INTERNAL });
    }
    return respond(rule, frame, protobuf, wrapped);
  };

  /** A successful rpc's answer: protobuf bytes, or the operation's JSON (unwrapped). */
  function respond(rule: HttpRule, frame: Buffer, protobuf: boolean, wrapped: boolean): FunctionResponse {
    if (protobuf) return { status: 200, headers: { 'content-type': PROTOBUF }, body: unframeGrpcMessage(frame).message };
    const decoded = transcoder.grpcToRest(rule.rpc, frame);
    return answer(200, wrapped && decoded !== null && typeof decoded === 'object' ? ((decoded as { result?: unknown }).result ?? null) : decoded);
  }

  /** An rpc as the REST call its operation describes, to `rest`; its answer back as the rpc's. ⇄ Rust `via_rest`. */
  async function viaRest(rule: HttpRule, message: Buffer, protobuf: boolean, req: FunctionRequest): Promise<FunctionResponse> {
    const call = transcoder.grpcToRest_request(rule.rpc, frameGrpcMessage(message));
    const headers: FunctionRequest['headers'] = {};
    for (const [name, value] of Object.entries(req.headers)) if (name !== 'content-type' && name !== 'content-length') headers[name] = value;
    const body = call.body === undefined ? Buffer.alloc(0) : Buffer.from(JSON.stringify(call.body));
    if (body.length > 0) headers['content-type'] = 'application/json';
    const answered = normaliseAnswer(await rest!({ ...req, method: call.method, path: call.path, headers, body }));
    const type = String(answered.headers['content-type'] ?? '').split(';')[0].trim().toLowerCase();
    let value: unknown = null;
    if (answered.body.length > 0) {
      if (type !== 'application/json' && !type.endsWith('+json')) {
        return answer(502, { error: `${call.method} ${call.path} did not answer JSON (HTTP ${answered.statusCode})`, code: GrpcStatus.INTERNAL });
      }
      try { value = JSON.parse(answered.body.toString('utf8')); } catch { return answer(502, { error: `${call.method} ${call.path} answered malformed JSON`, code: GrpcStatus.INTERNAL }); }
    }
    if (answered.statusCode < 200 || answered.statusCode >= 300) {
      // The text is the answer's `message` (a list of strings joined, as Nest's
      // validation gives), else its `error`; the whole answer travels as `details`.
      const said = value !== null && typeof value === 'object' ? (value as { message?: unknown; error?: unknown }) : {};
      const listed = Array.isArray(said.message) && said.message.length > 0 && said.message.every((m) => typeof m === 'string') ? said.message.join('; ') : undefined;
      const text = typeof said.message === 'string' ? said.message : listed ?? (typeof said.error === 'string' ? said.error : `HTTP ${answered.statusCode}`);
      return answer(answered.statusCode, { error: text, code: httpToGrpcStatus(answered.statusCode), ...(value !== null ? { details: value } : {}) });
    }
    const wrapped = rule.responseType.endsWith(`.${rule.rpc}Response`);
    let frame: Buffer;
    try {
      frame = transcoder.restToGrpcResponse(rule.rpc, wrapped ? { result: value } : value);
    } catch (err) {
      return answer(502, { error: `${call.method} ${call.path} answered something the rpc's response type does not describe: ${err instanceof Error ? err.message : String(err)}`, code: GrpcStatus.INTERNAL });
    }
    return respond(rule, frame, protobuf, wrapped);
  }
}
