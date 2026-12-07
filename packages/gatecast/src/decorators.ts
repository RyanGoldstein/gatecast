/**
 * Function backends from annotated classes (docs/FUNCTIONS.md, "Annotations").
 *
 * REST: `@MessageController(prefix)` on a class, `@MessageGet(path)` (and
 * `Post`, `Put`, `Patch`, `Delete`) on its methods; a method gets a
 * `RestRequest` (`params` from `{name}` placeholders, `query`, `body`, the
 * caller) and returns the answer (JSON), `reply(status, body, headers)`, or
 * throws `HttpError` / `GrpcError`.
 *
 * gRPC: `@GrpcService({ spec, … })` on a class, `@MessageRpc(name?)` on its
 * methods: `grpcBackend` with those methods bound.
 *
 * `functionBackend(instance)` turns either (or a class with both: its REST
 * routes first) into a `BackendFunction` for `ServerOptions.functions`.
 *
 * Works with standard (TC39) decorators and with TypeScript's
 * `experimentalDecorators` (Nest projects): the decorators only mark the
 * method or class, and `functionBackend` reads the marks. Names are prefixed
 * `Message…` so they sit beside Nest's `@Get`/`@Controller` in one file.
 *
 * ⇄ Rust `gatecast_proxy::functions::{rest_backend, RestRoute}` (a builder:
 * the same routing, held to the shared corpus `test/fixtures/rest-routes.json`).
 */
import { logError, logPrefix } from './log.js';
import { grpcBackend, GrpcError, type BackendFunction, type FunctionRequest, type FunctionResponse, type GrpcBackendOptions, type GrpcMethod } from './functions.js';
import { grpcToHttpStatus } from './schema/transcode.js';
import { queryOf } from './route-transcode.js';

// ── Marks ───────────────────────────────────────────────────────────

const ROUTES = Symbol.for('gatecast.routes');
const RPCS = Symbol.for('gatecast.rpcs');
const CONTROLLER = Symbol.for('gatecast.controller');
const SERVICE = Symbol.for('gatecast.grpcService');

type Marked = Record<symbol, unknown>;

/** A standard decorator's context, or undefined under `experimentalDecorators`. */
function standardContext(args: unknown[]): { kind: string; name: string | symbol } | undefined {
  const c = args[1] as { kind?: unknown; name?: unknown } | undefined;
  return args.length === 2 && c !== null && typeof c === 'object' && typeof c.kind === 'string' ? c as { kind: string; name: string | symbol } : undefined;
}

/** A method decorator, either kind: marks the method function itself. */
function markMethod(key: symbol, value: unknown): (...args: unknown[]) => void {
  return (...args: unknown[]) => {
    const standard = standardContext(args);
    let fn: unknown;
    if (standard) {
      if (standard.kind !== 'method') throw new Error(`gatecast: a message decorator goes on a method (got a ${standard.kind})`);
      fn = args[0];
    } else {
      const descriptor = args[2] as PropertyDescriptor | undefined;
      fn = descriptor?.value;
    }
    if (typeof fn !== 'function') throw new Error('gatecast: a message decorator goes on a method');
    const marks = (((fn as unknown as Marked)[key] as unknown[] | undefined) ??= []);
    // Decorators apply bottom-up; keep them in the order they are written.
    marks.unshift(value);
  };
}

/** A class decorator, either kind: marks the constructor. */
function markClass(key: symbol, value: unknown): (...args: unknown[]) => void {
  return (...args: unknown[]) => {
    const standard = standardContext(args);
    if (standard && standard.kind !== 'class') throw new Error(`gatecast: this decorator goes on a class (got a ${standard.kind})`);
    if (typeof args[0] !== 'function') throw new Error('gatecast: this decorator goes on a class');
    (args[0] as unknown as Marked)[key] = value;
  };
}

interface RouteMark { method: string; path: string }

/** A class whose methods answer messages by REST method and path, under `prefix`. */
export function MessageController(prefix = ''): (...args: unknown[]) => void {
  return markClass(CONTROLLER, { prefix });
}
const route = (method: string) => (path = ''): (...args: unknown[]) => void => markMethod(ROUTES, { method, path } satisfies RouteMark);
/** Answer `GET <prefix><path>`. `{name}` matches one path segment, into `params.name`. */
export const MessageGet = route('GET');
export const MessagePost = route('POST');
export const MessagePut = route('PUT');
export const MessagePatch = route('PATCH');
export const MessageDelete = route('DELETE');
/** Any method. */
export const MessageAll = route('*');

/** A class whose `@MessageRpc` methods implement the rpcs of an OpenAPI spec (`grpcBackend`'s options, less `methods`). */
export function GrpcService(options: Omit<GrpcBackendOptions, 'methods'>): (...args: unknown[]) => void {
  return markClass(SERVICE, options);
}
/** Implement rpc `name` (default: the method's own name). */
export function MessageRpc(name?: string): (...args: unknown[]) => void {
  return markMethod(RPCS, { name });
}

// ── REST routing ────────────────────────────────────────────────────

/** What a REST-bound method is given. */
export interface RestRequest {
  method: string;
  /** Path and query, as sent. */
  path: string;
  /** `{name}` placeholders, percent-decoded. */
  params: Record<string, string>;
  /** The query: one value per key, or a list for a repeated key. */
  query: Record<string, string | string[]>;
  /** JSON (a JSON content type), text (`text/…`), bytes (anything else), undefined (empty). */
  body: unknown;
  rawBody: Buffer;
  headers: FunctionRequest['headers'];
  principal?: FunctionRequest['principal'];
  connectionId: string;
}

/** A failure with an HTTP status: answered `{ error: message }` (or `body`). */
export class HttpError extends Error {
  constructor(readonly status: number, message: string, readonly body?: unknown) {
    super(message);
    this.name = 'HttpError';
  }
}

const REPLY = Symbol.for('gatecast.reply');
/** An answer with its own status and headers (a plain return value is 200 JSON). */
export interface Reply { readonly [REPLY]: true; status: number; body?: unknown; headers?: Record<string, string> }
export function reply(status: number, body?: unknown, headers?: Record<string, string>): Reply {
  return { [REPLY]: true, status, body, headers };
}
const isReply = (v: unknown): v is Reply => v !== null && typeof v === 'object' && (v as Reply)[REPLY] === true;

export type RestHandler = (request: RestRequest) => unknown;
/** A route: method (or `*`), path template, handler. ⇄ Rust `RestRoute`. */
export interface RestRoute { method: string; path: string; handler: RestHandler }

/** `/pets/{petId}` → segments; a placeholder matches one non-empty segment. */
function compile(template: string): (path: string) => Record<string, string> | undefined {
  const parts = template.split('/');
  return (path) => {
    const segments = path.split('/');
    if (segments.length !== parts.length) return undefined;
    const params: Record<string, string> = {};
    for (let i = 0; i < parts.length; i++) {
      const placeholder = /^\{([^{}]+)\}$/.exec(parts[i]);
      if (placeholder) {
        if (segments[i] === '') return undefined;
        try { params[placeholder[1]] = decodeURIComponent(segments[i]); } catch { return undefined; }
      } else if (parts[i] !== segments[i]) return undefined;
    }
    return params;
  };
}

/** `/a/` + `/b` → `/a/b`; `''` → `/`. Trailing slashes are not significant. */
function joinPath(prefix: string, path: string): string {
  const joined = `/${prefix}/${path}`.replace(/\/+/g, '/');
  return joined.length > 1 ? joined.replace(/\/$/, '') : joined;
}

function bodyOf(raw: Buffer, contentType: string): unknown {
  if (raw.length === 0) return undefined;
  const type = contentType.split(';')[0].trim().toLowerCase();
  if (type === 'application/json' || type.endsWith('+json')) return JSON.parse(raw.toString('utf8'));
  if (type.startsWith('text/')) return raw.toString('utf8');
  return raw;
}

const json = (status: number, value: unknown): FunctionResponse => ({ status, headers: { 'content-type': 'application/json' }, body: Buffer.from(JSON.stringify(value)) });

/**
 * A function backend answering by REST method and path: the first route (in
 * order) whose method and template match. No path match: 404 `Not found`; a
 * path match but no method: 405 with `allow`. With `fallthrough`, anything
 * no route answers goes to it instead (the class's gRPC service). A handler's
 * return value is the body (an object JSON, a string text, bytes as bytes;
 * nothing: 204), or `reply(…)`. ⇄ Rust `rest_backend`.
 */
export function restBackend(routes: readonly RestRoute[], fallthrough?: BackendFunction): BackendFunction {
  const compiled = routes.map((r) => ({ ...r, method: r.method.toUpperCase(), path: joinPath('', r.path), match: compile(joinPath('', r.path)) }));
  return async (req) => {
    const pathname = joinPath('', req.path.split('?')[0]);
    const method = req.method.toUpperCase();
    let allowed: string[] = [];
    for (const r of compiled) {
      const params = r.match(pathname);
      if (!params) continue;
      if (r.method !== '*' && r.method !== method) { allowed.push(r.method); continue; }
      const contentType = String(req.headers['content-type'] ?? '');
      let body: unknown;
      try { body = bodyOf(req.body, contentType); } catch { return json(400, { error: 'the body is not JSON' }); }
      let value: unknown;
      try {
        value = await r.handler({
          method, path: req.path, params, query: queryOf(req.path), body, rawBody: req.body,
          headers: req.headers, ...(req.principal ? { principal: req.principal } : {}), connectionId: req.connectionId,
        });
      } catch (err) {
        if (err instanceof HttpError) return json(err.status, err.body ?? { error: err.message });
        if (err instanceof GrpcError) return json(grpcToHttpStatus(err.code), { error: err.message, code: err.code });
        logError(`${logPrefix()}: ${method} ${r.path} failed:`, err);
        return json(500, { error: 'internal error' });
      }
      // The body is typed by its kind, as any function backend's (`normaliseAnswer`).
      if (isReply(value)) return { status: value.status, ...(value.headers ? { headers: value.headers } : {}), body: value.body };
      return value === undefined ? { status: 204 } : { status: 200, body: value };
    }
    // No route for this method: the gRPC service may have one.
    if (fallthrough) return fallthrough(req);
    if (allowed.length > 0) {
      allowed = [...new Set(allowed)];
      return { ...json(405, { error: 'Method not allowed' }), headers: { 'content-type': 'application/json', allow: allowed.join(', ') } };
    }
    return json(404, { error: 'Not found' });
  };
}

// ── functionBackend ─────────────────────────────────────────────────

/** Every method of the instance's class chain, own names first, in declaration order. */
function methodsOf(instance: object): [string, (...args: unknown[]) => unknown][] {
  const out: [string, (...args: unknown[]) => unknown][] = [];
  const seen = new Set<string>();
  for (let proto = Object.getPrototypeOf(instance) as object | null; proto && proto !== Object.prototype; proto = Object.getPrototypeOf(proto) as object | null) {
    for (const name of Object.getOwnPropertyNames(proto)) {
      if (name === 'constructor' || seen.has(name)) continue;
      const fn = Object.getOwnPropertyDescriptor(proto, name)?.value as unknown;
      if (typeof fn !== 'function') continue;
      seen.add(name);
      out.push([name, fn as (...args: unknown[]) => unknown]);
    }
  }
  return out;
}

/**
 * The function backend an annotated instance describes: its
 * `@MessageGet`… routes (under `@MessageController`'s prefix), and, with
 * `@GrpcService`, its `@MessageRpc` methods as `grpcBackend` — tried after
 * the routes. Methods are called on the instance. Fails when the instance has
 * no annotated method, or an rpc name the spec does not have.
 */
export function functionBackend(instance: object): BackendFunction {
  const ctor = (instance as { constructor: Marked & { name: string } }).constructor;
  const prefix = (ctor[CONTROLLER] as { prefix: string } | undefined)?.prefix ?? '';
  const service = ctor[SERVICE] as Omit<GrpcBackendOptions, 'methods'> | undefined;
  const routes: RestRoute[] = [];
  const methods: Record<string, GrpcMethod> = {};
  for (const [name, fn] of methodsOf(instance)) {
    const call = (...args: unknown[]) => fn.apply(instance, args);
    for (const mark of ((fn as unknown as Marked)[ROUTES] as RouteMark[] | undefined) ?? []) {
      routes.push({ method: mark.method, path: joinPath(prefix, mark.path), handler: call as RestHandler });
    }
    for (const mark of ((fn as unknown as Marked)[RPCS] as { name?: string }[] | undefined) ?? []) {
      const rpc = mark.name ?? name;
      if (methods[rpc]) throw new Error(`functionBackend: rpc ${rpc} is bound twice`);
      methods[rpc] = call as GrpcMethod;
    }
  }
  if (Object.keys(methods).length > 0 && !service) throw new Error(`functionBackend: ${ctor.name}: @MessageRpc needs @GrpcService on the class`);
  const grpc = service ? grpcBackend({ ...service, methods }) : undefined;
  if (routes.length === 0 && !grpc) throw new Error(`functionBackend: ${ctor.name} has no @MessageGet/@MessagePost/… or @MessageRpc method`);
  if (routes.length === 0) return grpc!;
  return restBackend(routes, grpc);
}
