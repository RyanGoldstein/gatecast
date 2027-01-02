/**
 * Writing a gatecast plugin in TypeScript — `gatecast/plugin`.
 *
 * A plugin is a value naming itself and the phases it implements:
 *
 * ```ts
 * import { definePlugin, next, reject } from 'gatecast/plugin';
 *
 * export default definePlugin({
 *   name: 'tenant',
 *   onRequest(ctx) {
 *     if (!ctx.headers['x-tenant']) return reject(400, 'no tenant');
 *     ctx.headers['x-tenant-checked'] = '1';
 *     return next;
 *   },
 * });
 * ```
 *
 * The same file runs two ways:
 *
 * - **compiled to a WebAssembly component** — `gatecast compile hook.ts -o
 *   hook.wasm` — which both runtimes load from their plugins folder
 *   (gatecast-server through wasmtime, Node through jco), sandboxed;
 * - **as JavaScript under Node**, dropped into the plugins folder as `.js`.
 *
 * ⚠ This module must stay free of Node APIs: it is bundled INTO components,
 * which run where there is no Node. So bodies are `Uint8Array`, not `Buffer`.
 *
 * Phases are SYNCHRONOUS. A component cannot await the host; the host's calls
 * (`request.body()`) block the plugin instead, while the gateway keeps
 * serving other requests.
 *
 * The phases, and what the host does with them (docs/PLUGINS.md):
 *
 * - `authenticate` — after the route's own authentication. Return a
 *   principal (the caller), `null` (no valid credential: 401), `reject(status,
 *   reason)`, or `undefined` (no opinion).
 * - `onRequest` — where the route's hooks run. Change `ctx` and return
 *   `next`, or answer with `respond(...)` / `reject(...)`.
 * - `onResponse` — on the way out, over the backend's response only; read or
 *   change `ctx.response`, and the body through `request.responseBody()`.
 *
 * A phase that answers (`respond`, `reject`) changes nothing else: its
 * changes to `ctx` are dropped.
 */

/** Headers by lower-case name; a repeated header is an array. */
export type PluginHeaders = Record<string, string | string[]>;

/** Who the caller is. */
export interface PluginPrincipal {
  id: string;
  /** Verified claims — a JSON object. */
  claims?: Record<string, unknown>;
  /** Established by provenance (an internal network), not a credential. */
  internal?: boolean;
}

/** Everything a phase may read or change — the module contract's Context. */
export interface PluginContext {
  method: string;
  /** The path the backend will be sent. */
  path: string;
  headers: PluginHeaders;
  /** The named backend the request goes to; unset: the route's. */
  backend?: string;
  principal?: PluginPrincipal;
  /** The response, in `onResponse`. */
  response?: { status: number; headers: PluginHeaders };
  /** Which module produced `response` (`forward` for the backend). */
  respondedBy?: string;
  /** This plugin's own per-request value, from `onRequest` to `onResponse`. */
  local?: string;
}

/** The host calls for this request. */
export interface PluginRequest {
  /** The request's path as routing left it, without the query (a route's `stripPrefix` applied, the server's not). */
  url(): string;
  /** The client's address (behind trusted proxies, the forwarded one). */
  clientAddress(): string | undefined;
  /** The request body, read on first call. Never called: it streams untouched. */
  body(): Uint8Array;
  /** {@link body} as UTF-8 text. */
  bodyText(): string;
  /** Whether the body has been read or replaced. */
  bodyWasRead(): boolean;
  /** Replace the body sent onward. */
  setBody(body: Uint8Array | string): void;
  /** The response body (`onResponse`), read on first call. */
  responseBody(): Uint8Array;
  /** Replace the response body. */
  setResponseBody(body: Uint8Array | string): void;
}

/** What a request or response phase decided. */
export type PluginFlow =
  | { readonly kind: 'next' }
  | { readonly kind: 'respond'; readonly status: number; readonly headers?: PluginHeaders; readonly body?: Uint8Array | string }
  | { readonly kind: 'reject'; readonly status: number; readonly reason: string };

/** What `authenticate` decided: a principal, `null` (401), a refusal, or no opinion. */
export type AuthOutcome = PluginPrincipal | null | undefined | Extract<PluginFlow, { kind: 'reject' }>;

/** A plugin. */
export interface PluginDefinition {
  /** The name routes reference it by (`plugins: ['tenant']`). */
  name: string;
  /**
   * For a `.js` plugin under Node: `portable` declares it uses no Node APIs
   * (so it can be compiled to a component for gatecast-server). Unset: `node`.
   */
  host?: 'portable' | 'node';
  authenticate?(ctx: PluginContext, request: PluginRequest): AuthOutcome;
  onRequest?(ctx: PluginContext, request: PluginRequest): PluginFlow | void;
  onResponse?(ctx: PluginContext, request: PluginRequest): PluginFlow | void;
}

/** Declare a plugin (an identity function, for the types). */
export function definePlugin<T extends PluginDefinition>(plugin: T): T {
  return plugin;
}

/** Carry on. */
export const next: PluginFlow = Object.freeze({ kind: 'next' });

/** Answer here. */
export function respond(status: number, body: Uint8Array | string = new Uint8Array(0), headers: PluginHeaders = {}): PluginFlow {
  return { kind: 'respond', status, headers, body };
}

/** Refuse: the client gets `status` and `{"error":"Forbidden"}`; `reason` goes to the log. */
export function reject(status: number, reason: string): Extract<PluginFlow, { kind: 'reject' }> {
  return { kind: 'reject', status, reason };
}

// ── The component's side of the WIT (gatecast:module@0.6.0) ──────────────────
//
// The shapes jco and ComponentizeJS give WIT values in JavaScript: a record is
// an object with camelCase fields, an option is the value or `undefined`, a
// variant is `{ tag, val }`, a list<u8> is a Uint8Array.

/** `types.context`. */
export interface WitContext {
  method: string;
  path: string;
  headers: [string, string][];
  backend?: string;
  principal?: WitPrincipal;
  response?: { status: number; headers: [string, string][] };
  respondedBy?: string;
  local?: string;
}

/** `types.principal`. */
export interface WitPrincipal {
  id: string;
  claims: string;
  internal: boolean;
}

/** `types.flow`. */
export type WitFlow =
  | { tag: 'continue' }
  | { tag: 'reply'; val: { status: number; headers: [string, string][]; body: Uint8Array } }
  | { tag: 'deny'; val: { status: number; reason: string } };

/** `types.phase-result`. */
export interface WitPhaseResult {
  flow: WitFlow;
  context?: WitContext;
}

/** `types.auth-result`. */
export type WitAuthResult =
  | { tag: 'pass' }
  | { tag: 'allow'; val: WitPrincipal }
  | { tag: 'unauthenticated' }
  | { tag: 'deny'; val: { status: number; reason: string } };

/** `types.phase`. */
export type WitPhase = 'authenticate' | 'on-request' | 'on-response';

/** `types.request-handle`, as the component sees the host's resource. */
export interface WitRequestHandle {
  url(): string;
  clientAddress(): string | undefined;
  body(): Uint8Array;
  bodyWasRead(): boolean;
  setBody(body: Uint8Array): void;
  responseBody(): Uint8Array;
  setResponseBody(body: Uint8Array): void;
}

/** The world's exports: `plugin` and `http`. */
export interface WitExports {
  plugin: { describe(): { name: string; phases: WitPhase[] } };
  http: {
    authenticate(ctx: WitContext, request: WitRequestHandle): WitAuthResult;
    onRequest(ctx: WitContext, request: WitRequestHandle): WitPhaseResult;
    onResponse(ctx: WitContext, request: WitRequestHandle): WitPhaseResult;
  };
}

const encoder = new TextEncoder();
const decoder = new TextDecoder();
const bytesOf = (body: Uint8Array | string | undefined): Uint8Array =>
  body === undefined ? new Uint8Array(0) : typeof body === 'string' ? encoder.encode(body) : body;

function headersIn(list: readonly (readonly [string, string])[]): PluginHeaders {
  const headers: PluginHeaders = {};
  for (const [rawName, value] of list) {
    const name = rawName.toLowerCase();
    const existing = headers[name];
    if (existing === undefined) headers[name] = value;
    else if (Array.isArray(existing)) existing.push(value);
    else headers[name] = [existing, value];
  }
  return headers;
}

function headersOut(headers: PluginHeaders | undefined): [string, string][] {
  const list: [string, string][] = [];
  if (headers === undefined) return list;
  for (const name of Object.keys(headers)) {
    const value = headers[name];
    if (value === undefined || value === null) continue;
    if (Array.isArray(value)) for (const one of value) list.push([name.toLowerCase(), String(one)]);
    else list.push([name.toLowerCase(), String(value)]);
  }
  return list;
}

function principalIn(p: WitPrincipal): PluginPrincipal {
  const claims = JSON.parse(p.claims) as Record<string, unknown>;
  return { id: p.id, claims, internal: p.internal };
}

function principalOut(p: PluginPrincipal): WitPrincipal {
  return { id: String(p.id), claims: JSON.stringify(p.claims ?? {}), internal: p.internal === true };
}

function contextIn(ctx: WitContext): PluginContext {
  const out: PluginContext = { method: ctx.method, path: ctx.path, headers: headersIn(ctx.headers) };
  if (ctx.backend !== undefined) out.backend = ctx.backend;
  if (ctx.principal !== undefined) out.principal = principalIn(ctx.principal);
  if (ctx.response !== undefined) out.response = { status: ctx.response.status, headers: headersIn(ctx.response.headers) };
  if (ctx.respondedBy !== undefined) out.respondedBy = ctx.respondedBy;
  if (ctx.local !== undefined) out.local = ctx.local;
  return out;
}

function contextOut(ctx: PluginContext): WitContext {
  return {
    method: String(ctx.method),
    path: String(ctx.path),
    headers: headersOut(ctx.headers),
    backend: ctx.backend === undefined || ctx.backend === null ? undefined : String(ctx.backend),
    principal: ctx.principal === undefined || ctx.principal === null ? undefined : principalOut(ctx.principal),
    response: ctx.response === undefined ? undefined : { status: ctx.response.status, headers: headersOut(ctx.response.headers) },
    respondedBy: ctx.respondedBy,
    local: ctx.local === undefined || ctx.local === null ? undefined : String(ctx.local),
  };
}

function requestIn(handle: WitRequestHandle): PluginRequest {
  return {
    url: () => handle.url(),
    clientAddress: () => handle.clientAddress(),
    body: () => handle.body(),
    bodyText: () => decoder.decode(handle.body()),
    bodyWasRead: () => handle.bodyWasRead(),
    setBody: (body) => handle.setBody(bytesOf(body)),
    responseBody: () => handle.responseBody(),
    setResponseBody: (body) => handle.setResponseBody(bytesOf(body)),
  };
}

function isThenable(value: unknown): boolean {
  return value !== null && typeof value === 'object' && typeof (value as { then?: unknown }).then === 'function';
}

function flowOut(flow: PluginFlow | void, phase: string, name: string): WitFlow {
  if (isThenable(flow)) throw new Error(`plugin ${name}: ${phase} returned a promise; a phase is synchronous`);
  if (flow === undefined || flow === null) return { tag: 'continue' };
  switch (flow.kind) {
    case 'next': return { tag: 'continue' };
    case 'respond': return { tag: 'reply', val: { status: flow.status, headers: headersOut(flow.headers), body: bytesOf(flow.body) } };
    case 'reject': return { tag: 'deny', val: { status: flow.status, reason: String(flow.reason) } };
    default: throw new Error(`plugin ${name}: ${phase} returned something that is not next, respond(...) or reject(...)`);
  }
}

/**
 * A plugin as the WIT world's exports — what `gatecast compile` bundles into
 * a component, and what Node runs a `.js` plugin through, so both see the
 * same conversions.
 */
export function toComponentExports(plugin: PluginDefinition): WitExports {
  const name = plugin.name;
  const phases: WitPhase[] = [];
  if (typeof plugin.authenticate === 'function') phases.push('authenticate');
  if (typeof plugin.onRequest === 'function') phases.push('on-request');
  if (typeof plugin.onResponse === 'function') phases.push('on-response');
  const phase = (hook: PluginDefinition['onRequest'], label: string) => (wit: WitContext, handle: WitRequestHandle): WitPhaseResult => {
    if (hook === undefined) return { flow: { tag: 'continue' } };
    const ctx = contextIn(wit);
    const flow = flowOut(hook.call(plugin, ctx, requestIn(handle)), label, name);
    // A phase that answers changes nothing else.
    return flow.tag === 'continue' ? { flow, context: contextOut(ctx) } : { flow };
  };
  return {
    plugin: { describe: () => ({ name, phases }) },
    http: {
      authenticate(wit, handle) {
        if (plugin.authenticate === undefined) return { tag: 'pass' };
        const outcome = plugin.authenticate(contextIn(wit), requestIn(handle));
        if (isThenable(outcome)) throw new Error(`plugin ${name}: authenticate returned a promise; a phase is synchronous`);
        if (outcome === undefined) return { tag: 'pass' };
        if (outcome === null) return { tag: 'unauthenticated' };
        if ('kind' in outcome && (outcome as { kind: unknown }).kind === 'reject') {
          const refusal = outcome as Extract<PluginFlow, { kind: 'reject' }>;
          return { tag: 'deny', val: { status: refusal.status, reason: String(refusal.reason) } };
        }
        return { tag: 'allow', val: principalOut(outcome as PluginPrincipal) };
      },
      onRequest: phase(plugin.onRequest, 'onRequest'),
      onResponse: phase(plugin.onResponse, 'onResponse'),
    },
  };
}
