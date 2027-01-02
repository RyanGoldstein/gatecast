/**
 * Plugins in a route's array under Node — the modules a route's `plugins`
 * contribute. ⇄ Rust `gatecast_proxy::plugin` (same positions, same
 * conversions, same checks, same failure).
 *
 * ```text
 *   respond · cors · authorize · auth:<name>… · rateLimit · graphql · plugin:<name>… · hooks · transcode · forward
 * ```
 *
 * - `auth:<name>` — the plugin's `authenticate`, right after the route's own
 *   authentication: `allow` sets the principal (`via` the plugin),
 *   `unauthenticated` refuses with 401, `deny` with its status, `pass` leaves
 *   things as they are.
 * - `plugin:<name>` — `on-request` on the way in, `on-response` on the way
 *   out, only over the backend's response (`respondedBy === 'forward'`), as
 *   for hooks.
 *
 * A component is `engine: wasm`, `host: portable`; a JavaScript plugin is
 * `engine: js` and `node` unless it declared `portable`. Each call into a
 * component records its `marshal` and `unmarshal` steps as
 * `proxy.pipeline.crossing.duration` (js → wasm and back) when the pipeline
 * is timed.
 *
 * A plugin that throws, traps, runs past its time limit or answers something
 * invalid fails the request with 500 `{"error":"plugin failed"}`, the reason
 * in the log only — byte-identical to Rust.
 */
import type { Attributes } from '@opentelemetry/api';
import type { HttpHeaders } from '../http.js';
import type { Principal } from '../auth/types.js';
import { localOf, next, reject, respond, setLocal, type Context, type Flow, type Module } from '../module.js';
import { getInstruments } from '../telemetry.js';
import { logError, logPrefix } from '../log.js';
import type { WitAuthResult, WitContext, WitPhaseResult, WitPrincipal } from '../plugin.js';
import type { CallIo, CallOutcome, HostedPlugin } from './wasm-host.js';
import { claimsValid, headerNameValid, headerValueValid, methodValid, pathValid, statusValid } from './values.js';

/** What a plugin failure answers. ⇄ Rust `PLUGIN_FAILED_BODY`. */
export const PLUGIN_FAILED_BODY = '{"error":"plugin failed"}';

/** An answer that is not valid: the request fails. */
class Invalid extends Error {}

// ── Out: the context as the guest sees it ─────────────────────────────────

function headersOut(headers: HttpHeaders): [string, string][] {
  const list: [string, string][] = [];
  for (const name of Object.keys(headers)) {
    const value = headers[name];
    if (value === undefined) continue;
    const lower = name.toLowerCase();
    if (Array.isArray(value)) for (const item of value) list.push([lower, String(item)]);
    else list.push([lower, String(value)]);
  }
  return list;
}

function principalOut(principal: Principal): WitPrincipal {
  return {
    id: principal.id,
    claims: JSON.stringify(principal.claims ?? {}),
    internal: principal.internal === true,
  };
}

interface Marshalled {
  wit: WitContext;
  /** What went out, to tell an unchanged principal or backend from a new one. */
  principal?: WitPrincipal;
  backend?: string;
}

function marshal(ctx: Context, local: number | undefined, responsePhase: boolean): Marshalled {
  // An inline backend (an object) has no name to cross with; it stays as it
  // is unless the plugin names one.
  const backend = typeof ctx.backend === 'string' ? ctx.backend : undefined;
  const principal = ctx.principal === undefined ? undefined : principalOut(ctx.principal);
  const wit: WitContext = {
    method: ctx.method,
    path: ctx.path,
    headers: headersOut(ctx.headers),
    backend,
    principal: principal === undefined ? undefined : { ...principal },
    response: responsePhase && ctx.response !== undefined
      ? { status: ctx.response.status, headers: headersOut(ctx.response.headers) }
      : undefined,
    respondedBy: ctx.respondedBy,
    local: localOf(ctx, local),
  };
  return { wit, principal, backend };
}

async function collect(stream: NodeJS.ReadableStream): Promise<Buffer> {
  const chunks: Buffer[] = [];
  for await (const chunk of stream) chunks.push(typeof chunk === 'string' ? Buffer.from(chunk) : Buffer.from(chunk));
  return Buffer.concat(chunks);
}

function callIo(ctx: Context, responsePhase: boolean, bodyInHand: Buffer | undefined): CallIo {
  const response = responsePhase ? ctx.response : undefined;
  return {
    // The path only: Rust's handle keeps no query (`client_path`).
    url: (ctx.request?.url ?? ctx.path).split('?')[0],
    clientAddress: ctx.request?.clientAddress(),
    body: bodyInHand,
    readBody: () => ctx.body(),
    responseBody: response?.body,
    async readResponseBody() {
      if (response === undefined) return new Uint8Array(0);
      if (response.body !== undefined) return response.body;
      if (response.bodyStream === undefined) return new Uint8Array(0);
      // Read once and kept: what is read here is what the client is sent.
      const body = await collect(response.bodyStream);
      response.body = body;
      delete response.bodyStream;
      return body;
    },
  };
}

// ── In: what the guest handed back, checked ────────────────────────────────

function headersIn(list: readonly (readonly [string, string])[]): HttpHeaders {
  const headers: Record<string, string | string[]> = {};
  for (const [name, value] of list) {
    const lower = name.toLowerCase();
    if (!headerNameValid(lower)) throw new Invalid(`header name ${JSON.stringify(name)} is not a token`);
    if (!headerValueValid(value)) throw new Invalid(`header ${JSON.stringify(name)} has a value with a control character`);
    const existing = headers[lower];
    if (existing === undefined) headers[lower] = value;
    else if (Array.isArray(existing)) existing.push(value);
    else headers[lower] = [existing, value];
  }
  return headers;
}

function statusIn(status: number): number {
  if (!statusValid(status)) throw new Invalid(`status ${status} is outside 100-599`);
  return status;
}

function principalIn(principal: WitPrincipal, plugin: string): Principal {
  if (principal.id === '') throw new Invalid('a principal needs an id');
  if (!claimsValid(principal.claims)) throw new Invalid("a principal's claims must be a JSON object");
  return {
    id: principal.id,
    claims: JSON.parse(principal.claims) as Record<string, unknown>,
    via: plugin,
    ...(principal.internal ? { internal: true } : {}),
  };
}

const samePrincipal = (a: WitPrincipal | undefined, b: WitPrincipal | undefined): boolean =>
  a === undefined ? b === undefined : b !== undefined && a.id === b.id && a.claims === b.claims && a.internal === b.internal;

/** Put back the context the guest returned — all of it checked first, then assigned. */
function applyContext(ctx: Context, wit: WitContext, sent: Marshalled, local: number | undefined, responsePhase: boolean, plugin: string): void {
  if (!methodValid(wit.method)) throw new Invalid(`method ${JSON.stringify(wit.method)} is not a token`);
  if (!pathValid(wit.path)) throw new Invalid(`path ${JSON.stringify(wit.path)} is not a request target`);
  const headers = headersIn(wit.headers);
  // ⚠ An unchanged principal is kept as it was — its token and `via` do not
  // cross, and a plugin that did not touch it must not lose them.
  const principal = wit.principal === undefined ? undefined
    : samePrincipal(wit.principal, sent.principal) ? ctx.principal : principalIn(wit.principal, plugin);
  const head = responsePhase && wit.response !== undefined && ctx.response !== undefined
    ? { status: statusIn(wit.response.status), headers: headersIn(wit.response.headers) }
    : undefined;
  ctx.method = wit.method;
  ctx.path = wit.path;
  ctx.headers = headers;
  // An inline backend did not cross: it stays unless the plugin named one.
  if (!(wit.backend === undefined && sent.backend === undefined && typeof ctx.backend === 'object')) ctx.backend = wit.backend;
  ctx.principal = principal;
  if (head !== undefined && ctx.response !== undefined) {
    ctx.response.status = head.status;
    ctx.response.headers = head.headers;
  }
  setLocal(ctx, local, wit.local);
}

function applyRequest(ctx: Context, outcome: CallOutcome): void {
  if (outcome.setBody !== undefined) ctx.setBody(Buffer.from(outcome.setBody));
  if (outcome.setResponseBody !== undefined && ctx.response !== undefined) {
    ctx.response.body = Buffer.from(outcome.setResponseBody);
    delete ctx.response.bodyStream;
  }
}

function flowOf(result: WitPhaseResult): Flow {
  switch (result.flow.tag) {
    case 'continue':
      return next;
    case 'reply': {
      const reply = result.flow.val;
      return respond(statusIn(reply.status), Buffer.from(reply.body), headersIn(reply.headers));
    }
    case 'deny':
      return reject(statusIn(result.flow.val.status), result.flow.val.reason);
    default:
      throw new Invalid(`flow ${JSON.stringify((result.flow as { tag: unknown }).tag)} is not continue, reply or deny`);
  }
}

// ── The modules ─────────────────────────────────────────────────────────────

const FAILED_HEADERS = Object.freeze({ 'content-type': 'application/json' });

interface Steps { marshal: Attributes; unmarshal: Attributes }

function steps(route: string, engine: string, direction: 'request' | 'response'): Steps {
  const attrs = (from: string, to: string, step: string) => Object.freeze({
    route, from_engine: from, to_engine: to, direction, boundary: 'module', step,
  });
  return { marshal: attrs('js', engine, 'marshal'), unmarshal: attrs(engine, 'js', 'unmarshal') };
}

class PluginModule implements Module {
  readonly engine: 'wasm' | 'js';
  readonly host: 'portable' | 'node';
  readonly hasResponsePhase: boolean;
  private readonly request: Steps;
  private readonly response: Steps;
  /** Whether to record crossing steps: timed, and there is a crossing (a component). */
  private readonly timed: boolean;
  private readonly onRequestPhase: boolean;

  constructor(
    private readonly plugin: HostedPlugin,
    private readonly route: string,
    readonly name: string,
    /** Defined: the hooks module, keeping its value in this slot. */
    readonly local: number | undefined,
    timed: boolean,
  ) {
    this.engine = plugin.engine;
    this.host = plugin.host;
    this.hasResponsePhase = local !== undefined && plugin.phases.includes('on-response');
    this.onRequestPhase = plugin.phases.includes('on-request');
    this.timed = timed && plugin.engine === 'wasm';
    this.request = steps(route, plugin.engine, 'request');
    this.response = steps(route, plugin.engine, 'response');
  }

  private record(attributes: Attributes, started: number | undefined): void {
    if (started !== undefined) getInstruments().crossingDuration.record(performance.now() - started, attributes);
  }

  private fail(ctx: Context, why: string): Flow {
    logError(`${logPrefix()}: plugin ${this.plugin.name} on route "${this.route}" failed for ${ctx.method} ${ctx.path.split('?')[0]}: ${why}`);
    return respond(500, Buffer.from(PLUGIN_FAILED_BODY), { ...FAILED_HEADERS });
  }

  /** Call one phase: marshal, call, unmarshal — a failure anywhere is a 500. */
  private async call<T>(
    ctx: Context,
    phase: 'authenticate' | 'onRequest' | 'onResponse',
    steps: Steps,
    apply: (result: T, sent: Marshalled) => Flow,
  ): Promise<Flow> {
    const responsePhase = phase === 'onResponse';
    let started = this.timed ? performance.now() : undefined;
    let sent: Marshalled;
    let io: CallIo;
    try {
      sent = marshal(ctx, this.local, responsePhase);
      // A body already read crosses with the call; one not read is read
      // only if the guest asks (the request can still stream otherwise).
      io = callIo(ctx, responsePhase, ctx.bodyWasRead() ? await ctx.body() : undefined);
    } finally {
      this.record(steps.marshal, started);
    }
    let outcome: CallOutcome;
    try {
      outcome = await this.plugin.call(phase, sent.wit, io);
    } catch (err) {
      return this.fail(ctx, err instanceof Error ? err.message : String(err));
    }
    started = this.timed ? performance.now() : undefined;
    try {
      applyRequest(ctx, outcome);
      return apply(outcome.result as T, sent);
    } catch (err) {
      return this.fail(ctx, err instanceof Error ? err.message : String(err));
    } finally {
      this.record(steps.unmarshal, started);
    }
  }

  onRequest(ctx: Context): Flow | Promise<Flow> {
    if (this.local === undefined) return this.authenticate(ctx);
    // A hooks module with only a response phase does nothing on the way in.
    if (!this.onRequestPhase) return next;
    return this.call<WitPhaseResult>(ctx, 'onRequest', this.request, (result, sent) => {
      if (result.context !== undefined) applyContext(ctx, result.context, sent, this.local, false, this.plugin.name);
      return flowOf(result);
    });
  }

  onResponse(ctx: Context): Flow | Promise<Flow> {
    // ⚠ Only over the backend's answer, as for the route's hooks.
    if (ctx.respondedBy !== 'forward' || ctx.response === undefined) return next;
    return this.call<WitPhaseResult>(ctx, 'onResponse', this.response, (result, sent) => {
      if (result.context !== undefined) applyContext(ctx, result.context, sent, this.local, true, this.plugin.name);
      return flowOf(result);
    });
  }

  private authenticate(ctx: Context): Promise<Flow> {
    return this.call<WitAuthResult>(ctx, 'authenticate', this.request, (result) => {
      switch (result.tag) {
        case 'pass':
          return next;
        case 'allow':
          ctx.principal = principalIn(result.val, this.plugin.name);
          return next;
        case 'unauthenticated':
          return reject(401, `plugin ${this.plugin.name} did not authenticate the caller`);
        case 'deny':
          return reject(statusIn(result.val.status), result.val.reason);
        default:
          throw new Invalid(`auth result ${JSON.stringify((result as { tag: unknown }).tag)} is not pass, allow, unauthenticated or deny`);
      }
    });
  }
}

/** The module at the authorize position, if the plugin authenticates. */
export function pluginAuthStage(plugin: HostedPlugin, route: string, timed: boolean): Module | undefined {
  return plugin.phases.includes('authenticate') ? new PluginModule(plugin, route, `auth:${plugin.name}`, undefined, timed) : undefined;
}

/** The module at the hooks position, if the plugin has request or response phases. */
export function pluginHookStage(plugin: HostedPlugin, route: string, local: number, timed: boolean): Module | undefined {
  return plugin.phases.includes('on-request') || plugin.phases.includes('on-response')
    ? new PluginModule(plugin, route, `plugin:${plugin.name}`, local, timed)
    : undefined;
}
