/**
 * The module contract — the TypeScript half.
 *
 * A pipeline is an array of modules. `listener` and `router` are a shared
 * prefix that runs once and chooses WHICH array runs; everything after is
 * per-RouteHandler:
 *
 * ```text
 *   ┌──────────┬────────┐  ┌──────┬───────────┬─────────┬────────────┐
 *   │ listener │ router │→ │ auth │ onRequest │ forward │ onResponse │
 *   └──────────┴────────┘  └──────┴───────────┴─────────┴────────────┘
 *        global, once         one array per RouteHandler
 * ```
 *
 * ⚠ This must stay behaviourally identical to `gatecast-proxy/src/module.rs`. The
 * point of the contract is that a module can be native, WASM or TS and sit at
 * any position, which is only true if both halves agree on order, on
 * short-circuiting, and on what the context carries. That agreement is
 * asserted by MIRRORED tests — every case in `test/module.test.ts` has a twin
 * of the same name in `gatecast-proxy/tests/module.rs` — and by
 * `test/conformance/module.conformance.test.ts` for the one literal both
 * halves emit. If you change one half, change both.
 *
 * ## ⚠ What this replaces
 *
 * `planPipeline`'s stage→engine maps, `STAGE_ENGINES`, `STAGE_IMPLEMENTED` and
 * the hook mask all existed to answer questions the array answers directly:
 *
 * - "what engine runs this stage?" → the module carries its own
 * - "is this stage implemented?" → the module exists, or it does not
 * - "does this route have hooks?" → is there a hook module in its array
 * - "how many crossings?" → {@link crossings} counts them from what will run
 *
 * The last one is the important one. The old plan was computed alongside the
 * pipeline and could disagree with it. A count taken FROM the array cannot.
 *
 * ## Compiled once, run per request
 *
 * Since 0.6.0 each route's array is COMPILED — at startup, and again on
 * reconfigure, which swaps the compiled table in one assignment — and a module
 * is a request-independent value shared by every request on its route. What a
 * request brings reaches a module through the {@link Context}, in two parts:
 *
 * - **data** — method, path, headers, backend, principal, response,
 *   provenance and `locals` (a module's own per-request values). Plain values
 *   that could be marshalled across an engine boundary as they are.
 * - **host calls** — `body()`, `setBody()`, `deliver()` and the
 *   {@link RequestHandle} at `ctx.request`: the engine-local handle to the
 *   request (its URL and headers as the client sent them, the client
 *   address, the body stream, the socket). A module calls through it; it
 *   never captures the request. In a WASM component these are the imported
 *   functions that take the request handle.
 *
 * ## Which host a module needs
 *
 * Every module declares {@link ModuleHost}: `portable` (only the Context and
 * host calls — runs in either runtime, and later as a WASM component) or
 * `node` (uses Node APIs — runs only when gatecast is hosted by Node). See
 * `module-host.ts` for the rule and the messages.
 */

import type { IncomingMessage } from 'node:http';
import type { Attributes } from '@opentelemetry/api';
import type { HttpHeaders } from './http.js';
import type { BackendEntry } from './config.js';
import type { Principal } from './auth/types.js';
import { debug } from './debug.js';
import { getInstruments, pipelineMetricsEnabled } from './telemetry.js';

/**
 * Which implementation runs a module.
 *
 * ⚠ RE-EXPORTED, not redeclared. This was a separate `'native' | 'wasm' | 'js'`
 * union that happened to list the same three values as `pipeline-plan.ts`'s
 * `EngineName` — the last of the duplicate type declarations that made a
 * translation layer between these files look necessary. Two identical unions
 * agree until one of them gains a value.
 */
import type { EngineName as Engine } from './pipeline-plan.js';

export type { Engine };

/**
 * What a module needs from the process hosting gatecast.
 *
 * - `portable` — reads and writes only the {@link Context} and calls the host
 *   through its host calls. Either runtime has (or can load) an
 *   implementation: the TypeScript pipeline, `gatecast-server`, the native
 *   listener, and later a WASM component.
 * - `node` — uses Node APIs (an `IncomingMessage`, a function only V8 can
 *   call). Runs only when gatecast is hosted by Node: the TypeScript pipeline,
 *   or the native listener inside Node reaching it through a crossing.
 *   `gatecast-server` refuses a route that has one.
 *
 * ⚠ A property of the module AS CONFIGURED, not of the language it is written
 * in: the TypeScript `cors` stage is portable with hostname lists (Rust runs
 * the same policy) and node with an `origins` function.
 */
export type ModuleHost = 'portable' | 'node';

/**
 * What a module decided.
 *
 * `reject` is separate from `respond` on purpose: a refusal should be
 * countable as one, because a module refusing one request in ten thousand is
 * invisible in a status-code graph.
 */
export type Flow =
  | { readonly kind: 'next' }
  | { readonly kind: 'respond'; readonly status: number; readonly headers: HttpHeaders; readonly body: Buffer }
  | { readonly kind: 'reject'; readonly status: number; readonly reason: string };

export const next: Flow = { kind: 'next' };

export function respond(status: number, body: Buffer, headers: HttpHeaders = {}): Flow {
  return { kind: 'respond', status, headers, body };
}

export function reject(status: number, reason: string): Flow {
  return { kind: 'reject', status, reason };
}

/**
 * Who the caller is, once something has verified it.
 *
 * ⚠ Re-exported from the auth layer rather than redeclared. This started as a
 * simplified `{ id, claims: string }` alongside the real one, which is exactly
 * the duplication this contract exists to remove — and the sketch was the
 * poorer of the two, missing `token`, `via` and the provenance flag that
 * in-cluster-only endpoints gate on. Unifying downward would have silently
 * dropped an authorization input.
 */
export type { Principal } from './auth/types.js';

/**
 * The engine-local handle to one request — what a module CALLS instead of
 * capturing the request (TypeScript's half; Rust's is `module::RequestHandle`).
 *
 * ⚠ Never marshalled. Each engine supplies its own: here the Node listener's
 * (`NodeRequest` in `proxy.ts`), in Rust the hyper listener's, in a WASM
 * component the host's imported functions over a handle id. The methods are
 * the contract; `incoming` is the one thing that is not.
 */
export interface RequestHandle {
  /** The request target as routing left it (a route's `stripPrefix` applied, the server's not). */
  readonly url: string;
  /** One header as the CLIENT sent it (the first value when repeated), whatever a module since did to `ctx.headers`. */
  header(name: string): string | undefined;
  /** The client's address — behind trusted proxies, the forwarded one (`docs/LIMITS.md` §1). */
  clientAddress(): string | undefined;
  /** Read the request body, buffering on first call — see {@link Context.body}. */
  readBody(): Promise<Buffer>;
  /** Whether the body has been read or replaced. */
  bodyWasRead(): boolean;
  /** Replace the body that will be sent onward. */
  setBody(body: Buffer): void;
  /** Deliver the final response to the client. */
  deliver(response: ResponseParts): void | Promise<void>;
  /**
   * ⚠ Node only, and only for a module whose host is `node` — or a built-in
   * TypeScript module handing the request to an API that takes one (an auth
   * plugin, an `onAuthorize`, the streaming forwarder). A `portable` module
   * that reaches for this is not portable.
   */
  readonly incoming?: IncomingMessage;
}

/** The response half of the {@link Context}. */
export interface ResponseParts {
  status: number;
  headers: HttpHeaders;
  body?: Buffer;
  bodyStream?: NodeJS.ReadableStream;
  /**
   * Trailers sent after the body — native gRPC's `grpc-status`. Over HTTP/2
   * a trailing HEADERS frame; over HTTP/1.1 a chunked trailer. (⇄ Rust
   * `ResponseParts.trailers`.)
   */
  trailers?: Record<string, string>;
}

/**
 * Everything a module may read or change.
 *
 * ⚠ Deliberately small: every field must survive marshalling at every
 * boundary, so each one earns its place. Anything one module needs privately
 * for the length of a request goes in `locals`, never in the module: a
 * compiled module is shared by every request on its route.
 */
export interface Context {
  method: string;
  path: string;
  /**
   * ⚠ `HttpHeaders`, not `Record<string, string>`. Node delivers repeated
   * headers as arrays, so the narrow type would have made every module that
   * touches `set-cookie` or `forwarded` lie about what it holds.
   */
  headers: HttpHeaders;
  /** The backend this will be forwarded to, by name or inline. A module may change it. */
  backend?: string | BackendEntry;
  principal?: Principal;
  /**
   * Read the request body, buffering on first call.
   *
   * ⚠ LAZY on purpose, matching `createLazyBody` in `proxy.ts`, which this
   * contract preserves because it is load-bearing today. A module that never
   * calls this costs nothing: the controller sees `bodyWasRead() === false`
   * after the request phase and PIPES the request straight to the backend
   * (`req.pipe(proxyReq)`), never holding it in memory.
   *
   * There is no mid-stream hazard. The decision point is AFTER the request
   * phase returns and BEFORE forwarding starts, so there is no stream in
   * progress to interrupt.
   *
   * Lazy beats a declared `wantsBody` flag because it is per-REQUEST, not
   * per-route: a module that reads the body only for POSTs still lets every
   * GET through that route stream.
   */
  body(): Promise<Buffer>;
  /**
   * Whether the body has been read OR replaced — either way the request can no
   * longer stream, so the controller must send bytes. Read after the request
   * phase to choose stream-or-buffer.
   */
  bodyWasRead(): boolean;
  /**
   * Replace the body that will be sent onward.
   *
   * ⚠ Needed for parity with the live `ProxyRequestResult.body`: a hook that
   * rewrites a payload (re-signing it, stripping a field) must be able to send
   * something other than what arrived. Replacing implies buffering — there is
   * no longer an upstream stream to pipe — so this makes {@link
   * Context.bodyWasRead} true even if nothing ever called {@link Context.body}.
   */
  setBody(body: Buffer): void;
  /**
   * The response, once something has produced one — the backend via `forward`,
   * or any module that short-circuited. Response-phase modules read and change
   * it; the `respond` stage delivers it.
   *
   * ⚠ `body` XOR `bodyStream`: a buffered body or a stream to pipe, never both.
   * Both absent means an empty body.
   */
  response?: ResponseParts;

  /**
   * Which module produced `response` — `'forward'` for an upstream answer, the
   * module's own name for a short circuit.
   *
   * ⚠ Exists because behaviour legitimately depends on it: the onResponse hook
   * must not run over a response its own onRequest generated (matching the
   * pre-pipeline dispatch, where a direct response returned before onResponse),
   * and telemetry wants to count short circuits per module. Without provenance
   * every response-phase module would need private per-request state to answer
   * "did I cause this?", and modules are shared across requests.
   */
  respondedBy?: string;

  /**
   * Deliver the final response to the client.
   *
   * ⚠ Constructed by the LISTENER, which owns the socket — a module never sees
   * `res`, exactly as `body()` closes over `req`. Each runtime's listener
   * supplies its own implementation, which is what keeps the rest of the
   * Context marshallable: the closures are the per-runtime edge, everything
   * else crosses.
   */
  deliver?(response: NonNullable<Context['response']>): void | Promise<void>;

  /**
   * The engine-local handle to this request — see {@link RequestHandle}.
   * Absent in a context built by hand (a test, a message handler), which is
   * why a built-in module that needs one says so rather than guessing.
   */
  request?: RequestHandle;

  /**
   * A module's own per-request values, by the slot its route's compile gave it
   * (`Pipeline` assigns slots to modules declaring `locals`). Created on first
   * use. ⚠ Plain data only (a string): it crosses with the context.
   */
  locals?: (string | undefined)[];
}

/** One stage. */
export interface Module {
  /** Stable — an operator reads it to confirm the pipeline is the one they configured. */
  readonly name: string;
  /** The controller compares adjacent values to decide where to marshal. */
  readonly engine: Engine;
  /**
   * What this module needs from the process hosting gatecast — see
   * {@link ModuleHost}. Absent means `portable`.
   */
  readonly host?: ModuleHost;
  /**
   * The `ctx.locals` slot this module keeps its per-request value in, when it
   * keeps one — assigned when the route is compiled (see `Pipeline`).
   */
  readonly local?: number;
  /** Whether this module does anything on the way out. */
  readonly hasResponsePhase?: boolean;
  onRequest(ctx: Context): Flow | Promise<Flow>;
  onResponse?(ctx: Context): Flow | Promise<Flow>;
}

/**
 * Build the lazy-body half of a {@link Context} from a source that reads once.
 *
 * ⚠ The counterpart of `createLazyBody` in `proxy.ts` — same contract, so a
 * module cannot tell which controller is driving it. `read` is invoked at most
 * once however many modules call `body()`.
 */
export function lazyBody(read: () => Promise<Buffer>): Pick<Context, 'body' | 'bodyWasRead' | 'setBody'> {
  let buffered: Promise<Buffer> | undefined;
  return {
    body() {
      // Cache the PROMISE, not the resolved value: two modules calling body()
      // concurrently must not start two reads of a stream that can only be
      // consumed once.
      buffered ??= read();
      return buffered;
    },
    bodyWasRead: () => buffered !== undefined,
    setBody(body: Buffer) {
      // ⚠ Overwrites the cached promise, so a module reading AFTER a
      // replacement sees the replacement rather than the original. Leaving the
      // original in place would mean two modules disagreeing about what the
      // body is, and the one that ran second would win only by accident.
      buffered = Promise.resolve(body);
    },
  };
}

/**
 * The Node request behind this context, for a TypeScript module handing it
 * to an API that takes one. ⚠ Throws rather than guessing: a context without
 * a request handle was built by hand, and a module that needs the socket
 * cannot answer for it.
 */
export function incomingOf(ctx: Context, module: string): IncomingMessage {
  const req = ctx.request?.incoming;
  if (req === undefined) {
    throw new Error(`gatecast: the ${module} module needs the request handle (ctx.request); this context has none`);
  }
  return req;
}

/** This module's per-request value (`ctx.locals`), or undefined. */
export function localOf(ctx: Context, slot: number | undefined): string | undefined {
  return slot === undefined ? undefined : ctx.locals?.[slot];
}

/** Keep a per-request value in this module's `ctx.locals` slot. */
export function setLocal(ctx: Context, slot: number | undefined, value: string | undefined): void {
  if (slot === undefined) return;
  (ctx.locals ??= [])[slot] = value;
}

/**
 * Assert that a hook returned a {@link Flow}, and say so loudly if it did not.
 *
 * ⚠ This exists because of a specific, silent failure. Before 3.0.0 a hook
 * short-circuited by returning `{ statusCode, body }`. Under `Flow` that object
 * has no `kind`, so a pipeline that merely checked `kind === 'respond'` would
 * treat it as "carry on" and FORWARD THE REQUEST UPSTREAM — the exact opposite
 * of what its author wrote. The CORS preflight in the host application's metrics route is
 * one of these: it would stop being answered locally and start being proxied.
 *
 * TypeScript catches this in typed callers, which is most of them. It does not
 * catch an untyped test fixture, a plugin loaded at runtime, or a consumer on
 * `any` — so the check is here too. Throwing beats guessing: reinterpreting a
 * value whose meaning is unknown is how a refusal becomes a pass.
 */
export function assertFlow(result: unknown, route: string): Flow {
  if (
    result !== null
    && typeof result === 'object'
    && 'kind' in result
    && (result.kind === 'next' || result.kind === 'respond' || result.kind === 'reject')
  ) {
    return result as Flow;
  }
  const saw = result === undefined ? 'undefined'
    : result === null ? 'null'
    : typeof result === 'object' && 'statusCode' in (result as object)
      ? "a pre-3.0.0 direct response ({ statusCode, ... })"
      : `${typeof result} ${JSON.stringify(result)}`;
  throw new Error(
    `gatecast: hook for route "${route}" returned ${saw}, not a Flow. `
    + 'Return next, respond(status, body, headers) or reject(status, reason). '
    + 'Returning a value that is not a Flow is refused rather than guessed at, '
    + 'because guessing "continue" would forward a request the hook meant to answer.',
  );
}

/** What {@link Pipeline} measures, and whether. */
export interface PipelineOptions {
  /**
   * Record `proxy.pipeline.module.duration` and `proxy.pipeline.crossings`.
   * Default: whether a MeterProvider is registered — with none, nothing is
   * timed at all, so an unmeasured proxy pays nothing for the instruments.
   */
  metrics?: boolean;
}

/** The attribute sets one module records under, built once per compile. */
interface ModuleAttributes {
  request: Attributes;
  response: Attributes;
}

/**
 * An ordered array of modules, for one route — COMPILED: built once when the
 * route is (at startup, and again on reconfigure), then run for every request
 * on it.
 *
 * LIVE in both runtimes: `createProxyHandler` in `proxy.ts` compiles one per
 * route from the stages in `stages.ts` and drives every HTTP request through
 * {@link run}; `forward()` in `gatecast-proxy/src/lib.rs` does the same from
 * `gatecast-proxy/src/stages.rs` — the same array, order and provenance rule.
 *
 * ⚠ Compiled, not built per request. Until 0.6.0 the stages were closures
 * over `req`, built for every request — ~80ns of allocation on a path whose
 * loop costs ~70ns, accepted because the alternative was putting an
 * unmarshallable request in the Context. The {@link RequestHandle} is what
 * removed that trade: a module calls the request through `ctx.request`
 * instead of capturing it, so modules are values, and everything computed
 * from configuration — module order, engines, crossings, the metric
 * attribute sets below — is computed once.
 */
export class Pipeline {
  /**
   * Precomputed at construction: does ANY module have a response phase?
   *
   * ⚠ A startup optimization that matters because the common shape — auth,
   * hook, forward — has none at all. Without this every request pays a loop
   * over the whole reached prefix to discover there is nothing to do.
   */
  private readonly anyResponsePhase: boolean;
  /** Whether {@link run} records module durations and crossings. */
  private readonly timed: boolean;
  /** Per module, its `proxy.pipeline.module.duration` attributes — built here, never per request. */
  private readonly attributes: readonly ModuleAttributes[];
  /** Index `i` where `modules[i - 1]` and `modules[i]` differ in engine, with the crossing's attributes. */
  private readonly crossingsAt: readonly { index: number; request: Attributes; response: Attributes }[];

  constructor(
    readonly name: string,
    readonly modules: readonly Module[],
    options: PipelineOptions = {},
  ) {
    this.anyResponsePhase = modules.some((module) => module.hasResponsePhase === true);
    this.timed = options.metrics ?? pipelineMetricsEnabled();
    // ⚠ Frozen and shared: the attribute objects a record call is handed are
    // the same objects on every request, so recording allocates nothing of
    // ours, and their cardinality is fixed by configuration (routes × modules)
    // — never by anything a request carries.
    const moduleAttributes = (module: Module, phase: 'request' | 'response'): Attributes => Object.freeze({
      route: name, module: module.name, phase, engine: module.engine,
    });
    this.attributes = modules.map((module) => ({
      request: moduleAttributes(module, 'request'),
      response: moduleAttributes(module, 'response'),
    }));
    const crossings: { index: number; request: Attributes; response: Attributes }[] = [];
    for (let i = 1; i < modules.length; i += 1) {
      const from = modules[i - 1].engine;
      const to = modules[i].engine;
      if (from === to) continue;
      crossings.push({
        index: i,
        request: Object.freeze({ route: name, from_engine: from, to_engine: to, direction: 'request', boundary: 'module' }),
        // On the way back the context travels the other way across the same boundary.
        response: Object.freeze({ route: name, from_engine: to, to_engine: from, direction: 'response', boundary: 'module' }),
      });
    }
    this.crossingsAt = crossings;
  }

  /**
   * How many times a request changes engine.
   *
   * ⚠ Counted from the pipeline rather than modelled separately, so it cannot
   * disagree with what actually runs. Three TS modules in a row cross ONCE,
   * not three times — which is why this counts CHANGES and not engines.
   */
  crossings(): number {
    return this.crossingsAt.length;
  }

  /** The modules whose host is `node` — what `gatecast-server` would refuse. */
  nodeModules(): readonly Module[] {
    return this.modules.filter((module) => module.host === 'node');
  }

  /** Render for the startup summary, marking where the boundary is crossed. */
  describe(): string[] {
    const lines = [`  ${this.name} (${this.modules.length} module(s), ${this.crossings()} crossing(s))`];
    let previous: Engine | undefined;
    for (const module of this.modules) {
      const crosses = previous !== undefined && previous !== module.engine;
      const host = module.host === 'node' ? ' (node)' : '';
      lines.push(`    ${crosses ? '→' : ' '} ${module.name.padEnd(16)} ${module.engine}${host}`);
      previous = module.engine;
    }
    return lines;
  }

  /**
   * Run the pipeline: request modules in order, then response modules in
   * reverse over the modules that actually RAN.
   */
  run(ctx: Context): Promise<Flow> {
    // ⚠ Two loops, chosen once per compile rather than a branch per module:
    // the untimed one is the pre-metrics loop exactly, so a proxy with no
    // MeterProvider pays nothing for the instruments.
    return this.timed ? this.runTimed(ctx) : this.runUntimed(ctx);
  }

  private async runUntimed(ctx: Context): Promise<Flow> {
    let reached = 0;
    let outcome: Flow = next;

    // ⚠ Indexed, not `for...of`. The iterator protocol allocates an iterator
    // object per request; on a hot path called once per proxied request that
    // measured ~34ns, half the remaining gap to a hand-written loop.
    const modules = this.modules;
    for (let i = 0; i < modules.length; i += 1) {
      const module = modules[i];
      reached += 1;
      const produced = module.onRequest(ctx);
      // ⚠ Only await a real promise. `await` on a plain value is NOT free — it
      // still defers a microtask, and one per module dominated everything else:
      // awaiting unconditionally measured 291ns/request against 59ns for the
      // same four stages called inline, a 391% tax for doing nothing. Checking
      // first brings it to 72ns. Most modules (auth against a cached key, a
      // header rewrite, route selection) are synchronous, so this is the
      // common path, not the exception.
      const flow = typeof (produced as Promise<Flow>)?.then === 'function' ? await produced : (produced as Flow);
      if (flow.kind !== 'next') {
        outcome = flow;
        materialize(ctx, module, flow);
        break;
      }
    }

    // ⚠ Reverse, so a module that changed something on the way in undoes it
    // AFTER the modules it wrapped. And `reached`, not `length` — a module that
    // never ran has nothing to undo, and running its cleanup would be cleanup
    // for work that never happened.
    // Skip the whole reverse pass when nothing declared one — see
    // `anyResponsePhase`.
    if (this.anyResponsePhase) {
      for (let i = reached - 1; i >= 0; i -= 1) {
        const module = modules[i];
        if (module.hasResponsePhase !== true || module.onResponse === undefined) continue;
        const produced = module.onResponse(ctx);
        const flow = typeof (produced as Promise<Flow>)?.then === 'function' ? await produced : (produced as Flow);
        // A response module may still refuse — one that finds something wrong
        // has to be able to say so. ⚠ Its refusal REPLACES the response and
        // the unwind CONTINUES: the modules outside it still get their pass,
        // and the terminal `respond` stage is one of them. Returning early
        // here would leave a refusal nobody delivers — a hung socket.
        if (flow.kind !== 'next') {
          outcome = flow;
          materialize(ctx, module, flow);
        }
      }
    }

    return outcome;
  }

  /**
   * {@link runUntimed}, recording each module's wall time (including its
   * awaits: a module that does I/O is as slow as its I/O) and each crossing
   * the request made. Same order, same short circuit, same unwind.
   */
  private async runTimed(ctx: Context): Promise<Flow> {
    const instruments = getInstruments();
    const duration = instruments.moduleDuration;
    const attributes = this.attributes;
    let reached = 0;
    let outcome: Flow = next;

    const modules = this.modules;
    try {
      for (let i = 0; i < modules.length; i += 1) {
        const module = modules[i];
        reached += 1;
        const started = performance.now();
        let flow: Flow;
        try {
          const produced = module.onRequest(ctx);
          flow = typeof (produced as Promise<Flow>)?.then === 'function' ? await produced : (produced as Flow);
        } finally {
          duration.record(performance.now() - started, attributes[i].request);
        }
        if (flow.kind !== 'next') {
          outcome = flow;
          materialize(ctx, module, flow);
          break;
        }
      }

      if (this.anyResponsePhase) {
        for (let i = reached - 1; i >= 0; i -= 1) {
          const module = modules[i];
          if (module.hasResponsePhase !== true || module.onResponse === undefined) continue;
          const started = performance.now();
          let flow: Flow;
          try {
            const produced = module.onResponse(ctx);
            flow = typeof (produced as Promise<Flow>)?.then === 'function' ? await produced : (produced as Flow);
          } finally {
            duration.record(performance.now() - started, attributes[i].response);
          }
          if (flow.kind !== 'next') {
            outcome = flow;
            materialize(ctx, module, flow);
          }
        }
      }
    } finally {
      // Only the boundaries the request actually REACHED: a crossing into a
      // module that never ran was never made. The context comes back across
      // each one it went out across.
      const crossings = this.crossingsAt;
      for (let c = 0; c < crossings.length && crossings[c].index < reached; c += 1) {
        instruments.pipelineCrossings.add(1, crossings[c].request);
        instruments.pipelineCrossings.add(1, crossings[c].response);
      }
    }

    return outcome;
  }
}

/**
 * Put a short circuit into the context, with provenance.
 *
 * ⚠ MATERIALIZED before unwinding, so the response phase runs over the actual
 * response whoever produced it, and a terminal `respond` stage has something
 * to deliver for a 403 as much as for a 200. Without this a rejection existed
 * only as the returned Flow, invisible to every module on the way out.
 */
function materialize(ctx: Context, module: Module, flow: Exclude<Flow, { kind: 'next' }>): void {
  if (flow.kind === 'respond') {
    ctx.response = { status: flow.status, headers: flow.headers, body: flow.body };
  } else {
    // ⚠ The reason goes to the LOG, never the response. It is written for an
    // operator and routinely names the rule that fired — exactly what a caller
    // probing the edge wants to learn. Same rule as the Rust forwarder.
    // Never the query: it can carry a credential.
    debug('[pipeline] %s rejected %s %s: %s', module.name, ctx.method, ctx.path.split('?')[0], flow.reason);
    ctx.response = {
      status: flow.status,
      headers: { 'content-type': 'application/json' },
      body: Buffer.from(JSON.stringify({ error: 'Forbidden' })),
    };
  }
  ctx.respondedBy = module.name;
}
