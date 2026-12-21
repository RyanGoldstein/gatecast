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
 */

import type { HttpHeaders } from './http.js';
import type { BackendEntry } from './config.js';
import type { Principal } from './auth/types.js';
import { debug } from './debug.js';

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
 * Everything a module may read or change.
 *
 * ⚠ Deliberately small: every field must survive marshalling at every
 * boundary, so each one earns its place. Anything one module needs privately
 * stays inside that module.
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
  response?: {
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
  };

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
}

/** One stage. */
export interface Module {
  /** Stable — an operator reads it to confirm the pipeline is the one they configured. */
  readonly name: string;
  /** The controller compares adjacent values to decide where to marshal. */
  readonly engine: Engine;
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

/**
 * An ordered array of modules, for one route.
 *
 * LIVE in both runtimes: `createProxyHandler` in `proxy.ts` builds one per
 * request from the stages in `stages.ts` and drives every HTTP request through
 * {@link run}; `forward()` in `gatecast-proxy/src/lib.rs` does the same from
 * `gatecast-proxy/src/stages.rs` — the same array, order and provenance rule.
 *
 * ⚠ Built per REQUEST, by design — not a step on the way to per-RouteHandler.
 * The stages close over `req` the way `lazyBody` and `deliver` close over the
 * socket: the authorizer's plugins read cookies and the TLS peer from it, the
 * forwarder pipes from it. Moving those through the Context would mean
 * carrying an unmarshallable field for the sake of sharing five closures
 * that cost ~80ns to build, on a path whose loop costs ~70ns. What DID need
 * to exist once is the SHAPE — which engine runs which stage for which route
 * — and that lives in `pipeline-plan.ts`, whose `RoutePlan`s the handler
 * reads through `forwarderFor`. One plan, printed at startup and looked up
 * per request.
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

  constructor(
    readonly name: string,
    readonly modules: readonly Module[],
  ) {
    this.anyResponsePhase = modules.some((module) => module.hasResponsePhase === true);
  }

  /**
   * How many times a request changes engine.
   *
   * ⚠ Counted from the pipeline rather than modelled separately, so it cannot
   * disagree with what actually runs. Three TS modules in a row cross ONCE,
   * not three times — which is why this counts CHANGES and not engines.
   */
  crossings(): number {
    let count = 0;
    for (let i = 1; i < this.modules.length; i += 1) {
      if (this.modules[i - 1].engine !== this.modules[i].engine) count += 1;
    }
    return count;
  }

  /** Render for the startup summary, marking where the boundary is crossed. */
  describe(): string[] {
    const lines = [`  ${this.name} (${this.modules.length} module(s), ${this.crossings()} crossing(s))`];
    let previous: Engine | undefined;
    for (const module of this.modules) {
      const crosses = previous !== undefined && previous !== module.engine;
      lines.push(`    ${crosses ? '→' : ' '} ${module.name.padEnd(16)} ${module.engine}`);
      previous = module.engine;
    }
    return lines;
  }

  /**
   * Run the pipeline: request modules in order, then response modules in
   * reverse over the modules that actually RAN.
   */
  async run(ctx: Context): Promise<Flow> {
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
        const module = this.modules[i];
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
