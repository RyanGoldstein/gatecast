/**
 * Which engine runs each stage, and — the part that actually decides
 * performance — how many times a request crosses between them.
 *
 * ## The measurement this exists to respect
 *
 * A boundary crossing costs far more than the work most stages do:
 *
 * ```text
 *   glob match, pure JavaScript                21 ns
 *   glob match, WASM (hand-rolled ABI)        243 ns
 *   glob match, napi (sync native call)      1249 ns
 *   a JS hook called from Rust (HookBridge) 11500 ns   ← increment 17
 * ```
 *
 * So the question is never "which language is faster". It is **how often does
 * this configuration cross**, because at ~20ns of real work per Class A stage,
 * a single crossing costs more than the entire stage it was meant to
 * accelerate. A chain of per-stage WASM modules would be SLOWER than plain
 * JavaScript, not faster.
 *
 * ## Stickiness: stay where you are
 *
 * Every stage setting is optional, and an unset stage **inherits the engine the
 * previous stage was running in**. A pipeline therefore crosses only when:
 *
 *   1. configuration explicitly names a different engine, or
 *   2. the current engine has no implementation of that stage.
 *
 * That turns "a series of WASM modules" into one crossing in, N stages inside,
 * one crossing out — which is the shape where WASM pays — rather than N
 * crossings, which is the shape where it loses.
 *
 * ## Why the listener and router are not in `EngineConfig`
 *
 * Both are decided BEFORE a route exists, so neither can be overridden per
 * route: the listener owns the socket before anything is matched, and the
 * router *is* the matching. They live in [`ListenerConfig`], which is
 * process-wide by construction rather than by convention.
 */

/**
 * Where a stage runs.
 *
 * ⚠ `rust` is deliberately not a value. Rust compiled to WASM and Rust compiled
 * native have different capabilities and costs — WASM cannot hold a socket, and
 * native costs 5x more per call — so one name covering both would hide the
 * distinction the configuration exists to express.
 */
import type { EngineName as RuntimeEngineName, EngineConfig as RuntimeEngineConfig } from './engine.js';
export type EngineName = 'js' | 'wasm' | 'native';

/**
 * Stages that only a MESSAGING route traverses.
 *
 * ⚠ Modelling this matters more than it looks. A plain proxied request goes
 * listener → router → codec → forwarder; it never holds a connection, matches a
 * topic or publishes. Counting those stages anyway would fragment every
 * non-JavaScript segment with stages that cannot leave JavaScript, and report
 * crossings that no request actually pays.
 */
export const MESSAGING_STAGES = ['connections', 'topics', 'pubsub'] as const;

/** Stages in the order a request meets them. */
export const PIPELINE_STAGES = [
  'listener',
  'router',
  'hooks',
  'codec',
  'connections',
  'topics',
  'pubsub',
  'forwarder',
] as const;

export type PipelineStage = (typeof PIPELINE_STAGES)[number];

/**
 * Stages a single route may override — everything decided AFTER matching.
 *
 * `listener` and `router` are absent by construction, not by omission.
 */
export const ROUTE_STAGES = ['codec', 'connections', 'topics', 'pubsub', 'forwarder'] as const;

export type RouteStage = (typeof ROUTE_STAGES)[number];

/**
 * Which engines can actually run each stage.
 *
 * ⚠ This table is the design, not an optimisation note. Every `false` is a
 * structural fact:
 *
 * - **WASM has no sockets and no timers.** It cannot listen, cannot hold a
 *   connection, cannot speak to a pub-sub broker and cannot forward. Giving it
 *   those would mean calling back into the host per packet, which is the
 *   event-loop crossing that made per-hook delegation unusable — only far more
 *   often.
 * - **Hooks are JavaScript by definition.** They are consumer code from
 *   `src/handlers/`. There is no Rust or WASM hook ABI, and reporting one would
 *   make the setting a lie.
 */
export const STAGE_ENGINES: Readonly<Record<PipelineStage, readonly EngineName[]>> = Object.freeze({
  listener: ['js', 'native'],
  router: ['js', 'wasm', 'native'],
  hooks: ['js'],
  codec: ['js', 'wasm', 'native'],
  connections: ['js', 'native'],
  topics: ['js', 'wasm', 'native'],
  pubsub: ['js', 'native'],
  forwarder: ['js', 'native'],
});

/**
 * Which stages have a non-JavaScript implementation that actually DISPATCHES
 * today.
 *
 * ⚠ Distinct from [`STAGE_ENGINES`], and the distinction is the point.
 * `STAGE_ENGINES` says what is *possible in principle* — WASM can never own a
 * socket. This says what is *built*: `router` (`router.ts`), `topics`
 * (`topics.ts`), `codec` (`route-transcode.ts`, selected per route in
 * `server.ts`) and `forwarder` (`native-forwarder.ts`, selected per route in
 * `proxy.ts`), plus the listeners.
 *
 * ⚠ Offering `codec: 'native'` while nothing dispatches on it would be the lie
 * this codebase already refuses for `hooks: 'native'`: a setting reporting an
 * engine it is not running. An operator who set it would believe they had
 * switched something, measure no change, and conclude the native path is
 * worthless — from a setting that was never wired.
 *
 * Adding a stage here is the LAST step of implementing it, not the first.
 */
export const STAGE_IMPLEMENTED: Readonly<Record<PipelineStage, readonly EngineName[]>> =
  Object.freeze({
    listener: ['js', 'native'],
    router: ['js', 'native'],
    hooks: ['js'],
    // Route transcoding through `gatecast_codec` (`route-transcode.ts`
    // `nativeCodec`), chosen per route from its plan in server.ts.
    codec: ['js', 'native'],
    connections: ['js'],
    topics: ['js', 'native'],
    // The transports the native addon carries (`pubsub/native-plugin.ts`); the
    // others stay JavaScript under a native setting. One per process.
    pubsub: ['js', 'native'],
    // The native `forward` module under a JavaScript listener — bytes cross
    // the chunk bridge (`native-forwarder.ts`). Added LAST, once it dispatched.
    forwarder: ['js', 'native'],
  });

/**
 * Capabilities that only one engine can provide.
 *
 * Requesting one selects that engine rather than erroring — asking for HTTP/3
 * and having to *also* remember to say `engine: 'native'` would be a footgun
 * whose only purpose is to be forgotten.
 */
/**
 * Capabilities that constrain which engine owns the **TCP** listener.
 *
 * ⚠ `http3` is deliberately NOT here, and used to be. HTTP/3 runs over QUIC on
 * a **UDP socket** — a different socket from the TCP one serving HTTP/1.1 and
 * HTTP/2. Treating it as a TCP-listener capability meant asking for HTTP/3
 * forced the whole listener native, and asking for both `engine: 'js'` and
 * `http3: true` was REFUSED as contradictory when it is an ordinary,
 * useful arrangement: Node serving TCP where the hooks are, a native QUIC
 * listener serving UDP beside it. `gatecast-server` has always run them side by side
 * (`tcp/3098` and `udp/3099`); only the planner claimed they were one thing.
 *
 * `tlsTermination` stays, because that IS the TCP socket: terminating TLS in
 * process means the TCP listener does the handshake.
 */
/**
 * ⚠ One capability, so no map.
 *
 * This was a frozen `{ capability: engine }` table with a derived key type and
 * `Object.keys(...).filter(...)` over it — machinery for a general case that
 * stopped existing when `http3` moved out, because QUIC is a separate UDP
 * socket and never constrained the TCP engine. What remained was a one-entry
 * lookup, a `required[0]` index that could only ever be index 0, and a
 * `required` array nothing read except an error message.
 *
 * A second capability re-introduces the table. Until then the direct check is
 * the honest shape, and it is shorter than the comment explaining it.
 */
const TLS_TERMINATION_ENGINE = 'native' as const;

/**
 * The process-wide half: what owns the socket, and what matches routes.
 */
export interface ListenerConfig {
  /**
   * ⚠ `wasm` is not offered. A listener owns a socket; WASM has none.
   *
   * Unset means `js`, unless a capability below requires otherwise.
   */
  engine?: Exclude<EngineName, 'wasm'>;

  /**
   * Serve HTTP/3 over QUIC, on a **separate UDP socket**.
   *
   * ⚠ Independent of {@link ListenerConfig.engine}. QUIC is always served by
   * the native listener — there is no JavaScript QUIC implementation here — but
   * that is a second socket, so it places no constraint on which engine owns
   * TCP. `{ engine: 'js', http3: true }` is valid and means exactly what it
   * says: Node serves HTTP/1.1 and HTTP/2 on TCP, Rust serves HTTP/3 on UDP.
   *
   * ⚠ Two things it still requires. H3 MANDATES TLS, so TLS material must be
   * configured — there is no plaintext QUIC to fall back to. And clients only
   * discover HTTP/3 through an `Alt-Svc` header on an HTTP/1.1 or /2 response,
   * so whichever engine owns TCP has to advertise the UDP port, or the QUIC
   * listener runs and nothing ever connects to it.
   */
  http3?: boolean;

  /**
   * The port advertised in `Alt-Svc` — where a client connects — and, unless
   * {@link ListenerConfig.http3BindPort} says otherwise, the UDP port the QUIC
   * listener binds. Unset, `Alt-Svc` advertises 443 (warned about at startup
   * when the TCP port is not 443) and the listener binds the TCP port's number.
   *
   * ⚠ Same port number on a DIFFERENT protocol is the normal arrangement —
   * `:443` over TCP and `:443` over UDP do not collide, and reusing the number
   * is what lets `Alt-Svc: h3=":443"` mean "the same address you already
   * reached me on".
   */
  http3Port?: number;

  /**
   * UDP port the QUIC listener BINDS, as opposed to the one advertised.
   *
   * ⚠ Two ports, deliberately, because they are two different things and
   * conflating them is how `Alt-Svc` ends up pointing at a dead socket. This is
   * where the process listens (the container port); {@link
   * ListenerConfig.http3Port} is where a CLIENT should connect (the load
   * balancer's). They are equal only when nothing sits in front.
   *
   * Defaults to {@link ListenerConfig.http3Port}, else the TCP listen port —
   * same number, different protocol, which do not collide.
   */
  http3BindPort?: number;

  /**
   * Behind an AWS Network Load Balancer's QUIC (or TCP_QUIC) listener: this
   * target's QUIC server ID — what the AWS Load Balancer Controller injects as
   * `AWS_LBC_QUIC_SERVER_ID` (base64 of 8 bytes), or `0x` + 16 hex as target
   * registration writes it. Every QUIC connection ID then carries it in the
   * 17-byte layout the NLB routes by (docs/HTTP3.md "Behind an AWS NLB").
   * Unset: the QUIC library's own connection IDs, which an NLB cannot route.
   * ⚠ Needs an addon from the same gatecast release: an older one would ignore
   * it silently, so starting refuses instead.
   */
  quicServerId?: string;

  /** The QUIC-LB config rotation (0–6) in each connection ID's first octet. Default 0. */
  quicConfigRotation?: number;

  /**
   * How long a client may keep using the advertisement, in seconds.
   *
   * ⚠ This is a CACHE lifetime, so it is also how long a client keeps trying
   * HTTP/3 after the listener stops serving it. A day is the common default and
   * is fine while H3 is on permanently; shorten it before turning H3 off, or
   * clients keep attempting a dead socket and paying a failed connection on
   * each request until it expires.
   */
  altSvcMaxAge?: number;

  /**
   * Terminate TLS in-process rather than at the load balancer.
   *
   * ⚠ Unlike {@link ListenerConfig.http3} this DOES constrain the engine: it is
   * the TCP socket's own handshake, not a separate listener.
   */
  tlsTermination?: boolean;

  /**
   * Which engine matches routes.
   *
   * Here rather than in `EngineConfig` because routing is what *produces* the
   * route: there is no per-route setting to read at the moment it runs. Unset
   * inherits the listener's engine, so a native listener routes natively
   * without being told twice.
   */
  router?: EngineName;
}

/**
 * The per-stage half — overridable per route.
 *
 * Every key optional, and unset means **stay in the engine the previous stage
 * was in**. That is the whole point: a configuration should have to ask for a
 * crossing, never receive one by default.
 */
export type EngineConfig = Partial<Record<RouteStage, EngineName>>;

/**
 * The server-wide half: the per-stage settings, plus `modules`.
 *
 * `modules: 'js'` runs EVERY module in JavaScript — the router, the codec,
 * topic matching, the pub-sub transport and the forwarder — whatever the
 * native addon offers, while the listeners stay independently switchable: a
 * native TCP listener hands every route to JavaScript, and the QUIC listener
 * still serves HTTP/3. A module's engine comes from configuration, never from
 * the addon merely being present. A stage set to anything but `js` beside it
 * is refused as a contradiction. Unset: each stage as configured.
 */
export type ServerEngineConfig = EngineConfig & {
  modules?: 'js';
};

/** Whether `engine.modules` forces every module to JavaScript. */
export function modulesForcedJs(engine: ServerEngineConfig | undefined): boolean {
  return engine?.modules === 'js';
}

/**
 * Refuse a server-wide setting that contradicts `engine.modules: "js"`: a
 * stage, or `listener.router`, set to anything but `js`. Per-route settings
 * are refused by `planPipeline`, with the same words.
 */
export function assertModulesJs(listener: ListenerConfig | undefined, engine: ServerEngineConfig | undefined): void {
  if (!modulesForcedJs(engine)) return;
  const settings: [string, EngineName | undefined][] = [
    ['router', listener?.router],
    ...(Object.entries(engine ?? {}) as [string, EngineName | undefined][]).filter(([key]) => key !== 'modules'),
  ];
  for (const [stage, value] of settings) {
    if (value !== undefined && value !== 'js') throw new EngineConfigError(modulesJsContradiction(stage, value));
  }
}

function modulesJsContradiction(stage: string, value: string): string {
  return `${stage}: "${value}" contradicts engine.modules: "js", which runs every module in ` +
    'JavaScript — only the listener stays independently switchable. Remove one of the two.';
}

/** Why a stage ended up where it did. */
export type StageReason =
  /** Inherited the previous stage's engine — no crossing. */
  | 'inherited'
  /** Named explicitly by configuration. */
  | 'explicit'
  /** Named explicitly on the route, overriding the server-wide setting. */
  | 'route'
  /** Selected because a requested capability needs it. */
  | 'capability'
  /** The engine it inherited cannot run this stage. */
  | 'unavailable-elsewhere'
  /**
   * `pubsub`: one transport per PROCESS, so it never inherits and no route
   * chooses — the server-wide `engine.pubsub`, JavaScript when unset.
   */
  | 'process-wide'
  /** `engine.modules: 'js'`: every module in JavaScript, whatever the addon offers. */
  | 'modules';

export interface StagePlan {
  stage: PipelineStage;
  engine: EngineName;
  reason: StageReason;
  /** True when this stage runs in a different engine from the one before it. */
  crosses: boolean;
}

export interface PipelinePlan {
  stages: readonly StagePlan[];
  /**
   * How many times a request changes engine.
   *
   * ⚠ The number worth watching. At ~20ns of work per Class A stage against
   * 243ns (WASM) or 1249ns (napi) per crossing, this predicts cost far better
   * than which engines appear in the plan.
   */
  crossings: number;
  warnings: readonly string[];
  /**
   * The pipeline an **HTTP/3** request takes, when HTTP/3 is enabled.
   *
   * ⚠ A SECOND plan, not a variant of the first, because an H3 request enters
   * through a different socket AND a different engine. QUIC is always served
   * natively, so a deployment running `{ engine: 'js', http3: true }` has two
   * entry points with different costs: a TCP request starts in JavaScript and
   * may never leave it, while the same request over H3 starts in Rust and must
   * cross into JavaScript the moment it reaches a JS-only stage — hooks, for
   * one, which are always consumer JavaScript.
   *
   * Reporting one number for both would understate whichever path is dearer.
   * `undefined` when HTTP/3 is off, or when it was asked for and cannot run.
   */
  http3?: PipelinePlan;
}

export class EngineConfigError extends Error {}

/**
 * Which engine the listener must run in, given what was asked of it.
 *
 * Throws only for genuine contradictions — asking for a capability and
 * simultaneously forbidding the only engine that provides it.
 */
export function resolveListenerEngine(config: ListenerConfig = {}): {
  engine: Exclude<EngineName, 'wasm'>;
  reason: StageReason;
} {
  if (config.tlsTermination !== true) {
    return { engine: config.engine ?? 'js', reason: config.engine ? 'explicit' : 'inherited' };
  }

  // ⚠ Asking for in-process TLS while forbidding the only engine that can do
  // it is refused rather than resolved either way: both readings — drop the
  // TLS, or ignore the engine — discard something the author wrote.
  if (config.engine !== undefined && config.engine !== TLS_TERMINATION_ENGINE) {
    throw new EngineConfigError(
      `listener.engine: "${config.engine}" cannot terminate TLS — only ` +
        `"${TLS_TERMINATION_ENGINE}" can. Remove the explicit engine (it will be ` +
        'selected automatically) or drop tlsTermination.',
    );
  }
  return { engine: TLS_TERMINATION_ENGINE, reason: 'capability' };
}

/** Options for planning one route's pipeline. */
export interface PlanOptions {
  /** Server-wide listener settings. */
  listener?: ListenerConfig;
  /** Server-wide per-stage settings (and `modules`). */
  engine?: ServerEngineConfig;
  /** This route's overrides, applied over the server-wide ones. */
  route?: EngineConfig;
  /**
   * Whether this route declares any JavaScript hooks.
   *
   * ⚠ Changes the plan rather than just a warning: a route declaring none skips
   * the `hooks` stage entirely, so a native or WASM pipeline never leaves its
   * engine for it. That is where the gain in a non-JS listener actually comes
   * from, and the crossing count now shows it.
   */
  hasHooks?: boolean;
  /**
   * Whether this route may hold a realtime connection — `RouteHandler.messaging`.
   *
   * ⚠ Default **false**, matching that flag. A plain proxied request never
   * traverses `connections`, `topics` or `pubsub`, so including them would
   * report crossings nobody pays and would fragment a WASM segment with stages
   * that cannot be WASM.
   */
  messaging?: boolean;
  /**
   * Engines that are actually loadable. An engine asked for but absent degrades
   * to `js` with a warning — a missing optional binary must never be the
   * difference between a proxy that serves traffic and one that does not.
   */
  available?: readonly EngineName[];
  /**
   * Which engines each stage actually has an implementation for.
   *
   * ⚠ Defaults to [`STAGE_ENGINES`] — what is possible in principle — so the
   * planner's LOGIC stays testable across configurations that will be valid
   * once more is written. Production passes [`STAGE_IMPLEMENTED`], and must:
   * without it, stickiness inherits `native` into stages that have no native
   * implementation, and the plan reports engines that do not exist. That was
   * not hypothetical — `ENGINE_TOPICS=native` alone produced a plan claiming
   * `pubsub=native forwarder=native`, neither of which is built.
   */
  implemented?: Readonly<Record<PipelineStage, readonly EngineName[]>>;
}

/**
 * Build the plan for one route.
 *
 * The algorithm is deliberately boring: walk the stages in order, and for each
 * one take the first of — the route's setting, the server's setting, the engine
 * we are already in, or any engine that can run it at all.
 */
export function planPipeline(options: PlanOptions = {}): PipelinePlan {
  const warnings: string[] = [];
  const available = options.available ?? ['js'];

  // ⚠ Validated BEFORE planning, and for EVERY named stage — including ones
  // this particular route never traverses. A setting is well-formed or it is
  // not; whether it is reachable from one route is a different question, and
  // deciding validity per route would mean `connections: 'wasm'` passing on
  // every HTTP route and failing the day somebody sets `messaging: true`.
  assertStagesRunnable(options.engine);
  assertStagesRunnable(options.route);

  const degrade = (engine: EngineName, stage: PipelineStage): EngineName => {
    if (available.includes(engine)) return engine;
    warnings.push(
      `${stage}: asked for "${engine}", which is not loadable here — running on "js". ` +
        (engine === 'wasm'
          ? 'Build the WASM modules, or set it to "js" to silence this.'
          : 'Install @gatecast/native, or set it to "js" to silence this.'),
    );
    return 'js';
  };

  const implemented = options.implemented ?? STAGE_ENGINES;
  const modulesJs = modulesForcedJs(options.engine);

  // ⚠ HTTP/3 is checked SEPARATELY from the stage degrade below, because it is
  // no longer a property of any stage — it is a second listener on a UDP
  // socket. Without the native addon there is no QUIC implementation to run it,
  // and nothing else about the server looks different: the TCP listener starts
  // normally, the config still says `http3: true`, and the only symptom is that
  // no client ever negotiates h3. A silent loss here is a capability that is
  // configured, possibly advertised, and dead.
  if (options.listener?.http3 === true && !available.includes('native')) {
    warnings.push(
      'listener.http3: HTTP/3 needs the native QUIC listener, which is not loadable here — '
        + 'serving HTTP/1.1 and HTTP/2 over TCP only. There is no JavaScript QUIC '
        + 'implementation, so this capability is LOST rather than degraded. Install '
        + '@gatecast/native, or drop `http3` to silence this.',
    );
  }

  const listener = resolveListenerEngine(options.listener);
  const stages: StagePlan[] = [];
  let current: EngineName = degrade(listener.engine, 'listener');
  stages.push({ stage: 'listener', engine: current, reason: listener.reason, crosses: false });

  for (const stage of PIPELINE_STAGES.slice(1)) {
    // A route with no hooks never enters the hooks stage, so it never leaves
    // its engine for one.
    if (stage === 'hooks' && options.hasHooks !== true) continue;
    // ...and a non-messaging route never touches the connection stages at all.
    if (
      options.messaging !== true &&
      (MESSAGING_STAGES as readonly string[]).includes(stage)
    ) {
      continue;
    }

    const explicit =
      stage === 'router'
        ? options.listener?.router
        : (options.route?.[stage as RouteStage] ?? options.engine?.[stage as RouteStage]);
    const fromRoute =
      stage !== 'router' && options.route?.[stage as RouteStage] !== undefined;

    const capable = STAGE_ENGINES[stage];
    // What this stage can be given what exists — narrower than `capable`
    // whenever an implementation is still missing.
    const usable = implemented[stage].filter((name) => capable.includes(name));
    let engine: EngineName;
    let reason: StageReason;

    if (modulesJs) {
      // ⚠ Every module in JavaScript: the listener (above) is the only stage
      // left to choose. A stage asking for another engine contradicts the
      // setting, and silently overriding either would discard what was written.
      if (explicit !== undefined && explicit !== 'js') {
        throw new EngineConfigError(modulesJsContradiction(stage, explicit));
      }
      engine = 'js';
      reason = 'modules';
      stages.push({ stage, engine, reason, crosses: stage !== 'pubsub' && engine !== current });
      if (stage !== 'pubsub') current = engine;
      continue;
    }

    if (stage === 'pubsub') {
      // ⚠ One transport per process (`pubsub/registry.ts`): a per-route engine
      // here could only be reported, never run, so it is refused — unless it
      // says what the server already does.
      const serverWide = options.engine?.pubsub ?? 'js';
      if (options.route?.pubsub !== undefined && options.route.pubsub !== serverWide) {
        throw new EngineConfigError(
          `pubsub: one transport serves the whole process — set engine.pubsub server-wide; ` +
            `a route cannot run "${options.route.pubsub}" while the server runs "${serverWide}".`,
        );
      }
      engine = usable.includes(serverWide) ? degrade(serverWide, stage) : 'js';
      reason = options.engine?.pubsub !== undefined ? 'explicit' : 'process-wide';
      // The transport works OFF the request path (after local fan-out), so it
      // is no crossing, and the stages after it keep the request's engine.
      stages.push({ stage, engine, reason, crosses: false });
      continue;
    } else if (explicit !== undefined) {
      // Route/engine stages were checked above; this catches `listener.router`,
      // which is not part of `EngineConfig`.
      if (!capable.includes(explicit)) {
        throw new EngineConfigError(
          `${stage}: "${explicit}" cannot run this stage — it supports ` +
            `${capable.map((e) => `"${e}"`).join(', ')}.`,
        );
      }
      engine = degrade(explicit, stage);
      reason = fromRoute ? 'route' : 'explicit';
    } else if (usable.includes(current)) {
      // ⚠ The stickiness rule: no setting, no crossing.
      engine = current;
      reason = 'inherited';
    } else {
      // ⚠ The engine we are in cannot do this — either structurally, or because
      // nobody has written it yet. Cross to one that can, preferring JavaScript
      // because it is always present. Inheriting regardless would report an
      // engine this stage does not run on.
      engine = usable.includes('js') ? 'js' : degrade(usable[0] ?? 'js', stage);
      reason = 'unavailable-elsewhere';
    }

    stages.push({ stage, engine, reason, crosses: engine !== current });
    current = engine;
  }

  const crossings = stages.filter((s) => s.crosses).length;

  // ⚠ The H3 path, planned SEPARATELY and only when it can actually run.
  //
  // An H3 request never touches the TCP listener, so it does not inherit its
  // engine: it starts native because QUIC is native, and then follows the very
  // same per-stage rules. That is the whole reason this is a second call rather
  // than a flag — the stickiness rule ("no setting, no crossing") produces a
  // different answer from a different starting engine, and hand-adjusting the
  // first plan would have to re-derive it anyway.
  //
  // `http3: false` on the recursive call is what terminates it.
  const http3 = options.listener?.http3 === true && available.includes('native')
    ? planPipeline({
      ...options,
      listener: { ...options.listener, engine: 'native', http3: false },
    })
    : undefined;

  return { stages, crossings, warnings, ...(http3 ? { http3 } : {}) };
}

/**
 * Reject a stage setting no engine could honour.
 *
 * Separate from planning so it runs against the configuration itself rather
 * than against one route's path through it.
 */
export function assertStagesRunnable(config: ServerEngineConfig | undefined): void {
  if (!config) return;
  for (const [stage, engine] of Object.entries(config) as [RouteStage | 'modules', EngineName][]) {
    if (engine === undefined) continue;
    if (stage === 'modules') {
      if (engine !== 'js') throw new EngineConfigError(`engine.modules: "${engine}" — the only value is "js" (unset: each stage as configured).`);
      continue;
    }
    const capable = STAGE_ENGINES[stage];
    if (!capable.includes(engine)) {
      throw new EngineConfigError(
        `${stage}: "${engine}" cannot run this stage — it supports ` +
          `${capable.map((e) => `"${e}"`).join(', ')}. ` +
          (engine === 'wasm'
            ? 'WASM has no sockets or timers, so it cannot own I/O.'
            : 'Hooks are JavaScript supplied by the consuming application.'),
      );
    }
  }
}

/**
 * Reject a stage setting that nothing has been built to honour.
 *
 * ⚠ Deliberately separate from [`assertStagesRunnable`], and called by
 * `startServer` rather than by `planPipeline`. The two refuse different kinds
 * of thing:
 *
 * - `assertStagesRunnable` rejects what can **never** work — WASM owning a
 *   socket. A design fact, true regardless of how much gets written.
 * - This rejects what is **not written yet**. A fact about today, which is why
 *   planning does not enforce it: the planner's logic must stay testable across
 *   the whole configuration space it will eventually serve, and a planner that
 *   refused tomorrow's valid configurations could not be tested against them.
 *
 * Refusing at startup rather than ignoring silently is the same rule
 * `resolveEngine` applies to `hooks: 'native'`: an operator who sets something
 * unimplemented must find out at boot, not by measuring no change and
 * concluding the native path is worthless.
 */
export function assertStagesImplemented(config: ServerEngineConfig | undefined): void {
  if (!config) return;
  const implemented = Object.entries(STAGE_IMPLEMENTED)
    .filter(([, engines]) => engines.length > 1)
    .map(([name]) => name)
    .join(', ');

  for (const [stage, engine] of Object.entries(config) as [RouteStage | 'modules', EngineName][]) {
    if (engine === undefined || stage === 'modules') continue;
    const built = STAGE_IMPLEMENTED[stage];
    if (!built.includes(engine)) {
      throw new EngineConfigError(
        `${stage}: "${engine}" is not implemented yet — this stage runs on ` +
          `${built.map((e) => `"${e}"`).join(', ')}. Refused rather than ` +
          'ignored, so a setting never reports an engine it is not running. ' +
          `Stages with a non-JavaScript implementation today: ${implemented}.`,
      );
    }
  }
}

/** Render a plan for the startup summary. */
export function describePipelinePlan(plan: PipelinePlan, label = 'pipeline'): string[] {
  const lines = [`  ${label} (${plan.crossings} boundary crossing(s) per request):`];
  for (const stage of plan.stages) {
    const marker = stage.crosses ? '→' : ' ';
    const note = stage.reason === 'inherited' ? '' : `  (${stage.reason})`;
    lines.push(`    ${marker} ${stage.stage.padEnd(12)} ${stage.engine}${note}`);
  }

  // ⚠ Printed only when it DIFFERS. With a native TCP listener both paths are
  // identical, and a second identical block in the summary teaches the reader
  // that this section is noise. When it differs it is the most surprising thing
  // on the page — the same route costing more over one protocol than the other.
  if (plan.http3 !== undefined && plan.http3.crossings !== plan.crossings) {
    lines.push(
      `    ⚠ over HTTP/3 this route costs ${plan.http3.crossings} crossing(s), not `
        + `${plan.crossings} — QUIC is served natively, so the request enters in Rust `
        + 'and crosses at the first JavaScript-only stage:',
    );
    for (const stage of plan.http3.stages) {
      if (!stage.crosses) continue;
      lines.push(`      → ${stage.stage.padEnd(12)} ${stage.engine}`);
    }
  }
  return lines;
}

// ── Handing the plan to the runtime ───────────────────────────────────

/** One route's identity for planning. */
export interface PlannedRoute {
  name: string;
  hasHooks: boolean;
  messaging: boolean;
  engine?: EngineConfig;
}

/**
 * Plan every route and render the startup summary.
 *
 * ⚠ Reports the CROSSING COUNT per route, which is the number that predicts
 * cost: ~20ns of work per Class A stage against 243ns (WASM) or 1249ns (napi)
 * per crossing. A configuration that looks fast because it says "native"
 * everywhere can still be slower than plain JavaScript if it crosses four times
 * to get there, and this is where that becomes visible — at startup, rather
 * than in a latency graph a week later.
 */
/** One route's resolved pipeline, as data rather than a log line. */
export interface RoutePlan {
  /** The route's stable name — the same one that appears in metrics. */
  name: string;
  /** Boundary crossings per request on the TCP path. */
  crossings: number;
  /** Every stage this route traverses, and what runs it. */
  stages: readonly StagePlan[];
  /** Crossings over HTTP/3, when that path differs — see `PipelinePlan.http3`. */
  http3Crossings?: number;
}

export interface RoutePlanOptions {
  listener?: ListenerConfig;
  engine?: ServerEngineConfig;
  available?: readonly EngineName[];
  implemented?: Readonly<Record<PipelineStage, readonly EngineName[]>>;
}

/**
 * The per-route plans, as structured data.
 *
 * ⚠ Split out of `describeRoutePipelines`, which computed exactly this and then
 * threw it away in favour of strings. The consequence was that a host
 * application could see THAT a route served a request and not what its pipeline
 * was — so "which routes are paying a crossing" was answerable only by reading
 * the startup log, by eye, on one pod. It is a metric, and a metric needs data.
 */
export function planRoutePipelines(
  routes: readonly PlannedRoute[],
  options: RoutePlanOptions,
): RoutePlan[] {
  return routes.map((route) => {
    const plan = planPipeline({
      listener: options.listener,
      engine: options.engine,
      route: route.engine,
      hasHooks: route.hasHooks,
      messaging: route.messaging,
      available: options.available,
      implemented: options.implemented,
    });
    return {
      name: route.name,
      crossings: plan.crossings,
      stages: plan.stages,
      // ⚠ Reported only when it DIFFERS. Emitting it always would put a second
      // number beside every route that means nothing for most of them, and a
      // dashboard cannot tell "same as TCP" from "nobody measured it".
      ...(plan.http3 !== undefined && plan.http3.crossings !== plan.crossings
        ? { http3Crossings: plan.http3.crossings }
        : {}),
    };
  });
}

export function describeRoutePipelines(
  routes: readonly PlannedRoute[],
  options: RoutePlanOptions,
): string[] {
  if (routes.length === 0) return [];

  const plans = planRoutePipelines(routes, options).map((plan) => ({
    route: { name: plan.name },
    plan,
  }));

  // Nothing to say when everything is JavaScript and nothing crosses — which is
  // the default, and a line saying so on every boot is noise.
  const interesting = plans.some(
    ({ plan }) => plan.crossings > 0 || plan.stages.some((s) => s.engine !== 'js'),
  );
  // ...except under `engine.modules: "js"`, which is said even then: it is
  // the one setting whose point is what does NOT run natively.
  const modulesJs = modulesForcedJs(options.engine);
  if (!interesting && !modulesJs) return [];

  const lines = ['  pipeline per route:'];
  if (modulesJs) {
    lines.push('    engine.modules: js — every module runs in JavaScript; the listener stays as configured');
  }
  for (const { route, plan } of plans) {
    const engines = plan.stages
      .map((stage) => `${stage.stage}=${stage.engine}`)
      .join(' ');
    lines.push(`    ${route.name.padEnd(14)} ${plan.crossings} crossing(s)`);
    lines.push(`    ${''.padEnd(14)} ${engines}`);
  }
  return lines;
}

/**
 * Collapse the two current configs into the single legacy shape
 * `resolveEngine` still consumes.
 *
 * ⚠ What dispatches on this: `router` and `topics` (process-wide), and
 * `listener` (reported). `codec` and `forwarder` are carried as the
 * server-wide inputs, but each route runs what ITS plan resolved (server.ts,
 * `forwarderFor`). `hooks`, `connections` and `pubsub` are `js` because that is
 * what they run, not because anybody chose it.
 *
 * ⚠ Stickiness is applied HERE rather than inherited from the legacy `default`.
 * The old `default` filled every unset stage, which under the current model
 * would make every stage explicit and therefore every boundary a crossing.
 * `topics` unset inherits the listener's engine; it does not fall back to `js`.
 */
export function toRuntimeEngine(
  listener: ListenerConfig | undefined,
  engine: ServerEngineConfig | undefined,
): RuntimeEngineConfig {
  // ⚠ The ONLY narrowing left: `wasm` is a plannable engine but not a
  // dispatchable one, so it becomes `js` here. It was previously buried in a
  // pair of `widen`/`narrow` helpers either side of a "legacy" type that was
  // never published — compatibility with a shape no release ever had. What
  // remains is the one real difference between planning and running.
  const dispatchable = (name: EngineName | undefined): RuntimeEngineName | undefined =>
    name === undefined ? undefined : name === 'native' ? 'native' : 'js';

  const listenerEngine = resolveListenerEngine(listener).engine;
  if (modulesForcedJs(engine)) {
    // Every module in JavaScript; only the listener keeps its engine. Checked
    // here too, not only in `planPipeline`, so a contradiction fails before
    // anything binds.
    assertModulesJs(listener, engine);
    return {
      default: 'js', listener: dispatchable(listenerEngine) ?? 'js', router: 'js', hooks: 'js',
      topics: 'js', codec: 'js', connections: 'js', pubsub: 'js', forwarder: 'js',
    };
  }
  const routerEngine = listener?.router ?? listenerEngine;
  // Unset inherits, matching `planPipeline`.
  const topicsEngine = engine?.topics ?? routerEngine;

  return {
    default: 'js',
    listener: dispatchable(listenerEngine) ?? 'js',
    router: dispatchable(routerEngine) ?? 'js',
    hooks: 'js',
    topics: dispatchable(topicsEngine) ?? 'js',
    // Explicit only, as `forwarder`: the route's plan decides (server.ts).
    codec: dispatchable(engine?.codec) ?? 'js',
    // Nothing dispatches on these; reporting anything else would be a claim.
    connections: 'js',
    // Explicit only, and process-wide (`planPipeline`): the transport engine.
    pubsub: dispatchable(engine?.pubsub) ?? 'js',
    // ⚠ Explicit only. The runtime's PER-ROUTE forwarder choice comes from the
    // route's plan (`forwarderFor`), so this is the server-wide input to that
    // plan, and the two cannot disagree. It used to be a hardcoded `'js'`,
    // which meant `engine: { forwarder: 'native' }` reached the summary and
    // never the runtime — the exact "setting that lies" this file refuses.
    forwarder: dispatchable(engine?.forwarder) ?? 'js',
  };
}

/** The engine a plan resolved for one stage. */
export function stageEngineOf(plan: Pick<PipelinePlan, 'stages'>, stage: PipelineStage): EngineName {
  return plan.stages.find((s) => s.stage === stage)?.engine ?? 'js';
}

/**
 * Choose the forwarder for a route FROM ITS PLAN — the same plan the startup
 * summary prints, so what the operator read is what the request does.
 *
 * ⚠ This is the convergence: before it, the summary came from `planPipeline`
 * and the runtime read `activeEngine()`, two resolutions of the same config
 * that could — and did — disagree. Now there is one, and the runtime is a
 * lookup into it. A route the planner never saw (the fall-through, which has
 * no handler) takes the server-wide plan.
 */
export function forwarderFor<T>(
  routePlans: readonly Pick<RoutePlan, 'name' | 'stages'>[],
  defaultPlan: Pick<PipelinePlan, 'stages'>,
  native: T | undefined,
): (route: { name?: string }) => T | undefined {
  const byName = new Map(routePlans.map((plan) => [plan.name, stageEngineOf(plan, 'forwarder')]));
  const fallback = stageEngineOf(defaultPlan, 'forwarder');
  return (route) => {
    const engine = (route.name !== undefined ? byName.get(route.name) : undefined) ?? fallback;
    return engine === 'native' ? native : undefined;
  };
}
