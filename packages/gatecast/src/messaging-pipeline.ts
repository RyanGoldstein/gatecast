/**
 * The messaging control plane as modules (docs/MODULES.md "Messaging
 * modules"): a route's realtime features — the gateway's own frames, the peer
 * mesh, topic leadership, topic state, presence and frames by reference — are
 * modules in a per-route array, COMPILED once (at startup, again on
 * reconfigure) like the HTTP array, and run for each client frame, join,
 * leave and connection. ⇄ Rust `gatecast_proxy::control::messaging`.
 *
 * ```text
 * frames · mesh · leadership · state · presence · byReference
 * ```
 *
 * The order is a contract, in both runtimes. A module is in a route's array
 * only when the route uses its feature. `frames` is on every messaging route;
 * `byReference` when the route sets `messaging.byReference`; the others when
 * the gateway has them configured (their rules are one policy for the
 * gateway, whichever route holds them, so they apply on every messaging
 * route: docs/LEADERSHIP.md, docs/PRESENCE.md, docs/PEER-MESH.md).
 *
 * Phases, each run over the modules that have it, in the array's order:
 *
 * - `action`: a client frame whose `action` a module claims (the claims are
 *   compiled into a table, so a frame reaches only the modules claiming its
 *   action). The first module that answers wins; a module that passes leaves
 *   the frame to the next, and then to the publish.
 * - `subscribe`: a join, after the subscription and the resume, before
 *   anything is sent to the joiner.
 * - `subscribed`: after what the joiner is sent, before its reply.
 * - `unsubscribe`: after the subscription is gone.
 * - `connect`: once per connection, as it opens: a module may wrap what the
 *   connection sends.
 *
 * The context is plain data ({@link MessagingContext}); the host is reached
 * through its handle ({@link MessagingHandle}), which is engine-local and never
 * marshalled — the shape a WIT interface maps onto later (docs/MODULES.md).
 */
import type { Attributes } from '@opentelemetry/api';
import type { TopicAuthDecision } from './hooks.js';
import type { ConnectionEntry } from './connections.js';
import type { ResolvedRoute } from './proxy.js';
import type { Engine, ModuleHost } from './module.js';
import type { TopicState, WireLeader } from './leadership-rules.js';
import type { PubSubResponse } from './pubsub-handler.js';
import { getInstruments, pipelineMetricsEnabled } from './telemetry.js';
import { getLeadership, type Leadership } from './leadership.js';
import { getPresence, type Presence } from './presence.js';
import { peerMeshConfig } from './peer-mesh.js';
import {
  byReferenceModule, framesModule, leadershipModule, meshModule, presenceModule, stateModule,
} from './messaging-modules.js';

/** The messaging modules, in their contract order. ⇄ Rust `MESSAGING_MODULE_ORDER`. */
export const MESSAGING_MODULE_ORDER = ['frames', 'mesh', 'leadership', 'state', 'presence', 'byReference'] as const;
export type MessagingModuleName = (typeof MESSAGING_MODULE_ORDER)[number];

/** The phases, as `proxy.pipeline.module.duration`'s `phase`. ⇄ Rust `MessagingPhase`. */
export const MESSAGING_PHASES = ['action', 'subscribe', 'subscribed', 'unsubscribe', 'connect'] as const;
export type MessagingPhase = (typeof MESSAGING_PHASES)[number];

/** A join in progress: what the joiner will be sent and told. Plain data. */
export interface MessagingJoin {
  /** The subscribe carried a resume (`since`). */
  readonly resumeGiven: boolean;
  /** The reply's `data` so far: `{ replayed, gap?, at? }`, or undefined for none. */
  resumed?: { replayed?: number; gap?: true; at?: number };
  /** The frames sent before the reply, in order. */
  frames: string[];
  /** Replay ids the joiner already has (what it resumed after, what a state covers). */
  covered: string[];
  /** Who leads the topic, for the reply (`leadership`); undefined on a topic nobody leads. */
  leader?: WireLeader | null;
  /** The state the joiner was sent (`state`): `null` for none yet; undefined when it was sent none. */
  stateSent?: TopicState | null;
}

/**
 * The host, for one frame or join: engine-local, never marshalled. A module
 * reaches the connection, the route and the route's decisions only through it.
 */
export interface MessagingHandle {
  /** The connection the frame or join is for. */
  readonly entry: ConnectionEntry;
  /** The route the connection was opened on. */
  readonly route: ResolvedRoute;
  /** The route's decision on the connection publishing on the topic now (cached as any decision). */
  decidePublish(message?: Record<string, unknown>): Promise<TopicAuthDecision>;
}

/** What a messaging module is handed: plain data, and the handle. */
export interface MessagingContext {
  readonly topic: string;
  readonly connectionId: string;
  /** The client frame's `action` (`action` phase). */
  readonly action?: string;
  /** The client frame's `_ref`. */
  readonly ref?: string;
  /** The client frame, parsed (`action` phase). */
  readonly frame?: Record<string, unknown>;
  /** The join (`subscribe`, `subscribed` phases). */
  readonly join?: MessagingJoin;
  readonly handle: MessagingHandle;
}

/** What the `connect` phase is handed: the connection, and what it sends through. */
export interface ConnectContext {
  readonly entry: ConnectionEntry;
  /** Where the connection's kept frames are fetched (docs/BY-REFERENCE.md). */
  readonly messageUrl: string;
  /** What the connection sends through; a module may replace it with a wrapper. */
  push: (data: string) => void;
}

/**
 * One messaging module: a value compiled from configuration, reaching a frame
 * only through its context. ⇄ Rust `MessagingModule`.
 */
export interface MessagingModule {
  readonly name: MessagingModuleName;
  readonly engine: Engine;
  readonly host: ModuleHost;
  /** The client actions it may answer (`action` phase). */
  readonly claims?: readonly string[];
  /** Whether a join of `topic` must hold live messages while its module work is prepared. */
  holds?(topic: string): boolean;
  /** Answer a claimed action, or pass (undefined). */
  action?(ctx: MessagingContext): Promise<PubSubResponse | undefined> | PubSubResponse | undefined;
  subscribe?(ctx: MessagingContext): Promise<void> | void;
  subscribed?(ctx: MessagingContext): Promise<void> | void;
  unsubscribe?(ctx: MessagingContext): Promise<void> | void;
  connect?(ctx: ConnectContext): void;
}

/** What the gateway has configured, as a route's array is compiled from it. */
export interface MessagingFeatures {
  readonly leadership?: Leadership;
  readonly presence?: Presence;
  readonly mesh: boolean;
}

/** The gateway's messaging features now. */
export function messagingFeatures(): MessagingFeatures {
  return { leadership: getLeadership(), presence: getPresence(), mesh: peerMeshConfig() !== undefined };
}

type Step = { module: MessagingModule; attributes: Attributes };

/**
 * A route's compiled messaging array. Phases run in the array's order; each
 * records `proxy.pipeline.module.duration` with the phase's name when timed.
 * No crossings: every messaging module is built in and runs in the engine
 * serving the connection (docs/MODULES.md "The WIT interface, later").
 */
export class MessagingPipeline {
  private readonly timed: boolean;
  private readonly claims = new Map<string, Step[]>();
  private readonly phases: Record<Exclude<MessagingPhase, 'action'>, Step[]>;
  private readonly holders: readonly MessagingModule[];

  constructor(
    readonly route: string,
    readonly modules: readonly MessagingModule[],
    options: { metrics?: boolean } = {},
  ) {
    this.timed = options.metrics ?? pipelineMetricsEnabled();
    const step = (module: MessagingModule, phase: MessagingPhase): Step => ({
      module,
      attributes: Object.freeze({ route, module: module.name, phase, engine: module.engine }),
    });
    for (const module of modules) {
      for (const action of module.claims ?? []) {
        const list = this.claims.get(action) ?? [];
        list.push(step(module, 'action'));
        this.claims.set(action, list);
      }
    }
    const having = (phase: Exclude<MessagingPhase, 'action'>) => modules.filter((module) => module[phase] !== undefined).map((module) => step(module, phase));
    this.phases = { subscribe: having('subscribe'), subscribed: having('subscribed'), unsubscribe: having('unsubscribe'), connect: having('connect') };
    this.holders = modules.filter((module) => module.holds !== undefined);
  }

  /** The module names, in order. */
  names(): MessagingModuleName[] {
    return this.modules.map((module) => module.name);
  }

  /** Each module, in order: the actions it claims and its other phases (fixture `messaging-modules.json`). */
  describe(): { name: MessagingModuleName; claims: string[]; phases: MessagingPhase[] }[] {
    return this.modules.map((module) => ({
      name: module.name,
      claims: [...(module.claims ?? [])],
      phases: MESSAGING_PHASES.filter((phase) => phase !== 'action' && module[phase] !== undefined),
    }));
  }

  /** Whether any module claims `action`. */
  claimed(action: string): boolean {
    return this.claims.has(action);
  }

  /** Whether a join of `topic` holds live messages for a module (topic state). */
  holds(topic: string): boolean {
    return this.holders.some((module) => module.holds!(topic));
  }

  /** The `action` phase: the first claiming module's answer, or undefined (a publish). */
  async action(ctx: MessagingContext): Promise<PubSubResponse | undefined> {
    const steps = ctx.action === undefined ? undefined : this.claims.get(ctx.action);
    if (steps === undefined) return undefined;
    for (const { module, attributes } of steps) {
      const answer = await this.timedCall(attributes, () => module.action!(ctx));
      if (answer !== undefined) return answer;
    }
    return undefined;
  }

  subscribe(ctx: MessagingContext): Promise<void> {
    return this.run('subscribe', ctx);
  }

  subscribed(ctx: MessagingContext): Promise<void> {
    return this.run('subscribed', ctx);
  }

  unsubscribe(ctx: MessagingContext): Promise<void> {
    return this.run('unsubscribe', ctx);
  }

  /** The `connect` phase: what the connection sends through, wrapped by the modules that wrap it. */
  connect(entry: ConnectionEntry, push: (data: string) => void, messageUrl: string): (data: string) => void {
    const ctx: ConnectContext = { entry, messageUrl, push };
    for (const { module, attributes } of this.phases.connect) {
      const started = this.timed ? performance.now() : 0;
      module.connect!(ctx);
      if (this.timed) getInstruments().moduleDuration.record(performance.now() - started, attributes);
    }
    return ctx.push;
  }

  private async run(phase: 'subscribe' | 'subscribed' | 'unsubscribe', ctx: MessagingContext): Promise<void> {
    for (const { module, attributes } of this.phases[phase]) {
      await this.timedCall(attributes, () => module[phase]!(ctx));
    }
  }

  private async timedCall<T>(attributes: Attributes, call: () => Promise<T> | T): Promise<T> {
    if (!this.timed) return call();
    const started = performance.now();
    try {
      return await call();
    } finally {
      getInstruments().moduleDuration.record(performance.now() - started, attributes);
    }
  }
}

/** Which features a route uses, as data: what its messaging array is planned from. */
export interface MessagingPlanInput {
  mesh: boolean;
  leadership: boolean;
  /** A leadership rule keeps a topic state. */
  state: boolean;
  presence: boolean;
  byReference: boolean;
}

/**
 * The modules a route's array holds, in the contract order: `frames` always;
 * each other only when the route uses its feature (`state` only with
 * `leadership`). ⇄ Rust `messaging_module_plan`; fixture `messaging-modules.json`.
 */
export function messagingModulePlan(input: MessagingPlanInput): MessagingModuleName[] {
  const uses: Record<MessagingModuleName, boolean> = {
    frames: true,
    mesh: input.mesh,
    leadership: input.leadership,
    state: input.leadership && input.state,
    presence: input.presence,
    byReference: input.byReference,
  };
  return MESSAGING_MODULE_ORDER.filter((name) => uses[name]);
}

/** Compile a route's messaging array from the gateway's features. ⇄ Rust `compile_messaging`. */
export function compileMessagingPipeline(route: ResolvedRoute, features: MessagingFeatures = messagingFeatures(), options: { metrics?: boolean } = {}): MessagingPipeline {
  const { leadership, presence } = features;
  const plan = messagingModulePlan({
    mesh: features.mesh,
    leadership: leadership !== undefined,
    state: leadership?.hasState() === true,
    presence: presence !== undefined,
    byReference: route.byReference !== undefined,
  });
  const build: Record<MessagingModuleName, () => MessagingModule> = {
    frames: () => framesModule(features.mesh),
    mesh: () => meshModule(),
    leadership: () => leadershipModule(leadership!),
    state: () => stateModule(leadership!),
    presence: () => presenceModule(presence!),
    byReference: () => byReferenceModule(route.byReference!),
  };
  return new MessagingPipeline(route.name ?? 'route', plan.map((name) => build[name]()), options);
}

interface Compiled {
  pipeline: MessagingPipeline;
  features: MessagingFeatures;
}

function sameFeatures(a: MessagingFeatures, b: MessagingFeatures): boolean {
  return a.leadership === b.leadership && a.presence === b.presence && a.mesh === b.mesh;
}

/**
 * Every messaging route's compiled array. Compiled at startup and on
 * reconfigure (`compile`); a route not compiled yet (a handler used on its
 * own), or whose gateway features changed since (a server stopped, another
 * started), is compiled on first use.
 */
export class MessagingPipelineTable {
  private compiled = new WeakMap<ResolvedRoute, Compiled>();

  /** The compiled array for a route. */
  for(route: ResolvedRoute): MessagingPipeline {
    const features = messagingFeatures();
    const found = this.compiled.get(route);
    if (found !== undefined && sameFeatures(found.features, features)) return found.pipeline;
    const pipeline = compileMessagingPipeline(route, features);
    this.compiled.set(route, { pipeline, features });
    return pipeline;
  }

  /** Compile every messaging route given, now, and swap the table in one assignment. */
  compile(routes: readonly ResolvedRoute[]): MessagingPipeline[] {
    const features = messagingFeatures();
    const table = new WeakMap<ResolvedRoute, Compiled>();
    const pipelines: MessagingPipeline[] = [];
    for (const route of routes) {
      if (!route.messaging) continue;
      const compiled = table.get(route) ?? { pipeline: compileMessagingPipeline(route, features), features };
      table.set(route, compiled);
      pipelines.push(compiled.pipeline);
    }
    this.compiled = table;
    return pipelines;
  }
}

/** The process's table: the features it compiles from are the process's too. */
export const messagingPipelines = new MessagingPipelineTable();
