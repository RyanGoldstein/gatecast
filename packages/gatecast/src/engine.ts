import { readEnv } from './env.js';
import { HookMask, hookMaskOf, describeHookMask } from './hooks.js';
import type { RouteHandler } from './hooks.js';

/**
 * Which implementation runs a pipeline stage.
 *
 * `native` selects the optional native addon (`@gatecast/native`).
 * It is never required: a stage asking for `native` on a host with no addon
 * degrades to `js` with one startup warning, because a missing optional binary
 * must not be the difference between a proxy that serves traffic and one that
 * does not.
 */
/**
 * Which implementation runs a stage AT RUNTIME.
 *
 * ⚠ Two values, not three, and the same spellings the configuration uses. It
 * was `'js' | 'rust'` while `pipeline-plan.ts` said `'js' | 'wasm' | 'native'`
 * and `module.ts` said `'ts' | 'wasm' | 'native'` — three vocabularies for one
 * idea, with a translation layer between them that silently mapped `wasm` to
 * `js`.
 *
 * `wasm` is absent DELIBERATELY rather than by omission: this type says what
 * can actually be dispatched, and there is no WASM implementation wired (see
 * `gatecast-wasm`, which measured slower than V8 and is not in `STAGE_IMPLEMENTED`).
 * A third value here would be a setting that reports an engine it is not
 * running — the planner refuses `wasm` before it ever reaches this.
 */
export type EngineName = 'js' | 'native';

/**
 * The stages that can be switched independently.
 *
 * They fall into two classes that behave very differently, and the distinction
 * is the whole reason this is a per-stage setting rather than one global switch:
 *
 * **Class A — pure functions over buffers.** `router` matching, `codec`,
 * `topics`. The native call is synchronous, nothing crosses the event loop, and
 * switching one is a drop-in change under any listener.
 *
 * **Class B — owns sockets, timers or state.** `listener`, `connections`,
 * `forwarder`, `pubsub`. These behave more like modes than flags: a Rust
 * listener serving JS hooks has to cross the FFI boundary per request, which is
 * only worth it because `HookMask` lets unhooked routes skip the crossing
 * entirely (see `hooks.ts`).
 */
export const ENGINE_STAGES = [
  'listener',
  'router',
  'hooks',
  'codec',
  'connections',
  'topics',
  'pubsub',
  'forwarder',
] as const;

export type EngineStage = (typeof ENGINE_STAGES)[number];

/** Stages that are pure functions — safe to mix freely under any listener. */
export const CLASS_A_STAGES: readonly EngineStage[] = ['router', 'codec', 'topics'];

/** Stages that own I/O or process-wide state. */
export const CLASS_B_STAGES: readonly EngineStage[] = [
  'listener',
  'connections',
  'pubsub',
  'forwarder',
];

/**
 * Per-stage engine selection. Every key is optional; anything unset falls back
 * to `default`, and `default` itself falls back to `js`.
 *
 * Defaulting to `js` throughout is deliberate: adding this option to a running
 * deployment changes nothing until a stage is named.
 */
export interface EngineConfig {
  default?: EngineName;
  listener?: EngineName;
  router?: EngineName;
  hooks?: EngineName;
  codec?: EngineName;
  connections?: EngineName;
  topics?: EngineName;
  pubsub?: EngineName;
  forwarder?: EngineName;
}

export type ResolvedEngine = Readonly<Record<EngineStage, EngineName>>;

export interface EngineResolution {
  /** Every stage, resolved to a concrete engine. */
  engine: ResolvedEngine;
  /** Stages that asked for `rust` and were downgraded because no addon loaded. */
  degraded: readonly EngineStage[];
  /** Non-fatal notes for the startup log. */
  warnings: readonly string[];
  /** True when any stage actually resolved to `rust`. */
  usesNative: boolean;
}

export interface ResolveEngineOptions {
  /**
   * Whether the native addon is loadable. Injected rather than probed here so
   * the resolver stays a pure function and tests can exercise both worlds.
   */
  nativeAvailable?: boolean;
}

// ⚠ `engineFromEnvironment()` was removed rather than finished. It read the
// SAME `ENGINE_*` variables the host application reads, but accepted only "js" and "native",
// while the host application accepts "js", "wasm" and "native" — so `ENGINE_TOPICS=native`
// was valid to one reader and an error to the other. Nothing called it; its own
// comment proposed wiring it later as `engine: engineFromEnvironment() ?? ENGINE`,
// which would have introduced that disagreement into the startup path.
//
// It also contradicted the 3.0.0 rule that the LIBRARY reads no environment:
// the host application turns an environment into typed config, and is the only place that
// does. That rule is what makes `scripts/check-proxy-config` able to prove
// every variable is reachable, so a second reader here would have been
// invisible to it.

/**
 * Resolve a per-stage engine selection, rejecting what cannot work and warning
 * about what works but costs more than it looks like it does.
 *
 * Throws only for combinations that are impossible, never for ones that are
 * merely expensive — an operator who has measured their own workload should be
 * able to choose a slow configuration on purpose.
 */
export function resolveEngine(
  config: EngineConfig | undefined,
  options: ResolveEngineOptions = {},
): EngineResolution {
  const fallback = config?.default ?? 'js';
  const requested = Object.fromEntries(
    ENGINE_STAGES.map((stage) => [stage, config?.[stage] ?? fallback]),
  ) as Record<EngineStage, EngineName>;

  // `hooks` never follows `default`. It is the one stage with no Rust
  // implementation possible, so letting `default: 'native'` capture it would make
  // the ergonomic shorthand throw and force every caller to write
  // `{ default: 'native', hooks: 'js' }`. Only an EXPLICIT `hooks: 'native'` is an
  // error, because only that expresses an intent that cannot be honoured.
  if (config?.hooks === undefined) requested.hooks = 'js';

  // ── Impossible combinations ───────────────────────────────────────
  // Hooks are consumer code. There is no Rust hook ABI, and silently running
  // them in JS while reporting `rust` would make the setting a lie.
  if (config?.hooks === 'native') {
    throw new Error(
      'engine.hooks: "native" is not supported — route handler hooks are ' +
        'JavaScript, supplied by the consuming application. Leave it "js"; a ' +
        'Rust listener still avoids the boundary for routes that declare no ' +
        'hooks (see HookMask).',
    );
  }

  const warnings: string[] = [];
  const degraded: EngineStage[] = [];

  // ── Degrade when the addon is absent ──────────────────────────────
  const nativeAvailable = options.nativeAvailable ?? false;
  const engine = { ...requested };
  if (!nativeAvailable) {
    for (const stage of ENGINE_STAGES) {
      if (engine[stage] === 'native') {
        engine[stage] = 'js';
        degraded.push(stage);
      }
    }
    if (degraded.length > 0) {
      warnings.push(
        `engine: ${degraded.length} stage(s) asked for "native" but the native ` +
          `addon is not installed — running them on "js" ` +
          `(${degraded.join(', ')}). Install @gatecast/native, ` +
          'or set them to "js" to silence this.',
      );
    }
  }

  // ── Expensive but legal ───────────────────────────────────────────
  // A Class B stage in Rust under a JS listener means every call into it
  // crosses the boundary with no listener-side batching to amortise it.
  if (engine.listener === 'js') {
    const nativeClassB = CLASS_B_STAGES.filter(
      (stage) => stage !== 'listener' && engine[stage] === 'native',
    );
    if (nativeClassB.length > 0) {
      warnings.push(
        `engine: ${nativeClassB.join(', ')} run on "native" under a "js" ` +
          'listener, so each call crosses the FFI boundary on its own. Class A ' +
          `stages (${CLASS_A_STAGES.join(', ')}) are the cheap ones to switch ` +
          'while the listener stays on "js".',
      );
    }
  }

  return {
    engine,
    degraded,
    warnings,
    usesNative: ENGINE_STAGES.some((stage) => engine[stage] === 'native'),
  };
}

/** Render the resolved engine for the startup policy summary. */
export function describeEngine(resolution: EngineResolution): string[] {
  const { engine, degraded } = resolution;
  if (!resolution.usesNative && degraded.length === 0) {
    return ['  engine: js (every stage)'];
  }
  const lines = ['  engine:'];
  for (const stage of ENGINE_STAGES) {
    const note = degraded.includes(stage) ? '  (asked for native — addon absent)' : '';
    lines.push(`    ${stage.padEnd(12)} ${engine[stage]}${note}`);
  }
  return lines;
}

/**
 * Warn when a configuration is legal but costs more than it appears to.
 *
 * Separate from `resolveEngine` because it needs the loaded route handlers: a
 * Rust listener is expensive in proportion to how many hooks the matched routes
 * actually declare, and that is not knowable from config alone.
 *
 * Counts via `hookMaskOf` rather than its own list of hook names — a second
 * list would drift the first time a hook is added.
 */
export function warnAboutEngineCost(
  resolution: EngineResolution,
  routes: readonly { file: string; handler: Partial<RouteHandler> }[],
): string[] {
  if (resolution.engine.listener !== 'native') return [];

  const hooked = routes
    .map((entry) => ({ file: entry.file, mask: hookMaskOf(entry.handler) }))
    .filter((entry) => entry.mask !== HookMask.NONE);

  if (hooked.length === 0) return [];

  const detail = hooked
    .map((entry) => `${entry.file} → ${describeHookMask(entry.mask)}`)
    .join('; ');
  return [
    `engine: listener runs on "native" while ${hooked.length} route(s) declare ` +
      `JavaScript hooks — ${detail}. Requests on those routes are handed to ` +
      'JavaScript as data, about 0.2–0.4 ms each (docs/PERFORMANCE.md); routes ' +
      'Rust can serve never enter the JS event loop, which is where the gain is ' +
      '(docs/NATIVE-LISTENER.md).',
  ];
}

// ── The active selection ──────────────────────────────────────────────

/**
 * Every stage on `js` — the state before `startServer` runs, and the state a
 * consumer importing `createMatcher` directly will see.
 */
const ALL_JS: ResolvedEngine = Object.freeze(
  Object.fromEntries(ENGINE_STAGES.map((stage) => [stage, 'js'])) as Record<EngineStage, EngineName>,
);

let active: ResolvedEngine = ALL_JS;

/**
 * Publish the resolved selection process-wide.
 *
 * Module-level rather than threaded through every call, matching `setLogPrefix`
 * — the alternative is an engine parameter on `createMatcher`, `matchRequest`
 * and everything that calls them, for a value that is fixed at boot and never
 * changes afterwards.
 *
 * Called by `startServer`. A process that never starts a server keeps `ALL_JS`,
 * which is why importing `createMatcher` on its own behaves exactly as it did
 * before any of this existed.
 */
export function setActiveEngine(resolution: EngineResolution): void {
  active = resolution.engine;
}

/** The engine each stage is currently running on. */
export function activeEngine(): ResolvedEngine {
  return active;
}

/** Test seam: restore the all-JavaScript default. */
export function resetActiveEngine(): void {
  active = ALL_JS;
}
