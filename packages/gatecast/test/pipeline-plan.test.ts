import { describe, it, expect } from 'vitest';
import {
  forwarderFor,
  planPipeline,
  toRuntimeEngine,
  resolveListenerEngine,
  describePipelinePlan,
  EngineConfigError,
  STAGE_ENGINES,
  STAGE_IMPLEMENTED,
  ROUTE_STAGES,
  PIPELINE_STAGES,
  MESSAGING_STAGES,
  describeRoutePipelines,
  type EngineName,
} from '../src/pipeline-plan.js';

/**
 * The planner exists to make ONE number visible: how often a request crosses
 * between engines. At ~20ns of real work per Class A stage against 243ns (WASM)
 * or 1249ns (napi) per crossing, that number predicts cost better than which
 * engines appear anywhere in the plan.
 */

const ALL: readonly EngineName[] = ['js', 'wasm', 'native'];
const engineOf = (plan: ReturnType<typeof planPipeline>, stage: string): string | undefined =>
  plan.stages.find((s) => s.stage === stage)?.engine;

describe('stickiness — a configuration must ASK for a crossing', () => {
  it('an all-default pipeline is pure JavaScript and crosses NOTHING', () => {
    const plan = planPipeline({ available: ALL });
    expect(plan.crossings).toBe(0);
    expect(plan.stages.every((s) => s.engine === 'js')).toBe(true);
  });

  it('⚠ an unset stage INHERITS rather than reverting to js', () => {
    // The whole design. Were unset stages to fall back to a default engine, a
    // native listener would cross back to JavaScript at every stage and the
    // pipeline would pay the boundary five times for work worth ~100ns total.
    const plan = planPipeline({ listener: { engine: 'native' }, messaging: true, available: ALL });
    expect(engineOf(plan, 'router')).toBe('native');
    expect(engineOf(plan, 'codec')).toBe('native');
    expect(engineOf(plan, 'topics')).toBe('native');
    expect(plan.crossings).toBe(0);
  });

  it('crosses exactly ONCE when one stage is named, and stays there after', () => {
    const plan = planPipeline({
      listener: { engine: 'native' },
      engine: { codec: 'js' },
      messaging: true,
      available: ALL,
    });
    expect(engineOf(plan, 'codec')).toBe('js');
    // ⚠ Everything after codec stays in js — it does not spring back to native.
    expect(engineOf(plan, 'topics')).toBe('js');
    expect(engineOf(plan, 'forwarder')).toBe('js');
    expect(plan.crossings).toBe(1);
  });

  it('a WASM segment is ONE crossing in and one out, not one per stage', () => {
    // The shape that makes WASM pay. A chain of per-stage WASM modules would
    // cross at every stage and lose to plain JavaScript.
    const plan = planPipeline({
      listener: { router: 'wasm' },
      engine: { codec: 'wasm' },
      available: ALL,
    });
    expect(engineOf(plan, 'router')).toBe('wasm');
    expect(engineOf(plan, 'codec')).toBe('wasm');
    // In and out: js → wasm at the router, wasm → js at the forwarder.
    expect(plan.crossings).toBe(2);
  });

  it('⚠ a WASM segment on a MESSAGING route is fragmented by stages WASM cannot run', () => {
    // `connections` sits between `codec` and `topics` and owns sockets, so it
    // can never be WASM. Asking for both around it buys four crossings for two
    // stages worth ~40ns of work — the configuration the measurement says to
    // avoid, and the planner is what makes that visible before deploying it.
    const plan = planPipeline({
      engine: { codec: 'wasm', topics: 'wasm' },
      messaging: true,
      available: ALL,
    });
    expect(engineOf(plan, 'connections')).toBe('js');
    expect(plan.crossings).toBe(4);
  });
});

describe('capabilities select an engine rather than erroring', () => {
  it('⚠ HTTP/3 does NOT change the TCP listener — it is a different socket', () => {
    // QUIC is UDP. The TCP listener serving HTTP/1.1 and HTTP/2 is unaffected,
    // so it stays on its default. This test previously asserted the opposite:
    // that asking for HTTP/3 dragged the TCP listener native, which made
    // `{ engine: 'js', http3: true }` a contradiction instead of an ordinary
    // deployment — Node serving TCP where the hooks are, Rust serving UDP.
    const plan = planPipeline({ listener: { http3: true }, available: ALL });
    expect(engineOf(plan, 'listener')).toBe('js');
    expect(engineOf(plan, 'router')).toBe('js');
    expect(plan.crossings).toBe(0);
  });

  it('a NATIVE TCP listener alongside HTTP/3 is still just as valid', () => {
    const plan = planPipeline({ listener: { engine: 'native', http3: true }, available: ALL });
    expect(engineOf(plan, 'listener')).toBe('native');
  });

  it('TLS termination does the same', () => {
    expect(resolveListenerEngine({ tlsTermination: true }).engine).toBe('native');
    expect(resolveListenerEngine({ tlsTermination: true }).reason).toBe('capability');
  });

  it('⚠ a JS TCP listener WITH HTTP/3 is valid, not a contradiction', () => {
    // The combination this whole split exists to allow. Two sockets, two
    // engines, no conflict to resolve.
    expect(() => resolveListenerEngine({ engine: 'js', http3: true })).not.toThrow();
    expect(resolveListenerEngine({ engine: 'js', http3: true }).engine).toBe('js');
  });

  it('⚠ but TLS termination still IS the TCP socket, so it still conflicts', () => {
    // The distinction that makes the split correct rather than just permissive:
    // terminating TLS in-process is the TCP listener's own handshake, so asking
    // for it while forbidding its only engine really is a contradiction.
    expect(() => resolveListenerEngine({ engine: 'js', tlsTermination: true }))
      .toThrow(EngineConfigError);
    expect(resolveListenerEngine({ engine: 'native', tlsTermination: true }).engine).toBe('native');
  });

  it('routing may still be sent back to TypeScript explicitly', () => {
    // ⚠ Asks for the native TCP listener DIRECTLY. It used to get one as a
    // side effect of `http3: true`, which is exactly the conflation that was
    // wrong — HTTP/3 says nothing about who owns the TCP socket.
    const plan = planPipeline({ listener: { engine: 'native', router: 'js' }, available: ALL });
    expect(engineOf(plan, 'listener')).toBe('native');
    expect(engineOf(plan, 'router')).toBe('js');
    expect(plan.crossings).toBe(1);
  });
});

describe('⚠ structural limits are refused, not worked around', () => {
  it('WASM cannot own the listener, connections, pubsub or the forwarder', () => {
    // No sockets, no timers. Letting WASM claim these would mean calling back
    // into the host per packet — the crossing that killed per-hook delegation,
    // only far more often.
    for (const stage of ['listener', 'connections', 'pubsub', 'forwarder'] as const) {
      expect(STAGE_ENGINES[stage]).not.toContain('wasm');
    }
    // ⚠ Refused even though this route never traverses `connections` — a
    // setting is well-formed or it is not, and validity that depended on the
    // route would pass on every HTTP route and fail the day one turned
    // messaging on.
    expect(() => planPipeline({ engine: { connections: 'wasm' }, available: ALL })).toThrow(
      /no sockets or timers/,
    );
    expect(() =>
      planPipeline({ engine: { connections: 'wasm' }, messaging: true, available: ALL }),
    ).toThrow(/no sockets or timers/);
  });

  it('hooks are JavaScript and nothing else', () => {
    expect(STAGE_ENGINES.hooks).toEqual(['js']);
  });

  it('the listener and router are NOT per-route overridable', () => {
    // Both are decided before a route exists: the listener owns the socket
    // before anything matched, and the router IS the matching.
    expect(ROUTE_STAGES).not.toContain('listener');
    expect(ROUTE_STAGES).not.toContain('router');
    expect([...ROUTE_STAGES].every((s) => PIPELINE_STAGES.includes(s))).toBe(true);
  });
});

describe('only the stages a request actually traverses are planned', () => {
  it('⚠ a non-messaging route has NO connection stages in its plan at all', () => {
    // Found by mutation: every crossing-count test passed with these included,
    // because the counts coincided. The property being tested is the stage LIST
    // — a plain proxied request never holds a connection, matches a topic or
    // publishes, and counting those would report crossings nobody pays.
    const plan = planPipeline({ available: ALL });
    const planned = plan.stages.map((s) => s.stage);
    for (const stage of MESSAGING_STAGES) {
      expect(planned, `${stage} must not be planned for a non-messaging route`).not.toContain(
        stage,
      );
    }
    expect(planned).toContain('forwarder');
  });

  it('a messaging route has them', () => {
    const planned = planPipeline({ messaging: true, available: ALL }).stages.map((s) => s.stage);
    for (const stage of MESSAGING_STAGES) expect(planned).toContain(stage);
  });

  it('⚠ and that is what keeps a WASM segment contiguous on an HTTP route', () => {
    // `connections` owns sockets and can never be WASM. On a messaging route it
    // sits between `codec` and `topics` and fragments the segment; on an HTTP
    // route it is not there at all, so router+codec stay one segment.
    const http = planPipeline({
      listener: { router: 'wasm' },
      engine: { codec: 'wasm' },
      available: ALL,
    });
    const messaging = planPipeline({
      listener: { router: 'wasm' },
      engine: { codec: 'wasm', topics: 'wasm' },
      messaging: true,
      available: ALL,
    });
    expect(http.crossings).toBeLessThan(messaging.crossings);
  });
});

describe('hooks are where a non-JavaScript pipeline pays', () => {
  it('a route with NO hooks never leaves its engine', () => {
    const plan = planPipeline({ listener: { engine: 'native' }, hasHooks: false, available: ALL });
    expect(plan.stages.find((s) => s.stage === 'hooks')).toBeUndefined();
    expect(plan.crossings).toBe(0);
  });

  it('⚠ ONE hook converts the whole REST of the pipeline to JavaScript', () => {
    // Not "out and back" — out and STAY, because stickiness applies to the
    // return journey too. So a single hook on a route does not cost one
    // crossing, it costs the native pipeline everything downstream of it.
    //
    // That is the right trade (returning would be a second crossing at
    // 11.5-26µs, measured in increment 17), but it is deeply non-obvious, and
    // it is the fact an operator needs before adding a hook to a native route.
    const plan = planPipeline({ listener: { engine: 'native' }, hasHooks: true, available: ALL });
    expect(engineOf(plan, 'hooks')).toBe('js');
    expect(engineOf(plan, 'codec')).toBe('js');
    expect(engineOf(plan, 'forwarder')).toBe('js');
    expect(plan.crossings).toBe(1);
  });

  it('...unless the tail is explicitly sent back', () => {
    const plan = planPipeline({
      listener: { engine: 'native' },
      engine: { forwarder: 'native' },
      hasHooks: true,
      available: ALL,
    });
    expect(engineOf(plan, 'forwarder')).toBe('native');
    expect(plan.crossings).toBe(2);
  });

  it('a route with hooks under a JS listener costs nothing extra', () => {
    const plan = planPipeline({ hasHooks: true, available: ALL });
    expect(plan.crossings).toBe(0);
  });
});

describe('per-route overrides', () => {
  it('a route setting beats the server-wide one', () => {
    const plan = planPipeline({
      engine: { topics: 'wasm' },
      route: { topics: 'js' },
      messaging: true,
      available: ALL,
    });
    expect(engineOf(plan, 'topics')).toBe('js');
    expect(plan.stages.find((s) => s.stage === 'topics')?.reason).toBe('route');
  });

  it('a route override changes only that route, and only from that stage on', () => {
    const shared = { listener: { engine: 'native' } as const, available: ALL };
    const plain = planPipeline(shared);
    const overridden = planPipeline({ ...shared, route: { codec: 'js' } });

    expect(plain.crossings).toBe(0);
    expect(overridden.crossings).toBe(1);
    expect(engineOf(overridden, 'router')).toBe('native');
  });
});

describe('a missing engine degrades rather than failing to start', () => {
  it('⚠ an absent native addon runs on js with a warning, not a dead proxy', () => {
    const plan = planPipeline({ listener: { engine: 'native' }, available: ['js'] });
    expect(engineOf(plan, 'listener')).toBe('js');
    expect(plan.warnings.join(' ')).toMatch(/not loadable/);
  });

  it('an absent WASM build says how to get one', () => {
    const plan = planPipeline({ engine: { codec: 'wasm' }, available: ['js'] });
    expect(engineOf(plan, 'codec')).toBe('js');
    expect(plan.warnings.join(' ')).toMatch(/Build the WASM modules/);
  });

  it('⚠ HTTP/3 with no native addon loses HTTP/3 — and says so', () => {
    // There is no JavaScript QUIC listener, so without the addon the UDP
    // listener simply cannot start. The TCP listener is untouched (it never
    // depended on the addon for this), which is precisely why the warning
    // matters: nothing else about the server looks different, and a silent
    // loss would leave HTTP/3 configured, advertised and dead.
    const plan = planPipeline({ listener: { http3: true }, available: ['js'] });
    expect(engineOf(plan, 'listener')).toBe('js');
    expect(plan.warnings.join(' ')).toMatch(/http\/?3/i);
  });
});

describe('⚠ HTTP/3 is a SECOND pipeline, with its own crossings', () => {
  it('an H3 request crosses into JS for hooks even when the TCP path never does', () => {
    // The case that motivates the whole split. A `{ engine: 'js', http3: true }`
    // deployment has TWO entry points: over TCP the request starts in
    // JavaScript and stays there, over QUIC it starts in Rust — because QUIC is
    // always native — and must cross the moment it reaches a JS-only stage.
    // Hooks are always consumer JavaScript, so a hooked route always pays it.
    const plan = planPipeline({
      listener: { engine: 'js', http3: true },
      hasHooks: true,
      available: ALL,
    });

    expect(plan.crossings).toBe(0);
    expect(engineOf(plan, 'listener')).toBe('js');

    // ⚠ Reporting one number for both paths would have hidden this entirely.
    expect(plan.http3).toBeDefined();
    expect(plan.http3!.crossings).toBe(1);
    expect(engineOf(plan.http3!, 'listener')).toBe('native');
    expect(engineOf(plan.http3!, 'hooks')).toBe('js');
    expect(plan.http3!.stages.find((s) => s.stage === 'hooks')!.crosses).toBe(true);
  });

  it('a route with NO hooks stays native the whole way over H3', () => {
    // Nothing forces it out of Rust, so the H3 path costs nothing — which is
    // the case worth being able to SEE, because it is the one that argues for
    // moving a route's stages native.
    const plan = planPipeline({
      listener: { engine: 'js', http3: true },
      hasHooks: false,
      available: ALL,
    });
    expect(plan.http3!.crossings).toBe(0);
    expect(engineOf(plan.http3!, 'forwarder')).toBe('native');
  });

  it('is absent when HTTP/3 is off', () => {
    const plan = planPipeline({ listener: { engine: 'js' }, available: ALL });
    expect(plan.http3).toBeUndefined();
  });

  it('⚠ is absent when HTTP/3 was ASKED FOR but cannot run', () => {
    // No native addon means no QUIC listener. Planning a path for a socket that
    // will never be opened would put a second pipeline in the startup summary
    // for traffic that cannot arrive — the warning is the honest signal here.
    const plan = planPipeline({ listener: { engine: 'js', http3: true }, available: ['js'] });
    expect(plan.http3).toBeUndefined();
    expect(plan.warnings.join(' ')).toMatch(/http\/?3/i);
  });

  it('does not recurse — the H3 plan has no H3 plan of its own', () => {
    const plan = planPipeline({
      listener: { engine: 'js', http3: true },
      hasHooks: true,
      available: ALL,
    });
    expect(plan.http3!.http3).toBeUndefined();
  });
});

describe('the summary', () => {
  it('names the crossing count and marks where they happen', () => {
    const plan = planPipeline({
      listener: { engine: 'native' },
      engine: { codec: 'js' },
      available: ALL,
    });
    const text = describePipelinePlan(plan).join('\n');
    expect(text).toContain('1 boundary crossing(s) per request');
    expect(text).toMatch(/→ codec\s+js/);
  });
});

describe('⚠ stickiness must not inherit into a stage that is not BUILT', () => {
  it('does not report an engine a stage has no implementation for', () => {
    // ⚠ Found by running it. `ENGINE_TOPICS=native` alone produced a plan
    // claiming `pubsub=native forwarder=native` — stickiness carried `native`
    // forward into stages whose only implementation is JavaScript. The plan is
    // what an operator reads to decide whether a configuration is worth
    // deploying, so a plan that names engines which do not exist is the same
    // lie `assertStagesImplemented` refuses at the config layer.
    // (Since then pubsub and forwarder gained native implementations;
    // `connections` is the stage that still has none.)
    const plan = planPipeline({
      engine: { codec: 'native' },
      messaging: true,
      available: ALL,
      implemented: STAGE_IMPLEMENTED,
    });
    const byStage = Object.fromEntries(plan.stages.map((s) => [s.stage, s.engine]));

    expect(byStage.codec).toBe('native');
    expect(byStage.connections, 'connections has no native implementation').toBe('js');
    // pubsub is process-wide and explicit-only: unset is JavaScript, whatever
    // the request's engine — and it does not reset what follows it.
    expect(byStage.pubsub, 'pubsub is never inherited').toBe('js');
  });

  it('crossing BACK out of an unimplemented stage is counted', () => {
    // The crossing is real — it has to be paid — so hiding it would understate
    // the cost of the very setting being considered.
    const plan = planPipeline({
      engine: { topics: 'native' },
      messaging: true,
      available: ALL,
      implemented: STAGE_IMPLEMENTED,
    });
    expect(plan.crossings).toBeGreaterThan(0);
  });

  it('without the table, the planner stays permissive for logic tests', () => {
    // The default is what is POSSIBLE, so the planner's rules can be exercised
    // against configurations that will be valid once more is written.
    const plan = planPipeline({ engine: { topics: 'native' }, messaging: true, available: ALL });
    const byStage = Object.fromEntries(plan.stages.map((s) => [s.stage, s.engine]));
    expect(byStage.forwarder).toBe('native');
  });
});

describe('toRuntimeEngine — handing the plan to the runtime', () => {
  // ⚠ Replaces a suite for `routeStagesFromLegacy` / `listenerFromLegacy`,
  // deleted along with them. They converted a `'js' | 'rust'` config shape that
  // NO RELEASE EVER PUBLISHED — 2.0.0's typings contain the string `rust` zero
  // times — so they were compatibility with nothing, and the `widen`/`narrow`
  // pair around them became identity functions once the runtime adopted the
  // config's own spelling.
  it('drops wasm to js, because wasm is plannable but not dispatchable', () => {
    // The one real difference between planning and running, and the only
    // narrowing left. A `wasm` that reached the runtime would select an
    // implementation that does not exist.
    const runtime = toRuntimeEngine({ engine: 'js', router: 'wasm' }, { topics: 'wasm' });
    expect(runtime.router).toBe('js');
    expect(runtime.topics).toBe('js');
  });

  it('carries native through unchanged', () => {
    const runtime = toRuntimeEngine({ engine: 'native' }, { topics: 'native' });
    expect(runtime.listener).toBe('native');
    expect(runtime.topics).toBe('native');
  });

  it('inherits an unset stage rather than defaulting it to js', () => {
    // Stickiness: topics is unset, so it stays in whatever the router was in.
    // Defaulting it to js would make the boundary a crossing on every request.
    const runtime = toRuntimeEngine({ engine: 'native', router: 'native' }, undefined);
    expect(runtime.topics).toBe('native');
  });

  it('carries an explicit forwarder through — it used to be hardcoded js', () => {
    // `engine: { forwarder: 'native' }` reached the summary and never the
    // runtime: a setting that lied. The runtime's per-route choice is a lookup
    // into the plan (`forwarderFor`); this is the server-wide input to it.
    expect(toRuntimeEngine({ engine: 'js' }, { forwarder: 'native' }).forwarder).toBe('native');
    expect(toRuntimeEngine({ engine: 'js' }, undefined).forwarder).toBe('js');
  });

  it('reports js for the stages nothing dispatches on', () => {
    // ⚠ Claiming an engine for a stage with one implementation would make the
    // startup summary a statement about nothing.
    const runtime = toRuntimeEngine({ engine: 'native' }, undefined);
    expect(runtime.codec).toBe('js');
    expect(runtime.connections).toBe('js');
    expect(runtime.pubsub).toBe('js');
    expect(runtime.forwarder).toBe('js');
    expect(runtime.hooks).toBe('js');
  });
});

describe('the startup summary', () => {
  it('says nothing when everything is JavaScript — no noise on every boot', () => {
    const lines = describeRoutePipelines(
      [{ name: 'api', hasHooks: true, messaging: false }],
      { available: ALL },
    );
    expect(lines).toEqual([]);
  });

  it('⚠ reports the crossing count per route once anything is not js', () => {
    const lines = describeRoutePipelines(
      [
        { name: 'telemetry', hasHooks: false, messaging: false },
        { name: 'messages', hasHooks: true, messaging: true },
      ],
      { listener: { engine: 'native' }, available: ALL },
    ).join('\n');

    // The hookless route stays native throughout; the hooked one leaves for
    // JavaScript and stays there.
    expect(lines).toMatch(/telemetry\s+0 crossing/);
    expect(lines).toMatch(/messages\s+1 crossing/);
    expect(lines).toContain('listener=native');
  });

  it('a per-route override shows up in that route only', () => {
    const lines = describeRoutePipelines(
      [
        { name: 'plain', hasHooks: false, messaging: false },
        { name: 'tuned', hasHooks: false, messaging: false, engine: { forwarder: 'js' } },
      ],
      { listener: { engine: 'native' }, available: ALL },
    ).join('\n');
    expect(lines).toMatch(/plain\s+0 crossing/);
    expect(lines).toMatch(/tuned\s+1 crossing/);
  });
});

describe('forwarderFor — the runtime reads the PLAN', () => {
  const native = { tag: 'native' };
  const plans = [
    { name: 'rest', stages: [{ stage: 'forwarder' as const, engine: 'native' as const, reason: 'route' as const, crosses: true }] },
    { name: 'legacy', stages: [{ stage: 'forwarder' as const, engine: 'js' as const, reason: 'inherited' as const, crosses: false }] },
  ];
  const defaultPlan = { stages: [{ stage: 'forwarder' as const, engine: 'js' as const, reason: 'inherited' as const, crosses: false }] };

  it('gives a route the forwarder its plan resolved', () => {
    const pick = forwarderFor(plans, defaultPlan, native);
    expect(pick({ name: 'rest' })).toBe(native);
    expect(pick({ name: 'legacy' })).toBeUndefined();
  });

  it('gives the fall-through route the server-wide plan', () => {
    const nativeDefault = { stages: [{ stage: 'forwarder' as const, engine: 'native' as const, reason: 'explicit' as const, crosses: false }] };
    expect(forwarderFor(plans, nativeDefault, native)({})).toBe(native);
    expect(forwarderFor(plans, nativeDefault, native)({ name: 'unplanned' })).toBe(native);
    expect(forwarderFor(plans, defaultPlan, native)({})).toBeUndefined();
  });

  it('⚠ never selects a forwarder that does not exist, whatever the plan says', () => {
    // The planner already downgraded and warned; the addon simply is not here.
    expect(forwarderFor(plans, defaultPlan, undefined)({ name: 'rest' })).toBeUndefined();
  });
});

describe('pubsub — one transport per process', () => {
  it('never inherits, counts no crossing, and leaves the request\'s engine to the stages after it', () => {
    const plan = planPipeline({ listener: { engine: 'native' }, messaging: true, available: ALL, implemented: STAGE_IMPLEMENTED });
    const byStage = Object.fromEntries(plan.stages.map((s) => [s.stage, s.engine]));
    expect(byStage.pubsub).toBe('js');
    expect(plan.stages.find((s) => s.stage === 'pubsub')?.reason).toBe('process-wide');
    // The forwarder continues from the stage BEFORE pubsub, as if it were not there.
    expect(byStage.forwarder).toBe(byStage.topics);
    expect(plan.stages.find((s) => s.stage === 'pubsub')?.crosses).toBe(false);
  });

  it('takes the server-wide setting', () => {
    const plan = planPipeline({ engine: { pubsub: 'native' }, messaging: true, available: ALL, implemented: STAGE_IMPLEMENTED });
    expect(plan.stages.find((s) => s.stage === 'pubsub')).toMatchObject({ engine: 'native', reason: 'explicit' });
  });

  it('⚠ refuses a route asking for an engine the process does not run', () => {
    expect(() => planPipeline({ engine: { pubsub: 'native' }, route: { pubsub: 'js' }, messaging: true, available: ALL, implemented: STAGE_IMPLEMENTED }))
      .toThrow(/one transport serves the whole process/);
    expect(() => planPipeline({ route: { pubsub: 'js' }, messaging: true, available: ALL, implemented: STAGE_IMPLEMENTED })).not.toThrow();
  });
});
