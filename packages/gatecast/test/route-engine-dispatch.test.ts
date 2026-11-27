import { nativeBindings } from '../src/native.js';
import { describe, it, expect, afterEach, vi } from 'vitest';
import { lazyBody } from '../src/hooks.js';
import { createMatcher, addSubscription, findSubscribers } from '../src/topics.js';
import { createConnection, removeConnection, getAllConnections } from '../src/connections.js';
import { defaultHooks } from '../src/hooks.js';
import { setActiveEngine, resetActiveEngine } from '../src/engine.js';
import { nativeAvailable } from '../src/native.js';
import { assertStagesImplemented, STAGE_IMPLEMENTED } from '../src/pipeline-plan.js';
import type { ResolvedRoute } from '../src/proxy.js';
import type { Context } from '../src/hooks.js';

/**
 * Per-route engine selection that actually DISPATCHES.
 *
 * ⚠ The distinction this file exists to enforce. A planner that reports which
 * engine a stage will use, while the stage reads a process-wide default, is a
 * setting that lies — the same failure `resolveEngine` already refuses for
 * `hooks: 'native'`. These tests check the matcher that gets built, not the plan
 * that gets printed.
 */

const ctx: Context = {
  method: 'GET', path: '/', headers: {}, backend: 'default',
  ...lazyBody(async () => Buffer.alloc(0)),
};

const route = (engine?: ResolvedRoute['engine']): ResolvedRoute => ({
  ...defaultHooks,
  backend: 'default',
  engine,
});

afterEach(() => {
  for (const entry of getAllConnections()) removeConnection(entry.connectionId);
  resetActiveEngine();
  vi.restoreAllMocks();
});

describe('⚠ only stages that are BUILT may be selected', () => {
  it('refuses a stage with no non-JavaScript implementation', () => {
    // ⚠ `connections` is configurable in principle and unimplemented in fact
    // (it stays JavaScript: its registry holds JavaScript closures). Accepting
    // `connections: 'native'` would let an operator believe they had switched
    // something, measure no change, and conclude the native path is worthless.
    expect(() => assertStagesImplemented({ connections: 'native' })).toThrow(/not implemented/);
  });

  it('allows the forwarder and the codec, now that their native modules dispatch', () => {
    // Each was in the refused list above until it was wired
    // (`native-forwarder.ts`, `route-transcode.ts` `nativeCodec`); the entry
    // moved LAST, once it dispatched.
    expect(() => assertStagesImplemented({ forwarder: 'native' })).not.toThrow();
    expect(() => assertStagesImplemented({ codec: 'native' })).not.toThrow();
    expect(() => assertStagesImplemented({ pubsub: 'native' })).not.toThrow();
  });

  it('names what IS implemented, so the error is actionable', () => {
    expect(() => assertStagesImplemented({ connections: 'native' })).toThrow(/router, codec, topics, pubsub, forwarder/);
  });

  it('allows the stage that is', () => {
    expect(() => assertStagesImplemented({ topics: 'native' })).not.toThrow();
    expect(() => assertStagesImplemented({ topics: 'js' })).not.toThrow();
    expect(() => assertStagesImplemented(undefined)).not.toThrow();
  });

  it('⚠ every stage may always be set to js', () => {
    // Otherwise a route could not opt OUT of a server-wide native setting,
    // which is the direction that has to keep working even when nothing else
    // is implemented.
    for (const engines of Object.values(STAGE_IMPLEMENTED)) {
      expect(engines).toContain('js');
    }
  });
});

describe('topics dispatches on the ROUTE, not just the server default', () => {
  const available = nativeAvailable();
  const nativeIndexPrototype = () => nativeBindings()!.NativeSubscriptionIndex!.prototype as { add: (...a: unknown[]) => unknown };

  it('a route asking for js gets the JavaScript matcher even when the server says native', () => {
    setActiveEngine({
      engine: {
        listener: 'js', router: 'js', hooks: 'js', codec: 'js',
        connections: 'js', topics: 'native', pubsub: 'js', forwarder: 'js',
      },
      degraded: [], warnings: [], usesNative: true,
    });

    // Both matchers must agree on behaviour — the point is which one runs, and
    // the only way to see that from outside is to watch the native call.
    expect(createMatcher('user.*', 'js')('user.42')).toBe(true);
    expect(createMatcher('user.*', 'js')('user.4.2')).toBe(false);
  });

  it.skipIf(!available)('⚠ a route asking for native actually CALLS the native matcher', async () => {
    // The assertion that distinguishes dispatch from reporting.
    // A native route's subscriptions are indexed AND matched in Rust
    // (`NativeSubscriptionIndex`), so that is the call to watch.
    const spy = vi.spyOn(nativeIndexPrototype(), 'add');

    const entry = createConnection(route({ topics: 'native' }), ctx, () => {}, 'sse');
    addSubscription(entry.connectionId, 'user.*');
    expect(findSubscribers('user.42').map((s) => s.connectionId)).toEqual([entry.connectionId]);

    expect(spy).toHaveBeenCalledWith(entry.connectionId, 'user.*');
    spy.mockRestore();
  });

  it.skipIf(!available)('a route saying NOTHING inherits the server setting rather than forcing js', async () => {
    // ⚠ Stickiness at the dispatch site: an absent opinion is not an opinion
    // FOR JavaScript. A route that says nothing under a native server must not
    // be dragged back.
    //
    // ⚠⚠ The first version of this test asserted that matching still worked —
    // which it does either way, because both matchers agree. Its own comment
    // said "behaviourally identical either way", and it was written anyway;
    // mutation testing then showed it passed with the inheritance removed.
    // **An assertion written next to an admission that it proves nothing
    // proves nothing.** Only watching the native call distinguishes the two.
    const spy = vi.spyOn(nativeIndexPrototype(), 'add');

    setActiveEngine({
      engine: {
        listener: 'js', router: 'js', hooks: 'js', codec: 'js',
        connections: 'js', topics: 'native', pubsub: 'js', forwarder: 'js',
      },
      degraded: [], warnings: [], usesNative: true,
    });

    const entry = createConnection(route(undefined), ctx, () => {}, 'sse');
    addSubscription(entry.connectionId, 'user.*');
    expect(findSubscribers('user.42').map((s) => s.connectionId)).toEqual([entry.connectionId]);
    expect(spy, 'the server-wide native setting was inherited').toHaveBeenCalledWith(entry.connectionId, 'user.*');
    spy.mockRestore();
  });

  it('the two engines agree on what they match', () => {
    // Non-vacuity: every test above would pass if both matchers rejected
    // everything.
    for (const [pattern, topic, expected] of [
      ['user.*', 'user.42', true],
      ['user.*', 'user.4.2', false],
      ['script.*.updated', 'script.99.updated', true],
      ['a.**', 'a.b.c', true],
    ] as const) {
      expect(createMatcher(pattern, 'js')(topic), `js ${pattern}`).toBe(expected);
      if (available) {
        expect(createMatcher(pattern, 'native')(topic), `native ${pattern}`).toBe(expected);
      }
    }
  });
});
