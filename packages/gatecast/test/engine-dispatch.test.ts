import { describe, it, expect, afterEach, vi } from 'vitest';
import { resolveEngine, setActiveEngine, activeEngine, resetActiveEngine } from '../src/engine.js';
import { createMatcher } from '../src/topics.js';
import { matchRequest, globMatch } from '../src/router.js';
import { nativeAvailable } from '../src/native.js';
import * as native from '../src/native.js';
import type { IncomingMessage } from 'node:http';

/**
 * The flags have to actually DO something.
 *
 * `resolveEngine` producing `topics: 'native'` is not the same as topic matching
 * running on Rust, and for a while it was not — the selection resolved, printed
 * at boot, and changed nothing. These tests pin the dispatch itself.
 */

const req = (url: string, headers: Record<string, string> = {}) =>
  ({ url, headers }) as unknown as IncomingMessage;

afterEach(() => {
  resetActiveEngine();
  vi.restoreAllMocks();
});

describe('the default is all-JavaScript', () => {
  it('holds before any server starts', () => {
    expect(activeEngine().topics).toBe('js');
    expect(activeEngine().router).toBe('js');
  });

  it('means importing createMatcher on its own behaves as it always did', () => {
    expect(createMatcher('user.*')('user.42')).toBe(true);
    expect(createMatcher('user.*')('user/42')).toBe(false);
  });
});

describe('topics stage dispatches', () => {
  it('calls the native binding when the stage is native', () => {
    const spy = vi.spyOn(native, 'nativeBindings').mockReturnValue({
      abiVersion: () => 3,
      globMatch: () => false,
      // Deliberately WRONG, so a result of `true` can only have come from here.
      topicMatch: () => true,
    });
    setActiveEngine(resolveEngine({ topics: 'native' }, { nativeAvailable: true }));

    expect(createMatcher('user.*')('nothing-like-it')).toBe(true);
    expect(spy).toHaveBeenCalled();
  });

  it('stays on JavaScript when the stage is js', () => {
    const spy = vi.spyOn(native, 'nativeBindings');
    setActiveEngine(resolveEngine({ topics: 'js' }, { nativeAvailable: true }));
    expect(createMatcher('user.*')('nothing-like-it')).toBe(false);
    expect(spy).not.toHaveBeenCalled();
  });

  it('falls back to JavaScript if the binding vanishes after resolution', () => {
    vi.spyOn(native, 'nativeBindings').mockReturnValue(null);
    setActiveEngine(resolveEngine({ topics: 'native' }, { nativeAvailable: true }));
    // Correct answer, from the JS path — never a crash.
    expect(createMatcher('user.*')('user.42')).toBe(true);
  });

  it('never dispatches a RegExp pattern, which has no native equivalent', () => {
    const spy = vi.spyOn(native, 'nativeBindings');
    setActiveEngine(resolveEngine({ topics: 'native' }, { nativeAvailable: true }));
    expect(createMatcher(/^user\.\d+$/)('user.42')).toBe(true);
    expect(spy).not.toHaveBeenCalled();
  });

  it('resolves the engine once per matcher, not once per match', () => {
    const spy = vi.spyOn(native, 'nativeBindings').mockReturnValue({
      abiVersion: () => 3,
      globMatch: () => false,
      topicMatch: () => true,
    });
    setActiveEngine(resolveEngine({ topics: 'native' }, { nativeAvailable: true }));
    const match = createMatcher('user.*');
    match('a'); match('b'); match('c');
    // Built once at creation; the three matches reuse the closure.
    expect(spy).toHaveBeenCalledTimes(1);
  });
});

describe('router stage dispatches', () => {
  it('uses the native binding for a glob shouldHandle', async () => {
    const spy = vi.spyOn(native, 'nativeBindings').mockReturnValue({
      abiVersion: () => 3,
      globMatch: () => true,
      topicMatch: () => false,
      hostMatches: () => true,
    });
    setActiveEngine(resolveEngine({ router: 'native' }, { nativeAvailable: true }));
    expect(await matchRequest('/nope/*', req('/totally-different'))).toBe(true);
    expect(spy).toHaveBeenCalled();
  });

  it('⚠ uses the HOST binding for a host matcher, not the glob one', async () => {
    // Host matching has its own native entry point because its semantics
    // differ — anchored, label-aware, port-tolerant, case-insensitive. Routing
    // a host through `globMatch` would make `apm.example.com:443` miss its own
    // route under one engine and match under the other.
    const bindings = {
      abiVersion: () => 3,
      globMatch: () => false,
      topicMatch: () => false,
      hostMatches: vi.fn(() => true),
    };
    vi.spyOn(native, 'nativeBindings').mockReturnValue(bindings);
    setActiveEngine(resolveEngine({ router: 'native' }, { nativeAvailable: true }));

    expect(await matchRequest({ host: 'nope*' }, req('/', { host: 'anything' }))).toBe(true);
    expect(bindings.hostMatches).toHaveBeenCalled();
  });


  it('leaves a plain prefix alone — no glob, nothing to dispatch', async () => {
    const spy = vi.spyOn(native, 'nativeBindings');
    setActiveEngine(resolveEngine({ router: 'native' }, { nativeAvailable: true }));
    expect(await matchRequest('/api', req('/api/users'))).toBe(true);
    expect(spy).not.toHaveBeenCalled();
  });
});

describe('the exported globMatch is NOT dispatched', () => {
  it('stays JavaScript whatever the engine says', () => {
    vi.spyOn(native, 'nativeBindings').mockReturnValue({
      abiVersion: () => 3,
      globMatch: () => true,
      topicMatch: () => true,
    });
    setActiveEngine(resolveEngine({ default: 'native', router: 'native' }, { nativeAvailable: true }));
    // It is public API, and paths.ts/origins.ts call it — the deny-path and
    // origin-allowlist checks must not change implementation because of a flag
    // named `router`.
    expect(globMatch('/nope/*', '/totally-different')).toBe(false);
  });
});

describe('against the real addon', () => {
  it.runIf(nativeAvailable())('agrees with JavaScript on the same inputs', () => {
    const cases: [string, string][] = [
      ['/api/*', '/api/users'],
      ['/api/*', '/api/users/1'],
      ['user.*', 'user.42'],
      ['a.c', 'abc'],
      ['**/x', 'a/b/x'],
    ];
    for (const [pattern, value] of cases) {
      resetActiveEngine();
      const js = createMatcher(pattern)(value);
      setActiveEngine(resolveEngine({ topics: 'native' }, { nativeAvailable: true }));
      const rust = createMatcher(pattern)(value);
      expect({ pattern, value, rust }).toEqual({ pattern, value, rust: js });
    }
  });
});
