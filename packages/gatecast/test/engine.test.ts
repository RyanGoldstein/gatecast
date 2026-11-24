import { describe, it, expect } from 'vitest';
import { readFileSync, readdirSync } from 'node:fs';
import {
  CLASS_A_STAGES,
  CLASS_B_STAGES,
  ENGINE_STAGES,
  describeEngine,
  engineFromEnvironment,
  resolveEngine,
  warnAboutEngineCost,
} from '../src/engine.js';
import { HookMask, hookMaskOf, hasHook, describeHookMask } from '../src/hooks.js';
import type { RouteHandler } from '../src/hooks.js';

const native = { nativeAvailable: true };

describe('resolveEngine — defaults', () => {
  it('puts every stage on js when nothing is configured', () => {
    const { engine, usesNative, warnings } = resolveEngine(undefined);
    for (const stage of ENGINE_STAGES) expect(engine[stage]).toBe('js');
    expect(usesNative).toBe(false);
    expect(warnings).toEqual([]);
  });

  it('applies `default` to every unset stage', () => {
    const { engine } = resolveEngine({ default: 'native' }, native);
    for (const stage of ENGINE_STAGES) {
      // hooks is the one stage `default: native` must not silently capture.
      if (stage !== 'hooks') expect(engine[stage]).toBe('native');
    }
  });

  it('lets a named stage override the default in both directions', () => {
    const { engine } = resolveEngine({ default: 'native', topics: 'js' }, native);
    expect(engine.topics).toBe('js');
    expect(engine.codec).toBe('native');
  });

  it('covers every stage exactly once across the two classes', () => {
    expect([...CLASS_A_STAGES, ...CLASS_B_STAGES].sort()).toEqual(
      ENGINE_STAGES.filter((s) => s !== 'hooks').slice().sort(),
    );
  });
});

describe('resolveEngine — impossible combinations throw', () => {
  it('refuses engine.hooks = native', () => {
    expect(() => resolveEngine({ hooks: 'native' }, native)).toThrow(/hooks/);
  });

  it('does NOT let `default: native` drag hooks along', () => {
    // `default` is a convenience, not a way to set an unsupported stage.
    expect(() => resolveEngine({ default: 'native' }, native)).not.toThrow();
    expect(resolveEngine({ default: 'native' }, native).engine.hooks).toBe('js');
  });
});

describe('resolveEngine — degrades when the addon is absent', () => {
  it('runs native stages on js and says so once', () => {
    const { engine, degraded, warnings, usesNative } = resolveEngine(
      { topics: 'native', codec: 'native' },
      { nativeAvailable: false },
    );
    expect(engine.topics).toBe('js');
    expect(engine.codec).toBe('js');
    expect([...degraded].sort()).toEqual(['codec', 'topics']);
    expect(warnings).toHaveLength(1);
    expect(warnings[0]).toMatch(/native addon is not installed/);
    expect(usesNative).toBe(false);
  });

  it('degrading is not an error — a missing optional binary must not stop boot', () => {
    expect(() => resolveEngine({ default: 'native' }, { nativeAvailable: false })).not.toThrow();
  });

  it('says nothing when no stage asked for native', () => {
    expect(resolveEngine({ default: 'js' }, { nativeAvailable: false }).warnings).toEqual([]);
  });
});

describe('resolveEngine — expensive but legal', () => {
  it('warns about a native Class B stage under a js listener', () => {
    const { warnings } = resolveEngine({ listener: 'js', forwarder: 'native' }, native);
    expect(warnings.join('\n')).toMatch(/forwarder.*under a "js" listener/s);
  });

  it('stays quiet for Class A stages under a js listener — that is the cheap case', () => {
    const { warnings } = resolveEngine(
      { listener: 'js', topics: 'native', codec: 'native', router: 'native' },
      native,
    );
    expect(warnings).toEqual([]);
  });
});

describe('the library reads NO environment', () => {
  // ⚠ Replaces a suite for `engineFromEnvironment()`, which was deleted. It
  // read the same `ENGINE_*` variables the host application reads but accepted only
  // "js"/"native" where the host application accepts "js"/"wasm"/"native" — two readers of
  // one variable disagreeing about its values. This asserts the rule that makes
  // that class of bug impossible: the host application turns an environment into typed
  // config, and the library takes only the config.
  // ⚠ Comments are stripped before scanning. The first version of this test
  // matched the literal text `ENGINE_`, which hit the constant `ENGINE_STAGES`
  // and the prose explaining the rule — including the comment left where the
  // deleted function used to be. A test that fails because someone DOCUMENTED
  // the thing it guards is a test people delete.
  const codeOf = (file: string): string =>
    readFileSync(new URL(`../src/${file}`, import.meta.url), 'utf8')
      .replace(/\/\*[\s\S]*?\*\//g, '')
      .replace(/(^|[^:])\/\/.*$/gm, '$1');

  it('does not read ENGINE_* out of the environment', () => {
    expect(codeOf('engine.ts')).not.toMatch(/readEnv\s*\(/);

    // The whole library: an env read here is a config path
    // `scripts/check-proxy-config` cannot see, because it scans the host application only.
    const readers = readdirSync(new URL('../src/', import.meta.url))
      .filter((f) => f.endsWith('.ts'))
      .filter((f) => /readEnv\s*\(\s*['"`]ENGINE|process\.env\s*(\.\s*ENGINE|\[\s*['"`]ENGINE)/
        .test(codeOf(f)));
    expect(readers).toEqual([]);
  });
});

describe('warnAboutEngineCost', () => {
  const handler = (hooks: Partial<RouteHandler>) =>
    ({ shouldHandle: '/', ...hooks }) as RouteHandler;

  it('says nothing while the listener is js — there is no boundary to cross', () => {
    const res = resolveEngine({ listener: 'js' }, native);
    expect(warnAboutEngineCost(res, [{ file: 'a.js', handler: handler({ onRequest: () => {} }) }]))
      .toEqual([]);
  });

  it('names each hooked route under a native listener', () => {
    const res = resolveEngine({ listener: 'native' }, native);
    const out = warnAboutEngineCost(res, [
      { file: 'elastic.js', handler: handler({ onResponse: () => {} }) },
      { file: 'passthrough.js', handler: handler({}) },
    ]).join('\n');
    expect(out).toMatch(/1 route\(s\)/);
    expect(out).toMatch(/elastic\.js → onResponse/);
    expect(out).not.toMatch(/passthrough/);
  });

  it('stays quiet when no route declares a hook', () => {
    const res = resolveEngine({ listener: 'native' }, native);
    expect(warnAboutEngineCost(res, [{ file: 'a.js', handler: handler({}) }])).toEqual([]);
  });
});

describe('describeEngine', () => {
  it('collapses the all-js case to one line', () => {
    expect(describeEngine(resolveEngine(undefined))).toEqual(['  engine: js (every stage)']);
  });

  it('lists every stage once any is native', () => {
    const out = describeEngine(resolveEngine({ topics: 'native' }, native)).join('\n');
    expect(out).toMatch(/topics\s+native/);
    expect(out).toMatch(/listener\s+js/);
  });

  it('marks a stage that asked for native and was degraded', () => {
    const out = describeEngine(
      resolveEngine({ topics: 'native' }, { nativeAvailable: false }),
    ).join('\n');
    expect(out).toMatch(/topics\s+js\s+\(asked for native — addon absent\)/);
  });
});

describe('HookMask', () => {
  it('is empty for a handler that declares nothing', () => {
    expect(hookMaskOf({ shouldHandle: '/' } as RouteHandler)).toBe(HookMask.NONE);
  });

  it('sets one bit per declared hook', () => {
    const mask = hookMaskOf({
      shouldHandle: '/',
      onAuthorize: () => true,
      onResponse: () => {},
    } as RouteHandler);
    expect(hasHook(mask, HookMask.AUTHORIZE)).toBe(true);
    expect(hasHook(mask, HookMask.RESPONSE)).toBe(true);
    expect(hasHook(mask, HookMask.REQUEST)).toBe(false);
  });

  it('gives every hook a distinct bit', () => {
    const bits = Object.entries(HookMask)
      .filter(([name]) => name !== 'NONE')
      .map(([, bit]) => bit);
    expect(new Set(bits).size).toBe(bits.length);
  });

  it('renders declared hooks in pipeline order', () => {
    const mask = hookMaskOf({
      shouldHandle: '/',
      onResponse: () => {},
      onAuthorize: () => true,
    } as RouteHandler);
    expect(describeHookMask(mask)).toBe('onAuthorize, onResponse');
  });

  it('reads "none" when nothing is declared', () => {
    expect(describeHookMask(HookMask.NONE)).toBe('none');
  });
});
