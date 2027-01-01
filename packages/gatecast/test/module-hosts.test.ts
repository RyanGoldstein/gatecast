/**
 * The engine rule against the shared corpus `fixtures/module-hosts.json`
 * (Rust: `crates/gatecast-core/tests/module_hosts.rs`): which modules of a
 * route need Node, the warning printed under Node, and the refusal
 * `gatecast-server` prints — the same text in both runtimes.
 */
import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';

import {
  NATIVE_PUBSUB_TRANSPORTS,
  createNodeModuleWarner,
  declaredHost,
  nodeModuleRefusal,
  nodeModuleWarning,
  nodeModulesOf,
  portable,
  type ModuleHostOptions,
} from '../src/module-host.js';
import type { RouteHandler } from '../src/types.js';

interface Case {
  name: string;
  route: string;
  handler: Record<string, unknown>;
  options?: { defaultAuth?: string; defaultPubsub?: string };
  modules: { module: string; host: 'node'; why: string }[];
  warnings: string[];
  refusals: string[];
}

const corpus = JSON.parse(readFileSync(new URL('./fixtures/module-hosts.json', import.meta.url), 'utf8')) as {
  options: { builtinAuth: string[]; plugins: Record<string, 'node' | 'portable'> };
  cases: Case[];
};

/** `'fn'` a function, `'portable-fn'` one declared portable, anything else as written. */
function build(value: unknown): unknown {
  if (value === 'fn') return () => undefined;
  if (value === 'portable-fn') return portable(() => undefined);
  if (Array.isArray(value)) return value;
  if (value !== null && typeof value === 'object') {
    return Object.fromEntries(Object.entries(value).map(([key, v]) => [key, build(v)]));
  }
  return value;
}

function optionsFor(testCase: Case): ModuleHostOptions {
  const plugin = (host: 'node' | 'portable') => (host === 'portable' ? portable(() => undefined) : () => undefined);
  return {
    isBuiltinAuth: (name) => corpus.options.builtinAuth.includes(name),
    authPlugin: (name) => (corpus.options.plugins[name] ? plugin(corpus.options.plugins[name]) : undefined),
    defaultAuth: testCase.options?.defaultAuth,
    isNativePubsub: (name) => NATIVE_PUBSUB_TRANSPORTS.includes(name),
    defaultPubsub: testCase.options?.defaultPubsub,
  };
}

describe('the engine rule, against the shared corpus', () => {
  it('has the cases the Rust half reads', () => {
    expect(corpus.cases.length).toBeGreaterThanOrEqual(10);
  });

  for (const testCase of corpus.cases) {
    it(testCase.name, () => {
      const handler = build(testCase.handler) as Partial<RouteHandler>;
      const found = nodeModulesOf(handler, optionsFor(testCase));
      expect(found).toEqual(testCase.modules);
      expect(found.map((m) => nodeModuleWarning(testCase.route, m.module, m.why))).toEqual(testCase.warnings);
      expect(found.map((m) => nodeModuleRefusal(testCase.route, m.module, m.why))).toEqual(testCase.refusals);
    });
  }
});

describe('portable()', () => {
  it('marks a hook portable without changing what it does', () => {
    const hook = (x: number) => x + 1;
    const marked = portable(hook);
    expect(marked).toBe(hook);
    expect(marked(1)).toBe(2);
    expect(declaredHost(marked)).toBe('portable');
    expect(declaredHost(() => 1)).toBeUndefined();
  });

  it('is not honoured for a hook handed Node objects', () => {
    // `shouldHandle` as a function and `onAuthorize` receive the IncomingMessage.
    const found = nodeModulesOf({ shouldHandle: portable(() => true), onAuthorize: portable(() => true) } as Partial<RouteHandler>);
    expect(found.map((m) => m.module)).toEqual(['router', 'authorize']);
  });
});

describe('the warning under Node', () => {
  it('is printed once per module per route, however often the route compiles', () => {
    const lines: string[] = [];
    const warn = createNodeModuleWarner((line) => lines.push(line));
    const modules = [{ module: 'hooks', host: 'node' as const, why: 'onRequest' }];
    warn('api', modules);
    warn('api', modules);
    warn('web', modules);
    expect(lines).toEqual([
      nodeModuleWarning('api', 'hooks', 'onRequest'),
      nodeModuleWarning('web', 'hooks', 'onRequest'),
    ]);
  });
});
