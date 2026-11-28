/**
 * Which routes the native listener serves itself (`planNativeRoutes`): only
 * ones it can serve EXACTLY as the JavaScript pipeline would, in the
 * JavaScript router's precedence, stopping at the first route it cannot match.
 */
import { describe, expect, it } from 'vitest';
import { nativeServingBlocker, planNativeRoutes } from '../src/native-tcp.js';

const backends = { web: 'http://127.0.0.1:8080', based: 'http://127.0.0.1:8080/base', default: 'https://api.example.com' };
const entry = (name: string, handler: Record<string, unknown>) => ({ file: `${name}.js`, handler: { name, auth: false, backend: 'web', ...handler } });

describe('planNativeRoutes', () => {
  it('serves plain routes, in this router\'s order (Rust sorts by priority, highest first)', () => {
    const plan = planNativeRoutes([entry('a', { shouldHandle: '/a' }), entry('b', { shouldHandle: { host: ['b.example.com'] } })], backends);
    expect(plan.served).toEqual(['a', 'b']);
    expect(plan.routes).toEqual([
      { name: 'a', path: '/a', priority: 2, backend: 'web', auth: false },
      { name: 'b', host: ['b.example.com'], priority: 1, backend: 'web', auth: false },
    ]);
  });

  it.each([
    ['hooks', { shouldHandle: '/h', onRequest: () => ({ kind: 'next' }) }],
    ['messaging', { shouldHandle: '/m', messaging: true }],
    ['transcoding', { shouldHandle: '/t', transcode: { spec: {}, expose: 'grpc' } }],
    ['auth no native method covers', { shouldHandle: '/x', auth: 'oidc' }],
    ['a custom auth method', { shouldHandle: '/x', auth: 'tenant' }],
    ['onAuthorize', { shouldHandle: '/x', auth: 'oidc', onAuthorize: () => true }],
    ['per-route authConfig', { shouldHandle: '/x', auth: 'oidc', authConfig: { oidc: { audience: 'x' } } }],
    ['an auth spec with fields Rust does not read', { shouldHandle: '/x', auth: { methods: ['oidc'], via: 'x' } }],
    ['a principal match', { shouldHandle: '/x', matchPrincipal: () => true }],
    ['a backend with a base path', { shouldHandle: '/x', backend: 'based' }],
    ['an unknown backend', { shouldHandle: '/x', backend: 'nope' }],
    ['an inline backend', { shouldHandle: '/x', backend: { url: 'http://x' } }],
  ])('a route with %s is handed over (jsOnly), keeping its place', (_label, handler) => {
    const plan = planNativeRoutes([entry('r', handler), entry('plain', { shouldHandle: '/p' })], backends);
    expect(plan.routes[0]).toMatchObject({ name: 'r', jsOnly: true });
    expect(plan.served).toEqual(['plain']);
  });

  describe('auth', () => {
    const oidc = { methods: new Set(['oidc', 'internal']), authPathsRequire: false };
    const plan = (handler: Record<string, unknown>, auth: Parameters<typeof planNativeRoutes>[3]) =>
      planNativeRoutes([entry('r', { shouldHandle: '/r', ...handler })], backends, undefined, auth);

    it.each([
      ['a method Rust performs', { auth: 'oidc' }, 'oidc'],
      ['several it performs', { auth: ['internal', 'oidc'] }, ['internal', 'oidc']],
      ['an optional spec', { auth: { methods: ['oidc'], required: false } }, { methods: ['oidc'], required: false }],
    ])('%s is served, its selector passed as written', (_label, handler, selector) => {
      const { routes, served } = plan(handler, oidc);
      expect(served).toEqual(['r']);
      expect(routes[0]).toMatchObject({ auth: selector, backend: 'web' });
    });

    it('⚠ one method it does not perform hands the whole route over (no partial selector)', () => {
      expect(plan({ auth: ['oidc', 'mtls'] }, oidc).routes[0]).toMatchObject({ jsOnly: true });
    });

    it('a route naming none uses the default: served when Rust performs it, handed over when not', () => {
      expect(plan({ auth: undefined }, { ...oidc, defaultMethod: 'oidc' }).served).toEqual(['r']);
      expect(plan({ auth: undefined }, { ...oidc, defaultMethod: 'oidc' }).routes[0]).not.toHaveProperty('auth');
      expect(plan({ auth: undefined }, { ...oidc, defaultMethod: 'tenant' }).routes[0]).toMatchObject({ jsOnly: true });
      expect(plan({ auth: undefined }, oidc).served).toEqual(['r']);
    });

    it('⚠ authPaths can require the default on ANY route, auth: false included', () => {
      const auth = { ...oidc, defaultMethod: 'tenant', authPathsRequire: true };
      expect(plan({ auth: false }, auth).routes[0]).toMatchObject({ jsOnly: true });
      expect(plan({ auth: 'oidc' }, auth).routes[0]).toMatchObject({ jsOnly: true });
      expect(plan({ auth: false }, { ...auth, defaultMethod: 'oidc' }).served).toEqual(['r']);
    });
  });

  it('⚠ stops at the first route Rust cannot MATCH: a later plain route could be claimed by it', () => {
    const plan = planNativeRoutes([
      entry('first', { shouldHandle: '/first' }),
      entry('regex', { shouldHandle: /^\/r/ }),
      entry('later', { shouldHandle: '/later' }),
    ], backends);
    expect(plan.routes.map((r) => r.name)).toEqual(['first']);
    expect(plan.served).toEqual(['first']);
  });

  it.each([
    ['a function', () => true],
    ['a header other than host', { 'x-tenant': 'a' }],
    ['host plus another header', { host: 'a.example.com', 'x-tenant': 'a' }],
  ])('%s is not expressible in Rust', (_label, shouldHandle) => {
    expect(planNativeRoutes([entry('x', { shouldHandle })], backends).routes).toEqual([]);
  });

  it('a server-wide blocker hands every route over, saying why', () => {
    const plan = planNativeRoutes([entry('a', { shouldHandle: '/a' })], backends, 'stripPrefix is set');
    expect(plan).toMatchObject({ served: [], disabled: 'stripPrefix is set', routes: [{ name: 'a', jsOnly: true }] });
  });
});

describe('nativeServingBlocker', () => {
  it.each([
    [{ stripPrefix: '/api' }, /stripPrefix/],
    [{ upstreamTls: { ca: 'x' } }, /upstreamTls/],
  ])('%j turns native serving off', (options, reason) => {
    expect(nativeServingBlocker(options as never)).toMatch(reason);
  });

  it('none of them: native serving on', () => {
    expect(nativeServingBlocker({})).toBeUndefined();
  });
});
