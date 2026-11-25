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
      { name: 'a', path: '/a', priority: 2, backend: 'web' },
      { name: 'b', host: ['b.example.com'], priority: 1, backend: 'web' },
    ]);
  });

  it.each([
    ['hooks', { shouldHandle: '/h', onRequest: () => ({ kind: 'next' }) }],
    ['messaging', { shouldHandle: '/m', messaging: true }],
    ['transcoding', { shouldHandle: '/t', transcode: { spec: {}, expose: 'grpc' } }],
    ['auth', { shouldHandle: '/x', auth: 'oidc' }],
    ['auth (route default)', { shouldHandle: '/x', auth: undefined }],
    ['a principal match', { shouldHandle: '/x', matchPrincipal: () => true }],
    ['a backend with a base path', { shouldHandle: '/x', backend: 'based' }],
    ['an unknown backend', { shouldHandle: '/x', backend: 'nope' }],
    ['an inline backend', { shouldHandle: '/x', backend: { url: 'http://x' } }],
  ])('a route with %s is handed over (jsOnly), keeping its place', (_label, handler) => {
    const plan = planNativeRoutes([entry('r', handler), entry('plain', { shouldHandle: '/p' })], backends);
    expect(plan.routes[0]).toMatchObject({ name: 'r', jsOnly: true });
    expect(plan.served).toEqual(['plain']);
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
    [{ auth: 'oidc' }, /default auth/],
    [{ authPaths: ['/private'] }, /authPaths/],
    [{ authPaths: 'a,b' }, /authPaths/],
  ])('%j turns native serving off', (options, reason) => {
    expect(nativeServingBlocker(options as never)).toMatch(reason);
  });

  it('none of them: native serving on', () => {
    expect(nativeServingBlocker({ auth: false, authPaths: [] })).toBeUndefined();
  });
});
