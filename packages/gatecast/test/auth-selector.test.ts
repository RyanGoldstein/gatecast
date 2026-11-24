import { describe, it, expect } from 'vitest';
import { normaliseAuth, methodsOf } from '../src/auth/registry.js';

/**
 * Methods and requirement are separate settings.
 *
 * The 2.x model collapsed them — `auth: 'oidc'` meant both "use oidc" and
 * "reject anyone oidc cannot identify" — which made two useful things
 * inexpressible: several ways to prove identity on one route, and wanting an
 * identity without demanding one.
 */

describe('normaliseAuth — the 2.x forms still mean what they meant', () => {
  it('a bare name is that method, required', () => {
    expect(normaliseAuth('oidc', undefined)).toEqual({ methods: ['oidc'], required: true });
  });

  it('`false` is no authentication, and ignores the server default', () => {
    expect(normaliseAuth(false, 'oidc')).toEqual({ methods: [], required: false });
  });

  it('omitted inherits the server default, required', () => {
    expect(normaliseAuth(undefined, 'oidc')).toEqual({ methods: ['oidc'], required: true });
  });

  it('omitted with no server default is unauthenticated', () => {
    expect(normaliseAuth(undefined, undefined)).toEqual({ methods: [], required: false });
  });
});

describe('normaliseAuth — the new forms', () => {
  it('a list tries each method in order, required', () => {
    expect(normaliseAuth(['mtls', 'oidc'], undefined))
      .toEqual({ methods: ['mtls', 'oidc'], required: true });
  });

  it('a spec can make authentication OPTIONAL', () => {
    expect(normaliseAuth({ methods: ['oidc'], required: false }, undefined))
      .toEqual({ methods: ['oidc'], required: false });
  });

  it('a spec defaults to required when it does not say', () => {
    // The safer default: forgetting `required` must not quietly open a route.
    expect(normaliseAuth({ methods: ['oidc'] }, undefined))
      .toEqual({ methods: ['oidc'], required: true });
  });

  it('an empty method list is unauthenticated regardless of `required`', () => {
    // Nothing to try means nothing can succeed; requiring it would make the
    // route permanently 403 rather than configurably closed.
    expect(normaliseAuth({ methods: [], required: true }, undefined))
      .toEqual({ methods: [], required: true });
  });
});

describe('methodsOf — startup validation sees every name', () => {
  it('finds names in all selector forms', () => {
    expect(methodsOf('oidc')).toEqual(['oidc']);
    expect(methodsOf(['mtls', 'oidc'])).toEqual(['mtls', 'oidc']);
    expect(methodsOf({ methods: ['a', 'b'], required: false })).toEqual(['a', 'b']);
    expect(methodsOf(false)).toEqual([]);
    expect(methodsOf(undefined)).toEqual([]);
  });

  it('covers every name in a list, not just the first', () => {
    // An unknown name buried in a list must fail at startup rather than on the
    // first request that happens to need it.
    expect(methodsOf(['known', 'typo-here'])).toContain('typo-here');
  });
});
