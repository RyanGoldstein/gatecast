import { describe, it, expect } from 'vitest';
import { readFileSync } from 'node:fs';
import {
  describePolicy,
  describePolicyData,
  summaryData,
  type PolicySummaryData,
  describeRouteAuth,
  describeShouldHandle,
  type PolicySummaryInput,
} from '../src/policy-summary.js';
import { createAuthPathPolicy, createPathFilter } from '../src/paths.js';
import { createOriginPolicy } from '../src/origins.js';
import { resolveSurfaces, type SurfaceConfig } from '../src/surfaces.js';
import type { RouteHandler } from '../src/hooks.js';

function input(overrides: Partial<PolicySummaryInput> = {}): PolicySummaryInput {
  return {
    routes: [],
    programmaticHooks: false,
    availableAuth: [],
    authPaths: createAuthPathPolicy(),
    pathFilter: createPathFilter(),
    surfaces: resolveSurfaces({ proxyPort: 3000 }),
    proxyPort: 3000,
    ...overrides,
  };
}

/** Build surfaces for a summary test. */
const withSurfaces = (surfaces: Record<string, SurfaceConfig>) =>
  resolveSurfaces({ proxyPort: 3000, surfaces });

const route = (file: string, handler: Partial<RouteHandler>) => ({
  file,
  handler: { shouldHandle: '/', ...handler } as RouteHandler,
});

const render = (i: PolicySummaryInput) => describePolicy(i).join('\n');

describe('describeShouldHandle', () => {
  it('renders a header matcher', () => {
    expect(describeShouldHandle({ host: /messages\./ })).toBe('host=/messages\\./');
  });
  it('renders a string and a regexp path', () => {
    expect(describeShouldHandle('/api')).toBe('path /api');
    expect(describeShouldHandle(/^\/api/)).toBe('path /^\\/api/');
  });
  it('renders a predicate without trying to stringify it', () => {
    expect(describeShouldHandle(() => true)).toBe('<predicate>');
  });
});

describe('describeRouteAuth', () => {
  it('names the route’s own plugin', () => {
    expect(describeRouteAuth({ shouldHandle: '/', auth: 'oidc' } as RouteHandler)).toBe('oidc');
  });
  it('calls out an explicit opt-out', () => {
    expect(describeRouteAuth({ shouldHandle: '/', auth: false } as RouteHandler))
      .toBe('NONE (route sets auth: false)');
  });
  it('shows the inherited default', () => {
    expect(describeRouteAuth({ shouldHandle: '/' } as RouteHandler, 'oidc'))
      .toBe('oidc (server default)');
  });
  it('is explicit when nothing applies', () => {
    expect(describeRouteAuth({ shouldHandle: '/' } as RouteHandler))
      .toBe('NONE (no default configured)');
  });
});

describe('describePolicy', () => {
  it('lists each route with the file that declares it', () => {
    // Knowing a route is open is half an answer without knowing where to fix it.
    const out = render(input({
      routes: [route('messages.js', { auth: 'oidc', shouldHandle: { host: /messages\./ } })],
      defaultAuth: 'oidc',
    }));
    expect(out).toContain('messages.js');
    expect(out).toContain('host=/messages\\./');
    expect(out).toContain('auth: oidc');
  });

  it('includes the unmatched fall-through, which no route row covers', () => {
    const out = render(input({
      routes: [route('a.js', { auth: false })],
      defaultAuth: 'oidc',
    }));
    expect(out).toContain('(unmatched)');
    expect(out).toMatch(/\(unmatched\).*auth: oidc/);
  });

  it('flags a route that opted out of authentication', () => {
    const out = render(input({ routes: [route('metrics.js', { auth: false })], defaultAuth: 'oidc' }));
    expect(out).toContain('NONE (route sets auth: false)');
  });

  it('reports path auth separately, as an override rather than a column', () => {
    // A path rule is matched per URL and a route matches many URLs, so folding it
    // into the route column would be a neater answer that happened to be wrong.
    const out = render(input({
      routes: [route('a.js', { auth: false })],
      defaultAuth: 'oidc',
      authPaths: createAuthPathPolicy({ require: ['/admin'], public: ['/health'] }),
    }));
    expect(out).toContain('path auth: require=[/admin] public=[/health]');
    expect(out).toContain('require overrides the auth column above');
  });

  it('omits the override note when only public paths are set', () => {
    const out = render(input({
      defaultAuth: 'oidc',
      authPaths: createAuthPathPolicy({ public: ['/health'] }),
    }));
    expect(out).toContain('public=[/health]');
    expect(out).not.toContain('require overrides');
  });

  it('states the path filter, or that there is none', () => {
    expect(render(input())).toContain('path filter: none — every path is served');
    expect(render(input({ pathFilter: createPathFilter({ deny: ['/x'], status: 404 }) })))
      .toContain('path filter: deny=[/x] → 404');
  });

  it('lists the surfaces with their ports, endpoints and trust', () => {
    const out = render(input({
      surfaces: withSurfaces({
        public: { endpoints: ['client', 'worker', 'message'], proxy: true },
        internal: { port: 3001, endpoints: ['publish', 'callback'], auth: 'internal', trusted: true },
      }),
    }));
    expect(out).toContain('surfaces (2):');
    expect(out).toMatch(/public.*:3000 \(shared\)/);
    expect(out).toMatch(/internal.*:3001/);
    expect(out).toContain('TRUSTED');
    expect(out).toContain('auth: internal');
  });

  it('calls out an unprotected publish surface in plain terms', () => {
    // The consequence, not the setting name — this is the line someone needs to
    // understand at a glance during an incident.
    expect(render(input())).toContain('any caller that can reach it may publish to any topic');
  });

  it('⚠ says the path filter refuses publish, rather than warning that anyone may publish', () => {
    // fd-proxy denies /_/publish on its public surface: the guard is real, and
    // the old warning read as an open message bus during an incident review.
    const out = render(input({ pathFilter: createPathFilter({ deny: ['/_/publish'] }) }));
    expect(out).not.toContain('may publish to any topic');
    expect(out).toContain('the path filter refuses /_/publish (404) — nothing can publish there');
    // A deny that does not cover it still warns.
    expect(render(input({ pathFilter: createPathFilter({ deny: ['/_/other'] }) }))).toContain('may publish to any topic');
  });

  it('stays quiet when publish sits on a trusted surface', () => {
    const out = render(input({
      surfaces: withSurfaces({
        public: { endpoints: ['message'], proxy: true },
        internal: { port: 3001, endpoints: ['publish'], trusted: true },
      }),
    }));
    expect(out).not.toContain('may publish to any topic');
  });

  it('stays quiet when the publish surface authenticates', () => {
    const out = render(input({
      surfaces: withSurfaces({
        public: { endpoints: ['message'], proxy: true },
        ingest: { prefix: '/_ingest', endpoints: ['publish'], auth: 'internal' },
      }),
    }));
    expect(out).not.toContain('may publish to any topic');
  });

  it('warns when no surface hosts publish at all', () => {
    const out = render(input({
      surfaces: withSurfaces({ public: { endpoints: ['message'], proxy: true } }),
    }));
    expect(out).toContain('no surface hosts "publish"');
  });

  it('⚠ stays quiet about publish when no pub-sub transport is in use: nothing crosses instances', () => {
    const out = render(input({
      surfaces: withSurfaces({ public: { endpoints: ['message'], proxy: true } }),
      pubsub: false,
    }));
    expect(out).not.toContain('no surface hosts "publish"');
  });

  it('warns loudly when nothing is authenticated', () => {
    expect(render(input())).toContain('WARNING: nothing is authenticated');
  });

  it('says so when auth plugins exist but none is in use', () => {
    const out = render(input({ availableAuth: ['oidc', 'internal'] }));
    expect(out).toContain('WARNING: nothing is authenticated (plugins available: oidc, internal)');
  });

  it('does not warn about authentication when a server default is set', () => {
    expect(render(input({ defaultAuth: 'oidc' }))).not.toContain('nothing is authenticated');
  });

  it('does not warn about authentication when only a route authenticates', () => {
    expect(render(input({ routes: [route('a.js', { auth: 'oidc' })] })))
      .not.toContain('nothing is authenticated');
  });

  it('does not warn about authentication when only AUTH_PATHS authenticates', () => {
    const out = render(input({
      defaultAuth: 'oidc',
      authPaths: createAuthPathPolicy({ require: ['/admin'] }),
    }));
    expect(out).not.toContain('nothing is authenticated');
  });

  it('describes programmatic hooks rather than inventing route rows', () => {
    const out = render(input({ programmaticHooks: true, defaultAuth: 'token' }));
    expect(out).toContain('routes: programmatic hooks — auth: token');
  });

  it('⚠ a programmatic route\'s own auth and messaging are reported (an attached gateway\'s were not)', () => {
    const out = render(input({ programmaticHooks: true, hooks: { auth: 'app', messaging: true }, availableAuth: ['app'] }));
    expect(out).toContain('routes: programmatic hooks — auth: app');
    expect(out).toContain('messaging (WebSocket + SSE): programmatic hooks');
    expect(out).not.toContain('nothing is authenticated');
    expect(render(input({ programmaticHooks: true, hooks: { auth: false }, defaultAuth: 'oidc' }))).toContain('auth: NONE (the route sets auth: false)');
  });

  it('an attached gateway\'s shared surface is shown on the app\'s server, not a port it never bound', () => {
    expect(render(input({ sharedOn: "the app's server" }))).toContain("the app's server (shared)");
    expect(render(input({ sharedOn: ':3100' }))).toContain(':3100 (shared)');
    expect(render(input())).toContain(':3000 (shared)');
  });

  it('explains that no handlers means everything falls through', () => {
    expect(render(input())).toContain('routes: none loaded — every request falls through');
  });
});

describe('origin allowlist', () => {
  it('reports the absence of one, and why that matters', () => {
    // The interesting state. Nothing else in this summary reveals that the only
    // cross-site protection is a cookie attribute set in another codebase.
    const out = render(input());
    expect(out).toContain('origin allowlist: none');
    expect(out).toContain('SameSite');
  });

  it('lists the configured origins and their reach', () => {
    const out = render(input({
      originPolicy: createOriginPolicy({ allow: 'https://app.example.com' }),
    }));
    expect(out).toContain('origin allowlist: allow=[https://app.example.com]');
    expect(out).toContain('not to proxied traffic');
  });

  it('notes when the header is required', () => {
    const out = render(input({
      originPolicy: createOriginPolicy({ allow: 'https://a.com', required: true }),
    }));
    expect(out).toContain('(Origin required)');
  });

  it('warns that a wildcard enforces nothing', () => {
    // Active but useless is the failure mode worth shouting about: it looks
    // configured, so nobody looks again.
    const out = render(input({ originPolicy: createOriginPolicy({ allow: '*' }) }));
    expect(out).toContain('WARNING: "*" permits any origin');
  });
});

describe('describePolicy — transport-wrapping hooks', () => {
  it('says nothing when neither hook is supplied', () => {
    expect(render(input())).not.toMatch(/transport hooks/);
  });

  it('names each supplied hook and what it wraps', () => {
    const out = render(input({
      transportHooks: { onPublish: true, decodePublishMessage: true },
    }));
    expect(out).toMatch(/transport hooks:.*publish → onPublish/);
    expect(out).toMatch(/decode → decodePublishMessage/);
    expect(out).toMatch(/next\(\)/);
  });

  it('names only the hook that was actually supplied', () => {
    const out = render(input({
      transportHooks: { onPublish: true, decodePublishMessage: false },
    }));
    expect(out).toMatch(/publish → onPublish/);
    expect(out).not.toMatch(/decodePublishMessage/);
  });
});

describe('describePolicyData (fixtures/policy-summary.json, shared with Rust)', () => {
  // The rendering both runtimes share: `gatecast_core::policy_summary::describe_policy`
  // is held to the same file by crates/gatecast-core/tests/policy_summary.rs.
  const fixture = JSON.parse(
    readFileSync(new URL('./fixtures/policy-summary.json', import.meta.url), 'utf8'),
  ) as { cases: Array<{ name: string; data: PolicySummaryData; lines: string[] }> };

  it('covers enough cases to reach every branch', () => {
    expect(fixture.cases.length).toBeGreaterThanOrEqual(6);
  });

  for (const testCase of fixture.cases) {
    it(testCase.name, () => {
      expect(describePolicyData(testCase.data)).toEqual(testCase.lines);
    });
  }

  it('describePolicy is describePolicyData over summaryData', () => {
    const i = input({ routes: [route('a.js', { auth: 'oidc', messaging: true })], defaultAuth: 'oidc' });
    expect(describePolicy(i)).toEqual(describePolicyData(summaryData(i)));
  });
});
