import { describe, it, expect, vi } from 'vitest';
import {
  BACKEND_ENDPOINTS,
  CONTROL_ENDPOINTS,
  FRONTEND_ENDPOINTS,
  dedicatedPorts,
  resolveSurfaces,
  surfaceFor,
  warnAboutSurfaces,
} from '../src/surfaces.js';

const byName = (surfaces: ReturnType<typeof resolveSurfaces>, name: string) =>
  surfaces.find((s) => s.name === name)!;

describe('resolveSurfaces — defaults', () => {
  it('hosts every endpoint on one proxying surface when nothing is configured', () => {
    const [main] = resolveSurfaces({ proxyPort: 3000 });
    expect(main.name).toBe('main');
    expect(main.port).toBe(3000);
    expect(main.proxy).toBe(true);
    expect([...main.endpoints].sort()).toEqual([...CONTROL_ENDPOINTS].sort());
  });

  it('is untrusted by default — trust is never implicit', () => {
    expect(resolveSurfaces({ proxyPort: 3000 })[0].trusted).toBe(false);
  });
});

describe('resolveSurfaces — explicit surfaces', () => {
  const surfaces = () => resolveSurfaces({
    proxyPort: 3000,
    surfaces: {
      public: { endpoints: ['client', 'worker', 'message'], proxy: true },
      internal: { port: 3001, endpoints: ['publish', 'callback'], auth: 'internal', trusted: true },
    },
  });

  it('resolves ports, sharing the proxy port when none is given', () => {
    expect(byName(surfaces(), 'public').port).toBe(3000);
    expect(byName(surfaces(), 'internal').port).toBe(3001);
  });

  it('marks a surface with its own port as dedicated', () => {
    expect(byName(surfaces(), 'public').dedicated).toBe(false);
    expect(byName(surfaces(), 'internal').dedicated).toBe(true);
  });

  it('carries auth and trust through', () => {
    const internal = byName(surfaces(), 'internal');
    expect(internal.auth).toBe('internal');
    expect(internal.trusted).toBe(true);
  });

  it('reports which surface hosts an endpoint', () => {
    expect(surfaceFor(surfaces(), 'publish')?.name).toBe('internal');
    expect(surfaceFor(surfaces(), 'client')?.name).toBe('public');
  });

  it('lists the ports needing their own server', () => {
    expect(dedicatedPorts(surfaces())).toEqual([3001]);
  });

  it('splits publish from callback — the arrangement the old model could not express', () => {
    // SNS delivers to publish from public AWS addresses, so it cannot live on an
    // internal-only surface; callback must. The old backend/frontend pair welded
    // them together.
    const split = resolveSurfaces({
      proxyPort: 3000,
      surfaces: {
        public: { endpoints: ['client', 'worker', 'message'], proxy: true },
        ingest: { prefix: '/_ingest', endpoints: ['publish'] },
        internal: { port: 3001, endpoints: ['callback'], trusted: true },
      },
    });
    expect(surfaceFor(split, 'publish')?.port).toBe(3000);
    expect(surfaceFor(split, 'callback')?.port).toBe(3001);
  });
});

describe('resolveSurfaces — configuration that cannot mean anything', () => {
  it('refuses two surfaces claiming the same endpoint', () => {
    expect(() => resolveSurfaces({
      proxyPort: 3000,
      surfaces: { a: { endpoints: ['publish'] }, b: { port: 3001, endpoints: ['publish'] } },
    })).toThrow(/claimed by both surface "a" and surface "b"/);
  });

  it('refuses an unknown endpoint name rather than ignoring it', () => {
    expect(() => resolveSurfaces({
      proxyPort: 3000,
      surfaces: { a: { endpoints: ['publsh' as never] } },
    })).toThrow(/unknown control endpoint "publsh"/);
  });

  it('refuses two surfaces both claiming to serve proxied traffic', () => {
    // `find` would take the first and leave the second declared-but-inert.
    expect(() => resolveSurfaces({
      proxyPort: 3000,
      surfaces: {
        a: { endpoints: ['message'], proxy: true },
        b: { port: 3001, endpoints: ['publish'], proxy: true },
      },
    })).toThrow(/all set `proxy: true`.*only one surface can serve proxied traffic/s);
  });

  it('allows two surfaces to share a port and prefix when their endpoints differ', () => {
    // Not ambiguous: dispatch is by endpoint and each endpoint has exactly one
    // owner. This is how `controlPath: { backend: 3001, frontend: 3001 }` — one
    // port serving both groups — expresses itself.
    const resolved = resolveSurfaces({
      proxyPort: 3000,
      surfaces: {
        a: { port: 3001, endpoints: ['publish', 'callback'] },
        b: { port: 3001, endpoints: ['message'] },
      },
    });
    expect(surfaceFor(resolved, 'publish')?.name).toBe('a');
    expect(surfaceFor(resolved, 'message')?.name).toBe('b');
    expect(dedicatedPorts(resolved)).toEqual([3001]);
  });

  it('allows two surfaces on one port with different prefixes', () => {
    expect(() => resolveSurfaces({
      proxyPort: 3000,
      surfaces: {
        a: { endpoints: ['publish'], prefix: '/_ingest' },
        b: { endpoints: ['callback'] },
      },
    })).not.toThrow();
  });
});

describe('warnAboutSurfaces', () => {
  it('warns when a trusted surface shares a port with an untrusted one', () => {
    // The configuration that would quietly hand the internet an internal principal.
    const warnings = warnAboutSurfaces(resolveSurfaces({
      proxyPort: 3000,
      surfaces: {
        public: { endpoints: ['message'], proxy: true },
        internal: { prefix: '/_int', endpoints: ['publish'], trusted: true },
      },
    }));
    expect(warnings.join('\n')).toMatch(/trusted but shares port 3000/);
  });

  it('stays quiet when the trusted surface has its own port', () => {
    const warnings = warnAboutSurfaces(resolveSurfaces({
      proxyPort: 3000,
      surfaces: {
        public: { endpoints: ['message'], proxy: true },
        internal: { port: 3001, endpoints: ['publish'], trusted: true },
      },
    }));
    expect(warnings.filter((w) => w.includes('shares port'))).toEqual([]);
  });

  it('warns when a trusted surface also serves proxied traffic', () => {
    const warnings = warnAboutSurfaces(resolveSurfaces({
      proxyPort: 3000,
      surfaces: { both: { endpoints: [...CONTROL_ENDPOINTS], proxy: true, trusted: true } },
    }));
    expect(warnings.join('\n')).toMatch(/trusted and also serves proxied traffic/);
  });

  it('warns about an endpoint no surface hosts', () => {
    const warnings = warnAboutSurfaces(resolveSurfaces({
      proxyPort: 3000,
      surfaces: { only: { endpoints: ['message'], proxy: true } },
    }));
    expect(warnings.join('\n')).toMatch(/no surface hosts the "publish" endpoint/);
  });

  it('warns about a surface that answers nothing', () => {
    const warnings = warnAboutSurfaces(resolveSurfaces({
      proxyPort: 3000,
      surfaces: {
        main: { endpoints: [...CONTROL_ENDPOINTS], proxy: true },
        idle: { port: 3002 },
      },
    }));
    expect(warnings.join('\n')).toMatch(/surface "idle" hosts no endpoints/);
  });
});

describe('resolveSurfaces — endpoint groups split across surfaces', () => {
  // These shapes were previously reachable only through the 2.x `controlPath`
  // sugar. The sugar is gone in 3.0.0; the shapes it produced are still the
  // common ways to split a proxy, so they keep their coverage.

  it('puts every endpoint on one surface with a custom prefix', () => {
    const resolved = resolveSurfaces({
      proxyPort: 3000,
      surfaces: { main: { prefix: '_internal', endpoints: [...CONTROL_ENDPOINTS], proxy: true } },
    });
    expect(resolved).toHaveLength(1);
    expect(resolved[0].prefix).toBe('/_internal');
    expect(resolved[0].endpoints.size).toBe(CONTROL_ENDPOINTS.length);
  });

  it('gives the backend endpoints their own port', () => {
    const resolved = resolveSurfaces({
      proxyPort: 3000,
      surfaces: {
        backend: { port: 3001, endpoints: [...BACKEND_ENDPOINTS] },
        main: { endpoints: [...FRONTEND_ENDPOINTS], proxy: true },
      },
    });
    const backend = byName(resolved, 'backend');
    expect(backend.port).toBe(3001);
    expect([...backend.endpoints].sort()).toEqual([...BACKEND_ENDPOINTS].sort());
    expect(byName(resolved, 'main').proxy).toBe(true);
  });

  it('lets a surface share the proxy port under its own prefix', () => {
    const resolved = resolveSurfaces({
      proxyPort: 3000,
      surfaces: {
        backend: { prefix: '_internal', endpoints: [...BACKEND_ENDPOINTS] },
        main: { endpoints: [...FRONTEND_ENDPOINTS], proxy: true },
      },
    });
    const backend = byName(resolved, 'backend');
    expect(backend.port).toBe(3000);
    expect(backend.dedicated).toBe(false);
    expect(backend.prefix).toBe('/_internal');
  });

  it('leaves the endpoints nobody claimed on the proxying surface', () => {
    const resolved = resolveSurfaces({
      proxyPort: 3000,
      surfaces: {
        backend: { port: 3001, endpoints: [...BACKEND_ENDPOINTS] },
        main: { endpoints: [...FRONTEND_ENDPOINTS], proxy: true },
      },
    });
    expect([...byName(resolved, 'main').endpoints].sort()).toEqual(['client', 'message', 'worker']);
  });

  it('splits both groups onto their own ports', () => {
    const resolved = resolveSurfaces({
      proxyPort: 3000,
      surfaces: {
        backend: { port: 3001, endpoints: [...BACKEND_ENDPOINTS] },
        frontend: { port: 3002, endpoints: [...FRONTEND_ENDPOINTS] },
        main: { endpoints: [], proxy: true },
      },
    });
    expect(dedicatedPorts(resolved)).toEqual([3001, 3002]);
    expect(byName(resolved, 'main').endpoints.size).toBe(0);
  });
});

describe('endpoints derived from route capabilities', () => {
  it('serves only readiness when nothing is realtime', () => {
    // The apm/metrics-only shape. An endpoint nothing needs should not be
    // reachable — the message bus was served on a telemetry hostname for
    // exactly as long as these existed with no route using them. Readiness is
    // the one every surface taking traffic needs (docs/READINESS.md).
    const [surface] = resolveSurfaces({ proxyPort: 3000, capabilities: {} });
    expect([...surface.endpoints]).toEqual(['ready']);
  });

  it('the browser tools without messaging: the script and worker, not the write path', () => {
    const [surface] = resolveSurfaces({ proxyPort: 3000, capabilities: { browserTools: true } });
    expect([...surface.endpoints].sort()).toEqual(['client', 'ready', 'worker']);
  });

  it('a transport alone serves publish — a publisher-only node', () => {
    const [surface] = resolveSurfaces({ proxyPort: 3000, capabilities: { pubsub: true } });
    expect([...surface.endpoints].sort()).toEqual(['publish', 'ready']);
  });

  it('realtime WITHOUT a transport serves no publish endpoint', () => {
    // Local fan-out is the optimisation that skips a hop for subscribers on this
    // pod, not a standalone feature — every transport excludes them precisely
    // because the local half already happened. Serving publish with no transport
    // would reach only co-located subscribers on a multi-replica deployment, and
    // silently. Absent beats silently lossy.
    const [surface] = resolveSurfaces({ proxyPort: 3000, capabilities: { messaging: true } });
    expect([...surface.endpoints].sort()).toEqual(['callback', 'client', 'message', 'ready', 'worker']);
    expect(surface.endpoints.has('publish')).toBe(false);
  });

  it('realtime plus a transport serves the full set', () => {
    const [surface] = resolveSurfaces({
      proxyPort: 3000, capabilities: { messaging: true, pubsub: true },
    });
    expect([...surface.endpoints].sort()).toEqual(
      ['callback', 'client', 'message', 'publish', 'ready', 'worker'],
    );
  });

  it('places backend endpoints on the trusted surface and browser ones elsewhere', () => {
    const surfaces = resolveSurfaces({
      proxyPort: 3000,
      capabilities: { messaging: true, pubsub: true },
      surfaces: {
        public: { proxy: true },
        internal: { port: 3001, trusted: true, auth: 'internal' },
      },
    });
    const byName = Object.fromEntries(surfaces.map((s) => [s.name, [...s.endpoints].sort()]));
    // The split is intrinsic to the endpoint, not to the deployment; `trusted`
    // is the deployment's half of the answer and is already declared.
    expect(byName.internal).toEqual(['callback', 'publish']);
    expect(byName.public).toEqual(['client', 'message', 'ready', 'worker']);
  });

  it('keeps everything on one surface when none is trusted', () => {
    const surfaces = resolveSurfaces({
      proxyPort: 3000,
      capabilities: { messaging: true, pubsub: true },
      surfaces: { only: { proxy: true } },
    });
    expect([...surfaces[0].endpoints].sort()).toEqual(
      ['callback', 'client', 'message', 'publish', 'ready', 'worker'],
    );
  });

  it('an explicit endpoint list still wins over derivation', () => {
    // Derivation is a default, not a policy: a deployment that has enumerated
    // its endpoints has said something deliberate.
    const surfaces = resolveSurfaces({
      proxyPort: 3000,
      capabilities: { messaging: true },
      surfaces: { main: { proxy: true, endpoints: ['message'] } },
    });
    expect([...surfaces[0].endpoints]).toEqual(['message']);
  });
});

describe('warnAboutSurfaces and the path filter', () => {
  it('⚠ an unhosted endpoint the path filter refuses is said as refused, not forwarded', async () => {
    const { createPathFilter } = await import('../src/paths.js');
    const surfaces = resolveSurfaces({ proxyPort: 3000, capabilities: {} });
    const refused = warnAboutSurfaces(surfaces, createPathFilter({ deny: ['/_/publish'] }));
    expect(refused.find((w) => w.includes('"publish"'))).toMatch(/the path filter refuses it \(404\)/);
    expect(refused.find((w) => w.includes('"callback"'))).toMatch(/FORWARDED/);
    expect(warnAboutSurfaces(surfaces).find((w) => w.includes('"publish"'))).toMatch(/FORWARDED/);
  });
});
