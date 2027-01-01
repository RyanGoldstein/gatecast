import { describe, it, expect } from 'vitest';
import { createRequire } from 'node:module';
import {
  endpointsFor,
  resolveSurfaces,
  dedicatedPorts,
  surfacesOn,
  warnAboutSurfaces,
  isControlPathElsewhere,
  controlEndpointAt,
  CONTROL_ENDPOINTS,
  BACKEND_ENDPOINTS,
  FRONTEND_ENDPOINTS,
  type RouteCapabilities,
  type SurfaceConfig,
} from '../../src/surfaces.js';
import { normaliseAuth } from '../../src/auth/registry.js';
import { logPrefix, setLogPrefix } from '../../src/log.js';
import { nativeAvailable } from '../../src/native.js';

/**
 * Control-endpoint derivation and placement, TypeScript against Rust.
 *
 * Derivation is the security property: an endpoint nothing needs should not be
 * reachable. `publish` and `callback` existing on a deployment with no route
 * using them is what made a telemetry hostname serve an anonymous message bus —
 * so the two implementations agreeing on "none at all" matters as much as
 * agreeing on the populated cases.
 */

interface NativeSurfaces {
  endpointsFor(messaging: boolean, pubsub: boolean, browserTools?: boolean): string[];
  surfacesReplay(request: string): string;
}

function loadNative(): NativeSurfaces {
  const require = createRequire(import.meta.url);
  return require('@gatecast/native') as NativeSurfaces;
}

/** Canonical order, so two lists of the same endpoints compare equal. */
const canonical = (endpoints: Iterable<string>): string[] =>
  [...endpoints].sort(
    (a, b) =>
      (CONTROL_ENDPOINTS as readonly string[]).indexOf(a) -
      (CONTROL_ENDPOINTS as readonly string[]).indexOf(b),
  );

const CAPABILITIES = [
  { messaging: false, pubsub: false },
  { messaging: true, pubsub: false },
  { messaging: false, pubsub: true },
  { messaging: true, pubsub: true },
];

describe('endpoint derivation — TypeScript vs Rust', () => {
  const available = nativeAvailable();

  it.skipIf(!available)('agrees on every capability combination', () => {
    const native = loadNative();
    for (const { messaging, pubsub } of CAPABILITIES) {
      const js = canonical(endpointsFor({ messaging, pubsub }));
      const rust = canonical(native.endpointsFor(messaging, pubsub));
      expect(rust, `messaging=${messaging} pubsub=${pubsub}`).toEqual(js);
    }
  });

  it.skipIf(!available)('both derive ONLY readiness from no capabilities', () => {
    // Agreement on near-emptiness specifically: two implementations that both
    // served `publish` unconditionally would agree perfectly and both be wrong.
    const native = loadNative();
    expect([...endpointsFor({})]).toEqual(['ready']);
    expect(native.endpointsFor(false, false)).toEqual(['ready']);
  });

  it.skipIf(!available)('both serve the browser tools without messaging: client and worker, not message', () => {
    const native = loadNative();
    expect([...endpointsFor({ browserTools: true })].sort()).toEqual(['client', 'ready', 'worker']);
    expect([...native.endpointsFor(false, false, true)].sort()).toEqual(['client', 'ready', 'worker']);
  });

  it.skipIf(!available)('both require a TRANSPORT for publish, not just messaging', () => {
    // Serving it without one serves an optimisation with nothing to optimise:
    // beyond one replica it silently reaches only co-located subscribers.
    const native = loadNative();
    expect([...endpointsFor({ messaging: true, pubsub: false })]).not.toContain('publish');
    expect(native.endpointsFor(true, false)).not.toContain('publish');
  });

  it.skipIf(!available)('agrees on the audience of every endpoint', () => {
    // Placement follows from the audience, so the two lists have to match or
    // every placement decision diverges downstream.
    const native = loadNative();
    const all = native.endpointsFor(true, true);
    const backend = all.filter((e) => (BACKEND_ENDPOINTS as readonly string[]).includes(e));
    const frontend = all.filter((e) => (FRONTEND_ENDPOINTS as readonly string[]).includes(e));
    expect(canonical(backend)).toEqual(canonical(BACKEND_ENDPOINTS));
    expect(canonical(frontend)).toEqual(canonical(FRONTEND_ENDPOINTS));
    // Nothing is in neither list but readiness, which goes with the surface
    // taking traffic (docs/READINESS.md).
    expect(all.filter((e) => !backend.includes(e) && !frontend.includes(e))).toEqual(['ready']);
  });
});

/**
 * Whole resolutions, TypeScript against Rust (`gatecast_core::surfaces`): every
 * surface's port, prefix, endpoints, auth, TLS, trust and `dedicated`; the
 * dedicated ports; the proxy port's surfaces in dispatch order; every startup
 * warning, word for word; and, for a set of probe paths, which surface's
 * endpoint each addresses and whether it is refused as belonging elsewhere.
 * Refusals are compared too — an error is the answer for a configuration that
 * cannot mean anything, and both engines must refuse the same ones.
 */
interface Case {
  label: string;
  surfaces?: Record<string, SurfaceConfig>;
  capabilities?: RouteCapabilities;
}

const PROBES = [
  '/_/publish/a/b', '/_/publish/', '/_/publish/t?x=1', '/_/callback/c1/sig', '/_/callback/c1',
  '/_/message/c1', '/_/client.js', '/_/client', '/_/client.js?v=2', '/_/worker.js',
  '/_/config', '/_ops/config', '/_ingest/publish/t', '/_hooks/callback/c/s', '/_api/client.js', '/anything',
  // The peer transport's listener rides on the surface hosting callback (docs/PEER-TRANSPORT.md).
  '/_/peer', '/_/peer?x=1', '/_/peers', '/_/peer/x', '/_hooks/peer',
];

const ALL: RouteCapabilities = { messaging: true, pubsub: true };

const CASES: Case[] = [
  { label: 'nothing declared, no capabilities (everything)' },
  { label: 'nothing declared, derived', capabilities: ALL },
  { label: 'nothing declared, none needed', capabilities: {} },
  { label: 'single', surfaces: { main: { proxy: true } }, capabilities: ALL },
  { label: 'public+trusted', surfaces: { public: { proxy: true }, internal: { port: 3001, trusted: true, auth: 'internal' } }, capabilities: ALL },
  { label: 'trusted-declared-first', surfaces: { internal: { port: 3001, trusted: true }, public: { proxy: true } }, capabilities: { messaging: true } },
  { label: 'two-untrusted', surfaces: { a: { proxy: true }, b: { port: 3002 } }, capabilities: ALL },
  {
    label: 'four surfaces, three ports, own prefixes',
    surfaces: {
      public: { proxy: true, endpoints: ['message', 'client', 'worker'] },
      ingest: { port: 3001, prefix: '_ingest/', trusted: true, auth: ['internal', 'mtls'], endpoints: ['publish'] },
      hooks: { port: 3002, prefix: '/_hooks', tls: false, auth: false, endpoints: ['callback'] },
      ops: { prefix: '/_ops', auth: { methods: ['internal'], required: false }, endpoints: ['config'] },
    },
  },
  {
    label: 'shared port, nested prefixes',
    surfaces: { outer: { prefix: '/_', proxy: true, endpoints: ['client'] }, inner: { prefix: '/_/in', endpoints: ['message'] } },
  },
  { label: 'trusted sharing a public port (warns)', surfaces: { public: { proxy: true }, internal: { trusted: true } }, capabilities: ALL },
  { label: 'trusted and proxying (warns)', surfaces: { main: { proxy: true, trusted: true } }, capabilities: ALL },
  { label: 'answers nothing (warns)', surfaces: { main: { proxy: true }, idle: { port: 3005, endpoints: [] } }, capabilities: { messaging: true } },
  { label: 'explicit list opts every surface out', surfaces: { public: { proxy: true }, internal: { port: 3001, trusted: true, endpoints: ['publish'] } }, capabilities: ALL },
  { label: 'duplicate endpoints collapse', surfaces: { main: { proxy: true, endpoints: ['message', 'message', 'callback'] } } },
  { label: 'REFUSED: unknown endpoint', surfaces: { main: { proxy: true, endpoints: ['pubish' as never] } } },
  { label: 'REFUSED: one endpoint, two surfaces', surfaces: { a: { proxy: true, endpoints: ['publish'] }, b: { port: 3001, endpoints: ['publish'] } } },
  { label: 'REFUSED: two proxying surfaces', surfaces: { a: { proxy: true }, b: { port: 3001, proxy: true } } },
  { label: 'REFUSED: proxying on its own port', surfaces: { public: { port: 3009, proxy: true } } },
];

function typescriptAnswer(c: Case): unknown {
  let resolved;
  try {
    resolved = resolveSurfaces({ proxyPort: 3000, surfaces: c.surfaces, capabilities: c.capabilities });
  } catch (err) {
    return { error: (err as Error).message };
  }
  return {
    resolved: resolved.map((s) => ({
      name: s.name, port: s.port, prefix: s.prefix, tls: s.tls ?? null,
      endpoints: canonical(s.endpoints),
      auth: s.auth === undefined ? null : normaliseAuth(s.auth, undefined),
      trusted: s.trusted, proxy: s.proxy, dedicated: s.dedicated,
    })),
    dedicatedPorts: dedicatedPorts(resolved),
    onProxyPort: surfacesOn(resolved, 3000).map((s) => s.name),
    warnings: warnAboutSurfaces(resolved),
    elsewhere: Object.fromEntries(PROBES.map((p) => [p, isControlPathElsewhere(p, resolved, 3000)])),
    at: Object.fromEntries(PROBES.map((p) => [p, Object.fromEntries(
      resolved.flatMap((s) => { const e = controlEndpointAt(p, s); return e ? [[s.name, e]] : []; }),
    )])),
  };
}

describe.runIf(nativeAvailable())('surface resolution — TypeScript vs Rust', () => {
  it('⚠ the same resolution, warnings, refusals and path answers for every case', () => {
    const before = logPrefix();
    setLogPrefix('dp');
    try {
      for (const c of CASES) {
        const request = {
          proxyPort: 3000,
          capabilities: c.capabilities,
          surfaces: Object.entries(c.surfaces ?? {}).map(([name, config]) => ({ name, ...config })),
          probes: PROBES,
          pfx: 'dp',
        };
        const rust = JSON.parse(loadNative().surfacesReplay(JSON.stringify(request))) as unknown;
        expect(rust, c.label).toEqual(typescriptAnswer(c));
      }
    } finally {
      setLogPrefix(before);
    }
  });

  it('every refusal case IS refused (not two engines agreeing to accept)', () => {
    for (const c of CASES.filter((x) => x.label.startsWith('REFUSED'))) {
      expect(typescriptAnswer(c), c.label).toHaveProperty('error');
    }
  });
});
