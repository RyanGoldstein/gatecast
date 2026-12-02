/**
 * What a host application can SEE about the proxy's decisions.
 *
 * ⚠ The library records; only the host knows where metrics go. Everything here
 * exists because the answer was previously "read the startup log, by eye, on
 * one pod".
 */
import { createServer, type Server } from 'node:http';
import { afterEach, describe, expect, it } from 'vitest';

import { startServer } from '../src/server.js';
import { next } from '../src/hooks.js';
import { planRoutePipelines } from '../src/pipeline-plan.js';

let started: Array<{ stop(o?: never): Promise<void> }> = [];
let servers: Server[] = [];
afterEach(async () => {
  for (const s of started) await s.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 } as never);
  for (const s of servers) s.close();
  started = []; servers = [];
});

async function boot(options: Record<string, unknown> = {}) {
  const backend = createServer((_req, res) => { res.writeHead(200); res.end('ok'); });
  servers.push(backend);
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  const port = (backend.address() as { port: number }).port;
  const result = await startServer({
    port: 0,
    backends: { default: `http://127.0.0.1:${port}` },
    logPrefix: 'tel-test',
    handlersDir: false,
    hooks: { onRequest: () => next },
    ...options,
  });
  started.push(result as never);
  return result;
}

describe('planRoutePipelines', () => {
  it('returns the data the log line was built from', () => {
    const plans = planRoutePipelines(
      [{ name: 'api', hasHooks: true, messaging: false }],
      { listener: { engine: 'native' }, available: ['js', 'wasm', 'native'] },
    );
    expect(plans).toHaveLength(1);
    expect(plans[0].name).toBe('api');
    // A hooked route under a native listener crosses into JavaScript.
    expect(plans[0].crossings).toBe(1);
    expect(plans[0].stages.map((s) => s.stage)).toContain('hooks');
  });

  it('⚠ reports HTTP/3 crossings only when they DIFFER', () => {
    // Emitting it always would put a number beside every route that means
    // nothing for most of them, and a dashboard cannot tell "same as TCP" from
    // "nobody measured it".
    const differs = planRoutePipelines(
      [{ name: 'api', hasHooks: true, messaging: false }],
      { listener: { engine: 'js', http3: true }, available: ['js', 'wasm', 'native'] },
    );
    expect(differs[0].crossings).toBe(0);
    expect(differs[0].http3Crossings).toBe(1);

    const same = planRoutePipelines(
      [{ name: 'api', hasHooks: true, messaging: false }],
      { listener: { engine: 'native', http3: true }, available: ['js', 'wasm', 'native'] },
    );
    expect(same[0].http3Crossings).toBeUndefined();
  });
});

describe('StartServerResult.runtime()', () => {
  it('⚠ is a FUNCTION, so it reflects state that changed after startup', async () => {
    // A snapshot captured at boot would be a confident lie the moment a
    // backend advertised HTTP/3 — and these numbers exist because they move.
    const result = await boot();
    expect(typeof result.runtime).toBe('function');
    expect(result.runtime().http3Backends).toEqual([]);
  });

  it('reports a backend opted out at startup', async () => {
    const result = await boot({ http3UpstreamOptOut: ['default'] });
    expect(result.runtime().http3OptedOut).toContain('default');
  });
});

describe('⚠ upstream discovery is actually WIRED', () => {
  it('learns from a real backend response through startServer', async () => {
    // The gap this closes: `proxy.ts` consulted `config.upstreamAltSvc` and
    // nothing ever set it, so every part of the learning path was correct and
    // none of it ran. A unit test of the cache could not have caught that.
    const backend = createServer((_req, res) => {
      res.writeHead(200, { 'alt-svc': 'h3=":8443"; ma=3600', 'content-type': 'text/plain' });
      res.end('ok');
    });
    servers.push(backend);
    await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
    const backendPort = (backend.address() as { port: number }).port;

    const result = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      logPrefix: 'tel-disc',
      handlersDir: false,
      hooks: { onRequest: () => next },
    });
    started.push(result as never);
    const port = (result.server.address() as { port: number }).port;

    expect(result.runtime().http3Backends).toEqual([]);
    await fetch(`http://127.0.0.1:${port}/x`);
    expect(result.runtime().http3Backends).toEqual(['default']);
  }, 20_000); // a real server and backend: under the full gate's load, past 5 s
});
