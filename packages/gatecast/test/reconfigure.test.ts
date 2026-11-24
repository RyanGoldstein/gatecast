/**
 * Changing a running proxy without a restart.
 *
 * ⚠ Every test here is about a write endpoint that alters how requests are
 * served. The interesting assertions are the refusals.
 */
import { createServer, type Server } from 'node:http';
import { afterEach, describe, expect, it } from 'vitest';

import { startServer } from '../src/server.js';
import { next } from '../src/hooks.js';

let started: Array<{ stop(o?: never): Promise<void> }> = [];
let servers: Server[] = [];
afterEach(async () => {
  for (const s of started) await s.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 } as never);
  for (const s of servers) s.close();
  started = []; servers = [];
});

async function boot(surfaces?: Record<string, unknown>) {
  const backend = createServer((_req, res) => {
    res.writeHead(200, { 'alt-svc': 'h3=":8443"; ma=3600' });
    res.end('ok');
  });
  servers.push(backend);
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  const backendPort = (backend.address() as { port: number }).port;

  const result = await startServer({
    port: 0,
    backends: { default: `http://127.0.0.1:${backendPort}` },
    logPrefix: 'rc-test',
    handlersDir: false,
    hooks: { onRequest: () => next },
    ...(surfaces ? { surfaces } : {}),
  } as never);
  started.push(result as never);
  return { result, port: (result.server.address() as { port: number }).port };
}

const withConfig = { main: { endpoints: ['config'], proxy: true } };

describe('the config endpoint', () => {
  it('⚠ is NOT served unless a surface declares it', async () => {
    // The gate. It is in no default list and not in BACKEND_ENDPOINTS, so a
    // deployment has to put it somewhere on purpose — reaching it means being
    // able to change how every request is served.
    //
    // ⚠ Asserting on the BODY, not the status. A control path no surface hosts
    // falls through to the proxying pipeline and is forwarded to the backend,
    // which answers 200 — so a status check passes whether the endpoint is
    // enabled or not, and proves nothing. What must be true is that the PROXY
    // did not serve it.
    const { port } = await boot();
    const res = await fetch(`http://127.0.0.1:${port}/_proxy/config`);
    expect(await res.text()).toBe('ok');
  });

  it('⚠ a POST to it is not APPLIED when the surface does not declare it', async () => {
    // The half that matters. Forwarding a GET is harmless; silently applying a
    // write would mean the gate was decorative.
    const { result, port } = await boot();
    await fetch(`http://127.0.0.1:${port}/x`);
    expect(result.runtime().http3Backends).toEqual(['default']);

    await fetch(`http://127.0.0.1:${port}/_proxy/config`, {
      method: 'POST',
      body: JSON.stringify({ http3OptOut: ['default'] }),
    });

    // Unchanged: the request went upstream as ordinary traffic.
    expect(result.runtime().http3OptedOut).not.toContain('default');
  });

  it('reports the overrides in effect', async () => {
    const { port } = await boot(withConfig);
    const res = await fetch(`http://127.0.0.1:${port}/_proxy/config`);
    expect(res.status).toBe(200);
    const body = await res.json() as { overrides: Record<string, string[]> };
    expect(body.overrides.http3OptOut).toEqual([]);
  });

  it('⚠ opts a backend out, and the change TAKES EFFECT', async () => {
    const { result, port } = await boot(withConfig);

    // Learn that the backend speaks HTTP/3...
    await fetch(`http://127.0.0.1:${port}/x`);
    expect(result.runtime().http3Backends).toEqual(['default']);

    // ...then take it out of service without a restart. This is the case the
    // endpoint exists for: an operator watching a backend fail over QUIC
    // cannot wait for a release, and by then the advertisement is learned.
    const res = await fetch(`http://127.0.0.1:${port}/_proxy/config`, {
      method: 'POST',
      body: JSON.stringify({ http3OptOut: ['default'] }),
    });
    expect(res.status).toBe(200);

    expect(result.runtime().http3Backends).toEqual([]);
    expect(result.runtime().http3OptedOut).toContain('default');
  });

  it('⚠ REFUSES an unknown backend rather than ignoring it', async () => {
    // A typo that silently did nothing is the worst outcome here: the operator
    // believes the backend is out of service, watches the graph, and sees it
    // keep failing.
    const { port } = await boot(withConfig);
    const res = await fetch(`http://127.0.0.1:${port}/_proxy/config`, {
      method: 'POST',
      body: JSON.stringify({ http3OptOut: ['deafult'] }),
    });
    expect(res.status).toBe(400);
    expect((await res.json() as { error: string }).error).toContain('deafult');
  });

  it('refuses a body that is not JSON', async () => {
    const { port } = await boot(withConfig);
    const res = await fetch(`http://127.0.0.1:${port}/_proxy/config`, {
      method: 'POST', body: 'not json',
    });
    expect(res.status).toBe(400);
  });

  it('⚠ allowing a backend again does NOT resume the old advertisement', async () => {
    // It must be re-learned. Resuming would act on a decision taken before
    // whatever caused the opt-out — the one thing known to be wrong.
    const { result, port } = await boot(withConfig);
    await fetch(`http://127.0.0.1:${port}/x`);

    await fetch(`http://127.0.0.1:${port}/_proxy/config`,
      { method: 'POST', body: JSON.stringify({ http3OptOut: ['default'] }) });
    await fetch(`http://127.0.0.1:${port}/_proxy/config`,
      { method: 'POST', body: JSON.stringify({ http3Allow: ['default'] }) });

    expect(result.runtime().http3Backends).toEqual([]);
    expect(result.runtime().http3OptedOut).not.toContain('default');
  });

  it('refuses a method that is neither GET nor POST', async () => {
    const { port } = await boot(withConfig);
    const res = await fetch(`http://127.0.0.1:${port}/_proxy/config`, { method: 'DELETE' });
    expect(res.status).toBe(405);
  });
});
