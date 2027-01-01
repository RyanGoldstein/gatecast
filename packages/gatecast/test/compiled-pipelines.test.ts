/**
 * Route pipelines are COMPILED once, not built per request — ⇄ Rust
 * `crates/gatecast-proxy/tests/compiled.rs`:
 *
 * - every request on a route runs the same compiled pipeline object;
 * - a module's per-request state lives in the context (`locals`), so one
 *   request's CORS origin never reaches another's response;
 * - a reconfigure swaps the whole table, and requests keep being served.
 */
import { createServer, type Server } from 'node:http';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { respond } from '../src/module.js';
import { createProxyHandler, type ProxyHandler } from '../src/proxy.js';
import { createRouter } from '../src/router.js';
import type { ResolvedRoute } from '../src/router.js';

const answer = () => respond(200, Buffer.from('ok'));
const config = { port: 0, backends: { default: 'http://127.0.0.1:9' }, stripPrefix: '' };

let servers: Server[] = [];
afterEach(() => {
  for (const server of servers) server.close();
  servers = [];
});

async function serve(): Promise<{ handler: ProxyHandler; base: string }> {
  const handler = createProxyHandler(config, createRouter([
    { name: 'web', shouldHandle: '/web/**', cors: { origins: ['app.example.com'] }, onRequest: answer },
  ]));
  const server = createServer((req, res) => { void handler(req, res); });
  servers.push(server);
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  return { handler, base: `http://127.0.0.1:${(server.address() as { port: number }).port}` };
}

describe('compiled route pipelines', () => {
  it('every request on a route runs the SAME compiled pipeline', async () => {
    const { handler, base } = await serve();
    const lookup = vi.spyOn(handler.pipelines, 'for');
    for (let i = 0; i < 3; i += 1) expect((await fetch(`${base}/web/page`)).status).toBe(200);
    const pipelines = lookup.mock.results.map((result) => result.value);
    expect(pipelines).toHaveLength(3);
    expect(new Set(pipelines).size).toBe(1);
    expect(pipelines[0].modules.map((m: { name: string }) => m.name)).toEqual(['respond', 'cors', 'authorize', 'hooks', 'forward']);
  });

  it('keeps per-request state with its request', async () => {
    const { base } = await serve();
    const allowed = await fetch(`${base}/web/page`, { headers: { origin: 'https://app.example.com' } });
    expect(allowed.headers.get('access-control-allow-origin')).toBe('https://app.example.com');
    // The same compiled cors module; this request offered no origin.
    const plain = await fetch(`${base}/web/page`);
    expect(plain.headers.get('access-control-allow-origin')).toBeNull();
  });

  it('a reconfigure swaps the whole table', async () => {
    const { handler, base } = await serve();
    const lookup = vi.spyOn(handler.pipelines, 'for');
    await fetch(`${base}/web/page`);
    const route = lookup.mock.calls[0][0] as ResolvedRoute;
    const before = lookup.mock.results[0].value;
    const [swapped] = handler.pipelines.compile([route], 'reconfigure');
    expect(swapped).not.toBe(before);
    expect(handler.pipelines.for(route)).toBe(swapped);
    expect((await fetch(`${base}/web/page`)).status).toBe(200);
  });
});
