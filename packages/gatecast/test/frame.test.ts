/**
 * The frame page (`<prefix>/frame.html`, docs/SHARED-CONNECTION.md case 2):
 * served only with an origin allowlist that does not admit everyone, only to
 * a page naming an allowed origin, with `frame-ancestors` naming exactly the
 * allowlist. Rust twin: tests in gatecast-core and gatecast-proxy, held to
 * `test/fixtures/frame.json`.
 */
import { afterEach, describe, expect, it } from 'vitest';
import { readFileSync } from 'node:fs';
import type { AddressInfo } from 'node:net';
import { startServer, type StartServerResult } from '../src/server.js';
import { bundlePath, frameCsp, frameHtml } from '../src/surfaces.js';

const fixture = JSON.parse(readFileSync(new URL('./fixtures/frame.json', import.meta.url), 'utf8')) as {
  workerFile: string; html: string; csp: { origins: string[]; expect: string | null }[];
};

let server: StartServerResult | undefined;
afterEach(async () => { await server?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }); server = undefined; });

async function gateway(allowedOrigins?: string[]): Promise<string> {
  server = await startServer({ port: 0, logPrefix: 'frame', handlersDir: false, auth: false, backends: { default: 'http://127.0.0.1:9' }, hooks: { name: 'rooms', shouldHandle: '/', auth: false, messaging: true }, ...(allowedOrigins ? { allowedOrigins } : {}) });
  return `http://127.0.0.1:${(server.server.address() as AddressInfo).port}`;
}

describe('the frame page', () => {
  it('is the worker\'s, by path', () => {
    for (const path of ['/_/frame.html', '/_/frame', '/_/frame.html?origin=x']) {
      expect(bundlePath(path, '/_')).toEqual({ endpoint: 'worker', types: false, frame: true });
    }
    expect(bundlePath('/_/framed', '/_')).toBeUndefined();
  });

  it('is the same HTML and policy as Rust makes (the shared fixture)', () => {
    expect(frameHtml(fixture.workerFile)).toBe(fixture.html);
    for (const c of fixture.csp) expect(frameCsp(c.origins) ?? null).toBe(c.expect);
  });

  it('is served to an allowed origin, with frame-ancestors naming the allowlist', async () => {
    const base = await gateway(['https://app.example.com', 'https://*.example.org']);
    const res = await fetch(`${base}/_/frame.html?origin=${encodeURIComponent('https://app.example.com')}`);
    expect(res.status).toBe(200);
    expect(res.headers.get('content-security-policy')).toBe(
      "default-src 'none'; script-src 'unsafe-inline'; worker-src 'self'; frame-ancestors https://app.example.com https://*.example.org",
    );
    expect(await res.text()).toContain('new SharedWorker("./worker.');
  });

  it('is not served to an origin off the allowlist, or with none named', async () => {
    const base = await gateway(['https://app.example.com']);
    expect((await fetch(`${base}/_/frame.html?origin=${encodeURIComponent('https://evil.example')}`)).status).toBe(404);
    expect((await fetch(`${base}/_/frame.html`)).status).toBe(404);
  });

  it('is not served without an allowlist, or with one admitting any origin', async () => {
    let base = await gateway();
    expect((await fetch(`${base}/_/frame.html?origin=${encodeURIComponent('https://app.example.com')}`)).status).toBe(404);
    await server!.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    base = await gateway(['*']);
    expect((await fetch(`${base}/_/frame.html?origin=${encodeURIComponent('https://app.example.com')}`)).status).toBe(404);
  });
});
