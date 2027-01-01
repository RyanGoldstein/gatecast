/**
 * The browser bundles by version (both listeners): `client.js` redirects to
 * `client.<hash>.js`, cached five minutes; a versioned URL is cached a year,
 * immutable; a hash this build does not have gets this build's bytes,
 * uncached (a page from another build, mid-rollout). The client names its
 * worker by the worker's hash. `bundlePath` is held to the shared corpus
 * `test/fixtures/bundle-paths.json` (Rust: `crates/gatecast-core/tests/bundle_paths.rs`).
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { request as httpRequest, type IncomingMessage } from 'node:http';
import { readFileSync } from 'node:fs';
import type { AddressInfo } from 'node:net';
import { bundlePath } from '../src/surfaces.js';
import { bundleHash, buildBrowserBundles } from '../src/browser-bundle.js';
import { startServer, type StartServerResult } from '../src/server.js';
import { nativeAvailable } from '../src/native.js';

const corpus = JSON.parse(readFileSync(new URL('./fixtures/bundle-paths.json', import.meta.url), 'utf8')) as {
  cases: { path: string; expect: null | { endpoint: string; types: boolean; hash?: string } }[];
};

describe('bundlePath (shared corpus)', () => {
  it.each(corpus.cases.map((c) => [c.path, c.expect] as const))('%s', (path, expected) => {
    expect(bundlePath(path, '/_') ?? null).toEqual(expected);
  });
});

describe('bundleHash and the bundles', () => {
  it('16 hex digits of the SHA-256; the client carries its worker\'s', () => {
    expect(bundleHash('abc')).toBe('ba7816bf8f01cfea');
    const b = buildBrowserBundles({ controlPrefix: '_v', connectionPath: '/' });
    expect(b.hashes).toEqual({ client: bundleHash(b.clientJs), worker: bundleHash(b.workerJs), types: bundleHash(b.clientTypes), yjs: bundleHash(b.yjsJs) });
    // The embedded Yjs is its own asset: never inside the client or the worker.
    expect(b.yjsJs.toString()).toContain('__gatecastYjs');
    expect(b.clientJs.toString()).not.toContain('Yjs was already imported');
    expect(b.workerJs.toString()).not.toContain('Yjs was already imported');
    expect(b.clientJs.toString()).toContain(`"workerHash":"${b.hashes.worker}"`);
    expect(b.workerJs.toString()).not.toContain('workerHash');
  });
});

interface Reply { status: number; headers: IncomingMessage['headers']; body: string }

const engines = nativeAvailable() ? (['javascript', 'native'] as const) : (['javascript'] as const);

describe.each(engines)('served by version (%s listener)', (engine) => {
  let server: StartServerResult;
  beforeAll(async () => {
    server = await startServer({
      port: 0, logPrefix: `versioned-${engine}`, handlersDir: false, hooks: { name: 'x', auth: false },
      backends: { default: 'http://127.0.0.1:9' },
      surfaces: { main: { proxy: true, endpoints: ['client', 'worker'] } },
      ...(engine === 'native' ? { listener: { engine: 'native' as const } } : {}),
    });
  });
  afterAll(async () => {
    await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  });

  const get = (path: string): Promise<Reply> => new Promise((resolve, reject) => {
    httpRequest({ host: '127.0.0.1', port: (server.server.address() as AddressInfo).port, path, agent: false }, (res) => {
      // Decoded once: a multi-byte character may be split across chunks.
      const chunks: Buffer[] = [];
      res.on('data', (c: Buffer) => { chunks.push(c); });
      res.on('end', () => resolve({ status: res.statusCode!, headers: res.headers, body: Buffer.concat(chunks).toString() }));
    }).on('error', reject).end();
  });

  it('⚠ client.js redirects to the versioned URL, cached five minutes; that one a year, immutable', async () => {
    const redirect = await get('/_/client.js');
    expect(redirect.status).toBe(302);
    expect(redirect.headers['cache-control']).toBe('public, max-age=300');
    const location = String(redirect.headers.location);
    expect(location).toMatch(/^client\.[0-9a-f]{16}\.js$/);
    expect((await get('/_/client')).headers.location).toBe(location);

    const script = await get(`/_/${location}`);
    expect(script.status).toBe(200);
    expect(script.headers['cache-control']).toBe('public, max-age=31536000, immutable');
    expect(script.headers['content-type']).toBe('application/javascript');
    expect(script.headers.etag).toBe(`"${location.split('.')[1]}"`);
    expect(bundleHash(script.body)).toBe(location.split('.')[1]);
    expect(script.headers['x-typescript-types']).toMatch(/^\.\/client\.[0-9a-f]{16}\.d\.ts$/);

    const types = await get(`/_/${String(script.headers['x-typescript-types']).slice(2)}`);
    expect([types.status, types.headers['cache-control']]).toEqual([200, 'public, max-age=31536000, immutable']);
  });

  it('⚠ a hash this build does not have: this build\'s bytes, never cached', async () => {
    const current = String((await get('/_/client.js')).headers.location);
    const other = await get('/_/client.0000000000000000.js');
    expect(other.status).toBe(200);
    expect(other.headers['cache-control']).toBe('no-cache');
    expect(other.body).toBe((await get(`/_/${current}`)).body);
    expect((await get('/_/worker.0000000000000000.js')).headers['cache-control']).toBe('no-cache');
  });

  it('the worker: by its hash a year; worker.js and client.d.ts as they are, five minutes', async () => {
    const script = (await get(`/_/${String((await get('/_/client.js')).headers.location)}`)).body;
    const workerHash = /"workerHash":"([0-9a-f]{16})"/.exec(script)?.[1];
    expect(workerHash).toBeDefined();
    const worker = await get(`/_/worker.${workerHash}.js`);
    expect([worker.status, worker.headers['cache-control']]).toEqual([200, 'public, max-age=31536000, immutable']);
    expect(bundleHash(worker.body)).toBe(workerHash);
    const plain = await get('/_/worker.js');
    expect([plain.status, plain.headers['cache-control'], plain.body]).toEqual([200, 'public, max-age=300', worker.body]);
    const types = await get('/_/client.d.ts');
    expect([types.status, types.headers['cache-control']]).toEqual([200, 'public, max-age=300']);
  });

  it('⚠ the embedded Yjs: yjs.js redirects to its versioned URL, cached as the client is', async () => {
    const redirect = await get('/_/yjs.js');
    expect([redirect.status, redirect.headers['cache-control']]).toEqual([302, 'public, max-age=300']);
    const location = String(redirect.headers.location);
    expect(location).toMatch(/^yjs\.[0-9a-f]{16}\.js$/);
    expect((await get('/_/yjs')).headers.location).toBe(location);
    const script = await get(`/_/${location}`);
    expect([script.status, script.headers['cache-control'], script.headers['content-type']]).toEqual([200, 'public, max-age=31536000, immutable', 'application/javascript']);
    expect(script.headers.etag).toBe(`"${location.split('.')[1]}"`);
    expect(bundleHash(script.body)).toBe(location.split('.')[1]);
    expect(script.headers['x-typescript-types']).toBeUndefined();
    expect(script.body.startsWith('/*! Yjs, embedded by gatecast')).toBe(true);
    const other = await get('/_/yjs.0000000000000000.js');
    expect([other.status, other.headers['cache-control'], other.body]).toEqual([200, 'no-cache', script.body]);
  });
});
