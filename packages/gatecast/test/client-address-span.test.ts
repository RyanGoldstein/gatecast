/**
 * `client.address` on the request span (`docs/LIMITS.md` §1), on the
 * JavaScript listener and on the native one for a route served in Rust: the
 * socket peer by default; behind a trusted proxy, the hop it wrote; and ⚠ a
 * header from a peer that is not trusted is never read. A `*` in
 * `trustedProxies` refuses to start.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { createServer, request as httpRequest, type Server } from 'node:http';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { context, trace } from '@opentelemetry/api';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { BasicTracerProvider, InMemorySpanExporter, SimpleSpanProcessor } from '@opentelemetry/sdk-trace-base';
import { startServer, type StartServerOptions, type StartServerResult } from '../src/server.js';
import { nativeAvailable } from '../src/native.js';

const spans = new InMemorySpanExporter();
let backend: Server;
let dir: string;
let options: StartServerOptions;
const started: StartServerResult[] = [];

beforeAll(async () => {
  const provider = new BasicTracerProvider();
  provider.addSpanProcessor(new SimpleSpanProcessor(spans));
  trace.setGlobalTracerProvider(provider);
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  backend = createServer((req, res) => { req.resume(); res.end('ok'); });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  dir = mkdtempSync(join(tmpdir(), 'gatecast-client-address-'));
  const routes = join(dir, 'routes');
  mkdirSync(routes);
  writeFileSync(join(routes, 'plain.js'), `export default { name: 'plain', shouldHandle: '/plain', backend: 'web', auth: false };`);
  options = { port: 0, handlersDir: routes, backends: { web: `http://127.0.0.1:${(backend.address() as AddressInfo).port}` } };
});

afterAll(async () => {
  for (const s of started) await s.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  await new Promise<void>((r) => backend.close(() => r()));
  rmSync(dir, { recursive: true, force: true });
});

function get(server: StartServerResult, id: string, headers: Record<string, string>): Promise<void> {
  return new Promise((resolve, reject) => {
    httpRequest({ host: '127.0.0.1', port: (server.server.address() as AddressInfo).port, path: `/plain?case=${id}`, agent: false, headers }, (res) => {
      res.resume();
      res.on('end', () => resolve());
    }).on('error', reject).end();
  });
}

/** The `client.address` of the request span for case `id`. */
async function clientOf(id: string): Promise<unknown> {
  for (let i = 0; i < 50; i++) {
    const span = spans.getFinishedSpans().find((s) => s.name === 'proxy.http.request' && String(s.attributes['http.url']).includes(`case=${id}`));
    if (span) return span.attributes['client.address'];
    await new Promise((r) => setTimeout(r, 20));
  }
  throw new Error(`no request span for ${id}`);
}

const engines = nativeAvailable() ? (['javascript', 'native'] as const) : (['javascript'] as const);

describe.each(engines)('client.address (%s listener)', (engine) => {
  const listener = engine === 'native' ? { listener: { engine: 'native' as const } } : {};
  let open: StartServerResult;
  let behindProxy: StartServerResult;
  let forwarded: StartServerResult;

  beforeAll(async () => {
    const log = vi.spyOn(console, 'log');
    try {
      open = await startServer({ ...options, ...listener, logPrefix: `ca-open-${engine}` });
      // The native case must be Rust's own span, not JavaScript's after a hand-over.
      if (engine === 'native') expect(log.mock.calls.map((c) => String(c[0])).join('\n')).toMatch(/served in Rust: .*plain/);
    } finally {
      log.mockRestore();
    }
    behindProxy = await startServer({ ...options, ...listener, logPrefix: `ca-trusted-${engine}`, clientAddress: { trustedProxies: ['127.0.0.1'] } });
    forwarded = await startServer({ ...options, ...listener, logPrefix: `ca-fwd-${engine}`, clientAddress: { trustedProxies: '127.0.0.1', header: 'forwarded' } });
    started.push(open, behindProxy, forwarded);
  });

  it('the socket peer by default — ⚠ the header is not read', async () => {
    await get(open, `${engine}-open`, { 'x-forwarded-for': '198.51.100.9' });
    expect(await clientOf(`${engine}-open`)).toBe('127.0.0.1');
  });

  it('behind a trusted proxy: the hop it wrote, not the one the client wrote', async () => {
    await get(behindProxy, `${engine}-trusted`, { 'x-forwarded-for': '6.6.6.6, 198.51.100.9' });
    expect(await clientOf(`${engine}-trusted`)).toBe('198.51.100.9');
  });

  it('Forwarded, when that is the header configured', async () => {
    await get(forwarded, `${engine}-fwd`, { forwarded: 'for="[2001:db8::7]:443"', 'x-forwarded-for': '6.6.6.6' });
    expect(await clientOf(`${engine}-fwd`)).toBe('2001:db8::7');
  });
});

describe('trustedProxies at startup', () => {
  it('⚠ refuses `*` and anything that is not an address or CIDR', async () => {
    await expect(startServer({ ...options, logPrefix: 'ca-star', clientAddress: { trustedProxies: ['*'] } })).rejects.toThrow(/trustedProxies/);
    await expect(startServer({ ...options, logPrefix: 'ca-typo', clientAddress: { trustedProxies: ['10.0.0/8'] } })).rejects.toThrow(/trustedProxies/);
  });
});
