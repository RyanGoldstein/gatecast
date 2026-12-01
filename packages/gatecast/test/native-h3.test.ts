/**
 * HTTP/3 under the native listener: QUIC served by the listener's own Rust
 * pipeline — a route Rust serves never enters JavaScript, the rest is handed
 * over as data (`exchange.ts`) — compared with the JavaScript listener, whose
 * QUIC reaches the pipeline as HTTP/1.1 over a pipe (`h3-socket.ts`). Same
 * requests over real HTTP/3; the backend must see the same request, the
 * client the same reply, and both count it as HTTP/3.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { createServer, type IncomingMessage, type Server } from 'node:http';
import { createSocket } from 'node:dgram';
import { execFileSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createRequire } from 'node:module';
import type { AddressInfo } from 'node:net';
import { metrics } from '@opentelemetry/api';
import { AggregationTemporality, InMemoryMetricExporter, MeterProvider, PeriodicExportingMetricReader } from '@opentelemetry/sdk-metrics';
import { startServer, type StartServerResult } from '../src/server.js';
import { nativeAvailable, type NativeHttp3Client } from '../src/native.js';

const exporter = new InMemoryMetricExporter(AggregationTemporality.CUMULATIVE);
const reader = new PeriodicExportingMetricReader({ exporter, exportIntervalMillis: 60_000 });

let dir: string;
let tls: { cert: string; key: string };
let backend: Server;
const seen = new Map<string, Record<string, unknown>>();
/** Requests the backend has begun to receive, by `x-case`. */
const arrived = new Set<string>();

async function freeUdpPort(): Promise<number> {
  const s = createSocket('udp4');
  await new Promise<void>((r) => s.bind(0, '127.0.0.1', () => r()));
  const port = s.address().port;
  await new Promise<void>((r) => s.close(() => r()));
  return port;
}

async function counted(attrs: Record<string, string>): Promise<number> {
  await reader.forceFlush();
  let sum = 0;
  for (const scope of exporter.getMetrics().at(-1)?.scopeMetrics ?? []) {
    for (const metric of scope.metrics) {
      if (metric.descriptor.name !== 'proxy.http.requests') continue;
      for (const point of metric.dataPoints) {
        if (Object.entries(attrs).every(([k, v]) => String(point.attributes[k]) === v)) sum += Number(point.value);
      }
    }
  }
  return sum;
}

beforeAll(async () => {
  metrics.setGlobalMeterProvider(new MeterProvider({ readers: [reader] }));
  dir = mkdtempSync(join(tmpdir(), 'gatecast-native-h3-'));
  execFileSync('openssl', [
    'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', join(dir, 'key.pem'), '-out', join(dir, 'cert.pem'), '-days', '1',
    '-subj', '/CN=localhost', '-addext', 'subjectAltName=DNS:localhost,IP:127.0.0.1', '-addext', 'basicConstraints=critical,CA:FALSE',
  ], { stdio: 'ignore' });
  tls = { cert: readFileSync(join(dir, 'cert.pem'), 'utf8'), key: readFileSync(join(dir, 'key.pem'), 'utf8') };
  backend = createServer((req: IncomingMessage, res) => {
    arrived.add(String(req.headers['x-case']));
    let size = 0;
    req.on('data', (c: Buffer) => { size += c.length; });
    req.on('end', () => {
      seen.set(String(req.headers['x-case']), {
        method: req.method,
        path: req.url,
        size,
        proto: req.headers['x-forwarded-proto'],
        forwardedFor: req.headers['x-forwarded-for'],
        forwarded: (req.headers.forwarded as string | undefined)?.replace(/by=[^;,]+;?/, ''),
        hooked: req.headers['x-hooked'],
      });
      const delay = req.url?.includes('slow') ? 500 : 0;
      setTimeout(() => res.writeHead(200, { 'content-type': 'text/plain' }).end(`backend ${req.url}`), delay);
    });
  });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
}, 20_000);

afterAll(async () => {
  await new Promise<void>((r) => backend.close(() => r()));
  rmSync(dir, { recursive: true, force: true });
});

async function proxy(engine: 'js' | 'native'): Promise<{ server: StartServerResult; h3: number; served: string }> {
  const routes = join(dir, `routes-${engine}`);
  mkdirSync(routes, { recursive: true });
  writeFileSync(join(routes, 'plain.js'), `export default { name: 'plain', shouldHandle: '/plain', backend: 'web', auth: false };`);
  writeFileSync(join(routes, 'hooked.js'), `export default { name: 'hooked', shouldHandle: '/hooked', backend: 'web', auth: false,
    onRequest: (ctx) => { ctx.headers['x-hooked'] = 'yes'; return { kind: 'next' }; } };`);
  const h3 = await freeUdpPort();
  const log = vi.spyOn(console, 'log');
  let server: StartServerResult;
  let served = '';
  try {
    server = await startServer({
      port: 0,
      logPrefix: `native-h3-${engine}`,
      handlersDir: routes,
      backends: { web: `http://127.0.0.1:${(backend.address() as AddressInfo).port}` },
      tls,
      listener: engine === 'native' ? { engine: 'native', http3: true, http3BindPort: h3 } : { http3: true, http3BindPort: h3 },
    });
    served = log.mock.calls.map((c) => String(c[0])).find((l) => l.includes('native listener on tcp/')) ?? '';
  } finally {
    log.mockRestore();
  }
  return { server, h3, served };
}

describe.skipIf(!nativeAvailable())('HTTP/3 under the native listener', () => {
  let js: Awaited<ReturnType<typeof proxy>>;
  let native: Awaited<ReturnType<typeof proxy>>;
  let client: NativeHttp3Client;

  beforeAll(async () => {
    js = await proxy('js');
    native = await proxy('native');
    client = (createRequire(import.meta.url)('@gatecast/native') as {
      Http3Client: { create(o: { caPem: string }): NativeHttp3Client };
    }).Http3Client.create({ caPem: tls.cert });
  }, 20_000);

  afterAll(async () => {
    await js?.server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    await native?.server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  });

  it('the native listener serves QUIC itself (its own port), and the plain route in Rust', () => {
    expect(native.server.http3?.port).toBe(native.h3);
    expect(native.served).toContain('served in Rust: plain');
  });

  async function transcript(h3: number, label: string) {
    const out: [string, unknown][] = [];
    for (const [name, method, path, body] of [
      ['served in Rust', 'GET', '/plain/a?x=1', null],
      ['served in Rust, a streamed body', 'POST', '/plain/upload', Buffer.alloc(256 * 1024, 'q')],
      ['handed over (a hook)', 'GET', '/hooked/b', null],
      ['handed over, a streamed body', 'POST', '/hooked/upload', Buffer.alloc(256 * 1024, 'q')],
      ['no route', 'GET', '/nothing', null],
    ] as const) {
      const id = `${label}:${name}`;
      const r = await client.request(`127.0.0.1:${h3}`, method, `https://localhost${path}`, { 'x-case': id }, body);
      out.push([name, { status: r.status, body: r.body.toString(), backend: seen.get(id) }]);
    }
    return out;
  }

  it('⚠ the same request reaches the backend, and the same reply the client', async () => {
    const fromJs = await transcript(js.h3, 'js');
    const fromNative = await transcript(native.h3, 'native');
    const strip = (t: [string, unknown][]) => t.map(([n, v]) => [n, { ...(v as object), backend: (v as { backend?: object }).backend }]);
    expect(strip(fromNative)).toEqual(strip(fromJs).map(([n, v]) => [n, v]));
    const byName = Object.fromEntries(fromNative) as Record<string, { status: number; backend?: Record<string, unknown> }>;
    expect(byName['served in Rust'].backend).toMatchObject({ path: '/plain/a?x=1', proto: 'https' });
    expect(byName['served in Rust, a streamed body'].backend).toMatchObject({ size: 256 * 1024 });
    expect(byName['handed over (a hook)'].backend).toMatchObject({ hooked: 'yes', proto: 'https' });
    expect(byName['handed over, a streamed body'].backend).toMatchObject({ size: 256 * 1024, hooked: 'yes' });
    expect(byName['no route'].status).toBe(404);
  }, 30_000);

  it('both count the requests as HTTP/3, wherever they were served', async () => {
    const before = await counted({ 'network.protocol.version': '3', route_type: 'proxy' });
    await client.request(`127.0.0.1:${native.h3}`, 'GET', 'https://localhost/plain/count', { 'x-case': 'count-plain' }, null);
    await client.request(`127.0.0.1:${native.h3}`, 'GET', 'https://localhost/hooked/count', { 'x-case': 'count-hooked' }, null);
    await new Promise((r) => setTimeout(r, 50));
    expect(await counted({ 'network.protocol.version': '3', route_type: 'proxy' })).toBe(before + 2);
  });
});

describe.skipIf(!nativeAvailable())('HTTP/3 drain under the native listener', () => {
  it('⚠ stop: a request in flight finishes, an idle connection is told to go (GOAWAY) and closed — not held for the drain timeout', async () => {
    const { server, h3 } = await proxy('native');
    const client = (createRequire(import.meta.url)('@gatecast/native') as {
      Http3Client: { create(o: { caPem: string }): NativeHttp3Client };
    }).Http3Client.create({ caPem: tls.cert });
    // An idle connection, as a browser keeps one.
    expect((await client.request(`127.0.0.1:${h3}`, 'GET', 'https://localhost/plain/warm', { 'x-case': 'warm' }, null)).status).toBe(200);
    const slow = client.request(`127.0.0.1:${h3}`, 'GET', 'https://localhost/plain/slow', { 'x-case': 'slow' }, null);
    // In flight for certain: the backend has it. (A request the server had not
    // yet accepted is, correctly, announced as not processed by the GOAWAY.)
    for (let i = 0; i < 300 && !arrived.has('slow'); i++) await new Promise((r) => setTimeout(r, 10));
    expect(arrived.has('slow')).toBe(true);
    const started = Date.now();
    await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    expect((await slow).status).toBe(200);
    // The drain timeout is 15 s; done once the slow request (500 ms) is.
    expect(Date.now() - started).toBeLessThan(3000);
  }, 20_000);
});

