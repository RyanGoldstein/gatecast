/**
 * `network.protocol.version` on `proxy.http.requests` / `.request.duration`,
 * read back through a real meter: `1.1`, `2`, and `3` for a request that came
 * through an HTTP/3 pipe — which reaches Node as HTTP/1.1, so the version is
 * read from the socket, not the parser. The Rust twin is
 * `crates/gatecast-proxy/tests/telemetry.rs`.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createServer, request as httpRequest, type Server } from 'node:http';
import { connect } from 'node:http2';
import type { AddressInfo } from 'node:net';
import { metrics } from '@opentelemetry/api';
import { MeterProvider, InMemoryMetricExporter, PeriodicExportingMetricReader, AggregationTemporality } from '@opentelemetry/sdk-metrics';
import { startServer, type StartServerResult } from '../src/server.js';
import { serveHttp3Pipe, type Http3Pipe } from '../src/h3-socket.js';

const exporter = new InMemoryMetricExporter(AggregationTemporality.CUMULATIVE);
const reader = new PeriodicExportingMetricReader({ exporter, exportIntervalMillis: 60_000 });

async function total(name: string, attrs: Record<string, string>): Promise<number> {
  await reader.forceFlush();
  const latest = exporter.getMetrics().at(-1);
  let sum = 0;
  for (const scope of latest?.scopeMetrics ?? []) {
    for (const metric of scope.metrics) {
      if (metric.descriptor.name !== name) continue;
      for (const point of metric.dataPoints) {
        if (Object.entries(attrs).every(([k, v]) => point.attributes[k] === v)) {
          const value = point.value as number | { count: number };
          sum += typeof value === 'number' ? value : value.count;
        }
      }
    }
  }
  return sum;
}

let backend: Server;
let proxy: StartServerResult;
let port: number;

beforeAll(async () => {
  // ⚠ Before the first `getInstruments()`, which binds to the meter global then.
  metrics.setGlobalMeterProvider(new MeterProvider({ readers: [reader] }));
  backend = createServer((_req, res) => res.end('ok'));
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  proxy = await startServer({
    // Plaintext HTTP/2 (prior knowledge) is opt-in.
    h2c: true,
    port: 0,
    logPrefix: 'protocol-telemetry',
    handlersDir: false,
    hooks: { messaging: true },
    builtinPlugins: false,
    backends: { default: `http://127.0.0.1:${(backend.address() as AddressInfo).port}` },
  });
  port = (proxy.server.address() as AddressInfo).port;
});

afterAll(async () => {
  await proxy.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  backend.close();
});

/** Wait until the request's `finally` has recorded it. */
async function recorded(version: string, before: number): Promise<number> {
  for (let i = 0; i < 100; i++) {
    const now = await total('proxy.http.requests', { 'network.protocol.version': version });
    if (now > before) return now - before;
    await new Promise((r) => setTimeout(r, 10));
  }
  return 0;
}

describe('network.protocol.version', () => {
  it('HTTP/1.1 is 1.1', async () => {
    const before = await total('proxy.http.requests', { 'network.protocol.version': '1.1' });
    await new Promise<void>((resolve, reject) => {
      httpRequest({ host: '127.0.0.1', port, path: '/one' }, (res) => { res.resume(); res.on('end', () => resolve()); })
        .on('error', reject).end();
    });
    expect(await recorded('1.1', before)).toBe(1);
  });

  it('HTTP/2 is 2, on the duration histogram too', async () => {
    const before = await total('proxy.http.requests', { 'network.protocol.version': '2' });
    const durations = await total('proxy.http.request.duration', { 'network.protocol.version': '2' });
    const session = connect(`http://127.0.0.1:${port}`);
    await new Promise<void>((resolve, reject) => {
      const stream = session.request({ ':path': '/two' });
      stream.on('data', () => {});
      stream.on('end', () => resolve());
      stream.on('error', reject);
    });
    session.close();
    expect(await recorded('2', before)).toBe(1);
    expect(await total('proxy.http.request.duration', { 'network.protocol.version': '2' })).toBe(durations + 1);
  });

  it('HTTP/3 (through the pipe, as HTTP/1.1 bytes) is 3', async () => {
    const before = await total('proxy.http.requests', { 'network.protocol.version': '3' });
    const inbound: (Buffer | null)[] = [Buffer.from('GET /three HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n')];
    let out = '';
    const pipe: Http3Pipe = {
      read: async () => (inbound.length ? inbound.shift()! : await new Promise<null>(() => {})),
      write: async (chunk) => { out += chunk.toString('latin1'); },
      end: async () => {},
    };
    serveHttp3Pipe(proxy.server, pipe, '127.0.0.1', 50000);
    expect(await recorded('3', before)).toBe(1);
    expect(out).toMatch(/^HTTP\/1\.1 200/);
  });
});
