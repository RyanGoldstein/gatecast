/**
 * The native listener's telemetry, recorded with this process's SDK: the same
 * spans and instruments a request served by the JavaScript listener gets, the
 * `traceparent` a backend receives naming a span that is exported, a handed-
 * over request recorded once, and `proxy.http.in_flight` counting each request
 * once while it runs.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createServer, request as httpRequest, type IncomingMessage, type Server } from 'node:http';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { context, metrics, trace } from '@opentelemetry/api';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { BasicTracerProvider, InMemorySpanExporter, SimpleSpanProcessor, type ReadableSpan } from '@opentelemetry/sdk-trace-base';
import { AggregationTemporality, InMemoryMetricExporter, MeterProvider, PeriodicExportingMetricReader } from '@opentelemetry/sdk-metrics';
import { startServer, type StartServerResult } from '../src/server.js';
import { nativeAvailable } from '../src/native.js';
import { NativeTelemetrySink, traceMode } from '../src/native-telemetry.js';

const spans = new InMemorySpanExporter();
const metricExporter = new InMemoryMetricExporter(AggregationTemporality.CUMULATIVE);
const reader = new PeriodicExportingMetricReader({ exporter: metricExporter, exportIntervalMillis: 60_000 });

/** What the backend saw, by request. */
const seen = new Map<string, string | undefined>();
let backend: Server;
let backendUrl: string;
let dir: string;
let js: StartServerResult;
let native: StartServerResult;

beforeAll(async () => {
  // ⚠ Before the first `getInstruments()` / `getTracer()`, which bind to the globals then.
  metrics.setGlobalMeterProvider(new MeterProvider({ readers: [reader] }));
  const provider = new BasicTracerProvider();
  provider.addSpanProcessor(new SimpleSpanProcessor(spans));
  trace.setGlobalTracerProvider(provider);
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());

  backend = createServer((req: IncomingMessage, res) => {
    req.resume();
    seen.set(String(req.headers['x-case']), req.headers.traceparent as string | undefined);
    const delay = req.url?.includes('slow') ? 400 : 0;
    setTimeout(() => res.writeHead(200, { 'content-type': 'text/plain' }).end('ok'), delay);
  });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  backendUrl = `http://127.0.0.1:${(backend.address() as AddressInfo).port}`;

  dir = mkdtempSync(join(tmpdir(), 'gatecast-native-telemetry-'));
  const routes = join(dir, 'routes');
  mkdirSync(routes);
  writeFileSync(join(routes, 'plain.js'), `export default { name: 'plain', shouldHandle: '/plain', backend: 'web', auth: false };`);
  writeFileSync(join(routes, 'gql.js'), `export default { name: 'gql', shouldHandle: '/graphql', backend: 'web', auth: false, graphql: {} };`);
  writeFileSync(join(routes, 'hooked.js'), `export default { name: 'hooked', shouldHandle: '/hooked', backend: 'web', auth: false, onRequest: () => ({ kind: 'next' }) };`);
  const options = { port: 0, handlersDir: routes, backends: { web: backendUrl } };
  js = await startServer({ ...options, logPrefix: 'telemetry-js' });
  if (nativeAvailable()) native = await startServer({ ...options, logPrefix: 'telemetry-native', listener: { engine: 'native' } });
}, 20_000);

afterAll(async () => {
  await js?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  await native?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  await new Promise<void>((r) => backend.close(() => r()));
  rmSync(dir, { recursive: true, force: true });
});

const portOf = (s: StartServerResult) => (s.server.address() as AddressInfo).port;
const hex = (n: number) => Array.from({ length: n }, () => Math.floor(Math.random() * 16).toString(16)).join('');

function get(server: StartServerResult, path: string, id: string, traceparent?: string): Promise<number> {
  return new Promise((resolve, reject) => {
    httpRequest({ host: '127.0.0.1', port: portOf(server), path, agent: false, headers: { 'x-case': id, ...(traceparent ? { traceparent } : {}) } }, (res) => {
      res.resume();
      res.on('end', () => resolve(res.statusCode!));
    }).on('error', reject).end();
  });
}

async function until<T>(check: () => T | undefined, ms = 3000): Promise<T> {
  const end = Date.now() + ms;
  for (;;) {
    const value = check();
    if (value !== undefined) return value;
    if (Date.now() > end) throw new Error('timed out');
    await new Promise((r) => setTimeout(r, 10));
  }
}

const ofTrace = (traceId: string) => spans.getFinishedSpans().filter((s) => s.spanContext().traceId === traceId);
const parentOf = (s: ReadableSpan) => (s as unknown as { parentSpanId?: string }).parentSpanId;

/** One traced request; the spans its trace holds once both have ended. */
async function traced(server: StartServerResult, path: string) {
  const traceId = hex(32);
  const caller = hex(16);
  const id = `${path}:${traceId}`;
  expect(await get(server, path, id, `00-${traceId}-${caller}-01`)).toBe(200);
  const found = await until(() => {
    const list = ofTrace(traceId);
    return list.filter((s) => s.name === 'proxy.http.request').length >= 1 && list.some((s) => s.name === 'proxy.forwardRequest') ? list : undefined;
  });
  await new Promise((r) => setTimeout(r, 50)); // a duplicate, if any, would arrive by now
  return { spans: ofTrace(traceId), caller, backendTraceparent: seen.get(id), found };
}

/** The shape of a request's trace, ids replaced by their roles. */
function shape(result: Awaited<ReturnType<typeof traced>>) {
  const server = result.spans.find((s) => s.name === 'proxy.http.request')!;
  const client = result.spans.find((s) => s.name === 'proxy.forwardRequest')!;
  return {
    names: result.spans.map((s) => s.name).sort(),
    serverKind: server.kind,
    clientKind: client.kind,
    serverParentIsCaller: parentOf(server) === result.caller,
    clientParentIsServer: parentOf(client) === server.spanContext().spanId,
    backendParentIsClient: result.backendTraceparent?.split('-')[2] === client.spanContext().spanId,
    serverAttributes: Object.keys(server.attributes).sort(),
    clientAttributes: Object.keys(client.attributes).sort(),
  };
}

async function gauge(name: string, attrs: Record<string, string>): Promise<number> {
  await reader.forceFlush();
  let sum = 0;
  for (const scope of metricExporter.getMetrics().at(-1)?.scopeMetrics ?? []) {
    for (const metric of scope.metrics) {
      if (metric.descriptor.name !== name) continue;
      for (const point of metric.dataPoints) {
        if (Object.entries(attrs).every(([k, v]) => String(point.attributes[k]) === v)) sum += Number(point.value);
      }
    }
  }
  return sum;
}

describe.skipIf(!nativeAvailable())('native listener telemetry', () => {
  it('this SDK takes Rust\'s ids (exact)', () => {
    expect(traceMode()).toBe('exact');
  });

  it('⚠ a request served in Rust: the same spans as JavaScript, and the backend\'s parent is an exported span', async () => {
    const fromNative = shape(await traced(native, '/plain/x'));
    const fromJs = shape(await traced(js, '/plain/x'));
    expect(fromNative).toEqual(fromJs);
    expect(fromNative).toMatchObject({
      names: ['proxy.forwardRequest', 'proxy.http.request'],
      serverParentIsCaller: true, clientParentIsServer: true, backendParentIsClient: true,
    });
  });

  it('a GraphQL request\'s span names its operation, on both listeners', async () => {
    for (const server of [js, native]) {
      const traceId = hex(32);
      const res = await fetch(`http://127.0.0.1:${portOf(server)}/graphql`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', traceparent: `00-${traceId}-${hex(16)}-01`, 'x-case': `gql:${traceId}` },
        body: JSON.stringify({ query: 'query Q { a }' }),
      });
      expect(res.status).toBe(200);
      const span = await until(() => ofTrace(traceId).find((s) => s.name === 'proxy.http.request'));
      expect(span.attributes).toMatchObject({ 'graphql.operation.type': 'query', 'graphql.operation.name': 'Q' });
    }
  });

  it('⚠ a handed-over request is traced once (by JavaScript), still linked', async () => {
    const result = await traced(native, '/hooked/x');
    expect(result.spans.filter((s) => s.name === 'proxy.http.request')).toHaveLength(1);
    expect(shape(result)).toMatchObject({ serverParentIsCaller: true, clientParentIsServer: true, backendParentIsClient: true });
  });

  it('⚠ proxy.http.in_flight counts each running request once, served in Rust or handed over', async () => {
    const attrs = { route_type: 'proxy' };
    const before = await gauge('proxy.http.in_flight', attrs);
    for (const path of ['/plain/slow', '/hooked/slow']) {
      const done = get(native, path, `${path}:inflight`);
      await new Promise((r) => setTimeout(r, 200));
      expect(await gauge('proxy.http.in_flight', attrs), path).toBe(before + 1);
      await done;
      await new Promise((r) => setTimeout(r, 50));
      expect(await gauge('proxy.http.in_flight', attrs), path).toBe(before);
    }
  });

  it('a request served in Rust is counted, with the backend\'s metrics', async () => {
    const requests = { route_type: 'proxy', method: 'GET', status_code: '200' };
    const before = await gauge('proxy.http.requests', requests);
    const backendBefore = await gauge('proxy.backend.in_flight', {});
    await get(native, '/plain/count', 'count');
    await new Promise((r) => setTimeout(r, 50));
    expect(await gauge('proxy.http.requests', requests)).toBe(before + 1);
    expect(await gauge('proxy.backend.in_flight', {})).toBe(backendBefore);
    await reader.forceFlush();
    const names = new Set(metricExporter.getMetrics().at(-1)!.scopeMetrics.flatMap((s) => s.metrics.map((m) => m.descriptor.name)));
    expect(names).toContain('proxy.backend.request.duration');
  });
});

describe('flattened traces (an SDK that cannot take ids)', () => {
  it('records the client span under the server span, which is under the caller', async () => {
    spans.reset();
    const sink = new NativeTelemetrySink('flattened');
    const traceId = hex(32);
    const now = Date.now();
    const base = { attributes: '{}', traceId, sampled: true, statusCode: 0 };
    // The client span ends (and arrives) first.
    sink.apply([
      { ...base, kind: 'span', name: 'proxy.forwardRequest', spanKind: 'client', spanId: 'c'.repeat(16), parentSpanId: 's'.repeat(16).replace(/s/g, 'a'), parentRemote: false, startMs: now, endMs: now + 1 },
      { ...base, kind: 'span', name: 'proxy.http.request', spanKind: 'server', spanId: 'a'.repeat(16), parentSpanId: 'b'.repeat(16), parentRemote: true, startMs: now - 1, endMs: now + 2 },
    ]);
    const list = ofTrace(traceId);
    const server = list.find((s) => s.name === 'proxy.http.request')!;
    const client = list.find((s) => s.name === 'proxy.forwardRequest')!;
    expect(parentOf(server)).toBe('b'.repeat(16));
    expect(parentOf(client)).toBe(server.spanContext().spanId);
  });
});
