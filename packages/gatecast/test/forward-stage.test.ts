/**
 * What the `forward` stage reports about itself, read back through a real
 * meter — because the attempt count and the in-flight gauge are invisible
 * from the client's side of the socket, and a retry loop that never retries
 * returns exactly the status a working one does.
 */
import { createServer, type Server } from 'node:http';
import { afterEach, beforeAll, describe, expect, it } from 'vitest';
import { metrics } from '@opentelemetry/api';
import { MeterProvider, InMemoryMetricExporter, PeriodicExportingMetricReader, AggregationTemporality } from '@opentelemetry/sdk-metrics';

import { createProxyHandler } from '../src/proxy.js';
import { defaultHooks, next, type Context } from '../src/hooks.js';

const exporter = new InMemoryMetricExporter(AggregationTemporality.CUMULATIVE);
const reader = new PeriodicExportingMetricReader({ exporter, exportIntervalMillis: 60_000 });

beforeAll(() => {
  // ⚠ Before the first `getInstruments()`, which binds to whatever meter is
  // global at that moment and never looks again.
  metrics.setGlobalMeterProvider(new MeterProvider({ readers: [reader] }));
});

let servers: Server[] = [];
afterEach(() => {
  for (const s of servers) s.close();
  servers = [];
});

async function listenOn(server: Server): Promise<number> {
  servers.push(server);
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
  return (server.address() as { port: number }).port;
}

/** A port nothing listens on: every connect is ECONNREFUSED, deterministically. */
async function deadPort(): Promise<number> {
  const placeholder = createServer(() => {});
  const port = await listenOn(placeholder);
  await new Promise<void>((r) => placeholder.close(() => r()));
  return port;
}

async function proxyTo(port: number, readBody: boolean): Promise<number> {
  const handler = createProxyHandler(
    { port: 0, backends: { default: `http://127.0.0.1:${port}` }, stripPrefix: '' },
    {
      ...defaultHooks,
      onRequest: async (req: Context) => { if (readBody) await req.body(); return next; },
    },
  );
  const proxy = createServer((req, res) => {
    handler(req, res).catch(() => { if (!res.headersSent) { res.writeHead(500); res.end(); } });
  });
  return listenOn(proxy);
}

/** Sum of a counter's data points, filtered by attributes. */
async function total(name: string, attrs: Record<string, string> = {}): Promise<number> {
  await reader.forceFlush();
  // ⚠ The LATEST export only. Every flush appends a full CUMULATIVE snapshot,
  // so summing across exports counts each request once per flush so far.
  const exports = exporter.getMetrics();
  const latest = exports[exports.length - 1];
  let sum = 0;
  for (const scope of latest?.scopeMetrics ?? []) {
    for (const metric of scope.metrics) {
      if (metric.descriptor.name !== name) continue;
      for (const point of metric.dataPoints) {
        const matches = Object.entries(attrs).every(([k, v]) => point.attributes[k] === v);
        if (matches) sum += Number(point.value);
      }
    }
  }
  return sum;
}

describe('the forward stage, as its meter sees it', () => {
  it('⚠ RETRIES an idempotent buffered request that never arrived — exactly once', async () => {
    const before = await total('proxy.forward.retries');
    const port = await proxyTo(await deadPort(), true);
    const res = await fetch(`http://127.0.0.1:${port}/x`);
    expect(res.status).toBe(503);
    // One retry: the budget is two attempts. A loop that never retried and a
    // loop that retried forever both return 503; only the count tells them apart.
    expect(await total('proxy.forward.retries') - before).toBe(1);
  });

  it('does NOT retry a POST, and says why', async () => {
    const before = await total('proxy.forward.retries');
    const skippedBefore = await total('proxy.forward.retries.skipped');
    const port = await proxyTo(await deadPort(), true);
    const res = await fetch(`http://127.0.0.1:${port}/x`, { method: 'POST', body: 'x' });
    expect(res.status).toBe(503);
    expect(await total('proxy.forward.retries') - before).toBe(0);
    expect(await total('proxy.forward.retries.skipped') - skippedBefore).toBe(1);
  });

  it('⚠ releases the in-flight gauge when the backend FAILS, not only when it answers', async () => {
    // The pre-pipeline handler incremented before forwarding and decremented
    // after the response — and the failure path went to a catch that did
    // neither. Every failed request leaked one in-flight forever, so a backend
    // outage read as a backend under ever-increasing load.
    const port = await proxyTo(await deadPort(), false);
    await fetch(`http://127.0.0.1:${port}/x`);
    await fetch(`http://127.0.0.1:${port}/y`);
    expect(await total('proxy.backend.in_flight')).toBe(0);
  });

  it('counts a failure ONCE, classified', async () => {
    const before = await total('proxy.errors', { class: 'unavailable' });
    const port = await proxyTo(await deadPort(), false);
    await fetch(`http://127.0.0.1:${port}/x`);
    expect(await total('proxy.errors', { class: 'unavailable' }) - before).toBe(1);
  });
});
