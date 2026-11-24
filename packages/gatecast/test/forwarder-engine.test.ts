/**
 * `engine: { forwarder: 'native' }` on a RUNNING server — the setting, the
 * startup summary and the request must agree.
 *
 * ⚠ Observed through the meter, because the two forwarders are
 * indistinguishable to the backend by design. Every backend instrument now
 * carries `engine`, so "which engine forwarded this" is a number that moves.
 * Runs only where the addon is built.
 */
import { createServer, type Server } from 'node:http';
import { afterEach, beforeAll, describe, expect, it } from 'vitest';
import { metrics } from '@opentelemetry/api';
import { MeterProvider, InMemoryMetricExporter, PeriodicExportingMetricReader, AggregationTemporality } from '@opentelemetry/sdk-metrics';

import { startServer, type StartServerResult } from '../src/server.js';
import { nativeBindings } from '../src/native.js';
import { next } from '../src/hooks.js';

const hasForwarder = nativeBindings()?.NativeForwarder !== undefined;

const exporter = new InMemoryMetricExporter(AggregationTemporality.CUMULATIVE);
const reader = new PeriodicExportingMetricReader({ exporter, exportIntervalMillis: 60_000 });
beforeAll(() => {
  metrics.setGlobalMeterProvider(new MeterProvider({ readers: [reader] }));
});

let servers: Server[] = [];
let started: StartServerResult[] = [];
afterEach(async () => {
  for (const s of started) await new Promise<void>((r) => s.server.close(() => r()));
  started = [];
  for (const s of servers) s.close();
  servers = [];
});

async function backend(): Promise<number> {
  const server = createServer((_req, res) => { res.writeHead(200); res.end('ok'); });
  servers.push(server);
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
  return (server.address() as { port: number }).port;
}

async function durationsBy(engine: string): Promise<number> {
  await reader.forceFlush();
  const all = exporter.getMetrics();
  const latest = all[all.length - 1];
  let count = 0;
  for (const scope of latest?.scopeMetrics ?? []) {
    for (const metric of scope.metrics) {
      if (metric.descriptor.name !== 'proxy.backend.request.duration') continue;
      for (const point of metric.dataPoints) {
        if (point.attributes.engine === engine) count += Number((point.value as { count?: number }).count ?? 0);
      }
    }
  }
  return count;
}

describe.runIf(hasForwarder)('forwarder: native, end to end', () => {
  it('⚠ a server-wide `engine.forwarder: native` reaches the REQUEST, not just the summary', async () => {
    const backendPort = await backend();
    const server = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      handlersDir: false,
      // The fall-through route forwards only when a consumer opts it in.
      hooks: { onRequest: () => next },
      builtinPlugins: false,
      logPrefix: 'fwd-engine',
      engine: { forwarder: 'native' },
    });
    started.push(server);
    const port = (server.server.address() as { port: number }).port;

    const before = await durationsBy('native');
    const res = await fetch(`http://127.0.0.1:${port}/anything`);
    expect(res.status).toBe(200);
    expect(await durationsBy('native') - before).toBe(1);
  });

  it('defaults to JavaScript, and says so on the same instrument', async () => {
    const backendPort = await backend();
    const server = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      handlersDir: false,
      hooks: { onRequest: () => next },
      builtinPlugins: false,
      logPrefix: 'fwd-engine',
    });
    started.push(server);
    const port = (server.server.address() as { port: number }).port;

    const before = await durationsBy('js');
    await fetch(`http://127.0.0.1:${port}/anything`);
    expect(await durationsBy('js') - before).toBe(1);
  });
});
