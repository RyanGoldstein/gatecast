/**
 * What one proxied request costs in gatecast's own code, end to end through
 * `createProxyHandler` — routing, the context, the module array, the hook and
 * delivery — with nothing on the network.
 *
 * The hook answers (`respond`), so the forwarder never dials out and what is
 * measured is exactly the per-request overhead the pipeline adds: building the
 * context and running the compiled array (before 0.6.0: building the array
 * itself, per request, as closures over `req`).
 *
 * Metrics on vs off is a separate PROCESS, because `getInstruments()` binds to
 * whatever MeterProvider is global the first time it is called:
 *
 *   npx -w gatecast vitest bench --run bench/request-path.bench.ts
 *   GATECAST_BENCH_METRICS=1 npx -w gatecast vitest bench --run bench/request-path.bench.ts
 */
import { metrics } from '@opentelemetry/api';
import { AggregationTemporality, InMemoryMetricExporter, MeterProvider, PeriodicExportingMetricReader } from '@opentelemetry/sdk-metrics';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { bench, describe } from 'vitest';

if (process.env.GATECAST_BENCH_METRICS === '1') {
  const reader = new PeriodicExportingMetricReader({
    exporter: new InMemoryMetricExporter(AggregationTemporality.CUMULATIVE),
    exportIntervalMillis: 3_600_000,
  });
  metrics.setGlobalMeterProvider(new MeterProvider({ readers: [reader] }));
}

const { createProxyHandler } = await import('../src/proxy.js');
const { createRouter } = await import('../src/router.js');
const { respond } = await import('../src/module.js');
type RouteHandler = import('../src/hooks.js').RouteHandler;

const BODY = Buffer.from('{"ok":true}');

const hooked: RouteHandler = {
  name: 'api',
  shouldHandle: '/v1/**',
  onRequest: () => respond(200, BODY, { 'content-type': 'application/json' }),
};
const corsHooked: RouteHandler = {
  name: 'web',
  shouldHandle: '/web/**',
  cors: { origins: ['app.example.com'] },
  onRequest: () => respond(200, BODY, { 'content-type': 'application/json' }),
};

const config = { port: 0, backends: { default: 'http://127.0.0.1:9' }, stripPrefix: '' };
const handler = createProxyHandler(config, createRouter([hooked, corsHooked]));

function request(url: string, headers: Record<string, string> = {}): IncomingMessage {
  return {
    method: 'GET',
    url,
    headers: { host: 'api.example.com', ...headers },
    socket: { remoteAddress: '127.0.0.1' },
  } as unknown as IncomingMessage;
}

function response(): ServerResponse {
  return {
    headersSent: false,
    setHeader() {},
    writeHead() { return this; },
    write() { return true; },
    end() { return this; },
    addTrailers() {},
  } as unknown as ServerResponse;
}

describe('one request through createProxyHandler (hook answers, no network)', () => {
  bench('respond · authorize · hooks · forward (hook answers)', async () => {
    await handler(request('/v1/things/42'), response());
  });

  bench('respond · cors · authorize · hooks · forward (hook answers)', async () => {
    await handler(request('/web/page', { origin: 'https://app.example.com' }), response());
  });
});
