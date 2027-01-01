#!/usr/bin/env node
// The same measurement as `request-path.bench.ts`, as a plain loop over the
// BUILT package — steadier than vitest's sampler for a ~µs body, and what the
// 0.6.0 numbers in docs/PERFORMANCE.md were taken with:
//
//   npm run build -w gatecast
//   node packages/gatecast/bench/request-path-loop.mjs               (no MeterProvider)
//   GATECAST_BENCH_METRICS=1 node packages/gatecast/bench/request-path-loop.mjs
//   GATECAST_BENCH_METRICS=1 GATECAST_BENCH_UNTIMED=1 node packages/gatecast/bench/request-path-loop.mjs
import { metrics } from '@opentelemetry/api';
import { AggregationTemporality, InMemoryMetricExporter, MeterProvider, PeriodicExportingMetricReader } from '@opentelemetry/sdk-metrics';

if (process.env.GATECAST_BENCH_METRICS === '1') {
  const reader = new PeriodicExportingMetricReader({
    exporter: new InMemoryMetricExporter(AggregationTemporality.CUMULATIVE),
    exportIntervalMillis: 3_600_000,
  });
  metrics.setGlobalMeterProvider(new MeterProvider({ readers: [reader] }));
}

if (process.env.GATECAST_BENCH_UNTIMED === '1') {
  const { setPipelineMetrics } = await import('../dist/telemetry.js');
  setPipelineMetrics(false);
}

const { createProxyHandler } = await import('../dist/proxy.js');
const { createRouter } = await import('../dist/router.js');
const { respond } = await import('../dist/module.js');

const BODY = Buffer.from('{"ok":true}');
const answer = () => respond(200, BODY, { 'content-type': 'application/json' });
const routes = [
  { name: 'api', shouldHandle: '/v1/**', onRequest: answer },
  { name: 'web', shouldHandle: '/web/**', cors: { origins: ['app.example.com'] }, onRequest: answer },
];
const config = { port: 0, backends: { default: 'http://127.0.0.1:9' }, stripPrefix: '' };
const handler = createProxyHandler(config, createRouter(routes));

const request = (url, headers = {}) => ({
  method: 'GET', url, headers: { host: 'api.example.com', ...headers }, socket: { remoteAddress: '127.0.0.1' },
});
const response = () => ({
  headersSent: false, setHeader() {}, writeHead() { return this; }, write() { return true; }, end() { return this; }, addTrailers() {},
});

async function measure(label, make, iterations = 200_000) {
  for (let i = 0; i < 20_000; i += 1) await handler(make(), response());
  const runs = [];
  for (let r = 0; r < 5; r += 1) {
    const started = process.hrtime.bigint();
    for (let i = 0; i < iterations; i += 1) await handler(make(), response());
    runs.push(Number(process.hrtime.bigint() - started) / iterations);
  }
  runs.sort((a, b) => a - b);
  console.log(`${label.padEnd(40)} median ${runs[2].toFixed(0)} ns/request  (runs ${runs.map((n) => n.toFixed(0)).join(' ')})`);
}

console.log(`metrics: ${process.env.GATECAST_BENCH_METRICS === '1' ? 'MeterProvider registered (in-memory reader)' : 'no MeterProvider'}${process.env.GATECAST_BENCH_UNTIMED === '1' ? ', module timing off' : ''}`);
await measure('authorize · hooks · forward', () => request('/v1/things/42'));
await measure('cors · authorize · hooks · forward', () => request('/web/page', { origin: 'https://app.example.com' }));
