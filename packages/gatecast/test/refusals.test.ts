/**
 * `proxy.refusals` by reason (`docs/LIMITS.md` §7): the same refused requests
 * on the JavaScript listener and on the native one (served in Rust), counted
 * the same — once each, under the right reason, and nothing counted for a
 * request that was served.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { createServer, request as httpRequest, type Server } from 'node:http';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { generateKeyPairSync } from 'node:crypto';
import { metrics } from '@opentelemetry/api';
import { AggregationTemporality, InMemoryMetricExporter, MeterProvider, PeriodicExportingMetricReader } from '@opentelemetry/sdk-metrics';
import { startServer, type StartServerOptions, type StartServerResult } from '../src/server.js';
import { nativeAvailable } from '../src/native.js';

const exporter = new InMemoryMetricExporter(AggregationTemporality.CUMULATIVE);
const reader = new PeriodicExportingMetricReader({ exporter, exportIntervalMillis: 60_000 });
let backend: Server;
let dir: string;
let options: StartServerOptions;
const started: StartServerResult[] = [];

beforeAll(async () => {
  // ⚠ Before the first `getInstruments()`, which binds to the global then.
  metrics.setGlobalMeterProvider(new MeterProvider({ readers: [reader] }));
  backend = createServer((req, res) => { req.resume(); req.on('end', () => res.end('ok')); });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  dir = mkdtempSync(join(tmpdir(), 'gatecast-refusals-'));
  const routes = join(dir, 'routes');
  mkdirSync(routes);
  writeFileSync(join(routes, 'open.js'), `export default { name: 'open', shouldHandle: '/open', backend: 'web', auth: false };`);
  writeFileSync(join(routes, 'signed.js'), `export default { name: 'signed', shouldHandle: '/signed', backend: 'web', auth: 'signed' };`);
  writeFileSync(join(routes, 'gql.js'), `export default { name: 'gql', shouldHandle: '/graphql', backend: 'web', auth: false, graphql: { maxBodyBytes: 64 } };`);
  const jwk = generateKeyPairSync('ed25519').publicKey.export({ format: 'jwk' });
  options = {
    port: 0, handlersDir: routes,
    backends: { web: `http://127.0.0.1:${(backend.address() as AddressInfo).port}` },
    denyPaths: ['/open/secret'],
    authConfig: { signed: { keys: [jwk], audience: 'gw' } },
  };
});

afterAll(async () => {
  for (const s of started) await s.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  await new Promise<void>((r) => backend.close(() => r()));
  rmSync(dir, { recursive: true, force: true });
});

async function refusals(): Promise<Record<string, number>> {
  await reader.forceFlush();
  const out: Record<string, number> = {};
  for (const scope of exporter.getMetrics().at(-1)?.scopeMetrics ?? []) {
    for (const metric of scope.metrics) {
      if (metric.descriptor.name !== 'proxy.refusals') continue;
      for (const point of metric.dataPoints) out[String(point.attributes.reason)] = (out[String(point.attributes.reason)] ?? 0) + Number(point.value);
    }
  }
  return out;
}

function send(server: StartServerResult, method: string, path: string, headers: Record<string, string> = {}, body?: string): Promise<number> {
  return new Promise((resolve, reject) => {
    const req = httpRequest({ host: '127.0.0.1', port: (server.server.address() as AddressInfo).port, method, path, agent: false, headers }, (res) => {
      res.resume();
      res.on('end', () => resolve(res.statusCode!));
    });
    req.on('error', reject);
    req.end(body);
  });
}

/** What one round of requests adds to each reason. */
async function round(server: StartServerResult): Promise<{ statuses: number[]; added: Record<string, number> }> {
  const before = await refusals();
  const statuses = [
    await send(server, 'GET', '/open/x'),
    await send(server, 'GET', '/open/secret'),
    await send(server, 'GET', '/signed/x'),
    await send(server, 'GET', '/signed/x', { authorization: 'Signed not.a.token' }),
    await send(server, 'POST', '/graphql', { 'content-type': 'application/json' }, JSON.stringify({ query: `{ ${'a '.repeat(100)}}` })),
    await send(server, 'POST', '/graphql', { 'content-type': 'application/json' }, JSON.stringify({ query: '{ a }' })),
  ];
  const after = await refusals();
  const added: Record<string, number> = {};
  for (const [reason, n] of Object.entries(after)) if (n - (before[reason] ?? 0) > 0) added[reason] = n - (before[reason] ?? 0);
  return { statuses, added };
}

describe('proxy.refusals', () => {
  it('counts each refusal once, by reason, on the JavaScript listener', async () => {
    const js = await startServer({ ...options, logPrefix: 'refusals-js' });
    started.push(js);
    const { statuses, added } = await round(js);
    expect(statuses).toEqual([200, 404, 401, 401, 413, 200]);
    expect(added).toEqual({ path_filtered: 1, unauthorized: 2, body_too_large: 1 });
  });

  it.skipIf(!nativeAvailable())('⚠ the same on the native listener, served in Rust', async () => {
    const log = vi.spyOn(console, 'log');
    let native: StartServerResult;
    try {
      native = await startServer({ ...options, logPrefix: 'refusals-native', listener: { engine: 'native' } });
      expect(log.mock.calls.map((c) => String(c[0])).join('\n')).toMatch(/served in Rust: .*signed/);
    } finally {
      log.mockRestore();
    }
    started.push(native);
    const { statuses, added } = await round(native);
    expect(statuses).toEqual([200, 404, 401, 401, 413, 200]);
    expect(added).toEqual({ path_filtered: 1, unauthorized: 2, body_too_large: 1 });
  });
});
