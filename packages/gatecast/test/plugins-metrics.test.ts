/**
 * What a route with a WebAssembly plugin RECORDS under Node, read back through
 * an in-memory SDK — ⇄ Rust `crates/gatecast-proxy/tests/plugins.rs`: the
 * plugin's module (`engine: wasm`), the crossings into it and back, each
 * call's marshal and unmarshal steps, and the host's `proxy.plugin.*`
 * (compile, instantiate, instances by state).
 */
import { createServer, type Server } from 'node:http';
import { readFileSync } from 'node:fs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { metrics } from '@opentelemetry/api';
import { AggregationTemporality, InMemoryMetricExporter, MeterProvider, PeriodicExportingMetricReader } from '@opentelemetry/sdk-metrics';

import { createProxyHandler } from '../src/proxy.js';
import { createRouter } from '../src/router.js';
import { getInstruments } from '../src/telemetry.js';
import { loadWasmPlugin, PLUGIN_LIMIT_DEFAULTS, PluginSet, type PluginObserver } from '../src/plugins/index.js';

const exporter = new InMemoryMetricExporter(AggregationTemporality.CUMULATIVE);
const reader = new PeriodicExportingMetricReader({ exporter, exportIntervalMillis: 3_600_000 });
const FIXTURE = new URL('../../../crates/gatecast-components/tests/fixtures/sandbox.wasm', import.meta.url).pathname;

type Point = { attributes: Record<string, unknown>; value: number };

async function points(name: string): Promise<Point[]> {
  await reader.forceFlush();
  const exports = exporter.getMetrics();
  const latest = exports[exports.length - 1];
  const out: Point[] = [];
  for (const scope of latest?.scopeMetrics ?? []) {
    for (const metric of scope.metrics) {
      if (metric.descriptor.name !== name) continue;
      for (const point of metric.dataPoints) {
        const value = typeof point.value === 'number' ? point.value : (point.value as { count: number }).count;
        out.push({ attributes: { ...point.attributes }, value });
      }
    }
  }
  return out;
}

describe('a route with a WebAssembly plugin', () => {
  let servers: Server[] = [];
  let set: PluginSet;
  let base: string;

  beforeAll(async () => {
    metrics.setGlobalMeterProvider(new MeterProvider({ readers: [reader] }));
    // The observer startServer gives the hosts.
    const observer: PluginObserver = {
      compiled: (plugin, ms) => getInstruments().pluginCompileDuration.record(ms, { plugin }),
      instantiated: (plugin, ms) => getInstruments().pluginInstantiateDuration.record(ms, { plugin }),
      instances: (plugin, state, delta) => getInstruments().pluginInstances.add(delta, { plugin, state }),
    };
    const plugin = await loadWasmPlugin('sandbox.wasm', new Uint8Array(readFileSync(FIXTURE)), { ...PLUGIN_LIMIT_DEFAULTS, timeoutMs: 5000 }, observer);
    set = new PluginSet(new Map([[plugin.name, plugin]]));

    const backend = createServer((_req, res) => { res.writeHead(200, { 'content-type': 'text/plain' }); res.end('ok'); });
    await new Promise<void>((resolve) => backend.listen(0, '127.0.0.1', resolve));
    const backends = { default: `http://127.0.0.1:${(backend.address() as { port: number }).port}` };
    const handler = createProxyHandler(
      { port: 0, backends, stripPrefix: '' },
      createRouter([{ name: 'wasm', shouldHandle: '/w/**', plugins: ['sandbox'] }]),
      undefined, undefined, undefined, undefined, () => set,
    );
    const server = createServer((req, res) => { void handler(req, res); });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    servers = [backend, server];
    base = `http://127.0.0.1:${(server.address() as { port: number }).port}`;
  });

  afterAll(async () => {
    for (const server of servers) server.close();
    await set.close();
  });

  it('records the plugin\'s modules, its crossings and their steps', async () => {
    const res = await fetch(`${base}/w/x`);
    expect(res.status).toBe(200);
    expect(res.headers.get('x-plugin-response')).toBe('GET');
    await res.text();

    const route = async (name: string) => (await points(name)).filter((p) => p.attributes.route === 'wasm');
    const modules = (await route('proxy.pipeline.module.duration')).map((p) => `${p.attributes.module}:${p.attributes.phase}:${p.attributes.engine}`);
    expect(modules).toEqual(expect.arrayContaining(['auth:sandbox:request:wasm', 'plugin:sandbox:request:wasm', 'plugin:sandbox:response:wasm']));

    const crossings = (await route('proxy.pipeline.crossings')).map((p) => [p.attributes, p.value]);
    expect(crossings).toEqual(expect.arrayContaining([
      [{ route: 'wasm', from_engine: 'js', to_engine: 'wasm', direction: 'request', boundary: 'module' }, 1],
      [{ route: 'wasm', from_engine: 'wasm', to_engine: 'js', direction: 'request', boundary: 'module' }, 1],
    ]));

    const steps = (await route('proxy.pipeline.crossing.duration')).map((p) => [p.attributes, p.value]);
    expect(steps).toEqual(expect.arrayContaining([
      // authenticate and on-request on the way in; on-response on the way out.
      [{ route: 'wasm', from_engine: 'js', to_engine: 'wasm', direction: 'request', boundary: 'module', step: 'marshal' }, 2],
      [{ route: 'wasm', from_engine: 'wasm', to_engine: 'js', direction: 'request', boundary: 'module', step: 'unmarshal' }, 2],
      [{ route: 'wasm', from_engine: 'js', to_engine: 'wasm', direction: 'response', boundary: 'module', step: 'marshal' }, 1],
      [{ route: 'wasm', from_engine: 'wasm', to_engine: 'js', direction: 'response', boundary: 'module', step: 'unmarshal' }, 1],
    ]));
  });

  it('records the host: compile, instantiate, instances by state', async () => {
    expect((await points('proxy.plugin.compile.duration')).map((p) => [p.attributes, p.value])).toEqual([[{ plugin: 'sandbox' }, 1]]);
    const instantiated = await points('proxy.plugin.instantiate.duration');
    expect(instantiated).toHaveLength(1);
    expect(instantiated[0].attributes).toEqual({ plugin: 'sandbox' });
    expect(instantiated[0].value).toBeGreaterThanOrEqual(1);
    const instances = Object.fromEntries((await points('proxy.plugin.instances')).map((p) => [p.attributes.state, p.value]));
    // Nothing is running now: every instance made is idle.
    expect(instances.busy).toBe(0);
    expect(instances.idle).toBeGreaterThanOrEqual(1);
  });
});
