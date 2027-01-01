/**
 * What compiled pipelines RECORD, read back through an in-memory SDK — ⇄ Rust
 * `crates/gatecast-proxy/tests/pipeline_metrics.rs` and the pipeline section
 * of `tests/telemetry.rs`: one `proxy.pipeline.module.duration` point per
 * module and phase that RAN; one `proxy.pipeline.crossings` per engine
 * boundary the request REACHED, each way; the native forwarder's marshal and
 * unmarshal steps; the compile and the module count.
 */
import { createServer, type Server } from 'node:http';
import { afterEach, beforeAll, describe, expect, it } from 'vitest';
import { metrics } from '@opentelemetry/api';
import { AggregationTemporality, InMemoryMetricExporter, MeterProvider, PeriodicExportingMetricReader } from '@opentelemetry/sdk-metrics';

import { Pipeline, next, reject, respond, type Context, type Module } from '../src/module.js';
import { createProxyHandler } from '../src/proxy.js';
import { createRouter } from '../src/router.js';
import { nativeBindings, type NativeForwarder } from '../src/native.js';

const exporter = new InMemoryMetricExporter(AggregationTemporality.CUMULATIVE);
const reader = new PeriodicExportingMetricReader({ exporter, exportIntervalMillis: 3_600_000 });

beforeAll(() => {
  // ⚠ Before the first `getInstruments()`, which binds once.
  metrics.setGlobalMeterProvider(new MeterProvider({ readers: [reader] }));
});

let servers: Server[] = [];
afterEach(() => {
  for (const server of servers) server.close();
  servers = [];
});

type Point = { attributes: Record<string, unknown>; value: number };

/** The latest cumulative points of one metric: sums as values, histograms as counts. */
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

const withRoute = (route: string) => async (name: string) => (await points(name)).filter((p) => p.attributes.route === route);

function step(name: string, engine: Module['engine'], refuses: boolean, responds: boolean): Module {
  return {
    name,
    engine,
    hasResponsePhase: responds,
    onRequest: () => (refuses ? reject(403, 'no') : next),
    onResponse: () => next,
  };
}

const context = (): Context => ({
  method: 'GET', path: '/x', headers: {},
  body: async () => Buffer.alloc(0), bodyWasRead: () => false, setBody: () => {},
} as unknown as Context);

describe('pipeline metrics', () => {
  it('records each module that ran and each crossing the request reached', async () => {
    // native → js → native → js: three boundaries, but the js `auth` refuses,
    // so the request reaches only the first.
    const pipeline = new Pipeline('mixed', [
      step('respond', 'native', false, true),
      step('auth', 'js', true, false),
      step('hooks', 'native', false, false),
      step('forward', 'js', false, false),
    ], { metrics: true });
    expect(pipeline.crossings()).toBe(3);
    await pipeline.run(context());
    await pipeline.run(context());
    // Untimed: records nothing.
    await new Pipeline('quiet', [step('respond', 'native', false, true)], { metrics: false }).run(context());

    const of = withRoute('mixed');
    const modules = (await of('proxy.pipeline.module.duration')).map((p) => [p.attributes, p.value]);
    expect(modules).toEqual(expect.arrayContaining([
      [{ route: 'mixed', module: 'respond', phase: 'request', engine: 'native' }, 2],
      [{ route: 'mixed', module: 'auth', phase: 'request', engine: 'js' }, 2],
      [{ route: 'mixed', module: 'respond', phase: 'response', engine: 'native' }, 2],
    ]));
    expect(modules).toHaveLength(3);
    const crossings = (await of('proxy.pipeline.crossings')).map((p) => [p.attributes, p.value]);
    expect(crossings).toEqual(expect.arrayContaining([
      [{ route: 'mixed', from_engine: 'native', to_engine: 'js', direction: 'request', boundary: 'module' }, 2],
      [{ route: 'mixed', from_engine: 'js', to_engine: 'native', direction: 'response', boundary: 'module' }, 2],
    ]));
    expect(crossings).toHaveLength(2);
    expect(await withRoute('quiet')('proxy.pipeline.module.duration')).toEqual([]);
  });

  it('records a served route, the compile and the module count', async () => {
    const handler = createProxyHandler(
      { port: 0, backends: { default: 'http://127.0.0.1:9' }, stripPrefix: '' },
      createRouter([{ name: 'api', shouldHandle: '/api/**', onRequest: () => respond(200, Buffer.from('ok')) }]),
    );
    const server = createServer((req, res) => { void handler(req, res); });
    servers.push(server);
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const port = (server.address() as { port: number }).port;
    expect((await fetch(`http://127.0.0.1:${port}/api/x`)).status).toBe(200);

    const modules = (await withRoute('api')('proxy.pipeline.module.duration')).map((p) => `${p.attributes.module}:${p.attributes.phase}:${p.attributes.engine}`);
    // The hook answered, so `forward` never ran; `respond` and `hooks` have a response phase.
    expect(modules.sort()).toEqual(['authorize:request:js', 'hooks:request:js', 'hooks:response:js', 'respond:request:js', 'respond:response:js']);

    // The server compiles at startup; a handler on its own compiles on first
    // use, and a compile is what a reconfigure does.
    const compilesBefore = (await points('proxy.pipeline.compile.duration')).filter((p) => p.attributes.reason === 'reconfigure').reduce((n, p) => n + p.value, 0);
    handler.pipelines.compile([], 'reconfigure');
    const compiles = (await points('proxy.pipeline.compile.duration')).filter((p) => p.attributes.reason === 'reconfigure');
    expect(compiles.reduce((n, p) => n + p.value, 0)).toBe(compilesBefore + 1);
    const count = await points('proxy.pipeline.modules');
    for (const point of count) expect(point.attributes).toMatchObject({ engine: 'js' });
  });

  const bindings = nativeBindings();
  it.skipIf(bindings?.NativeForwarder === undefined)('times the native forwarder\'s marshal and unmarshal steps', async () => {
    const backend = createServer((_req, res) => { res.writeHead(200); res.end('ok'); });
    servers.push(backend);
    await new Promise<void>((resolve) => backend.listen(0, '127.0.0.1', resolve));
    const backends = { default: `http://127.0.0.1:${(backend.address() as { port: number }).port}` };
    const forwarder: NativeForwarder = bindings!.NativeForwarder!.create({ backends: JSON.stringify(backends) });
    const handler = createProxyHandler({ port: 0, backends, stripPrefix: '' },
      createRouter([{ name: 'native', shouldHandle: '/n/**' }]), undefined, undefined, () => forwarder);
    const server = createServer((req, res) => { void handler(req, res); });
    servers.push(server);
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const res = await fetch(`http://127.0.0.1:${(server.address() as { port: number }).port}/n/x`);
    expect(res.status).toBe(200);
    await res.text();

    const steps = (await withRoute('native')('proxy.pipeline.crossing.duration')).map((p) => [p.attributes, p.value]);
    expect(steps).toEqual(expect.arrayContaining([
      [{ route: 'native', from_engine: 'js', to_engine: 'native', direction: 'request', boundary: 'module', step: 'marshal' }, 1],
      [{ route: 'native', from_engine: 'native', to_engine: 'js', direction: 'response', boundary: 'module', step: 'unmarshal' }, 1],
    ]));
    // The pipeline itself crossed into the native `forward` module and back.
    const crossings = (await withRoute('native')('proxy.pipeline.crossings')).map((p) => [p.attributes, p.value]);
    expect(crossings).toEqual(expect.arrayContaining([
      [{ route: 'native', from_engine: 'js', to_engine: 'native', direction: 'request', boundary: 'module' }, 1],
      [{ route: 'native', from_engine: 'native', to_engine: 'js', direction: 'response', boundary: 'module' }, 1],
    ]));
  });
});

describe('setPipelineMetrics', () => {
  it('overrides the provider check for pipelines compiled afterwards', async () => {
    const { pipelineMetricsEnabled, setPipelineMetrics } = await import('../src/telemetry.js');
    expect(pipelineMetricsEnabled()).toBe(true);
    setPipelineMetrics(false);
    try {
      expect(new Pipeline('off', []).crossings()).toBe(0);
      expect(pipelineMetricsEnabled()).toBe(false);
    } finally {
      setPipelineMetrics(undefined);
    }
    expect(pipelineMetricsEnabled()).toBe(true);
  });
});
