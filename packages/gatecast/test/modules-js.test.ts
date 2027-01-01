/**
 * `engine: { modules: 'js' }` — every module in JavaScript while the listeners
 * stay as configured: with the native addon PRESENT, no module runs native.
 *
 * The plan says so (every stage after the listener `js`, reason `modules`), the
 * runtime dispatches so (`activeEngine()`), and the metrics show it: no
 * `proxy.pipeline.module.duration` point with `engine="native"`, no crossing
 * with `boundary="module"`, no native module counted — while the native
 * listener's own hand-over crossings (`boundary="listener"`) are recorded,
 * which is what makes the absence of the others mean something.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createServer, request as httpRequest, type IncomingMessage, type Server } from 'node:http';
import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { metrics } from '@opentelemetry/api';
import { AggregationTemporality, InMemoryMetricExporter, MeterProvider, PeriodicExportingMetricReader } from '@opentelemetry/sdk-metrics';

import { startServer, MODULES_JS_HANDOVER, type StartServerResult } from '../src/server.js';
import { nativeAvailable } from '../src/native.js';
import { activeEngine } from '../src/engine.js';
import {
  describeRoutePipelines,
  EngineConfigError,
  planPipeline,
  toRuntimeEngine,
} from '../src/pipeline-plan.js';

describe('engine.modules: "js" in the plan', () => {
  const available = ['js', 'native'] as const;

  it('every stage after the listener is js, for the TCP and the HTTP/3 path alike', () => {
    const plan = planPipeline({
      listener: { engine: 'native', http3: true },
      engine: { modules: 'js' },
      available: [...available],
      hasHooks: true,
      messaging: true,
    });
    expect(plan.stages[0]).toMatchObject({ stage: 'listener', engine: 'native' });
    for (const stage of plan.stages.slice(1)) expect(stage).toMatchObject({ engine: 'js', reason: 'modules' });
    // The one crossing is the listener's hand-over to the first module.
    expect(plan.crossings).toBe(1);
    for (const stage of plan.http3!.stages.slice(1)) expect(stage.engine).toBe('js');
  });

  it('without it, the same configuration runs modules natively', () => {
    const plan = planPipeline({ listener: { engine: 'native' }, engine: { topics: 'native' }, available: [...available], messaging: true });
    expect(plan.stages.some((s) => s.stage !== 'listener' && s.engine === 'native')).toBe(true);
  });

  it.each([
    ['a server-wide stage', { engine: { modules: 'js' as const, topics: 'native' as const } }],
    ['a route stage', { engine: { modules: 'js' as const }, route: { forwarder: 'native' as const } }],
    ['listener.router', { engine: { modules: 'js' as const }, listener: { engine: 'native' as const, router: 'native' as const } }],
  ])('⚠ %s set to native beside it is refused, not overridden', (_label, options) => {
    expect(() => planPipeline({ ...options, available: [...available], messaging: true })).toThrow(EngineConfigError);
    expect(() => planPipeline({ ...options, available: [...available], messaging: true })).toThrow(/contradicts engine\.modules: "js"/);
  });

  it('refuses any value but "js"', () => {
    expect(() => planPipeline({ engine: { modules: 'native' as 'js' } })).toThrow(/the only value is "js"/);
  });

  it('the runtime engine dispatches nothing natively but the listener', () => {
    expect(toRuntimeEngine({ engine: 'native', http3: true }, { modules: 'js' })).toEqual({
      default: 'js', listener: 'native', router: 'js', hooks: 'js', topics: 'js', codec: 'js', connections: 'js', pubsub: 'js', forwarder: 'js',
    });
    expect(() => toRuntimeEngine({ engine: 'native', router: 'native' }, { modules: 'js' })).toThrow(EngineConfigError);
  });

  it('the startup plan says so, even when nothing crosses', () => {
    const lines = describeRoutePipelines([{ name: 'api', hasHooks: false, messaging: false }], { engine: { modules: 'js' }, available: [...available] });
    expect(lines).toContain('    engine.modules: js — every module runs in JavaScript; the listener stays as configured');
  });
});

// ── With the addon present, through startServer ─────────────────────────

const exporter = new InMemoryMetricExporter(AggregationTemporality.CUMULATIVE);
const reader = new PeriodicExportingMetricReader({ exporter, exportIntervalMillis: 3_600_000 });

type Point = { name: string; attributes: Record<string, unknown>; value: number };

async function points(name: string): Promise<Point[]> {
  await reader.forceFlush();
  const out: Point[] = [];
  for (const scope of exporter.getMetrics().at(-1)?.scopeMetrics ?? []) {
    for (const metric of scope.metrics) {
      if (metric.descriptor.name !== name) continue;
      for (const point of metric.dataPoints) {
        const value = typeof point.value === 'number' ? point.value : (point.value as { count: number }).count;
        out.push({ name, attributes: { ...point.attributes }, value });
      }
    }
  }
  return out;
}

const sum = (list: Point[]) => list.reduce((n, p) => n + p.value, 0);

describe.runIf(nativeAvailable())('engine.modules: "js" under the native listener, addon present', () => {
  let backend: Server;
  let proxy: StartServerResult;
  let port: number;
  let dir: string;
  let entered = 0;
  const logged: string[] = [];

  beforeAll(async () => {
    // ⚠ Before the first `getInstruments()`, which binds to the meter global then.
    metrics.setGlobalMeterProvider(new MeterProvider({ readers: [reader] }));
    backend = createServer((req, res) => { req.resume(); req.on('end', () => res.writeHead(200).end(`backend ${req.url}`)); });
    await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
    const backendUrl = `http://127.0.0.1:${(backend.address() as AddressInfo).port}`;
    dir = mkdtempSync(join(tmpdir(), 'gatecast-modules-js-'));
    const routes = join(dir, 'routes');
    mkdirSync(routes);
    // Plain: without the setting, the native listener serves this in Rust.
    writeFileSync(join(routes, 'a-static.js'), `export default { name: 'static', shouldHandle: '/static', backend: 'web', auth: false };`);
    proxy = await startServer({
      port: 0,
      logPrefix: 'modules-js',
      logger: { info: (m: string) => logged.push(m), warn: (m: string) => logged.push(m), error: (m: string) => logged.push(m) },
      handlersDir: routes,
      builtinPlugins: false,
      backends: { web: backendUrl, default: backendUrl },
      listener: { engine: 'native' },
      engine: { modules: 'js' },
    });
    port = (proxy.server.address() as AddressInfo).port;
    proxy.server.prependListener('request', () => { entered += 1; });
  });

  afterAll(async () => {
    await proxy?.stop({ preStopDelayMs: 0, drainTimeoutMs: 200 });
    await new Promise<void>((r) => backend.close(() => r()));
    rmSync(dir, { recursive: true, force: true });
  });

  function get(path: string): Promise<{ status: number; body: string }> {
    return new Promise((resolve, reject) => {
      httpRequest({ host: '127.0.0.1', port, path, agent: false }, (res: IncomingMessage) => {
        let body = '';
        res.on('data', (c: Buffer) => { body += c.toString(); });
        res.on('end', () => resolve({ status: res.statusCode!, body }));
      }).on('error', reject).end();
    });
  }

  it('the listener stays native, every route is handed over, and the plan and log say so', () => {
    expect(activeEngine()).toMatchObject({ listener: 'native', router: 'js', topics: 'js', codec: 'js', pubsub: 'js', forwarder: 'js' });
    const plan = proxy.routePlans.find((p) => p.name === 'static')!;
    for (const stage of plan.stages.slice(1)) expect(stage).toMatchObject({ engine: 'js', reason: 'modules' });
    expect(logged.some((line) => line.includes(`every request handed to JavaScript: ${MODULES_JS_HANDOVER}`))).toBe(true);
    expect(logged.some((line) => line.includes('engine.modules: js'))).toBe(true);
  });

  it('a route Rust would serve enters JavaScript, and no module runs native', async () => {
    const before = entered;
    expect(await get('/static/a.css')).toEqual({ status: 200, body: 'backend /static/a.css' });
    expect(entered).toBe(before + 1);

    // The listener's hand-over IS recorded (through the native bridge) — the
    // positive control: the meter is live, so what is absent is absent.
    let handovers: Point[] = [];
    for (let i = 0; i < 100; i += 1) {
      handovers = (await points('proxy.pipeline.crossings')).filter((p) => p.attributes.boundary === 'listener' && p.attributes.route === 'static');
      if (sum(handovers) >= 2) break;
      await new Promise((t) => setTimeout(t, 10));
    }
    expect(handovers.map((p) => p.attributes.direction).sort()).toEqual(['request', 'response']);

    const modules = await points('proxy.pipeline.module.duration');
    expect(modules.filter((p) => p.attributes.route === 'static').length).toBeGreaterThan(0);
    expect(modules.filter((p) => p.attributes.engine !== 'js')).toEqual([]);
    expect((await points('proxy.pipeline.crossings')).filter((p) => p.attributes.boundary === 'module')).toEqual([]);
    expect((await points('proxy.pipeline.crossing.duration')).filter((p) => p.attributes.boundary === 'module')).toEqual([]);
    expect(sum((await points('proxy.pipeline.modules')).filter((p) => p.attributes.engine === 'native'))).toBe(0);
  });

  it('⚠ http3Upstream beside it is refused: the upstream QUIC client is native', async () => {
    await expect(startServer({
      port: 0,
      logPrefix: 'modules-js-refused',
      logger: { info: () => {}, warn: () => {}, error: () => {} },
      handlersDir: join(dir, 'routes'),
      builtinPlugins: false,
      backends: { default: 'http://127.0.0.1:9' },
      engine: { modules: 'js' },
      http3Upstream: { ca: join(dir, 'missing.pem') },
    })).rejects.toThrow(/http3Upstream contradicts engine\.modules: "js"/);
  });
});
