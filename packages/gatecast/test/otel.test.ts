/**
 * `gatecast/otel` (docs/OTEL.md): the settings from the standard variables,
 * held to `fixtures/otel-env.json` — the file Rust's
 * `gatecast_proxy::otel::otlp_settings` is held to too — and `setupTelemetry` wiring the SDK
 * it is handed (fake modules here: nothing is exported).
 */
import { afterEach, describe, expect, it } from 'vitest';
import { readFileSync } from 'node:fs';
import { context, metrics, trace } from '@opentelemetry/api';
import { otlpSettings, setupTelemetry, type OtelSdkModules } from '../src/otel/index.js';

// eslint-disable-next-line @typescript-eslint/no-explicit-any
const fixture = JSON.parse(readFileSync(new URL('./fixtures/otel-env.json', import.meta.url), 'utf8')) as any;

describe('otlpSettings (fixtures/otel-env.json)', () => {
  for (const c of fixture.cases) {
    it(c.name, () => {
      expect(otlpSettings(c.env, c.defaultServiceName)).toEqual(c.settings);
    });
  }
});

describe('setupTelemetry', () => {
  afterEach(() => {
    metrics.disable();
    trace.disable();
    context.disable();
  });

  function fakeModules() {
    const made: Record<string, unknown[]> = { meter: [], tracer: [], reader: [], metricExporter: [], traceExporter: [], resource: [] };
    let shutdowns = 0;
    class Provider {
      constructor(readonly options: object) {}
      async shutdown() { shutdowns += 1; }
      getMeter() { return metrics.getMeterProvider().getMeter('x'); }
      getTracer() { return trace.getTracerProvider().getTracer('x'); }
    }
    const modules: OtelSdkModules = {
      sdkMetrics: {
        MeterProvider: class extends Provider { constructor(o: object) { super(o); made.meter.push(o); } },
        PeriodicExportingMetricReader: class { constructor(o: object) { made.reader.push(o); } },
        AggregationTemporality: { CUMULATIVE: 'cumulative' },
      },
      sdkTrace: {
        BasicTracerProvider: class extends Provider { constructor(o: object) { super(o); made.tracer.push(o); } },
        BatchSpanProcessor: class { constructor(readonly exporter: unknown) {} },
      },
      contextAsyncHooks: { AsyncLocalStorageContextManager: class { enable() { return { active: () => context.active(), with: (_c: unknown, fn: () => unknown) => fn(), bind: (_c: unknown, t: unknown) => t, enable() { return this; }, disable() { return this; } }; } } },
      resources: { resourceFromAttributes: (a: Record<string, string>) => { made.resource.push(a); return { attributes: a }; } },
      metricsExporter: { OTLPMetricExporter: class { constructor(o: object) { made.metricExporter.push(o); } } },
      traceExporter: { OTLPTraceExporter: class { constructor(o: object) { made.traceExporter.push(o); } } },
    } as unknown as OtelSdkModules;
    return { modules, made, shutdowns: () => shutdowns };
  }

  it('wires both signals from the variables, with the resource and the interval', async () => {
    const { modules, made, shutdowns } = fakeModules();
    const setup = await setupTelemetry({
      serviceName: 'svc', serviceVersion: '1.2.3', resourceAttributes: { 'service.instance.id': 'pod-1' }, modules,
      env: { OTEL_EXPORTER_OTLP_ENDPOINT: 'http://collector:4318', OTEL_EXPORTER_OTLP_HEADERS: 'authorization=Bearer x', OTEL_METRIC_EXPORT_INTERVAL: '15000' },
    });
    expect(setup.metricsEnabled).toBe(true);
    expect(setup.tracesEnabled).toBe(true);
    expect(made.resource).toEqual([{ 'service.name': 'svc', 'service.version': '1.2.3', 'service.instance.id': 'pod-1' }]);
    expect(made.metricExporter).toEqual([{ url: 'http://collector:4318/v1/metrics', headers: { authorization: 'Bearer x' }, temporalityPreference: 'cumulative' }]);
    expect(made.reader).toEqual([expect.objectContaining({ exportIntervalMillis: 15000 })]);
    expect(made.traceExporter).toEqual([{ url: 'http://collector:4318/v1/traces', headers: { authorization: 'Bearer x' } }]);
    await setup.shutdown();
    expect(shutdowns()).toBe(2);
  });

  it('no endpoint: no providers, only the context manager', async () => {
    const { modules, made } = fakeModules();
    const setup = await setupTelemetry({ serviceName: 'svc', modules, env: {} });
    expect(setup.metricsEnabled).toBe(false);
    expect(setup.tracesEnabled).toBe(false);
    expect(made.meter).toEqual([]);
    expect(made.tracer).toEqual([]);
  });

  it('SDK 1.x: a Resource class instead of resourceFromAttributes', async () => {
    const { modules } = fakeModules();
    const built: unknown[] = [];
    (modules as { resources: object }).resources = { Resource: class { constructor(a: unknown) { built.push(a); } } };
    await setupTelemetry({ serviceName: 'svc', modules, env: { OTEL_EXPORTER_OTLP_METRICS_ENDPOINT: 'http://m' } });
    expect(built).toEqual([{ 'service.name': 'svc' }]);
  });
});
