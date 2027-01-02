/**
 * `gatecast/otel` — install the OpenTelemetry SDK for a Node host
 * (`docs/OTEL.md`). gatecast itself is API-only: it records into
 * `@opentelemetry/api` and never registers a provider, so without a host
 * that does, every metric and span goes nowhere. This is that host's part,
 * from the standard OpenTelemetry variables — the same ones, with the same
 * defaults, as Rust's `gatecast_proxy::otel::setup`, which `gatecast-server`
 * uses (`otlpSettings`, held to
 * `test/fixtures/otel-env.json` in both runtimes):
 *
 * - `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` / `…_TRACES_ENDPOINT` — full
 *   OTLP/HTTP (protobuf) URLs, used as given;
 * - `OTEL_EXPORTER_OTLP_ENDPOINT` — a base; `/v1/metrics`, `/v1/traces`
 *   appended for a signal without its own;
 * - `OTEL_EXPORTER_OTLP_HEADERS` (and `…_METRICS_HEADERS`, `…_TRACES_HEADERS`,
 *   which win per key) — `k=v,k2=v2`;
 * - `OTEL_METRIC_EXPORT_INTERVAL` — ms, default 60000; cumulative temporality;
 * - `OTEL_SERVICE_NAME` — default `serviceName`.
 *
 * An empty or blank variable is unset. It registers, in order: the
 * AsyncLocalStorage context manager (without it no span is ever active, so
 * nothing nests and nothing propagates), then a MeterProvider and a
 * TracerProvider for the signals with an endpoint. gatecast registers the
 * W3C propagator itself.
 *
 * ⚠ Call BEFORE `startServer`: gatecast takes its meter and tracer from the
 * global registry when the server starts.
 *
 * The SDK packages are optional peer dependencies, loaded only here:
 * `@opentelemetry/sdk-metrics`, `@opentelemetry/sdk-trace-base`,
 * `@opentelemetry/context-async-hooks`, `@opentelemetry/resources`,
 * `@opentelemetry/exporter-metrics-otlp-proto`,
 * `@opentelemetry/exporter-trace-otlp-proto` (SDK 1.30+ or 2.x).
 */
import { context, diag, DiagConsoleLogger, DiagLogLevel, metrics, trace } from '@opentelemetry/api';

/** `OTEL_METRIC_EXPORT_INTERVAL`'s default: the specification's. ⇄ Rust `DEFAULT_METRIC_EXPORT_INTERVAL_MS`. */
export const DEFAULT_METRIC_EXPORT_INTERVAL_MS = 60_000;

export type OtelEnv = Readonly<Record<string, string | undefined>>;

export interface OtlpSignal {
  url: string;
  headers: Record<string, string>;
}

/** What the variables ask for. ⇄ Rust `OtlpSettings`. */
export interface OtlpSettings {
  serviceName: string;
  metrics: OtlpSignal | null;
  traces: OtlpSignal | null;
  metricExportIntervalMs: number;
}

/** `k=v,k2=v2` — the OTLP specification's header encoding. */
export function parseOtlpHeaders(raw: string | undefined): Record<string, string> {
  const out: Record<string, string> = {};
  for (const pair of (raw ?? '').split(',')) {
    const eq = pair.indexOf('=');
    if (eq <= 0) continue;
    out[pair.slice(0, eq).trim()] = pair.slice(eq + 1).trim();
  }
  return out;
}

/** The settings, pure. ⇄ Rust `gatecast_proxy::otel::otlp_settings`. */
export function otlpSettings(env: OtelEnv, defaultServiceName: string): OtlpSettings {
  const get = (name: string) => {
    const value = env[name];
    return value !== undefined && value.trim() !== '' ? value : undefined;
  };
  const base = parseOtlpHeaders(get('OTEL_EXPORTER_OTLP_HEADERS'));
  const signal = (name: 'metrics' | 'traces'): OtlpSignal | null => {
    const upper = name.toUpperCase();
    const own = get(`OTEL_EXPORTER_OTLP_${upper}_ENDPOINT`);
    const root = get('OTEL_EXPORTER_OTLP_ENDPOINT');
    const url = own ?? (root !== undefined ? `${root.replace(/\/+$/, '')}/v1/${name}` : undefined);
    if (url === undefined) return null;
    return { url, headers: { ...base, ...parseOtlpHeaders(get(`OTEL_EXPORTER_OTLP_${upper}_HEADERS`)) } };
  };
  const rawInterval = get('OTEL_METRIC_EXPORT_INTERVAL')?.trim();
  const interval = rawInterval !== undefined && /^\d+$/.test(rawInterval) ? Number(rawInterval) : 0;
  return {
    serviceName: get('OTEL_SERVICE_NAME') ?? defaultServiceName,
    metrics: signal('metrics'),
    traces: signal('traces'),
    metricExportIntervalMs: interval > 0 ? interval : DEFAULT_METRIC_EXPORT_INTERVAL_MS,
  };
}

/** The SDK modules `setupTelemetry` uses — injectable for tests. */
export interface OtelSdkModules {
  sdkMetrics: { MeterProvider: new (o: object) => OtelProvider; PeriodicExportingMetricReader: new (o: object) => unknown; AggregationTemporality: { CUMULATIVE: unknown } };
  sdkTrace: { BasicTracerProvider: new (o: object) => OtelProvider; BatchSpanProcessor: new (exporter: unknown) => unknown };
  contextAsyncHooks: { AsyncLocalStorageContextManager: new () => { enable(): unknown } };
  /** SDK 2.x `resourceFromAttributes`, or 1.x `Resource`. */
  resources: { resourceFromAttributes?(attributes: Record<string, string>): unknown; Resource?: new (attributes: Record<string, string>) => unknown };
  metricsExporter: { OTLPMetricExporter: new (o: object) => unknown };
  traceExporter: { OTLPTraceExporter: new (o: object) => unknown };
}

interface OtelProvider {
  shutdown(): Promise<void>;
}

export interface SetupTelemetryOptions {
  /** `service.name` unless `OTEL_SERVICE_NAME` says otherwise. */
  serviceName: string;
  /** `service.version` — the server's `version`, typically. */
  serviceVersion?: string;
  /** More resource attributes (`service.instance.id`, `deployment.environment.name`, …). */
  resourceAttributes?: Readonly<Record<string, string>>;
  /** The variables. Default: `process.env`. */
  env?: OtelEnv;
  /** OpenTelemetry's own diagnostics on the console. Default off. */
  debug?: boolean;
  /** The SDK modules; loaded with `import()` when omitted. */
  modules?: OtelSdkModules;
}

export interface TelemetrySetup {
  settings: OtlpSettings;
  metricsEnabled: boolean;
  tracesEnabled: boolean;
  /** Flush and stop — after the server's own `stop()`, so the last interval is exported. */
  shutdown(): Promise<void>;
}

async function loadModules(): Promise<OtelSdkModules> {
  const load = (name: string) => import(name) as Promise<never>;
  try {
    const [sdkMetrics, sdkTrace, contextAsyncHooks, resources, metricsExporter, traceExporter] = await Promise.all([
      load('@opentelemetry/sdk-metrics'),
      load('@opentelemetry/sdk-trace-base'),
      load('@opentelemetry/context-async-hooks'),
      load('@opentelemetry/resources'),
      load('@opentelemetry/exporter-metrics-otlp-proto'),
      load('@opentelemetry/exporter-trace-otlp-proto'),
    ]);
    return { sdkMetrics, sdkTrace, contextAsyncHooks, resources, metricsExporter, traceExporter };
  } catch (err) {
    throw new Error(`gatecast/otel: the OpenTelemetry SDK is not installed (${err instanceof Error ? err.message : String(err)}); see docs/OTEL.md`);
  }
}

/** Register the SDK from the variables. Call BEFORE `startServer`. */
export async function setupTelemetry(options: SetupTelemetryOptions): Promise<TelemetrySetup> {
  const env = options.env ?? process.env;
  const settings = otlpSettings(env, options.serviceName);
  if (options.debug) diag.setLogger(new DiagConsoleLogger(), DiagLogLevel.DEBUG);
  const modules = options.modules ?? await loadModules();
  // The context manager first: everything else depends on an active span.
  context.setGlobalContextManager(new modules.contextAsyncHooks.AsyncLocalStorageContextManager().enable() as never);
  const attributes: Record<string, string> = {
    'service.name': settings.serviceName,
    ...(options.serviceVersion !== undefined ? { 'service.version': options.serviceVersion } : {}),
    ...options.resourceAttributes,
  };
  const { resourceFromAttributes, Resource } = modules.resources;
  const resource = resourceFromAttributes ? resourceFromAttributes(attributes) : Resource ? new Resource(attributes) : undefined;
  let meterProvider: OtelProvider | undefined;
  if (settings.metrics) {
    meterProvider = new modules.sdkMetrics.MeterProvider({
      resource,
      readers: [
        new modules.sdkMetrics.PeriodicExportingMetricReader({
          exporter: new modules.metricsExporter.OTLPMetricExporter({
            url: settings.metrics.url,
            headers: settings.metrics.headers,
            temporalityPreference: modules.sdkMetrics.AggregationTemporality.CUMULATIVE,
          }),
          exportIntervalMillis: settings.metricExportIntervalMs,
        }),
      ],
    });
    metrics.setGlobalMeterProvider(meterProvider as never);
  }
  let tracerProvider: OtelProvider | undefined;
  if (settings.traces) {
    tracerProvider = new modules.sdkTrace.BasicTracerProvider({
      resource,
      spanProcessors: [new modules.sdkTrace.BatchSpanProcessor(new modules.traceExporter.OTLPTraceExporter({ url: settings.traces.url, headers: settings.traces.headers }))],
    });
    trace.setGlobalTracerProvider(tracerProvider as never);
  }
  return {
    settings,
    metricsEnabled: meterProvider !== undefined,
    tracesEnabled: tracerProvider !== undefined,
    async shutdown() {
      await Promise.allSettled([meterProvider?.shutdown(), tracerProvider?.shutdown()]);
    },
  };
}
