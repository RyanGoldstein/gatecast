/**
 * local-stack — a proxy, an echo backend and real metric collection, on one
 * machine, so a load run can be read end to end without a cluster.
 *
 * This is the loop that makes the metrics trustworthy. Against a deployed
 * instance you see the proxy's numbers and have to believe them; here the
 * backend's delay is a setting, so `proxy.backend.request.duration` has a known
 * answer to be checked against, and the difference between it and
 * `proxy.http.request.duration` is the proxy's own cost with nothing else in it.
 *
 * Usage:
 *   node --experimental-strip-types load/echo-backend.ts --delay 15 &
 *   node --experimental-strip-types load/local-stack.ts --port 3000 --backend http://localhost:4010
 *   node --experimental-strip-types load/driver.ts --target http://localhost:3000 --rate 200 --duration 15
 *   # then SIGINT the stack — it prints every metric it collected
 */
import { MeterProvider, PeriodicExportingMetricReader, InMemoryMetricExporter, AggregationTemporality } from '@opentelemetry/sdk-metrics';
import { BasicTracerProvider } from '@opentelemetry/sdk-trace-base';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { metrics, trace, context } from '@opentelemetry/api';
// The BUILT artifact, not src/. Two reasons: Node's native type stripping does
// not rewrite the `.js` specifiers that src/ uses internally, and a load test
// should exercise what actually ships. `npm run load:stack` builds first.
import { startServer } from '../dist/server.js';
import { initTelemetry } from '../dist/telemetry.js';

const arg = (name: string, fallback: string): string => {
  const i = process.argv.indexOf(`--${name}`);
  return i >= 0 ? (process.argv[i + 1] ?? fallback) : fallback;
};

const port = Number(arg('port', '3000'));
const backend = arg('backend', 'http://localhost:4010');

// A real SDK reader, not a stub: the point is to exercise the same recording
// path production uses, including attribute handling, rather than to assert that
// a mock was called.
const exporter = new InMemoryMetricExporter(AggregationTemporality.CUMULATIVE);
const provider = new MeterProvider({
  readers: [new PeriodicExportingMetricReader({ exporter, exportIntervalMillis: 1000 })],
});
metrics.setGlobalMeterProvider(provider);

// A REAL tracer provider, not just a meter.
//
// Without one, `trace.getTracer()` hands back a no-op: spans have an invalid
// context, so `injectTraceContext` writes no `traceparent` and the backend sees
// none. The first run of this stack reported "trace context is not propagating"
// for exactly that reason — a property of the harness, not of the proxy. Wiring
// a provider here is what makes that check mean something.
const tracerProvider = new BasicTracerProvider();
trace.setGlobalTracerProvider(tracerProvider);

// ⚠ And a CONTEXT MANAGER, which `BasicTracerProvider` does NOT install.
// Without it `context.active()` always returns ROOT_CONTEXT: spans are created
// and are valid, but never become active — so nothing nests and the propagator
// has no span context to inject. That is precisely the bug this harness found,
// and a harness missing the same piece cannot tell you it is fixed.
context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());

initTelemetry({ serviceName: 'gatecast-load' });

const started = await startServer({
  port,
  logPrefix: 'local-stack',
  handlersDir: false,
  // Named `default` deliberately: with no handlers directory there is no route
  // to name a backend, so the proxy falls through to this one — which is
  // exactly the path a load test wants to exercise.
  backends: { default: backend },
});

const address = started.server.address();
const boundPort = typeof address === 'object' && address ? address.port : port;
console.log(`local-stack: proxy on :${boundPort} → ${backend}`);
console.log('  drive it, then Ctrl-C to dump metrics');

function dump(): void {
  const collected = exporter.getMetrics();
  const rows: string[] = [];

  for (const resourceMetric of collected) {
    for (const scope of resourceMetric.scopeMetrics) {
      for (const metric of scope.metrics) {
        for (const point of metric.dataPoints) {
          const attrs = Object.entries(point.attributes)
            .map(([k, v]) => `${k}=${String(v)}`)
            .join(' ');
          const value = point.value;
          // A histogram point carries a record rather than a number; show the
          // shape that is actually useful, not the whole bucket array.
          const rendered =
            value !== null && typeof value === 'object' && 'count' in value
              ? `count=${String((value as { count: number }).count)} ` +
                `sum=${Number((value as { sum?: number }).sum ?? 0).toFixed(1)} ` +
                `mean=${(Number((value as { sum?: number }).sum ?? 0) /
                  Math.max((value as { count: number }).count, 1)).toFixed(2)}ms`
              : String(value);
          rows.push(`  ${metric.descriptor.name.padEnd(34)} ${rendered.padEnd(46)} ${attrs}`);
        }
      }
    }
  }

  console.log(`\n── metrics (${rows.length} data points) ──`);
  // Sorted so two runs can be diffed.
  for (const row of [...new Set(rows)].sort()) console.log(row);
}

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signal, () => {
    void provider.forceFlush().then(() => {
      dump();
      process.exit(0);
    });
  });
}
