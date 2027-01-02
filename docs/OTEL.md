# OpenTelemetry export, and the deployment's version

gatecast records its metrics and spans through the OpenTelemetry API
(`@opentelemetry/api` in TypeScript, the `opentelemetry` crate in Rust). It
exports nothing unless an SDK is registered. A Node server registers one with
`setupTelemetry` from `gatecast/otel`. A Rust host registers one with
`gatecast_proxy::otel::setup` (cargo feature `otel`), which `gatecast-server`
uses itself. Both read the same variables with the same defaults.

## The variables

| Variable | Meaning | Default |
|---|---|---|
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT`, `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | the signal's full URL | — |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | a base URL: `/v1/metrics` and `/v1/traces` are appended (a trailing slash is dropped first) | — |
| `OTEL_EXPORTER_OTLP_HEADERS`, `…_METRICS_HEADERS`, `…_TRACES_HEADERS` | `k=v,k=v`; the signal's own override the shared ones | none |
| `OTEL_METRIC_EXPORT_INTERVAL` | milliseconds between metric exports | 60000 (the specification's) |
| `OTEL_SERVICE_NAME` | `service.name` | the caller's `serviceName` / `service_name`; `gatecast-server` for the server |

- A signal with no endpoint is not exported. With neither endpoint, nothing
  is.
- A blank value counts as unset.
- An interval that is not a positive whole number uses the default.
- The export is OTLP/HTTP protobuf, with cumulative temporality for metrics.

- The interval must be digits only: `+15000` is not a number here in either
  runtime. Blanks around it are dropped.

The rules are `otlpSettings(env, defaultServiceName)` in TypeScript and
`gatecast_proxy::otel::otlp_settings(lookup, default_service_name)` in Rust.
Both are held to `packages/gatecast/test/fixtures/otel-env.json`
(`test/otel.test.ts` and `crates/gatecast-proxy/tests/otel.rs`).

A default of your own, such as a shorter interval, goes in the variables you
pass: `env: { OTEL_METRIC_EXPORT_INTERVAL: '15000', ...process.env }` in
TypeScript, or a `lookup` that answers it when the environment does not in
Rust. A value the deployment sets still wins.

## Node: `setupTelemetry`

```ts
import { setupTelemetry } from 'gatecast/otel';
import { startServer } from 'gatecast';

const telemetry = await setupTelemetry({
  serviceName: 'my-gateway',
  serviceVersion: '1.4.2',
  resourceAttributes: { 'service.instance.id': process.env.HOSTNAME ?? '', 'deployment.environment.name': 'staging' },
});
const server = await startServer({ version: '1.4.2', /* … */ });
// on shutdown, after server.stop():
await telemetry.shutdown();
```

- **Call it before `startServer`,** so the server's meters and tracers come
  from the registered providers.
- **It registers:** the async-hooks context manager, a `MeterProvider` with a
  periodic OTLP reader when metrics have an endpoint, and a
  `BasicTracerProvider` with a batch OTLP exporter when traces have one. The
  resource is `service.name`, `service.version` when given, and
  `resourceAttributes`.
- **It returns** `{ settings, metricsEnabled, tracesEnabled, shutdown() }`.
  Call `shutdown()` after the server has stopped, so the last interval is
  exported.
- **`debug: true`** sends OpenTelemetry's own diagnostics to the console.
- **The SDK packages are optional peer dependencies.** Install the ones
  `setupTelemetry` loads: `@opentelemetry/sdk-metrics`,
  `@opentelemetry/sdk-trace-base`, `@opentelemetry/context-async-hooks`,
  `@opentelemetry/resources` (1.x or 2.x),
  `@opentelemetry/exporter-metrics-otlp-proto` and
  `@opentelemetry/exporter-trace-otlp-proto` (0.57 or later). Without them
  it throws, naming this page. `modules` passes them in directly, for
  bundlers and tests.

## Rust: `gatecast_proxy::otel::setup`

```toml
gatecast-proxy = { version = "0.6", features = ["otel"] }
```

```rust
use gatecast_proxy::otel::{setup, SetupOptions};

let env = |name: &str| std::env::var(name).ok();
let pod = env("POD_NAME").or_else(|| env("HOSTNAME")).unwrap_or_else(|| "unknown".into());
let telemetry = setup(SetupOptions {
    service_name: "my-gateway".into(),
    service_version: Some("1.4.2".into()),
    resource_attributes: vec![
        ("service.instance.id".into(), pod),
        ("deployment.environment.name".into(), "staging".into()),
    ],
    ..SetupOptions::default()
})?;
for why in &telemetry.errors {
    eprintln!("my-gateway: {why}");
}
// serve …; on shutdown, after the server has drained:
let failed = tokio::task::spawn_blocking(move || telemetry.shutdown()).await?;
```

- **Call it inside the tokio runtime, before serving,** so the pipeline's
  instruments come from the installed providers. Exports run on that
  runtime; `runtime` passes another handle. With no endpoint it installs
  nothing and needs no runtime; with one and no runtime it returns
  `Err(SetupError::NoRuntime)`.
- **It installs**, as the global providers: an `SdkMeterProvider` with a
  periodic OTLP/HTTP reader (cumulative) when metrics have an endpoint, and
  an `SdkTracerProvider` with a batch OTLP/HTTP exporter when traces have
  one. The client is hyper with rustls (`ring`) and the webpki roots, so
  `http` and `https` endpoints both work. It also names gatecast's meter and
  tracer after the service (`telemetry::init`).
- **The resource** is the SDK's defaults (including `OTEL_RESOURCE_ATTRIBUTES`
  from the process environment), then `service.name`, `service.version` when
  given, then `resource_attributes`, so a key given there wins.
- **`lookup`** answers the variables; the default is the process environment.
- **It returns a `TelemetryGuard`:** `settings`, `metrics` and `traces` (the
  URL of each signal it installed), `metrics_enabled()`, `traces_enabled()`,
  and `errors`, the exporters that could not be built (that signal stays
  off; the host logs them). `shutdown()` flushes and stops both providers and
  returns what failed. Dropping the guard does the same and logs the
  failures. Both block until the last export is done, and that export runs
  on the runtime, so call them from a blocking thread while the runtime is
  still running.
- Rust has no context manager to register (the current span travels in
  `opentelemetry::Context`), and no `debug` option.

## The deployment's version: `version` and `versionHeader`

```ts
startServer({ version: '1.4.2', versionHeader: 'x-build-version' });
```

```json
{ "version": "1.4.2", "versionHeader": "x-build-version" }
```

- **`version`** is logged at start-up (`<prefix>: version 1.4.2`) and becomes
  OpenTelemetry's `service.version`. In TypeScript, `telemetry.serviceVersion`
  takes precedence. In `gatecast-server`, the default is the crate's own
  version.
- **`versionHeader`** names a response header that carries `version` on every
  response. It is off by default. It needs `version`, or start-up is refused.
  It is added to `responseHeaders`.
- gatecast never works out a version itself. A deployment decides where its
  version comes from (a build argument, a file, an environment variable) and
  passes it in.
