import {
  metrics,
  trace,
  context,
  propagation,
  type Meter,
  type Tracer,
  type Counter,
  type UpDownCounter,
  type Histogram,
  type Context,
  ROOT_CONTEXT,
  SpanStatusCode,
} from '@opentelemetry/api';
import { logs, SeverityNumber } from '@opentelemetry/api-logs';
import type { Logger } from '@opentelemetry/api-logs';
import { W3CTraceContextPropagator } from '@opentelemetry/core';
import type { EngineStage, EngineName } from './engine.js';

// ── Types ────────────────────────────────────────────────────────────

export interface TelemetryOptions {
  /** Service name for the OTel meter and tracer. Default: 'gatecast'. */
  serviceName?: string;
  /** Service version for the OTel meter and tracer. */
  serviceVersion?: string;
  /** Override console.log/warn/error to also emit OTel log records. Default: false. */
  overrideConsole?: boolean;
}

export interface TelemetryClient {
  /** OpenTelemetry Meter for creating custom metric instruments. */
  meter: Meter;
  /** OpenTelemetry Tracer for creating custom spans. */
  tracer: Tracer;
  /** Shut down the telemetry system. Restores console if overridden. */
  shutdown(): Promise<void>;
}

export interface Instruments {
  httpRequests: Counter;
  httpAuthorized: Counter;
  httpUnauthorized: Counter;
  messagesReceived: Counter;
  messagesForwarded: Counter;
  pubsubActions: Counter;
  /** Peer-mesh signals relayed, by type (hello, offer, answer, candidate, relay, bye). */
  peerSignals: Counter;
  /** STUN datagrams by outcome (answered = a binding response was sent; ignored = not a binding request). */
  stunRequests: Counter;
  /** `onTopicAuth` decisions by action and outcome (allow / deny / unavailable / cached). */
  topicAuthDecisions: Counter;
  /** Time spent in a consumer's `onTopicAuth`, when it actually ran. */
  topicAuthDuration: Histogram;
  /** Connections whose credential reached `exp` and were downgraded to anonymous. */
  principalExpirations: Counter;
  pubsubFanout: Counter;
  callbacksReceived: Counter;
  refusals: Counter;
  limitsStoreErrors: Counter;
  errors: Counter;
  connectionsActive: UpDownCounter;
  subscriptionsActive: UpDownCounter;
  httpRequestDuration: Histogram;
  backendRequestDuration: Histogram;
  pubsubFanoutRecipients: Histogram;

  // ── Saturation and volume ───────────────────────────────
  //
  // The counters above answer "how many happened". These answer "how many are
  // happening right now" and "how much data moved", which is what tells a
  // saturated proxy apart from a slow backend. A rising `httpInFlight` with a
  // flat `httpRequests` is queueing; a rising `backendInFlight` with a flat
  // `httpInFlight` is the upstream.
  /** Proxied requests currently being served. Attributes: route_type. */
  httpInFlight: UpDownCounter;
  /** Upstream requests currently outstanding. Attributes: backend. */
  backendInFlight: UpDownCounter;
  /**
   * Bytes moved, as the proxy sees them. Attributes: direction (in|out),
   * transport (http|ws). Counted from payload lengths, NOT from the socket —
   * so this is application throughput and excludes TLS, framing and headers.
   */
  /** Times a backend was newly discovered to advertise HTTP/3 — see the instrument. */
  upstreamAltSvcDiscovered: Counter;
  /** Requests actually forwarded over HTTP/3. */
  upstreamHttp3Requests: Counter;
  /** HTTP/3 forwards that failed and fell back to HTTP/1.1. */
  upstreamHttp3Failures: Counter;
  /** Requests NOT upgraded to HTTP/3, by reason. */
  upstreamHttp3Skipped: Counter;
  /** Runtime reconfigurations applied — see `reconfigure.ts`. */
  reconfigurations: Counter;
  /** Forwards replayed after a failure that proved the request never arrived. */
  forwardRetries: Counter;
  /** Failures NOT retried, by reason — usually the interesting one. */
  forwardRetriesSkipped: Counter;
  bytes: Counter;
  /**
   * Wall time inside one pipeline stage, in milliseconds. Attributes: stage,
   * engine (js|rust). The `engine` attribute is the point: it makes a
   * js-vs-rust comparison a query rather than a benchmark run.
   */
  stageDuration: Histogram;

  // ── The module pipeline (docs/MODULES.md §Metrics) ──────
  //
  // ⚠ Every attribute set below is built when a route is COMPILED, so its
  // cardinality is fixed by configuration (routes × modules × engines) and no
  // request can add a series.
  /**
   * Wall time inside one module of a route's pipeline, in milliseconds,
   * including its awaits. Attributes: route, module, phase (request|response),
   * engine (js|native|wasm). Supersedes `stageDuration` for everything after
   * the router.
   */
  moduleDuration: Histogram;
  /**
   * Engine boundaries a request's context crossed. Attributes: route,
   * from_engine, to_engine, direction (request|response).
   */
  pipelineCrossings: Counter;
  /**
   * The cost of a crossing itself — marshalling the context one way and
   * unmarshalling it the other — apart from the work on the far side.
   * Attributes: route, from_engine, to_engine, direction, step
   * (marshal|unmarshal).
   */
  crossingDuration: Histogram;
  /** Compiling every route's module array. Attributes: reason (startup|reconfigure). */
  pipelineCompileDuration: Histogram;
  /** Modules in the compiled route pipelines. Attributes: host (portable|node), engine (js|native: whose controller compiled them). */
  pipelineModules: UpDownCounter;
  // ── The peer transport and replay across instances ──────
  /** Peers connected (docs/PEER-TRANSPORT.md). */
  pubsubPeerConnected: UpDownCounter;
  /** Messages exchanged with peers. Attributes: direction (sent|received). */
  pubsubPeerMessages: Counter;
  /** Bytes of messages exchanged with peers. Attributes: direction. */
  pubsubPeerBytes: Counter;
  /** Entries in the table of peers' interest. */
  pubsubPeerInterest: UpDownCounter;
  /** Connections to a peer made again after one was lost. */
  pubsubPeerReconnects: Counter;
  /** Peer connections refused. Attributes: reason (network|unauthorized). */
  pubsubPeerRefused: Counter;
  /** Messages for a peer dropped from its queue. Attributes: reason (queue_full|expired). */
  pubsubPeerDropped: Counter;
  /** Resumes this instance asked the others to answer (replay.request). */
  replayRemoteRequests: Counter;
  /** Answers to replay.request. Attributes: direction (sent|received). */
  replayRemoteAnswers: Counter;
  /** Resumes no instance could answer. */
  replayRemoteGaps: Counter;
  // ── Gossip (docs/GOSSIP.md) ─────────────────────────────
  /** Gossip datagrams. Attributes: direction (sent|received), kind (ping|ack|ping-req|sync|members|leave). */
  gossipDatagrams: Counter;
  /** Gossip datagrams dropped unread. Attributes: reason (network|oversize|malformed|signature|stale|replay). */
  gossipDropped: Counter;
  /** Members known, this instance included. Attributes: state (alive|suspect|dead|left). */
  gossipMembers: UpDownCounter;
  /** Members that became suspect. */
  gossipSuspicions: Counter;
  /** Members declared dead. */
  gossipDeaths: Counter;
  /** Suspicions of this instance it refuted. */
  gossipRefutations: Counter;
  /** Full interest lists due to a peer, with gossip on. Attributes: outcome (sent|skipped — the peer's view matched). */
  gossipInterest: Counter;
  /** Compiling and linking one WebAssembly component plugin at load. Attributes: plugin. */
  pluginCompileDuration: Histogram;
  /** Making one instance of a WebAssembly component plugin. Attributes: plugin. */
  pluginInstantiateDuration: Histogram;
  /** Instances of each WebAssembly component plugin. Attributes: plugin, state (busy|idle). */
  pluginInstances: UpDownCounter;

  // ── Request/response over a connection ──────────────────
  rpcRequests: Counter;
  /** Refused at the per-connection cap. Distinct from an error: the proxy said no. */
  rpcRejected: Counter;
  rpcInFlight: UpDownCounter;
  rpcDuration: Histogram;

  // ── REST ↔ gRPC transcoding ─────────────────────────────
  transcodeOperations: Counter;
  transcodeDuration: Histogram;

  /**
   * How long it takes to find a topic's subscribers.
   *
   * Worth its own instrument because this was the one genuinely algorithmic
   * problem in the proxy — an O(fleet) scan, now an index. Measuring it in
   * production is how the 1542x is known to hold under real load rather than
   * only on a laptop.
   */
  pubsubFanoutDuration: Histogram;
}

// ── Module-level singletons ─────────────────────────────────────────

let _meter: Meter | undefined;
let _tracer: Tracer | undefined;
let _instruments: Instruments | undefined;

// ── Console override state ──────────────────────────────────────────

let _savedConsole: {
  log: typeof console.log;
  warn: typeof console.warn;
  error: typeof console.error;
} | null = null;

// ── Initialization ──────────────────────────────────────────────────

/**
 * Initialize the telemetry system. Creates a meter, tracer, and all metric
 * instruments. Optionally overrides console methods to emit OTel log records.
 *
 * Safe to call multiple times — subsequent calls are no-ops.
 * When not called, `getInstruments()` and `getTracer()` return no-op instances.
 */
export function initTelemetry(
  options: TelemetryOptions = {},
): { client: TelemetryClient; instruments: Instruments } {
  const serviceName = options.serviceName ?? 'gatecast';
  const serviceVersion = options.serviceVersion;

  _meter = metrics.getMeter(serviceName, serviceVersion);
  _tracer = trace.getTracer(serviceName, serviceVersion);
  _instruments = createInstruments(_meter);

  ensurePropagator();

  if (options.overrideConsole) {
    const logger = logs.getLogger(serviceName, serviceVersion);
    doOverrideConsole(logger);
  }

  const client: TelemetryClient = {
    meter: _meter,
    tracer: _tracer,
    shutdown: async () => {
      restoreConsole();
    },
  };

  return { client, instruments: _instruments };
}

// ── Accessors ───────────────────────────────────────────────────────

/**
 * Get the metric instruments singleton.
 * If `initTelemetry` hasn't been called, lazily creates instruments using the
 * global meter (which is a no-op when no SDK is registered).
 */
export function getInstruments(): Instruments {
  if (!_instruments) {
    _instruments = createInstruments(metrics.getMeter('gatecast'));
  }
  return _instruments;
}

/**
 * Get the tracer singleton.
 * If `initTelemetry` hasn't been called, returns a no-op tracer.
 */
export function getTracer(): Tracer {
  if (!_tracer) {
    _tracer = trace.getTracer('gatecast');
  }
  return _tracer;
}

// ── Instrument factory ──────────────────────────────────────────────

function createInstruments(meter: Meter): Instruments {
  return {
    httpRequests: meter.createCounter('proxy.http.requests', {
      description: 'Total HTTP requests received',
    }),
    httpAuthorized: meter.createCounter('proxy.http.authorized', {
      description: 'HTTP requests that passed authorization',
    }),
    httpUnauthorized: meter.createCounter('proxy.http.unauthorized', {
      description: 'HTTP requests rejected by authorization',
    }),
    messagesReceived: meter.createCounter('proxy.messages.received', {
      description: 'Client messages received (WS or SSE POST)',
    }),
    messagesForwarded: meter.createCounter('proxy.messages.forwarded', {
      description: 'Client messages forwarded to backend',
    }),
    pubsubActions: meter.createCounter('proxy.pubsub.actions', {
      description: 'Client pub-sub actions (subscribe, unsubscribe, publish)',
    }),
    peerSignals: meter.createCounter('proxy.peer.signals', {
      description: 'Peer-mesh signaling messages relayed, by type',
    }),
    stunRequests: meter.createCounter('proxy.stun.requests', {
      description: 'STUN datagrams received, by outcome (answered, ignored)',
    }),
    topicAuthDecisions: meter.createCounter('proxy.pubsub.authz.decisions', {
      description: 'Topic authorization decisions by action and outcome (allow, deny, unavailable, cached)',
    }),
    topicAuthDuration: meter.createHistogram('proxy.pubsub.authz.duration', {
      description: 'onTopicAuth duration in milliseconds, when it ran (cache misses)',
      unit: 'ms',
    }),
    principalExpirations: meter.createCounter('proxy.connections.principal_expired', {
      description: 'Live connections whose credential reached its exp and were downgraded to anonymous',
    }),
    pubsubFanout: meter.createCounter('proxy.pubsub.fanout', {
      description: 'Total messages fanned out to subscribers',
    }),
    callbacksReceived: meter.createCounter('proxy.callbacks.received', {
      description: 'Backend callback POSTs received',
    }),
    refusals: meter.createCounter('proxy.refusals', {
      description: 'Requests, connections and actions refused, by reason (docs/LIMITS.md)',
    }),
    limitsStoreErrors: meter.createCounter('proxy.limits.store_errors', {
      description: "Rate-limit decisions the shared store could not make, answered by this process's buckets instead",
    }),
    errors: meter.createCounter('proxy.errors', {
      description: 'Total errors',
    }),
    connectionsActive: meter.createUpDownCounter('proxy.connections.active', {
      description: 'Currently active persistent connections',
    }),
    subscriptionsActive: meter.createUpDownCounter('proxy.subscriptions.active', {
      description: 'Currently active topic subscriptions',
    }),
    httpRequestDuration: meter.createHistogram('proxy.http.request.duration', {
      description: 'HTTP request duration in milliseconds',
      unit: 'ms',
    }),
    backendRequestDuration: meter.createHistogram('proxy.backend.request.duration', {
      description: 'Backend request duration in milliseconds',
      unit: 'ms',
    }),
    pubsubFanoutRecipients: meter.createHistogram('proxy.pubsub.fanout.recipients', {
      description: 'Number of recipients per pub-sub fan-out',
    }),

    rpcRequests: meter.createCounter('proxy.rpc.requests', {
      description: 'Request/response messages handled over a persistent connection',
    }),
    rpcRejected: meter.createCounter('proxy.rpc.rejected', {
      description: 'RPC requests refused at the per-connection in-flight cap',
    }),
    rpcInFlight: meter.createUpDownCounter('proxy.rpc.in_flight', {
      description: 'RPC requests currently awaiting a backend response',
    }),
    rpcDuration: meter.createHistogram('proxy.rpc.duration', {
      description: 'RPC round-trip duration in milliseconds',
      unit: 'ms',
    }),

    transcodeOperations: meter.createCounter('proxy.transcode.operations', {
      description: 'REST/gRPC transcoding operations, by direction and outcome',
    }),
    transcodeDuration: meter.createHistogram('proxy.transcode.duration', {
      description: 'Transcoding duration in milliseconds',
      unit: 'ms',
    }),

    pubsubFanoutDuration: meter.createHistogram('proxy.pubsub.fanout.duration', {
      description: 'Time to resolve a topic to its subscribers, in milliseconds',
      unit: 'ms',
    }),

    httpInFlight: meter.createUpDownCounter('proxy.http.in_flight', {
      description: 'Proxied requests currently being served',
    }),
    backendInFlight: meter.createUpDownCounter('proxy.backend.in_flight', {
      description: 'Upstream requests currently outstanding',
    }),
    /**
     * A backend told us it speaks HTTP/3, and it is news.
     *
     * ⚠ Counts DISCOVERIES, not responses carrying the header — the header is
     * on every response from an advertising backend, so counting those would
     * measure traffic rather than change. A non-zero rate here means the
     * forwarding path for some upstream is about to differ from what the
     * startup summary printed.
     */
    upstreamAltSvcDiscovered: meter.createCounter('proxy.upstream.altsvc.discovered', {
      description: 'Times a backend was newly discovered to advertise HTTP/3',
    }),
    upstreamHttp3Requests: meter.createCounter('proxy.upstream.http3.requests', {
      description: 'Requests forwarded to a backend over HTTP/3',
    }),
    /**
     * ⚠ Watch this against `upstream.http3.requests`. A failure here is
     * survivable — the request falls back to HTTP/1.1 and the backend is opted
     * out — so nothing breaks and nothing shows up in the error rate. A rising
     * count with a flat success rate is the only sign the QUIC path is unusable.
     */
    upstreamHttp3Failures: meter.createCounter('proxy.upstream.http3.failures', {
      description: 'HTTP/3 forwards that failed and fell back to HTTP/1.1',
    }),
    /**
     * ⚠ Carries a `reason`, because the interesting question is WHICH check
     * fired. A backend that discovered HTTP/3 and then skips every request is
     * not a mystery if the reason says `client asked for an event stream`.
     */
    upstreamHttp3Skipped: meter.createCounter('proxy.upstream.http3.skipped', {
      description: 'Requests eligible by backend but not upgraded, by reason',
    }),
    /**
     * ⚠ Any non-zero value means a running pod differs from its manifest. That
     * is the point of the feature and also the thing to alert on: an override
     * is meant to be temporary, and one nobody remembers making outlives the
     * incident it was for.
     */
    reconfigurations: meter.createCounter('proxy.reconfigurations', {
      description: 'Runtime configuration overrides applied since startup',
    }),
    forwardRetries: meter.createCounter('proxy.forward.retries', {
      description: 'Forwards replayed after a failure that proved the request never arrived',
    }),
    /**
     * ⚠ Carries a `reason`, and is the more useful of the pair. A backend
     * failing on POSTs shows up here as `not idempotent` — which is the
     * retry policy working, not a problem, and impossible to tell from a
     * bare count of failures.
     */
    forwardRetriesSkipped: meter.createCounter('proxy.forward.retries.skipped', {
      description: 'Failed forwards that were not retried, by reason',
    }),
    bytes: meter.createCounter('proxy.bytes', {
      description: 'Payload bytes moved through the proxy, by direction and transport',
      unit: 'By',
    }),
    stageDuration: meter.createHistogram('proxy.pipeline.stage.duration', {
      description: 'Wall time inside one pipeline stage, in milliseconds',
      unit: 'ms',
    }),
    moduleDuration: meter.createHistogram('proxy.pipeline.module.duration', {
      description: 'Wall time inside one module of a route pipeline, in milliseconds, by route, module, phase and engine',
      unit: 'ms',
    }),
    pipelineCrossings: meter.createCounter('proxy.pipeline.crossings', {
      description: 'Engine boundaries crossed by a request context, by route, from_engine, to_engine, direction and boundary (module, listener)',
    }),
    crossingDuration: meter.createHistogram('proxy.pipeline.crossing.duration', {
      description: 'Time spent marshalling across an engine boundary, in milliseconds, by route, engines, direction, boundary and step',
      unit: 'ms',
    }),
    pipelineCompileDuration: meter.createHistogram('proxy.pipeline.compile.duration', {
      description: 'Time to compile every route pipeline, in milliseconds, by reason (startup, reconfigure)',
      unit: 'ms',
    }),
    pipelineModules: meter.createUpDownCounter('proxy.pipeline.modules', {
      description: 'Modules in the compiled route pipelines, by host (portable, node) and the engine whose controller compiled them (js, native)',
    }),
    // The peer transport (docs/PEER-TRANSPORT.md) and replay across instances (docs/REPLAY.md).
    pubsubPeerConnected: meter.createUpDownCounter('proxy.pubsub.peer.connected', {
      description: 'Peers connected (the peer transport)',
    }),
    pubsubPeerMessages: meter.createCounter('proxy.pubsub.peer.messages', {
      description: 'Messages exchanged with peers (direction: sent, received)',
    }),
    pubsubPeerBytes: meter.createCounter('proxy.pubsub.peer.bytes', {
      description: 'Bytes of messages exchanged with peers (direction: sent, received)',
      unit: 'By',
    }),
    pubsubPeerInterest: meter.createUpDownCounter('proxy.pubsub.peer.interest', {
      description: "Entries in the table of peers' interest",
    }),
    pubsubPeerReconnects: meter.createCounter('proxy.pubsub.peer.reconnects', {
      description: 'Connections to a peer made again after one was lost',
    }),
    pubsubPeerRefused: meter.createCounter('proxy.pubsub.peer.refused', {
      description: 'Peer connections refused (reason: network, unauthorized)',
    }),
    pubsubPeerDropped: meter.createCounter('proxy.pubsub.peer.dropped', {
      description: 'Messages for a peer dropped from its queue (reason: queue_full, expired)',
    }),
    replayRemoteRequests: meter.createCounter('proxy.replay.remote.requests', {
      description: 'Resumes this instance asked the others to answer (replay.request)',
    }),
    replayRemoteAnswers: meter.createCounter('proxy.replay.remote.answers', {
      description: 'Answers to replay.request (direction: sent, received)',
    }),
    replayRemoteGaps: meter.createCounter('proxy.replay.remote.gaps', {
      description: 'Resumes no instance could answer',
    }),
    // Gossip (docs/GOSSIP.md).
    gossipDatagrams: meter.createCounter('proxy.cluster.gossip.datagrams', {
      description: 'Gossip datagrams (direction: sent, received; kind: ping, ack, ping-req, sync, members, leave)',
    }),
    gossipDropped: meter.createCounter('proxy.cluster.gossip.dropped', {
      description: 'Gossip datagrams dropped unread (reason: network, oversize, malformed, signature, stale, replay)',
    }),
    gossipMembers: meter.createUpDownCounter('proxy.cluster.gossip.members', {
      description: 'Gossip members known, this instance included (state: alive, suspect, dead, left)',
    }),
    gossipSuspicions: meter.createCounter('proxy.cluster.gossip.suspicions', {
      description: 'Gossip members that became suspect',
    }),
    gossipDeaths: meter.createCounter('proxy.cluster.gossip.deaths', {
      description: 'Gossip members declared dead',
    }),
    gossipRefutations: meter.createCounter('proxy.cluster.gossip.refutations', {
      description: 'Suspicions of this instance it refuted',
    }),
    gossipInterest: meter.createCounter('proxy.cluster.gossip.interest', {
      description: 'Full interest lists due to a peer with gossip on (outcome: sent, skipped when its view matched)',
    }),
    pluginCompileDuration: meter.createHistogram('proxy.plugin.compile.duration', {
      description: 'Time to compile and link one WebAssembly component plugin at load, in milliseconds, by plugin',
      unit: 'ms',
    }),
    pluginInstantiateDuration: meter.createHistogram('proxy.plugin.instantiate.duration', {
      description: 'Time to make one instance of a WebAssembly component plugin, in milliseconds, by plugin',
      unit: 'ms',
    }),
    pluginInstances: meter.createUpDownCounter('proxy.plugin.instances', {
      description: 'Instances of each WebAssembly component plugin, by plugin and state (busy, idle)',
    }),
  };
}

/**
 * Whether the module pipeline should time anything.
 *
 * ⚠ Decided when a route is compiled, from whether a MeterProvider is
 * registered. With none, every instrument is a no-op — but the
 * `performance.now()` pair around each module is not, and a proxy nobody
 * measures should not pay for it. A host that registers its provider after
 * gatecast has started gets no module metrics until the next compile; the
 * same holds for every instrument here (`getInstruments()` binds once).
 */
export function pipelineMetricsEnabled(): boolean {
  return pipelineMetricsSetting ?? metrics.getMeterProvider().constructor.name !== 'NoopMeterProvider';
}

let pipelineMetricsSetting: boolean | undefined;

/**
 * Turn module timing off (or on) for pipelines compiled from now on,
 * whatever the MeterProvider — `undefined` goes back to asking it. For a host
 * that wants the other instruments without the per-module records (each
 * costs the OpenTelemetry JS SDK roughly half a microsecond). ⇄ Rust
 * `gatecast_proxy::telemetry::set_pipeline_metrics`.
 */
export function setPipelineMetrics(on: boolean | undefined): void {
  pipelineMetricsSetting = on;
}

// ── Pipeline stage timing ───────────────────────────────────────────

/**
 * Time one pipeline stage and attribute the sample to the engine that ran it.
 *
 * Each stage decides for itself whether to take the JS or the Rust path — there
 * is no central dispatch to hang this off — so the timer wraps the stage at its
 * own call site and records which engine was in force. That `engine` attribute
 * is what turns "is Rust actually faster here, under real traffic" from a
 * benchmark exercise into a query against production data.
 *
 * Measures WALL time, including any await. For a stage that is a single
 * synchronous function this is its execution time; for one that performs I/O it
 * is the elapsed time of the whole stage, which is the number an operator wants
 * even though it is not pure CPU.
 *
 * The cost is one `performance.now()` pair per call. The per-request pipeline
 * was measured at roughly 680ns total against backend calls of 1-5ms, so a stage
 * timer is not something to reach for inside a hot inner loop — wrap the stage,
 * not the iteration.
 */
export function timeStage<T>(stage: EngineStage, engine: EngineName, run: () => T): T {
  const started = performance.now();
  try {
    return run();
  } finally {
    getInstruments().stageDuration.record(performance.now() - started, { stage, engine });
  }
}

/** As `timeStage`, for a stage that awaits. */
export async function timeStageAsync<T>(
  stage: EngineStage,
  engine: EngineName,
  run: () => Promise<T>,
): Promise<T> {
  const started = performance.now();
  try {
    return await run();
  } finally {
    getInstruments().stageDuration.record(performance.now() - started, { stage, engine });
  }
}

/** Record payload volume. Separate from the counters, which count events. */
export function recordBytes(
  direction: 'in' | 'out',
  transport: 'http' | 'ws',
  length: number | undefined,
): void {
  // An unknown length (a streamed response with no content-length) records
  // nothing rather than a zero, which would drag the rate down and look like
  // idleness.
  if (typeof length !== 'number' || !Number.isFinite(length) || length <= 0) return;
  getInstruments().bytes.add(length, { direction, transport });
}

// ── Trace context propagation ───────────────────────────────────────

/**
 * Register a W3C trace-context propagator unless the host already registered
 * one.
 *
 * ⚠ Without this, `injectTraceContext` and `extractTraceContext` are BOTH silent
 * no-ops, and every call site that looks correct does nothing. `@opentelemetry/api`
 * ships a no-op propagator as its default — `propagation.fields()` returns `[]`
 * and `inject()` writes no keys — so a proxy that carefully injects on both
 * forwarding branches still sends no `traceparent`, and an incoming one from a
 * client is discarded rather than continued.
 *
 * That was the state until 2026-09-14. It was found by a load run reconciling
 * against the echo backend: zero of 2,400 forwarded requests carried a
 * traceparent. Nothing failed, no test broke, and the feature had simply never
 * worked — which is exactly how a propagation bug presents.
 *
 * The check is `fields()`, the documented way to ask what a propagator will
 * write; a no-op returns an empty list. A host that has configured its own
 * (B3, Jaeger, a composite) therefore wins, which keeps the usual contract:
 * the application owns the SDK, and this only fills in a default that should
 * never have been absent.
 */
function ensurePropagator(): void {
  if (propagation.fields().length > 0) return;
  propagation.setGlobalPropagator(new W3CTraceContextPropagator());
}

/**
 * What telemetry is actually going to do, for the startup policy summary.
 *
 * Instrumentation that records into no-op instruments looks identical, from
 * inside the process, to instrumentation that works: every call succeeds and
 * nothing is exported. This says which one is happening, in the one place
 * someone reads when they are wondering why a dashboard is empty.
 *
 * The tracing probe is an invariant, not a guess: with no SDK registered, a
 * started span carries the all-zero invalid trace id.
 */
export function describeTelemetry(): string[] {
  const probe = trace.getTracer('gatecast.probe');

  // Three things have to be true for tracing to work, and they fail
  // independently and silently. Probing all three separately is the difference
  // between "tracing is broken" and knowing which piece is missing.
  const traceId = probe.startSpan('probe').spanContext().traceId;
  const provider = traceId !== INVALID_TRACE_ID;

  // A CONTEXT MANAGER is the one people forget. `BasicTracerProvider` does not
  // register one; `NodeTracerProvider.register()` does. Without it,
  // `context.active()` always returns ROOT_CONTEXT — so `startActiveSpan` makes
  // a valid span that is not actually ACTIVE, nothing nests, and every
  // propagator injects nothing because there is no span context to read.
  // This is exactly what a load run found on 2026-09-14: a valid, recording
  // span, a registered W3C propagator, and an empty carrier.
  const contextWorks = probe.startActiveSpan('probe', (span) => {
    const active = trace.getSpan(context.active()) !== undefined;
    span.end();
    return active;
  });

  const fields = propagation.fields();

  // Metrics apart from traces: a host may export one and not the other (fd-proxy
  // sends metrics with no traces endpoint), and one line for both said "no SDK"
  // while metrics were arriving. The metrics API has no proxy provider, so a
  // registered one is simply not the no-op default.
  const meterRegistered = metrics.getMeterProvider().constructor.name !== 'NoopMeterProvider';

  const lines: string[] = [];
  if (!provider && !meterRegistered) {
    lines.push(
      '  telemetry: NO SDK REGISTERED — every metric and span is a no-op and ' +
        'NOTHING is exported. gatecast is API-only by design: the host ' +
        'application must register a MeterProvider and TracerProvider.',
    );
  } else {
    lines.push(
      `  telemetry: metrics ${meterRegistered ? 'recorded (a MeterProvider is registered)' : 'NOT recorded (no MeterProvider)'}; ` +
        `traces ${provider ? 'recorded (a TracerProvider is registered)' : 'NOT recorded (no TracerProvider)'}`,
    );
  }
  if (provider && !contextWorks) {
    lines.push(
      '  ⚠ NO CONTEXT MANAGER — spans are created but never become active, so ' +
      'nothing nests and NO trace context is propagated to backends. Register ' +
      'one (AsyncLocalStorageContextManager, or NodeTracerProvider.register()).',
    );
  }
  lines.push(
    fields.length === 0
      ? '  trace headers: NONE — no propagator is registered'
      : contextWorks
        ? `  trace headers: ${fields.join(', ')}`
        : `  trace headers: ${fields.join(', ')} (configured, but inert without a context manager)`,
  );
  return lines;
}

const INVALID_TRACE_ID = '00000000000000000000000000000000';

const textMapGetter = {
  get(carrier: Record<string, string | string[] | undefined>, key: string): string | undefined {
    const v = carrier[key];
    return Array.isArray(v) ? v[0] : v;
  },
  keys(carrier: Record<string, string | string[] | undefined>): string[] {
    return Object.keys(carrier);
  },
};

const textMapSetter = {
  set(carrier: Record<string, string | string[] | undefined>, key: string, value: string): void {
    carrier[key] = value;
  },
};

/**
 * Extract trace context from incoming HTTP headers (W3C Trace Context).
 * Returns a Context that can be used as parent for server spans.
 */
export function extractTraceContext(
  headers: Record<string, string | string[] | undefined>,
): Context {
  return propagation.extract(ROOT_CONTEXT, headers, textMapGetter);
}

/**
 * Inject trace context into outgoing HTTP headers (W3C Trace Context).
 * Mutates the headers object, adding `traceparent` and optionally `tracestate`.
 */
export function injectTraceContext(
  headers: Record<string, string | string[] | undefined>,
): void {
  propagation.inject(context.active(), headers, textMapSetter);
}

// ── Console override ────────────────────────────────────────────────

function doOverrideConsole(logger: Logger): void {
  if (_savedConsole) return; // Already overridden

  _savedConsole = {
    log: console.log,
    warn: console.warn,
    error: console.error,
  };

  console.log = (...args: unknown[]) => {
    _savedConsole!.log(...args);
    logger.emit({
      severityNumber: SeverityNumber.INFO,
      severityText: 'INFO',
      body: args.map(String).join(' '),
    });
  };

  console.warn = (...args: unknown[]) => {
    _savedConsole!.warn(...args);
    logger.emit({
      severityNumber: SeverityNumber.WARN,
      severityText: 'WARN',
      body: args.map(String).join(' '),
    });
  };

  console.error = (...args: unknown[]) => {
    _savedConsole!.error(...args);
    logger.emit({
      severityNumber: SeverityNumber.ERROR,
      severityText: 'ERROR',
      body: args.map(String).join(' '),
    });
  };
}

/**
 * Restore original console methods if they were overridden.
 */
export function restoreConsole(): void {
  if (_savedConsole) {
    console.log = _savedConsole.log;
    console.warn = _savedConsole.warn;
    console.error = _savedConsole.error;
    _savedConsole = null;
  }
}

// Re-export commonly used OTel types and values for convenience
export { SpanStatusCode };
export type { Meter, Tracer, Context };

/** Why something was refused — `proxy.refusals`' `reason` (`docs/LIMITS.md` §7). ⇄ Rust `telemetry::Refusal`. */
export type RefusalReason = 'unauthorized' | 'path_filtered' | 'origin_denied' | 'body_too_large' | 'ip_denied' | 'backend_timeout'
  | 'rate_limited' | 'connection_cap' | 'subscription_cap';

/** Count one refusal. */
export function recordRefusal(reason: RefusalReason): void {
  getInstruments().refusals.add(1, { reason });
}

