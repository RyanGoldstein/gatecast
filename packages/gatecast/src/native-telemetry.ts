/**
 * What the native listener records, recorded with this process's SDK.
 *
 * The listener's Rust pipeline records the same instruments and spans the
 * JavaScript one does (`gatecast_proxy::telemetry`). For requests it serves
 * itself they arrive here in batches (`NativeTelemetry`, `telemetry_bridge.rs`)
 * and are applied to `getInstruments()` and `getTracer()` — so dashboards and
 * traces do not depend on which listener served a request. A request handed
 * to JavaScript is recorded by the JavaScript pipeline, never twice.
 *
 * ## Trace ids
 *
 * Rust sends a backend a `traceparent` naming its own client span before
 * JavaScript sees the request. For that parent to exist in the exported
 * trace, the host's span must carry Rust's id — which the OpenTelemetry API
 * cannot ask for. `traceMode()` probes the SDK once:
 *
 * - `exact` — the SDK's span keeps its ids in a `_spanContext` field (the
 *   OpenTelemetry JS SDK, 1.x and 2.x); each span takes Rust's ids before it
 *   ends. Traces link exactly.
 * - `flattened` — any other SDK. Backends receive the caller's `traceparent`
 *   unchanged; the server and client spans are recorded with the SDK's own
 *   ids, the client span under the server span. The trace stays connected,
 *   but the backend's spans hang off the caller's rather than the proxy's.
 * - `off` — the host records no spans (no tracer provider, or sampling off).
 */
import { ROOT_CONTEXT, SpanKind, SpanStatusCode, trace, type Attributes, type Context, type Span } from '@opentelemetry/api';
import { getInstruments, getTracer } from './telemetry.js';

/** One event from `NativeTelemetry.take()`. */
export interface NativeTelemetryEvent {
  kind: string;
  key?: string | null;
  value?: number | null;
  attributes: string;
  name?: string | null;
  spanKind?: string | null;
  traceId?: string | null;
  spanId?: string | null;
  parentSpanId?: string | null;
  parentRemote?: boolean | null;
  sampled?: boolean | null;
  startMs?: number | null;
  endMs?: number | null;
  statusCode?: number | null;
  statusMessage?: string | null;
}

export type TraceMode = 'exact' | 'flattened' | 'off';

const KINDS: Record<string, SpanKind> = {
  server: SpanKind.SERVER,
  client: SpanKind.CLIENT,
  producer: SpanKind.PRODUCER,
  consumer: SpanKind.CONSUMER,
  internal: SpanKind.INTERNAL,
};

/** The SDK span's id field, when it has the shape `exact` relies on. */
interface IdHolder { _spanContext?: { traceId: string; spanId: string; traceFlags: number } }

/** Give `span` these ids; false when the SDK does not keep them where expected. */
function forceIds(span: Span, traceId: string, spanId: string): boolean {
  const holder = span as unknown as IdHolder;
  const current = holder._spanContext;
  if (!current || typeof current.spanId !== 'string' || typeof current.traceId !== 'string') return false;
  try {
    holder._spanContext = { ...current, traceId, spanId };
  } catch {
    return false;
  }
  const after = span.spanContext();
  return after.traceId === traceId && after.spanId === spanId;
}

/** The parent a span was started under, as the SDK recorded it (1.x or 2.x). */
function recordedParent(span: Span): string | undefined {
  const s = span as unknown as { parentSpanId?: string; parentSpanContext?: { spanId?: string } };
  return s.parentSpanContext?.spanId ?? s.parentSpanId;
}

const remote = (traceId: string, spanId: string, sampled: boolean, isRemote = true): Context =>
  trace.setSpanContext(ROOT_CONTEXT, { traceId, spanId, traceFlags: sampled ? 1 : 0, isRemote });

/**
 * Which way spans can be recorded with this process's tracer. The probe span
 * is never ended, so it is never exported.
 */
export function traceMode(): TraceMode {
  const traceId = '4bf92f3577b34da6a3ce929d0e0e4736';
  const parent = '00f067aa0ba902b7';
  const probe = getTracer().startSpan('gatecast.native-telemetry.probe', {}, remote(traceId, parent, true));
  if (!probe.isRecording()) return 'off';
  if (recordedParent(probe) !== parent) return 'flattened';
  return forceIds(probe, traceId, 'b7ad6b7169203331') ? 'exact' : 'flattened';
}

function attributesOf(event: NativeTelemetryEvent): Attributes {
  try {
    return JSON.parse(event.attributes) as Attributes;
  } catch {
    return {};
  }
}

/** Applies batches of events to this process's instruments and tracer. */
export class NativeTelemetrySink {
  /** Flattened mode: client spans waiting for their server span, by its Rust id. */
  private readonly waiting = new Map<string, NativeTelemetryEvent[]>();

  constructor(readonly mode: TraceMode) {}

  apply(events: readonly NativeTelemetryEvent[]): void {
    for (const event of events) {
      try {
        if (event.kind === 'span') this.span(event);
        else this.measure(event);
      } catch {
        // A malformed event must not take down the batch, or the process.
      }
    }
  }

  private measure(event: NativeTelemetryEvent): void {
    const instrument = (getInstruments() as unknown as Record<string, unknown>)[event.key ?? ''] as
      { add?: (v: number, a?: Attributes) => void; record?: (v: number, a?: Attributes) => void } | undefined;
    if (!instrument || typeof event.value !== 'number') return;
    const attributes = attributesOf(event);
    if (event.kind === 'histogram') instrument.record?.(event.value, attributes);
    else instrument.add?.(event.value, attributes);
  }

  private start(event: NativeTelemetryEvent, parent: Context): Span {
    const span = getTracer().startSpan(event.name ?? 'span', {
      kind: KINDS[event.spanKind ?? ''] ?? SpanKind.INTERNAL,
      startTime: event.startMs ?? undefined,
      attributes: attributesOf(event),
    }, parent);
    if (event.statusCode === 2) span.setStatus({ code: SpanStatusCode.ERROR, message: event.statusMessage ?? undefined });
    else if (event.statusCode === 1) span.setStatus({ code: SpanStatusCode.OK });
    return span;
  }

  private span(event: NativeTelemetryEvent): void {
    if (this.mode === 'off' || !event.traceId || !event.spanId) return;
    const sampled = event.sampled !== false;
    if (this.mode === 'exact') {
      const parent = event.parentSpanId ? remote(event.traceId, event.parentSpanId, sampled, event.parentRemote !== false) : ROOT_CONTEXT;
      const span = this.start(event, parent);
      forceIds(span, event.traceId, event.spanId);
      span.end(event.endMs ?? undefined);
      return;
    }
    // Flattened: a span whose parent is local (a client span under the
    // server span) waits for that parent, which ends after it.
    if (event.parentSpanId && event.parentRemote === false) {
      const list = this.waiting.get(event.parentSpanId) ?? [];
      list.push(event);
      this.waiting.set(event.parentSpanId, list);
      // Bounded: a parent that never arrives must not grow this forever.
      if (this.waiting.size > 10_000) this.waiting.delete(this.waiting.keys().next().value!);
      return;
    }
    const parent = event.parentSpanId ? remote(event.traceId, event.parentSpanId, sampled) : ROOT_CONTEXT;
    const span = this.start(event, parent);
    const children = this.waiting.get(event.spanId) ?? [];
    this.waiting.delete(event.spanId);
    for (const child of children) {
      this.start(child, trace.setSpan(ROOT_CONTEXT, span)).end(child.endMs ?? undefined);
    }
    span.end(event.endMs ?? undefined);
  }
}
