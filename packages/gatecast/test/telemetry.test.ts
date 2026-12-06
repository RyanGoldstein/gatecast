import { describe, it, expect, vi, afterEach } from 'vitest';
import {
  initTelemetry,
  getInstruments,
  getTracer,
  extractTraceContext,
  injectTraceContext,
  restoreConsole,
  timeStage,
  timeStageAsync,
  recordBytes,
  injectTraceContext,
  describeTelemetry,
} from '../src/telemetry.js';
import { metrics, trace, context, propagation } from '@opentelemetry/api';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { BasicTracerProvider } from '@opentelemetry/sdk-trace-base';

// ── Tests ───────────────────────────────────────────────────────────

describe('telemetry', () => {
  afterEach(() => {
    restoreConsole();
    metrics.disable();
    trace.disable();
  });

  describe('initTelemetry', () => {
    it('returns a TelemetryClient with meter and tracer', () => {
      const { client } = initTelemetry({ serviceName: 'test-proxy' });
      expect(client.meter).toBeDefined();
      expect(client.tracer).toBeDefined();
      expect(typeof client.shutdown).toBe('function');
    });

    it('returns every declared instrument', () => {
      const { instruments } = initTelemetry();
      expect(instruments.httpRequests).toBeDefined();
      expect(instruments.httpAuthorized).toBeDefined();
      expect(instruments.httpUnauthorized).toBeDefined();
      expect(instruments.messagesReceived).toBeDefined();
      expect(instruments.messagesForwarded).toBeDefined();
      expect(instruments.pubsubActions).toBeDefined();
      expect(instruments.pubsubFanout).toBeDefined();
      expect(instruments.callbacksReceived).toBeDefined();
      expect(instruments.errors).toBeDefined();
      expect(instruments.connectionsActive).toBeDefined();
      expect(instruments.subscriptionsActive).toBeDefined();
      expect(instruments.httpRequestDuration).toBeDefined();
      expect(instruments.backendRequestDuration).toBeDefined();
      expect(instruments.pubsubFanoutRecipients).toBeDefined();

      // Added with the request/response and transcoding work.
      expect(instruments.rpcRequests).toBeDefined();
      expect(instruments.rpcRejected).toBeDefined();
      expect(instruments.rpcInFlight).toBeDefined();
      expect(instruments.rpcDuration).toBeDefined();
      expect(instruments.transcodeOperations).toBeDefined();
      expect(instruments.transcodeDuration).toBeDefined();
      expect(instruments.pubsubFanoutDuration).toBeDefined();
    });
  });

  describe('getInstruments', () => {
    it('returns no-op instruments before initTelemetry is called', () => {
      const instruments = getInstruments();
      // Should not throw when recording
      expect(() => instruments.httpRequests.add(1)).not.toThrow();
      expect(() => instruments.connectionsActive.add(1)).not.toThrow();
      expect(() => instruments.httpRequestDuration.record(100)).not.toThrow();
    });
  });

  describe('getTracer', () => {
    it('returns a tracer before initTelemetry is called', () => {
      const tracer = getTracer();
      expect(tracer).toBeDefined();
      // Should not throw when creating spans
      const span = tracer.startSpan('test');
      expect(() => span.end()).not.toThrow();
    });
  });

  describe('extractTraceContext', () => {
    it('extracts context from traceparent header', () => {
      const ctx = extractTraceContext({
        traceparent: '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01',
      });
      // Context should be returned (even if no SDK registered, it returns ROOT_CONTEXT)
      expect(ctx).toBeDefined();
    });

    it('returns a context for headers without traceparent', () => {
      const ctx = extractTraceContext({});
      expect(ctx).toBeDefined();
    });
  });

  describe('injectTraceContext', () => {
    it('does not throw when injecting into headers', () => {
      const headers: Record<string, string | string[] | undefined> = {};
      expect(() => injectTraceContext(headers)).not.toThrow();
    });
  });

  describe('console override', () => {
    it('overrides console methods when overrideConsole is true', () => {
      const originalLog = console.log;
      initTelemetry({ overrideConsole: true });
      // console.log should be replaced
      expect(console.log).not.toBe(originalLog);
      restoreConsole();
      expect(console.log).toBe(originalLog);
    });

    it('preserves original console output', () => {
      const originalLog = console.log;
      const spy = vi.fn();
      console.log = spy;

      initTelemetry({ overrideConsole: true });
      console.log('test message');

      // Original console.log (our spy) should have been called
      expect(spy).toHaveBeenCalledWith('test message');

      restoreConsole();
      // After restore, console.log should be our spy again
      expect(console.log).toBe(spy);

      // Restore actual console.log
      console.log = originalLog;
    });

    it('does not override console when overrideConsole is false', () => {
      const originalLog = console.log;
      initTelemetry({ overrideConsole: false });
      expect(console.log).toBe(originalLog);
    });

    it('shutdown restores console', async () => {
      const originalLog = console.log;
      const { client } = initTelemetry({ overrideConsole: true });
      expect(console.log).not.toBe(originalLog);
      await client.shutdown();
      expect(console.log).toBe(originalLog);
    });
  });
});

describe('the new subsystems actually record', () => {
  // Asserting the instruments EXIST proves nothing about whether anything calls
  // them — an uninstrumented code path and a fully instrumented one look
  // identical from the interface. These drive the real code and watch the
  // recording happen.

  afterEach(() => {
    metrics.disable();
    trace.disable();
  });

  it('records fan-out duration on every findSubscribers', async () => {
    const { getInstruments: get } = await import('../src/telemetry.js');
    const { findSubscribers } = await import('../src/topics.js');

    const record = vi.spyOn(get().pubsubFanoutDuration, 'record');
    findSubscribers('user.nobody');

    expect(record).toHaveBeenCalledTimes(1);
    // The attribute that makes the number interpretable: an exact-only
    // deployment scans nothing, so a slow fan-out there means something else.
    expect(record.mock.calls[0][1]).toHaveProperty('wildcard_subscribers');
    record.mockRestore();
  });

  it('records a transcoding operation with its direction and outcome', async () => {
    const { getInstruments: get } = await import('../src/telemetry.js');
    const { compileOpenApi } = await import('../src/schema/openapi.js');
    const { Transcoder } = await import('../src/schema/transcode.js');

    const compiled = compileOpenApi({
      openapi: '3.0.0',
      info: { title: 't', version: '1' },
      paths: {
        '/d/{id}': {
          get: {
            operationId: 'getD',
            parameters: [{ name: 'id', in: 'path', schema: { type: 'string' } }],
            responses: { '200': { content: { 'application/json': { schema: { type: 'object' } } } } },
          },
        },
      },
      components: { schemas: {} },
    });
    const transcoder = Transcoder.from(compiled.descriptorSet, compiled.httpRules);

    const add = vi.spyOn(get().transcodeOperations, 'add');
    const matched = transcoder.match('GET', '/d/7')!;
    transcoder.restToGrpc(matched);

    expect(add).toHaveBeenCalledTimes(1);
    expect(add.mock.calls[0][1]).toMatchObject({ direction: 'rest_to_grpc', outcome: 'ok' });
    add.mockRestore();
  });

  it('counts a transcoding FAILURE separately', async () => {
    // A rising error rate on one rpc points at a schema that no longer matches
    // what the backend sends — otherwise visible only as clients complaining.
    const { getInstruments: get } = await import('../src/telemetry.js');
    const { compileOpenApi } = await import('../src/schema/openapi.js');
    const { Transcoder, frameGrpcMessage } = await import('../src/schema/transcode.js');

    const compiled = compileOpenApi({
      openapi: '3.0.0',
      info: { title: 't', version: '1' },
      paths: { '/d': { get: { operationId: 'getD', responses: { '200': { content: { 'application/json': { schema: { type: 'object' } } } } } } } },
      components: { schemas: {} },
    });
    const transcoder = Transcoder.from(compiled.descriptorSet, compiled.httpRules);

    const add = vi.spyOn(get().transcodeOperations, 'add');
    // Truncated payload — the codec rejects it.
    expect(() => transcoder.grpcToRest('GetD', frameGrpcMessage(Buffer.from([0xff, 0xff]))))
      .toThrow();

    expect(add.mock.calls.some(([, attrs]) => (attrs as Record<string, unknown>)?.outcome === 'error'))
      .toBe(true);
    add.mockRestore();
  });
});


describe('saturation and volume instruments', () => {
  afterEach(() => {
    restoreConsole();
    metrics.disable();
    trace.disable();
  });

  /** Capture what an instrument was handed, without a full SDK reader. */
  const spy = (name: 'bytes' | 'stageDuration' | 'httpInFlight' | 'backendInFlight') => {
    const { instruments } = initTelemetry();
    const calls: Array<{ value: number; attrs: Record<string, unknown> | undefined }> = [];
    const target = instruments[name] as unknown as Record<string, unknown>;
    const method = name === 'stageDuration' ? 'record' : 'add';
    target[method] = (value: number, attrs?: Record<string, unknown>) =>
      calls.push({ value, attrs });
    return calls;
  };

  describe('recordBytes', () => {
    it('records payload length with direction and transport', () => {
      const calls = spy('bytes');
      recordBytes('in', 'ws', 1024);
      expect(calls).toEqual([{ value: 1024, attrs: { direction: 'in', transport: 'ws' } }]);
    });

    it('records NOTHING for an unknown length', () => {
      // A streamed response has no content-length. Recording a zero would drag
      // the rate down and read as idleness rather than as "not measured".
      const calls = spy('bytes');
      recordBytes('out', 'http', undefined);
      recordBytes('out', 'http', Number.NaN);
      recordBytes('out', 'http', 0);
      recordBytes('out', 'http', -5);
      expect(calls).toEqual([]);
    });
  });

  describe('timeStage', () => {
    it('records against the stage and the engine that ran it', () => {
      const calls = spy('stageDuration');
      const out = timeStage('router', 'js', () => 'matched');
      expect(out).toBe('matched');
      expect(calls).toHaveLength(1);
      // The engine attribute is the point: js-vs-rust becomes a query.
      expect(calls[0]?.attrs).toEqual({ stage: 'router', engine: 'js' });
      expect(calls[0]?.value).toBeGreaterThanOrEqual(0);
    });

    it('still records when the stage throws', () => {
      // A stage that fails is exactly the one whose timing is interesting; a
      // `try`-only timer would lose every slow failure.
      const calls = spy('stageDuration');
      expect(() => timeStage('codec', 'native', () => { throw new Error('bad frame'); }))
        .toThrow('bad frame');
      expect(calls).toHaveLength(1);
      expect(calls[0]?.attrs).toEqual({ stage: 'codec', engine: 'native' });
    });

    it('measures the awaited span, not the synchronous return', async () => {
      const calls = spy('stageDuration');
      const value = await timeStageAsync('hooks', 'js', async () => {
        await new Promise((resolve) => setTimeout(resolve, 25));
        return 7;
      });
      expect(value).toBe(7);
      expect(calls).toHaveLength(1);
      // Without the await this would be sub-millisecond.
      expect(calls[0]?.value).toBeGreaterThan(15);
    });

    it('records when an async stage rejects', async () => {
      const calls = spy('stageDuration');
      await expect(timeStageAsync('forwarder', 'js', () => Promise.reject(new Error('502'))))
        .rejects.toThrow('502');
      expect(calls).toHaveLength(1);
    });
  });
});


describe('trace context propagation', () => {
  afterEach(() => {
    restoreConsole();
    metrics.disable();
    trace.disable();
    context.disable();
    propagation.disable();
  });

  it('registers a W3C propagator, because the API default writes NOTHING', () => {
    // The regression: @opentelemetry/api ships a no-op propagator, so every
    // `injectTraceContext` call succeeded and produced an empty carrier. A load
    // run found 0 of 2400 forwarded requests carrying a traceparent.
    //
    // Reset first — the global is process-wide, and an earlier suite in this
    // file has already registered one. Asserting the precondition rather than
    // assuming it is what makes this test mean something on its own.
    propagation.disable();
    expect(propagation.fields()).toEqual([]);
    initTelemetry({ serviceName: 'propagation-test' });
    expect(propagation.fields()).toContain('traceparent');
  });

  it('does not override a propagator the host configured', () => {
    // The host owns the SDK. Only fill in a default that should not be absent.
    const custom = {
      inject: () => {},
      extract: (ctx: unknown) => ctx,
      fields: () => ['b3'],
    };
    propagation.setGlobalPropagator(custom as unknown as Parameters<typeof propagation.setGlobalPropagator>[0]);
    initTelemetry({ serviceName: 'propagation-test' });
    expect(propagation.fields()).toEqual(['b3']);
  });

  it('actually writes a traceparent once a context manager exists', () => {
    trace.setGlobalTracerProvider(new BasicTracerProvider());
    context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
    initTelemetry({ serviceName: 'propagation-test' });

    const headers: Record<string, string | string[] | undefined> = {};
    getTracer().startActiveSpan('outbound', (span) => {
      injectTraceContext(headers);
      span.end();
    });

    expect(headers.traceparent).toMatch(/^00-[0-9a-f]{32}-[0-9a-f]{16}-0[01]$/);
  });

  it('reports the MISSING CONTEXT MANAGER rather than looking healthy', () => {
    // A valid provider plus a registered propagator still propagates nothing
    // without a context manager — spans never become active. That combination
    // used to be indistinguishable from working.
    trace.setGlobalTracerProvider(new BasicTracerProvider());
    initTelemetry({ serviceName: 'propagation-test' });

    const summary = describeTelemetry().join('\n');
    expect(summary).toContain('NO CONTEXT MANAGER');
    expect(summary).toContain('inert without a context manager');
  });

  it('⚠ metrics without traces is said as such, not as "no SDK" (fd-proxy exports metrics only)', async () => {
    const { MeterProvider } = await import('@opentelemetry/sdk-metrics');
    metrics.setGlobalMeterProvider(new MeterProvider());
    const summary = describeTelemetry().join('\n');
    expect(summary).not.toContain('NO SDK REGISTERED');
    expect(summary).toContain('metrics recorded (a MeterProvider is registered); traces NOT recorded (no TracerProvider)');
  });

  it('says plainly when no SDK is registered at all', () => {
    initTelemetry({ serviceName: 'propagation-test' });
    expect(describeTelemetry().join('\n')).toContain('NO SDK REGISTERED');
  });
});
