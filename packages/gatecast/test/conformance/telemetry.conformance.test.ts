/**
 * What the proxy MEASURES, TypeScript (`createInstruments`, `classifyRoute`)
 * against Rust (`gatecast_core::telemetry`). A dashboard or alert reads instrument
 * names and the `route_type` attribute; a runtime that named one differently
 * would flatten a panel the day a pod's image changed engine, with nothing
 * failing anywhere.
 */
import { describe, expect, it } from 'vitest';
import { createRequire } from 'node:module';
import { metrics, type Meter, type MeterProvider } from '@opentelemetry/api';

import { initTelemetry } from '../../src/telemetry.js';
import { classifyRoute } from '../../src/server.js';
import type { ResolvedSurface } from '../../src/surfaces.js';
import { nativeAvailable } from '../../src/native.js';

interface NativeTelemetry {
  telemetryInstruments(): string;
  telemetryRouteType(url: string, isSse: boolean, prefix: string, endpoints: string[]): string;
}
const native = (): NativeTelemetry => createRequire(import.meta.url)('@gatecast/native') as NativeTelemetry;

interface Seen { name: string; kind: string; description?: string; unit: string | null }

/** A meter that records what is created and does nothing else. */
function recordingProvider(seen: Seen[]): MeterProvider {
  const noop = { add: () => {}, record: () => {} };
  const make = (kind: string) => (name: string, options?: { description?: string; unit?: string }) => {
    seen.push({ name, kind, description: options?.description, unit: options?.unit ?? null });
    return noop;
  };
  const meter = {
    createCounter: make('counter'),
    createUpDownCounter: make('updowncounter'),
    createHistogram: make('histogram'),
  } as unknown as Meter;
  return { getMeter: () => meter };
}

describe.runIf(nativeAvailable())('telemetry — TypeScript vs Rust', () => {
  it('⚠ the same instruments: names, kinds, units, descriptions, order', () => {
    const seen: Seen[] = [];
    metrics.setGlobalMeterProvider(recordingProvider(seen));
    initTelemetry({ serviceName: 'conformance' });
    const rust = (JSON.parse(native().telemetryInstruments()) as (Seen & { key: string })[])
      .map(({ key: _key, ...rest }) => rest);
    expect(rust).toEqual(seen);
    expect(seen.length).toBe(37);
  });

  it('⚠ the same route_type for every control path, SSE and proxied URL', () => {
    const endpointSets = [[], ['client', 'worker', 'message'], ['publish', 'callback'], ['client', 'worker', 'message', 'publish', 'callback']];
    const urls = ['/', '/x', '/_proxy/client', '/_proxy/client.js', '/_proxy/clientx', '/_proxy/worker.js', '/_proxy/message/abc',
      '/_proxy/message', '/_proxy/publish/t', '/_proxy/callback/c/s', '/_api/message/abc', '/_proxy/publish/'];
    const disagreements: string[] = [];
    for (const endpoints of endpointSets) {
      const surface = { name: 'main', prefix: '/_proxy', endpoints: new Set(endpoints) } as unknown as ResolvedSurface;
      for (const url of urls) {
        for (const sse of [false, true]) {
          const ts = classifyRoute(url, sse, [surface]);
          const rs = native().telemetryRouteType(url, sse, '/_proxy', endpoints);
          if (ts !== rs) disagreements.push(`${JSON.stringify(endpoints)} ${url} sse=${sse}: ts=${ts} rust=${rs}`);
        }
      }
    }
    expect(disagreements).toEqual([]);
  });
});
