/**
 * metrics — read back what the PROXY saw during a load run.
 *
 * The driver reports what the CLIENT saw. On its own that cannot tell you where
 * time went: a p99 of 40ms is a backend problem, a proxy problem or a network
 * problem, and the number is identical in all three cases. The proxy already
 * records the answer — `proxy.http.request.duration` is its own view of the
 * same requests, and `proxy.backend.request.duration` is the part it spent
 * waiting upstream — but until now nothing fetched it, so the comparison the
 * driver was built for had to be done by hand in Grafana afterwards.
 *
 * ## Why Prometheus rather than a scrape endpoint on the proxy
 *
 * the host application exports OTLP and holds no pull endpoint, deliberately (see
 * `the host application/src/telemetry.ts`). Adding one for load testing would mean a second
 * metrics path that exists only under test — and a number that only appears
 * under test is the number nobody notices going wrong. Reading the same
 * Prometheus the dashboards read means this measures what an operator would
 * see.
 *
 * ## ⚠ Reading this number honestly
 *
 * Three ways it can mislead, all reported rather than hidden:
 *
 *  1. **Scrape lag.** Metrics arrive on the exporter's interval (60s by
 *     default). Query too soon and the last part of the run is missing. The
 *     caller is told how many samples landed so a thin window is visible.
 *  2. **It is a HISTOGRAM, not the truth.** `histogram_quantile` interpolates
 *     within a bucket, so a p99 sitting in a wide bucket is approximate. Never
 *     compare it to the client's exact p99 and call a small difference real.
 *  3. **Label scope.** Several pods export the same series. Without a pod
 *     filter this aggregates the whole deployment, which is usually what you
 *     want for throughput and misleading for latency.
 */

export interface MetricsWindow {
  /** Prometheus base URL, e.g. http://localhost:9090 (port-forward the service). */
  prometheus: string;
  /** Unix seconds. */
  start: number;
  end: number;
  /** `service.name` as exported; OTLP renders it to the `job` or `service_name` label. */
  service?: string;
}

export interface ServerView {
  ok: boolean;
  /** Why it could not be read, when `ok` is false. */
  why?: string;
  requests?: number;
  errors?: number;
  httpP50Ms?: number;
  httpP99Ms?: number;
  backendP99Ms?: number;
  maxInFlight?: number;
  /** How many raw samples backed the latency figure — a thin count means a thin window. */
  samples?: number;
}

/** OTLP → Prometheus name mangling: dots become underscores, units are suffixed. */
function seriesName(instrument: string): string {
  return instrument.replace(/\./g, '_');
}

async function instant(win: MetricsWindow, query: string): Promise<number | undefined> {
  const url = new URL('/api/v1/query', win.prometheus);
  url.searchParams.set('query', query);
  url.searchParams.set('time', String(win.end));
  const res = await fetch(url, { signal: AbortSignal.timeout(10_000) });
  if (!res.ok) throw new Error(`prometheus ${res.status} for ${query}`);
  const body = (await res.json()) as { status: string; data?: { result?: { value?: [number, string] }[] } };
  if (body.status !== 'success') throw new Error(`prometheus rejected: ${query}`);
  const first = body.data?.result?.[0]?.value?.[1];
  if (first === undefined) return undefined;
  const n = Number(first);
  return Number.isFinite(n) ? n : undefined;
}

/**
 * Read the proxy's own view of the window.
 *
 * ⚠ Never throws for a missing metric — a metric that was never recorded and a
 * Prometheus that is unreachable are different failures, and collapsing them
 * into "0" would report a healthy-looking zero for a run nobody measured.
 */
export async function readServerView(win: MetricsWindow): Promise<ServerView> {
  const range = `${Math.max(1, Math.round(win.end - win.start))}s`;
  // A `job`/`service_name` filter when asked for, otherwise everything.
  const sel = win.service ? `{service_name="${win.service}"}` : '';
  const dur = seriesName('proxy.http.request.duration');
  const backendDur = seriesName('proxy.backend.request.duration');

  try {
    const probe = await fetch(new URL('/api/v1/query?query=up', win.prometheus), {
      signal: AbortSignal.timeout(5_000),
    });
    if (!probe.ok) {
      return { ok: false, why: `prometheus returned ${probe.status} — is ${win.prometheus} the query API?` };
    }
  } catch (err) {
    return {
      ok: false,
      why: `cannot reach ${win.prometheus}: ${(err as Error).message}. `
        + 'In-cluster it is prometheus-kube-prometheus-prometheus.observability:9090 — '
        + 'port-forward it, or pass --prometheus with a reachable URL.',
    };
  }

  const [requests, errors, p50, p99, backendP99, inFlight, samples] = await Promise.all([
    instant(win, `sum(increase(${seriesName('proxy.http.requests')}_total${sel}[${range}]))`),
    instant(win, `sum(increase(${seriesName('proxy.errors')}_total${sel}[${range}]))`),
    instant(win, `histogram_quantile(0.50, sum by (le) (rate(${dur}_milliseconds_bucket${sel}[${range}])))`),
    instant(win, `histogram_quantile(0.99, sum by (le) (rate(${dur}_milliseconds_bucket${sel}[${range}])))`),
    instant(win, `histogram_quantile(0.99, sum by (le) (rate(${backendDur}_milliseconds_bucket${sel}[${range}])))`),
    instant(win, `max_over_time(sum(${seriesName('proxy.http.in_flight')}${sel})[${range}:])`),
    instant(win, `sum(increase(${dur}_milliseconds_count${sel}[${range}]))`),
  ]);

  const view: ServerView = {
    ok: true,
    requests, errors,
    httpP50Ms: p50, httpP99Ms: p99, backendP99Ms: backendP99,
    maxInFlight: inFlight,
    samples,
  };
  if (requests === undefined && p99 === undefined) {
    view.ok = false;
    view.why = 'reachable, but no proxy series in this window — either the export interval '
      + 'has not elapsed yet (default 60s, so wait one interval and re-query), or '
      + 'OTEL_EXPORTER_OTLP_METRICS_ENDPOINT is empty and nothing is being exported at all.';
  }
  return view;
}

/**
 * Render the client-vs-server comparison — the thing the driver exists to show.
 */
export function formatServerView(view: ServerView, clientP99Ms: number, clientRequests: number): string[] {
  if (!view.ok) return [`  server metrics unavailable: ${view.why}`];

  const out: string[] = [];
  const n = (v: number | undefined, unit = 'ms') => (v === undefined ? '—' : `${v.toFixed(1)}${unit}`);
  out.push(`  proxy saw     : ${view.requests?.toFixed(0) ?? '—'} requests, ${view.errors?.toFixed(0) ?? '0'} errors`
    + `  (${view.samples?.toFixed(0) ?? '0'} latency samples)`);
  out.push(`  latency p50/p99: ${n(view.httpP50Ms)} / ${n(view.httpP99Ms)}   backend p99: ${n(view.backendP99Ms)}`);
  if (view.maxInFlight !== undefined) out.push(`  peak in-flight : ${view.maxInFlight.toFixed(0)}`);

  if (view.httpP99Ms !== undefined) {
    const gap = clientP99Ms - view.httpP99Ms;
    // ⚠ The whole point. The client always sees MORE than the proxy — it also
    // pays DNS, connect, TLS and the network both ways. A small gap is that
    // floor. A large one is time the proxy is not accounting for, which is
    // where a queue, a retry or a connection limit hides.
    // ⚠ A tolerance, not a `< 0` test. The proxy's figure is interpolated out
    // of histogram buckets, so it and the client's exact percentile disagree by
    // a fraction of a millisecond as a matter of course. Warning on that fires
    // on almost every healthy run, and a warning that is usually wrong is one
    // people learn to scroll past — which costs the run where it was real.
    const NOISE_MS = 1;
    out.push(`  client − proxy : ${gap >= 0 ? '+' : ''}${gap.toFixed(1)}ms at p99`
      + (gap < -NOISE_MS
        ? '  ⚠ NEGATIVE beyond rounding — the proxy recorded slower than the client saw; '
          + 'suspect clock skew between pods, or buckets too wide to resolve this latency'
        : gap > Math.max(clientP99Ms * 0.5, NOISE_MS)
          ? '  ⚠ over half the client-observed latency is OUTSIDE the proxy — network, '
            + 'ingress, or time queued before the proxy started its timer'
          : ''));
  }
  if (view.backendP99Ms !== undefined && view.httpP99Ms !== undefined) {
    const overhead = view.httpP99Ms - view.backendP99Ms;
    out.push(`  proxy overhead : ${overhead.toFixed(1)}ms at p99 (proxy total − backend wait)`);
  }
  if (view.requests !== undefined && clientRequests > 0) {
    const delta = clientRequests - view.requests;
    if (Math.abs(delta) > clientRequests * 0.02) {
      out.push(`  ⚠ count mismatch: driver issued ${clientRequests}, proxy counted ${view.requests.toFixed(0)}`
        + ' — requests are being dropped before the proxy, or the window is clipping the run');
    }
  }
  return out;
}
