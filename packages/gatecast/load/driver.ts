/**
 * driver — open-loop load generator for a running gatecast.
 *
 * Points at a deployed instance (dev) or a local one. It deliberately emits NO
 * OpenTelemetry of its own: the proxy's metrics are the instrument, and the
 * driver's job is to create traffic and report what the CLIENT saw. Comparing
 * the two is the whole point — a gap between client-observed latency and
 * `proxy.http.request.duration` is time spent somewhere neither is looking.
 *
 * ## Open loop
 *
 * Requests are issued on a SCHEDULE, not when the previous one finishes. A
 * closed loop (N workers each looping) cannot find saturation, because a slow
 * server makes the driver send less — offered load bends to match capacity and
 * everything looks fine. See `latency.ts` for the full argument; the short
 * version is that `--rate` means requests per second and is honoured whether or
 * not the target keeps up, and lateness is reported when it does not.
 *
 * Usage:
 *   node --experimental-strip-types load/driver.ts --target http://localhost:3000 \
 *     --rate 200 --duration 30 --scenario http
 *
 *   --target <url>     proxy base URL (required)
 *   --rate <n>         requests/sec for HTTP scenarios (default 50)
 *   --duration <sec>   how long to run (default 20)
 *   --warmup <sec>     discard samples before this (default 3)
 *   --scenario <list>  comma-separated: http, ws, sse, pubsub (default http)
 *   --topics <spec>    pubsub: `n:prefix` or a comma-separated list
 *                      (default 8:load/topic — must match the publisher)
 *   --connections <n>  concurrent ws/sse connections (default 50)
 *   --msg-rate <n>     messages/sec per ws connection (default 1)
 *   --path <p>         request path (default /)
 *   --body <bytes>     POST body size; 0 means GET (default 0)
 *   --host <name>      Host header override — routing here is by HOST, so this
 *                      is how you pick a backend without DNS
 *   --echo <url>       echo-backend base URL, to reconcile counts afterwards
 *   --prometheus <url> read the PROXY''''s own metrics for the run window and print
 *                      the client-vs-server comparison. In-cluster Prometheus is
 *                      prometheus-kube-prometheus-prometheus.observability:9090,
 *                      so port-forward it first. Needs a run longer than the
 *                      export interval (60s default) or the window is thin.
 *   --service <name>   service_name label to filter on (default the host application)
 *   --json             emit machine-readable results
 */
import { request as httpRequest } from 'node:http';
import { request as httpsRequest } from 'node:https';
import { WebSocket } from 'ws';
import { Recorder, formatStats, describeRunHealth, type Sample } from './latency.ts';
import { readServerView, formatServerView } from './metrics.ts';

// ── arguments ────────────────────────────────────────────────────────────
function arg(name: string, fallback?: string): string | undefined {
  const i = process.argv.indexOf(`--${name}`);
  return i >= 0 ? process.argv[i + 1] : fallback;
}
const flag = (name: string): boolean => process.argv.includes(`--${name}`);
const numArg = (name: string, fallback: number): number => {
  const v = Number(arg(name));
  return Number.isFinite(v) ? v : fallback;
};

const target = arg('target');
if (!target) {
  console.error('load/driver: --target <url> is required (e.g. http://localhost:3000)');
  process.exit(2);
}

const options = {
  target: new URL(target),
  rate: numArg('rate', 50),
  durationMs: numArg('duration', 20) * 1000,
  warmupMs: numArg('warmup', 3) * 1000,
  scenarios: (arg('scenario', 'http') ?? 'http').split(',').map((s) => s.trim()).filter(Boolean),
  connections: numArg('connections', 50),
  msgRate: numArg('msg-rate', 1),
  path: arg('path', '/') ?? '/',
  bodyBytes: numArg('body', 0),
  topics: arg('topics', '8:load/topic') ?? '8:load/topic',
  host: arg('host'),
  echo: arg('echo'),
  json: flag('json'),
};

const recorder = new Recorder({ warmupMs: options.warmupMs });
const body = options.bodyBytes > 0 ? Buffer.alloc(options.bodyBytes, 'x') : null;
const isTls = options.target.protocol === 'https:';
const doRequest = isTls ? httpsRequest : httpRequest;

let stopping = false;
/**
 * Every request issued, warmup included.
 *
 * The recorder deliberately discards warmup samples, so its count is NOT
 * comparable to what the backend saw. Reconciling the two reported a 397-request
 * "gap" on a run where nothing was lost at all — the driver had simply not
 * counted its own first two seconds.
 */
let issuedTotal = 0;

// ── HTTP ─────────────────────────────────────────────────────────────────

/**
 * One request, timed against when it was DUE.
 *
 * `dueAt` is passed in rather than read here: the schedule decides when a
 * request should have gone out, and the gap between that and now is the
 * driver's own lag, which must land in the sample rather than vanish.
 */
function fireHttp(dueAt: number): void {
  const startedAt = performance.now();
  issuedTotal += 1;
  const headers: Record<string, string> = {
    // A load generator that reuses connections measures a different system than
    // one that does not. Keep-alive is the realistic case for a proxy fronting
    // browsers and services, so it is the default here.
    connection: 'keep-alive',
    ...(options.host ? { host: options.host } : {}),
    ...(body ? { 'content-type': 'application/octet-stream', 'content-length': String(body.length) } : {}),
  };

  const req = doRequest(
    {
      protocol: options.target.protocol,
      hostname: options.target.hostname,
      port: options.target.port || (isTls ? 443 : 80),
      path: options.path,
      method: body ? 'POST' : 'GET',
      headers,
      // Self-signed certificates are the norm in a test environment; refusing
      // them would make the TLS path untestable exactly where it is new.
      ...(isTls ? { rejectUnauthorized: false } : {}),
    },
    (res) => {
      let bytes = 0;
      res.on('data', (chunk: Buffer) => { bytes += chunk.length; });
      res.on('end', () => {
        recorder.add({
          dueAt, startedAt, completedAt: performance.now(),
          ok: (res.statusCode ?? 0) < 400,
          kind: 'http', status: res.statusCode, bytes,
        } satisfies Sample);
      });
      // Draining is not optional: an unread response holds the socket and the
      // driver silently throttles itself to the size of the agent pool.
      res.resume();
    },
  );

  req.on('error', (err) => {
    recorder.add({
      dueAt, startedAt, completedAt: performance.now(),
      ok: false, kind: 'http', error: err.message,
    } satisfies Sample);
  });

  if (body) req.write(body);
  req.end();
}

/**
 * Issue on a fixed schedule, catching up when a tick runs late.
 *
 * `setInterval` alone drifts and, under load, silently drops ticks — which is
 * the same coordinated-omission failure one level up. Instead the next due time
 * is computed from the start, and a late tick fires every request it owes.
 */
function runOpenLoop(startAt: number, ratePerSec: number, fire: (dueAt: number) => void): () => void {
  if (ratePerSec <= 0) return () => {};
  const intervalMs = 1000 / ratePerSec;
  let issued = 0;

  const timer = setInterval(() => {
    if (stopping) return;
    const now = performance.now();
    // Bounded so a long stall cannot produce an unbounded burst that would
    // itself become the bottleneck.
    let budget = 10_000;
    while (startAt + issued * intervalMs <= now && budget-- > 0) {
      fire(startAt + issued * intervalMs);
      issued += 1;
    }
  }, Math.max(Math.min(intervalMs, 10), 1));

  return () => clearInterval(timer);
}

// ── WebSocket ────────────────────────────────────────────────────────────

function openWebSockets(): () => void {
  const wsUrl = new URL(options.target.toString());
  wsUrl.protocol = isTls ? 'wss:' : 'ws:';
  const sockets: WebSocket[] = [];
  const stops: Array<() => void> = [];

  for (let i = 0; i < options.connections; i += 1) {
    const openedAt = performance.now();
    const ws = new WebSocket(wsUrl, {
      rejectUnauthorized: false,
      headers: options.host ? { host: options.host } : undefined,
    });
    sockets.push(ws);

    ws.on('open', () => {
      recorder.add({
        dueAt: openedAt, startedAt: openedAt, completedAt: performance.now(),
        ok: true, kind: 'ws-connect',
      } satisfies Sample);

      // Correlate each reply with its request so a round trip can be timed at
      // all — without an id, concurrent messages on one socket are unmatchable.
      const pending = new Map<string, { dueAt: number; startedAt: number }>();
      let seq = 0;

      ws.on('message', (data: Buffer) => {
        let ref: string | undefined;
        try {
          ref = (JSON.parse(data.toString()) as { _ref?: string })._ref;
        } catch { /* not ours */ }
        const started = ref ? pending.get(ref) : undefined;
        if (!started || !ref) return;
        pending.delete(ref);
        recorder.add({
          dueAt: started.dueAt, startedAt: started.startedAt, completedAt: performance.now(),
          ok: true, kind: 'ws-message', bytes: data.length,
        } satisfies Sample);
      });

      stops.push(runOpenLoop(performance.now(), options.msgRate, (dueAt) => {
        if (ws.readyState !== WebSocket.OPEN) return;
        const ref = `load-${i}-${seq++}`;
        pending.set(ref, { dueAt, startedAt: performance.now() });
        ws.send(JSON.stringify({ _ref: ref, request: { method: 'GET', path: options.path } }));
      }));
    });

    ws.on('error', (err) => {
      recorder.add({
        dueAt: openedAt, startedAt: openedAt, completedAt: performance.now(),
        ok: false, kind: 'ws-connect', error: err.message,
      } satisfies Sample);
    });
  }

  return () => {
    const runEndedAt = Math.floor(Date.now() / 1000);

  for (const stop of stops) stop();
    for (const ws of sockets) ws.close();
  };
}

// ── Pub/sub ──────────────────────────────────────────────────────────────

/**
 * Subscribers, so a publisher has somewhere to fan out TO.
 *
 * The proxy's fan-out is driven by backends publishing, not by clients — so the
 * driver's job here is the other half: hold open a population of subscribed
 * connections and time DELIVERY. Without subscribers the publish path resolves
 * a topic to an empty set and the index that makes fan-out fast is never
 * exercised at all.
 *
 * Latency is measured from the `at` timestamp the publisher stamps into the
 * payload, so what is reported is publish→delivery end to end rather than the
 * proxy's internal slice of it.
 */
function resolveTopics(spec: string): string[] {
  const generated = /^(\d+):(.*)$/.exec(spec);
  if (generated) {
    const count = Number(generated[1]);
    const prefix = generated[2] || 'load/topic';
    return Array.from({ length: count }, (_, i) => `${prefix}/${i}`);
  }
  return spec.split(',').map((t) => t.trim()).filter(Boolean);
}

function openSubscribers(): () => void {
  const wsUrl = new URL(options.target.toString());
  wsUrl.protocol = isTls ? 'wss:' : 'ws:';
  const topics = resolveTopics(options.topics);
  const sockets: WebSocket[] = [];

  for (let i = 0; i < options.connections; i += 1) {
    const openedAt = performance.now();
    const ws = new WebSocket(wsUrl, {
      rejectUnauthorized: false,
      headers: options.host ? { host: options.host } : undefined,
    });
    sockets.push(ws);

    // Spread subscribers across topics so fan-out breadth is realistic rather
    // than every connection landing on one topic.
    const topic = topics[i % topics.length] ?? topics[0]!;

    ws.on('open', () => {
      recorder.add({
        dueAt: openedAt, startedAt: openedAt, completedAt: performance.now(),
        ok: true, kind: 'sub-connect',
      } satisfies Sample);
      ws.send(JSON.stringify({ topic, action: 'subscribe', _ref: `sub-${i}` }));
    });

    ws.on('message', (data: Buffer) => {
      let parsed: { at?: number; _ref?: string } | undefined;
      try {
        parsed = JSON.parse(data.toString()) as { at?: number; _ref?: string };
      } catch { return; }
      // The subscribe acknowledgement is not a delivery.
      if (parsed?._ref?.startsWith('sub-') || typeof parsed?.at !== 'number') return;

      // `at` is wall-clock from the publisher; `performance.now()` is not on the
      // same clock, so convert rather than subtract across the two.
      const deliveredWallMs = Date.now() - parsed.at;
      const completedAt = performance.now();
      recorder.add({
        dueAt: completedAt - deliveredWallMs,
        startedAt: completedAt - deliveredWallMs,
        completedAt,
        ok: true, kind: 'delivery', bytes: data.length,
      } satisfies Sample);
    });

    ws.on('error', (err) => {
      recorder.add({
        dueAt: openedAt, startedAt: openedAt, completedAt: performance.now(),
        ok: false, kind: 'sub-connect', error: err.message,
      } satisfies Sample);
    });
  }

  return () => { for (const ws of sockets) ws.close(); };
}

// ── SSE ──────────────────────────────────────────────────────────────────

function openSse(): () => void {
  const requests = Array.from({ length: options.connections }, () => {
    const openedAt = performance.now();
    const req = doRequest(
      {
        protocol: options.target.protocol,
        hostname: options.target.hostname,
        port: options.target.port || (isTls ? 443 : 80),
        path: options.path,
        method: 'GET',
        headers: { accept: 'text/event-stream', ...(options.host ? { host: options.host } : {}) },
        ...(isTls ? { rejectUnauthorized: false } : {}),
      },
      (res) => {
        recorder.add({
          dueAt: openedAt, startedAt: openedAt, completedAt: performance.now(),
          ok: (res.statusCode ?? 0) < 400, kind: 'sse-connect', status: res.statusCode,
        } satisfies Sample);
        res.on('data', (chunk: Buffer) => {
          recorder.add({
            dueAt: performance.now(), startedAt: performance.now(), completedAt: performance.now(),
            ok: true, kind: 'sse-event', bytes: chunk.length,
          } satisfies Sample);
        });
      },
    );
    req.on('error', (err) => {
      recorder.add({
        dueAt: openedAt, startedAt: openedAt, completedAt: performance.now(),
        ok: false, kind: 'sse-connect', error: err.message,
      } satisfies Sample);
    });
    req.end();
    return req;
  });

  return () => { for (const req of requests) req.destroy(); };
}

// ── run ──────────────────────────────────────────────────────────────────

async function reconcile(): Promise<Record<string, unknown> | null> {
  if (!options.echo) return null;
  try {
    const res = await fetch(new URL('/__stats', options.echo));
    return (await res.json()) as Record<string, unknown>;
  } catch (err) {
    console.error(`  (could not read echo stats: ${err instanceof Error ? err.message : err})`);
    return null;
  }
}

async function main(): Promise<void> {
  console.error(
    `load: ${options.target} scenarios=${options.scenarios.join(',')} ` +
    `rate=${options.rate}/s duration=${options.durationMs / 1000}s warmup=${options.warmupMs / 1000}s`,
  );

  const stops: Array<() => void> = [];
  const startAt = performance.now();
  // Wall-clock, for the Prometheus range query — performance.now() is relative
  // to process start and means nothing to a metrics backend.
  const runStartedAt = Math.floor(Date.now() / 1000);

  if (options.scenarios.includes('http')) stops.push(runOpenLoop(startAt, options.rate, fireHttp));
  if (options.scenarios.includes('ws')) stops.push(openWebSockets());
  if (options.scenarios.includes('pubsub')) stops.push(openSubscribers());
  if (options.scenarios.includes('sse')) stops.push(openSse());

  await new Promise((resolve) => setTimeout(resolve, options.durationMs));
  stopping = true;
  const runEndedAt = Math.floor(Date.now() / 1000);

  for (const stop of stops) stop();

  // Let responses already in flight land rather than counting them as errors.
  await new Promise((resolve) => setTimeout(resolve, 2000));

  const all = recorder.all();
  const echo = await reconcile();

  // The proxy's own view of the same requests. Off unless asked for, because it
  // needs a reachable Prometheus and a run long enough for one export interval.
  const prometheus = arg('prometheus');
  const httpStats = all.find((s) => s.kind === 'http') ?? all[0];
  const server = prometheus
    ? await readServerView({
      prometheus,
      // ⚠ From the START of the run, not the warmup cutoff. A range query
      // needs the whole window the samples fall in; starting at the warmup
      // boundary would clip the first bucket and understate the count.
      start: runStartedAt,
      end: runEndedAt,
      service: arg('service', 'gatecast'),
    })
    : undefined;

  if (options.json) {
    console.log(JSON.stringify({ options: { ...options, target: options.target.toString() }, stats: all, echo, server }, null, 2));
  } else {
    console.log('');
    for (const stats of all) console.log(formatStats(stats));
    const health = describeRunHealth(all, 1000 / options.rate);
    if (health.length > 0) {
      console.log('\nrun health:');
      for (const line of health) console.log(line);
    }

    if (server) {
      console.log('\nserver view (the proxy\'s own metrics):');
      // ⚠ `inFlight`, not `service`. `service` measures from when a request was
      // DUE, so it includes any lateness the driver itself introduced — against
      // a saturated target that is driver queueing, not proxy latency, and
      // comparing it to the proxy's own timer would blame the proxy for it.
      // `inFlight` is SENT-to-complete, which is the same span the proxy times.
      for (const line of formatServerView(server, httpStats?.inFlight.p99 ?? 0, httpStats?.count ?? 0)) {
        console.log(line);
      }
    }
    if (echo) {
      console.log('\nreconciliation (echo-backend vs driver):');
      console.log(`  backend saw   : ${String(echo.requests)} requests, ${String(echo.traced)} carrying a traceparent`);
      // ISSUED, not measured: the recorder drops warmup samples on purpose, so
      // its count would understate what the backend legitimately saw.
      console.log(`  driver issued : ${issuedTotal} http requests (warmup included)`);
      const gap = issuedTotal - Number(echo.requests ?? 0);
      if (issuedTotal > 0 && Math.abs(gap) > issuedTotal * 0.01) {
        console.log(`  ⚠ gap of ${gap} — the proxy did not forward everything it accepted`);
      }
      const pub = echo.publish as { sent?: number; failed?: number; lastStatus?: number } | undefined;
      if (pub && ((pub.sent ?? 0) > 0 || (pub.failed ?? 0) > 0)) {
        console.log(`  backend published: ${pub.sent ?? 0} ok, ${pub.failed ?? 0} failed (last status ${pub.lastStatus ?? 0})`);
        const delivered = all.find((s) => s.kind === 'delivery');
        if (delivered) {
          // Deliveries per publish is the fan-out factor, and should be about
          // the number of subscribers per topic. APPROXIMATE, and labelled so:
          // deliveries exclude warmup while the backend's publish counter does
          // not, so the ratio reads low on a short run. Treat a value far below
          // subscribers-per-topic as a signal to look, not as a measurement.
          const perPublish = delivered.count / Math.max(pub.sent ?? 1, 1);
          console.log(
            `  deliveries       : ${delivered.count} (~${perPublish.toFixed(1)} per publish, ` +
            `approx — deliveries exclude warmup)`,
          );
        } else if ((pub.sent ?? 0) > 0) {
          console.log('  ⚠ published, but NOTHING was delivered — check the topics match');
        }
      }
      if (Number(echo.traced ?? 0) === 0 && Number(echo.requests ?? 0) > 0) {
        console.log('  ⚠ NO traceparent reached the backend — trace context is not propagating');
      }
    }
  }

  process.exit(0);
}

void main();
