/**
 * echo-backend — a stand-in upstream for load testing the proxy.
 *
 * ## Why not just point the load test at the real backends
 *
 * Because our backends ARE the metrics collectors. Driving synthetic traffic at
 * dev would write junk into apm/metrics/messages — polluting the very data the
 * load test exists to read.
 *
 * The second reason matters more once you are looking at numbers: with a real
 * collector you cannot tell proxy overhead from collector variance. Here the
 * delay is a setting, so `proxy.backend.request.duration` has a known answer to
 * be checked against, and anything above it is the proxy's own cost.
 *
 * ## What it gives you that a real backend does not
 *
 *   - a settable delay, response size and error rate
 *   - its own request counters, so the proxy's metrics can be RECONCILED
 *     against what actually arrived rather than trusted
 *   - it reports the trace headers it received, which is how you find out
 *     whether context propagation survives the hop
 *
 * Deliberately zero dependencies beyond `node:*` so it can be dropped into a
 * container with a one-line Dockerfile, or run from a laptop.
 *
 * Usage:
 *   node --experimental-strip-types load/echo-backend.ts [--port 4010]
 *
 * Environment (all optional):
 *   ECHO_PORT           default 4010
 *   ECHO_DELAY_MS       base delay before responding (default 0)
 *   ECHO_JITTER_MS      uniform random extra delay, 0..n (default 0)
 *   ECHO_TAIL_MS        occasional slow response — see the note on tails below
 *   ECHO_TAIL_RATE      0..1, fraction that gets the tail delay (default 0.01)
 *   ECHO_BODY_BYTES     response body size (default 0 — just the JSON summary)
 *   ECHO_BODY_BYTES_MAX when set, size is uniform in [BYTES, BYTES_MAX]
 *   ECHO_ERROR_RATE     0..1, fraction answered 500 (default 0)
 *   ECHO_LOG            `1` to log every request (noisy; off by default)
 *
 * Backend-initiated publishing (off unless ECHO_PUBLISH_URL is set):
 *   ECHO_PUBLISH_URL    proxy base URL, e.g. http://gatecast:3000
 *   ECHO_PUBLISH_RATE   publishes per second (default 0)
 *   ECHO_PUBLISH_TOPICS comma-separated topics, or `n:prefix` to generate n
 *   ECHO_PUBLISH_BYTES  published payload size (default 256)
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';

interface Counters {
  requests: number;
  bytesIn: number;
  bytesOut: number;
  errors: number;
  byPath: Record<string, number>;
  byMethod: Record<string, number>;
  /** Requests that arrived carrying a W3C traceparent. */
  traced: number;
  firstAt: number | null;
  lastAt: number | null;
}

const counters: Counters = {
  requests: 0, bytesIn: 0, bytesOut: 0, errors: 0,
  byPath: {}, byMethod: {}, traced: 0, firstAt: null, lastAt: null,
};

const num = (name: string, fallback: number): number => {
  const raw = process.env[name];
  const parsed = raw === undefined ? Number.NaN : Number(raw);
  return Number.isFinite(parsed) ? parsed : fallback;
};

const str = (name: string, fallback: string): string => process.env[name] ?? fallback;

const config = {
  port: num('ECHO_PORT', 4010),
  delayMs: num('ECHO_DELAY_MS', 0),
  jitterMs: num('ECHO_JITTER_MS', 0),
  /**
   * A TAIL, separate from jitter, because real backends are not uniform.
   *
   * Uniform jitter moves p50 and p99 together, which is the one latency shape
   * that never occurs in production — and it is precisely the tail that a proxy
   * has to survive: a connection pool sized for p50 saturates on p99. Modelling
   * "1% of requests take 20x" is a far better test of the thing being measured
   * than a wider uniform band.
   */
  tailMs: num('ECHO_TAIL_MS', 0),
  tailRate: num('ECHO_TAIL_RATE', 0.01),
  bodyBytes: num('ECHO_BODY_BYTES', 0),
  bodyBytesMax: num('ECHO_BODY_BYTES_MAX', 0),
  errorRate: num('ECHO_ERROR_RATE', 0),
  log: process.env.ECHO_LOG === '1',
  publishUrl: str('ECHO_PUBLISH_URL', ''),
  publishRate: num('ECHO_PUBLISH_RATE', 0),
  publishTopics: str('ECHO_PUBLISH_TOPICS', '8:load/topic'),
  publishBytes: num('ECHO_PUBLISH_BYTES', 256),
};

for (let i = 2; i < process.argv.length; i += 2) {
  const flag = process.argv[i];
  const value = Number(process.argv[i + 1]);
  if (flag === '--port' && Number.isFinite(value)) config.port = value;
  if (flag === '--delay' && Number.isFinite(value)) config.delayMs = value;
  if (flag === '--jitter' && Number.isFinite(value)) config.jitterMs = value;
  if (flag === '--bytes' && Number.isFinite(value)) config.bodyBytes = value;
  if (flag === '--bytes-max' && Number.isFinite(value)) config.bodyBytesMax = value;
  if (flag === '--tail' && Number.isFinite(value)) config.tailMs = value;
  if (flag === '--tail-rate' && Number.isFinite(value)) config.tailRate = value;
  if (flag === '--error-rate' && Number.isFinite(value)) config.errorRate = value;
  if (flag === '--publish-rate' && Number.isFinite(value)) config.publishRate = value;
  if (flag === '--publish-url') config.publishUrl = process.argv[i + 1] ?? '';
}

/**
 * Filler allocated ONCE at the largest configured size; a variable response is
 * a SLICE of it.
 *
 * Allocating per request would put the backend's own allocation cost inside
 * every latency sample — exactly the confound this server exists to remove —
 * and a randomised size makes that worse, not better, because the cost would
 * vary with the very thing being randomised.
 */
const maxBytes = Math.max(config.bodyBytes, config.bodyBytesMax);
const filler = maxBytes > 0 ? Buffer.alloc(maxBytes, 'x') : null;

/** Uniform in [bodyBytes, bodyBytesMax], or exactly bodyBytes when no max. */
function bodySize(): number {
  if (config.bodyBytesMax > config.bodyBytes) {
    return config.bodyBytes +
      Math.floor(Math.random() * (config.bodyBytesMax - config.bodyBytes + 1));
  }
  return config.bodyBytes;
}

/** Base + uniform jitter, plus an occasional long tail. */
function responseDelay(): number {
  const base = config.delayMs + (config.jitterMs > 0 ? Math.random() * config.jitterMs : 0);
  const tailed = config.tailMs > 0 && Math.random() < config.tailRate;
  return tailed ? base + config.tailMs : base;
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

function record(req: IncomingMessage, path: string, bytesIn: number, bytesOut: number, failed: boolean): void {
  const now = Date.now();
  counters.requests += 1;
  counters.bytesIn += bytesIn;
  counters.bytesOut += bytesOut;
  if (failed) counters.errors += 1;
  counters.byPath[path] = (counters.byPath[path] ?? 0) + 1;
  const method = req.method ?? 'GET';
  counters.byMethod[method] = (counters.byMethod[method] ?? 0) + 1;
  if (req.headers.traceparent) counters.traced += 1;
  counters.firstAt ??= now;
  counters.lastAt = now;
}

const server = createServer((req: IncomingMessage, res: ServerResponse) => {
  const url = req.url ?? '/';
  const path = url.split('?')[0] ?? '/';

  // ── control plane, never counted as load ──────────────────────────────
  if (path === '/__stats') {
    const elapsedSec = counters.firstAt && counters.lastAt
      ? Math.max((counters.lastAt - counters.firstAt) / 1000, 0.001)
      : 0;
    const body = JSON.stringify({
      ...counters,
      publish: publishCounters,
      config,
      // The reconciliation number: compare against the proxy's
      // `proxy.backend.request.duration` count for this backend. A gap means
      // requests the proxy thinks it sent and this server never saw.
      requestsPerSec: elapsedSec > 0 ? counters.requests / elapsedSec : 0,
    }, null, 2);
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(body);
    return;
  }
  if (path === '/__reset') {
    counters.requests = 0; counters.bytesIn = 0; counters.bytesOut = 0;
    counters.errors = 0; counters.byPath = {}; counters.byMethod = {};
    counters.traced = 0; counters.firstAt = null; counters.lastAt = null;
    res.writeHead(204).end();
    return;
  }
  if (path === '/__health' || path === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' }).end('{"ok":true}');
    return;
  }

  // ── the load path ─────────────────────────────────────────────────────
  let bytesIn = 0;
  req.on('data', (chunk: Buffer) => { bytesIn += chunk.length; });

  req.on('end', () => {
    void (async () => {
      const delay = responseDelay();
      if (delay > 0) await sleep(delay);

      const failed = config.errorRate > 0 && Math.random() < config.errorRate;

      // Echo back what we saw, so the driver can assert on propagation rather
      // than hope. Kept small; `filler` carries the configured weight.
      const summary = Buffer.from(JSON.stringify({
        ok: !failed,
        path,
        method: req.method,
        bytesIn,
        // Present only when the proxy forwarded it — an absent traceparent here
        // is a finding, not a formatting detail.
        traceparent: req.headers.traceparent ?? null,
        tracestate: req.headers.tracestate ?? null,
        delayMs: Math.round(delay),
      }));

      const size = bodySize();
      const body = filler && size > 0
        ? Buffer.concat([summary, filler.subarray(0, size)])
        : summary;
      const status = failed ? 500 : 200;

      record(req, path, bytesIn, body.length, failed);
      if (config.log) {
        console.log(`${status} ${req.method} ${path} in=${bytesIn} out=${body.length} delay=${delay.toFixed(0)}ms`);
      }

      res.writeHead(status, {
        'Content-Type': 'application/json',
        // Explicit so the proxy can record outbound bytes — a chunked response
        // with no length records nothing, by design.
        'Content-Length': String(body.length),
      });
      res.end(body);
    })();
  });
});

server.listen(config.port, () => {
  console.log(
    `echo-backend listening on :${config.port} — ` +
    `delay=${config.delayMs}ms jitter=${config.jitterMs}ms bytes=${config.bodyBytes} ` +
    `errorRate=${config.errorRate}`,
  );
  console.log(`  stats: http://localhost:${config.port}/__stats   reset: POST /__reset`);
  startPublishing();
});

// ── Backend-initiated publishing ─────────────────────────────────────────
//
// Answers a question the HTTP path cannot: the proxy's pub/sub fan-out is
// driven by BACKENDS pushing to `POST /_proxy/publish/{topic}`, not by clients.
// Without this, a load run exercises the request pipeline and leaves the fan-out
// index — the path with the 1542x optimisation — completely untouched.
//
// It lives here rather than in the driver because that is where it lives in
// production: a backend deciding, on its own schedule, that something happened.

function resolveTopics(spec: string): string[] {
  // `n:prefix` generates n topics, so fan-out breadth is a number rather than a
  // list someone has to type.
  const generated = /^(\d+):(.*)$/.exec(spec);
  if (generated) {
    const count = Number(generated[1]);
    const prefix = generated[2] || 'load/topic';
    return Array.from({ length: count }, (_, i) => `${prefix}/${i}`);
  }
  return spec.split(',').map((t) => t.trim()).filter(Boolean);
}

const publishCounters = { sent: 0, failed: 0, lastStatus: 0 };

function startPublishing(): void {
  if (!config.publishUrl || config.publishRate <= 0) return;

  const topics = resolveTopics(config.publishTopics);
  const payload = 'y'.repeat(Math.max(config.publishBytes, 0));
  const intervalMs = 1000 / config.publishRate;
  let issued = 0;
  const startedAt = Date.now();

  console.log(
    `echo-backend: publishing ${config.publishRate}/s across ${topics.length} topics ` +
    `to ${config.publishUrl}`,
  );

  setInterval(() => {
    // Catch-up scheduling, same reasoning as the driver: a dropped tick would
    // quietly reduce offered load and make the fan-out look cheaper than it is.
    let budget = 1000;
    while (startedAt + issued * intervalMs <= Date.now() && budget-- > 0) {
      const topic = topics[issued % topics.length] ?? topics[0]!;
      issued += 1;
      void fetch(`${config.publishUrl.replace(/\/$/, '')}/_proxy/publish/${encodeURIComponent(topic)}`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ topic, at: Date.now(), payload }),
      })
        .then((res) => {
          publishCounters.lastStatus = res.status;
          if (res.ok) publishCounters.sent += 1;
          else publishCounters.failed += 1;
          // Draining matters here too: an unread body holds the socket.
          return res.arrayBuffer();
        })
        .catch(() => { publishCounters.failed += 1; });
    }
  }, Math.max(Math.min(intervalMs, 10), 1));
}

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signal, () => {
    console.log(`\n${JSON.stringify(counters, null, 2)}`);
    server.close(() => process.exit(0));
  });
}
