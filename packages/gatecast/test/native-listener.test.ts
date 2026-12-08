/**
 * `listener: { engine: 'native' }` through `startServer`: the TCP socket in
 * Rust; a route Rust can serve exactly is served there and never enters the
 * JavaScript event loop; everything else is handed over as data and served by
 * the same pipeline as before, on the client's own connection facts.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createServer, request as httpRequest, type IncomingMessage, type Server } from 'node:http';
import { request as httpsRequest } from 'node:https';
import { connect as connectHttp2 } from 'node:http2';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { WebSocket } from 'ws';
import { metrics } from '@opentelemetry/api';
import { MeterProvider, InMemoryMetricExporter, PeriodicExportingMetricReader, AggregationTemporality } from '@opentelemetry/sdk-metrics';
import { startServer, type StartServerResult } from '../src/server.js';
import { nativeAvailable } from '../src/native.js';

const exporter = new InMemoryMetricExporter(AggregationTemporality.CUMULATIVE);
const reader = new PeriodicExportingMetricReader({ exporter, exportIntervalMillis: 60_000 });

async function counted(attrs: Record<string, string>): Promise<number> {
  await reader.forceFlush();
  let sum = 0;
  for (const scope of exporter.getMetrics().at(-1)?.scopeMetrics ?? []) {
    for (const metric of scope.metrics) {
      if (metric.descriptor.name !== 'proxy.http.requests') continue;
      for (const point of metric.dataPoints) {
        if (Object.entries(attrs).every(([k, v]) => String(point.attributes[k]) === v)) sum += Number(point.value);
      }
    }
  }
  return sum;
}

/** What the backend saw. */
const seen: { url: string; headers: IncomingMessage['headers'] }[] = [];
let backend: Server;
let backendUrl: string;
let dir: string;

beforeAll(async () => {
  // ⚠ Before the first `getInstruments()`, which binds to the meter global then.
  metrics.setGlobalMeterProvider(new MeterProvider({ readers: [reader] }));
  backend = createServer((req, res) => {
    req.resume();
    req.on('end', () => {
      seen.push({ url: req.url!, headers: req.headers });
      res.writeHead(200, { 'content-type': 'text/plain' }).end(`backend ${req.url}`);
    });
  });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  backendUrl = `http://127.0.0.1:${(backend.address() as AddressInfo).port}`;
  dir = mkdtempSync(join(tmpdir(), 'gatecast-native-listener-'));
});

afterAll(async () => {
  await new Promise<void>((r) => backend.close(() => r()));
  rmSync(dir, { recursive: true, force: true });
});

function handlers(name: string, files: Record<string, string>): string {
  const at = join(dir, name);
  mkdirSync(at, { recursive: true });
  for (const [file, body] of Object.entries(files)) writeFileSync(join(at, file), body);
  return at;
}

function get(port: number, path: string, headers: Record<string, string> = {}): Promise<{ status: number; headers: IncomingMessage['headers']; body: string }> {
  return new Promise((resolve, reject) => {
    httpRequest({ host: '127.0.0.1', port, path, headers, agent: false }, (res) => {
      let body = '';
      res.on('data', (c: Buffer) => { body += c.toString(); });
      res.on('end', () => resolve({ status: res.statusCode!, headers: res.headers, body }));
    }).on('error', reject).end();
  });
}

describe.runIf(nativeAvailable())('the native listener in front of startServer', () => {
  let proxy: StartServerResult;
  let port: number;
  /** Requests that entered the JavaScript pipeline. */
  let entered = 0;
  const hookPorts: (number | undefined)[] = [];

  beforeAll(async () => {
    (globalThis as Record<string, unknown>).__nativeListenerHookPorts = hookPorts;
    const routes = handlers('plain', {
      // Plain: no hooks, no auth, a plain backend — served in Rust.
      'a-static.js': `export default { name: 'static', shouldHandle: '/static', backend: 'web', auth: false };`,
      // Hooked: handed over; the hook sees the client's connection.
      'b-hooked.js': `export default { name: 'hooked', shouldHandle: '/hooked', backend: 'web', auth: false,
        onAuthorize(req) { globalThis.__nativeListenerHookPorts.push(req.socket.remotePort); return true; },
        onRequest(ctx) { ctx.headers['x-hooked'] = 'yes'; return { kind: 'next' }; } };`,
      // Messaging: handed over (connections live in JavaScript).
      'c-rooms.js': `export default { name: 'rooms', shouldHandle: '/rooms', backend: 'web', auth: false, messaging: true };`,
    });
    proxy = await startServer({
      // The HTTP/2 case speaks plaintext prior knowledge, which is opt-in.
      h2c: true,
      port: 0,
      logPrefix: 'native-listener',
      handlersDir: routes,
      builtinPlugins: false,
      backends: { web: backendUrl, default: backendUrl },
      listener: { engine: 'native' },
      responseHeaders: { 'x-frame-options': 'DENY' },
      denyPaths: ['/static/off'],
    });
    port = (proxy.server.address() as AddressInfo).port;
    proxy.server.prependListener('request', () => { entered += 1; });
  });

  afterAll(async () => {
    await proxy?.stop({ preStopDelayMs: 0, drainTimeoutMs: 200 });
  });

  it('a plain route is served in Rust: never enters JavaScript, response headers stamped, counted once', async () => {
    const before = { entered, counted: await counted({ route_type: 'proxy', method: 'GET' }) };
    const r = await get(port, '/static/a.css');
    expect(r).toMatchObject({ status: 200, body: 'backend /static/a.css' });
    expect(r.headers['x-frame-options']).toBe('DENY');
    expect(entered).toBe(before.entered);
    // Recorded with this process's instruments, through the observer.
    for (let i = 0; i < 50 && (await counted({ route_type: 'proxy', method: 'GET' })) === before.counted; i++) await new Promise((t) => setTimeout(t, 10));
    expect(await counted({ route_type: 'proxy', method: 'GET' })).toBe(before.counted + 1);
  });

  it('a hooked route is handed over: the hook runs on the CLIENT\'s connection, one forwarding hop', async () => {
    const before = entered;
    const r = await new Promise<{ status: number; clientPort: number }>((resolve, reject) => {
      const req = httpRequest({ host: '127.0.0.1', port, path: '/hooked/x', agent: false }, (res) => {
        res.resume();
        res.on('end', () => resolve({ status: res.statusCode!, clientPort: (req.socket!.address() as AddressInfo).port }));
      });
      req.on('error', reject).end();
    });
    expect(r.status).toBe(200);
    expect(entered).toBe(before + 1);
    const last = seen.at(-1)!;
    expect(last.headers['x-hooked']).toBe('yes');
    // ⚠ One hop: the native listener added nothing, the pipeline added its own.
    expect(String(last.headers['x-forwarded-for']).split(',')).toHaveLength(1);
    expect(String(last.headers['x-forwarded-for'])).toMatch(/127\.0\.0\.1$/);
    // ⚠ The real client port — a TCP hop would have shown the listener's.
    expect(hookPorts.at(-1)).toBe(r.clientPort);
  });

  it('an unmatched path is JavaScript\'s answer, exactly', async () => {
    const r = await get(port, '/nowhere');
    expect(r.status).toBe(404);
    expect(JSON.parse(r.body)).toEqual({ error: 'Not found' });
  });

  it('the kill switch refuses in Rust, before anything is handed over', async () => {
    const before = entered;
    expect((await get(port, '/static/off/x')).status).toBe(404);
    expect(entered).toBe(before);
  });

  it('a WebSocket on a messaging route connects through the hand-over', async () => {
    const outcome = await new Promise<string>((resolve) => {
      const ws = new WebSocket(`ws://127.0.0.1:${port}/rooms`, 'gatecast.json.v1');
      ws.on('message', (m) => { ws.close(); resolve(String(m)); });
      ws.on('error', (err) => resolve(`error ${err.message}`));
      setTimeout(() => resolve('timeout'), 3000);
    });
    expect(outcome).toContain('connectionId');
  });

  it('HTTP/2 to a plain route and to a handed-over one', async () => {
    const session = connectHttp2(`http://127.0.0.1:${port}`);
    const fetch2 = (path: string) => new Promise<string>((resolve, reject) => {
      const stream = session.request({ ':path': path });
      let body = '';
      stream.on('data', (c: Buffer) => { body += c.toString(); });
      stream.on('end', () => resolve(body));
      stream.on('error', reject);
    });
    expect(await fetch2('/static/h2')).toBe('backend /static/h2');
    expect(await fetch2('/hooked/h2')).toBe('backend /hooked/h2');
    session.close();
  });
});

describe.runIf(nativeAvailable())('the native listener terminating TLS: the client certificate reaches JavaScript', () => {
  let proxy: StartServerResult;
  let port: number;
  const read = (n: string) => readFileSync(join(dir, 'pki', n), 'utf8');

  beforeAll(async () => {
    mkdirSync(join(dir, 'pki'), { recursive: true });
    const run = (args: string[]) => execFileSync('openssl', args, { stdio: 'ignore', cwd: join(dir, 'pki') });
    run(['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', 'ca.key', '-out', 'ca.pem', '-days', '1', '-subj', '/CN=nl-ca', '-addext', 'basicConstraints=critical,CA:TRUE']);
    run(['req', '-newkey', 'rsa:2048', '-nodes', '-keyout', 'alice.key', '-out', 'alice.csr', '-subj', '/CN=alice']);
    run(['x509', '-req', '-in', 'alice.csr', '-CA', 'ca.pem', '-CAkey', 'ca.key', '-CAcreateserial', '-out', 'alice.pem', '-days', '1']);
    run(['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', 'server.key', '-out', 'server.pem', '-days', '1', '-subj', '/CN=localhost', '-addext', 'subjectAltName=DNS:localhost']);
    const routes = handlers('mtls', {
      'secure.js': `export default { name: 'secure', shouldHandle: '/secure', backend: 'web', auth: 'mtls' };`,
    });
    proxy = await startServer({
      port: 0,
      logPrefix: 'native-listener-tls',
      handlersDir: routes,
      backends: { web: backendUrl },
      listener: { engine: 'native' },
      tls: { cert: read('server.pem'), key: read('server.key'), clientCa: read('ca.pem'), clientCert: 'optional' },
    });
    port = (proxy.server.address() as AddressInfo).port;
  });

  afterAll(async () => {
    await proxy?.stop({ preStopDelayMs: 0, drainTimeoutMs: 200 });
  });

  function secure(withCert: boolean): Promise<number> {
    return new Promise((resolve, reject) => {
      httpsRequest({
        host: '127.0.0.1', port, path: '/secure/x', servername: 'localhost', ca: read('server.pem'), agent: false,
        ...(withCert ? { cert: read('alice.pem'), key: read('alice.key') } : {}),
      }, (res) => { res.resume(); res.on('end', () => resolve(res.statusCode!)); }).on('error', reject).end();
    });
  }

  it('an mtls route admits the verified certificate, as its own principal', async () => {
    expect(await secure(true)).toBe(200);
    expect(seen.at(-1)!.headers['x-forwarded-proto']).toBe('https');
    expect(JSON.stringify(seen.at(-1)!.headers)).toContain('alice');
  });

  it('and refuses a client with none', async () => {
    expect(await secure(false)).toBe(401);
  });
});
