/**
 * `Alt-Svc` with HTTP/3 on, against the TypeScript gateway (`startServer`)
 * and the Rust one (`gatecast-server`): the same requests, the same header.
 *
 * The rule (docs/HTTP3.md, "Which responses carry Alt-Svc"): every answer of
 * a route's module array carries it — a forwarded response, a module's own
 * answer (a plugin's reply), a module's refusal (the route's allow list), and
 * the router's no-route 404 — and a response that already names `alt-svc`
 * (a backend's own) keeps it. What is answered before any route (a control
 * endpoint such as `/_/ready`) carries none. TypeScript sets the header in
 * `createProxyHandler` before any module runs; Rust adds it where the array
 * delivers (`with_alt_svc`).
 *
 * Needs the Rust binary (`cargo build -p gatecast-server`) and the native
 * addon (the QUIC listener); skipped without either.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { spawn, execFileSync, type ChildProcess } from 'node:child_process';
import { copyFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createServer as createHttpServer, type Server as HttpServer } from 'node:http';
import { request as httpsRequest } from 'node:https';
import { createServer, type AddressInfo } from 'node:net';
import { createSocket } from 'node:dgram';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { startServer, type StartServerResult } from '../../src/server.js';
import { nativeAvailable } from '../../src/native.js';

const RUST_BIN = new URL('../../../../target/debug/gatecast-server', import.meta.url).pathname;
const SANDBOX = new URL('../../../../crates/gatecast-components/tests/fixtures/sandbox.wasm', import.meta.url).pathname;
const ready = existsSync(RUST_BIN) && existsSync(SANDBOX) && nativeAvailable();
/** The port both advertise; each binds its own (`http3BindPort`). */
const ADVERTISED = 4433;
const OURS = `h3=":${ADVERTISED}"; ma=86400`;
const BACKENDS = 'h3=":8443"; ma=5';

function freePort(): Promise<number> {
  return new Promise((resolve) => {
    const s = createServer();
    s.listen(0, '127.0.0.1', () => {
      const port = (s.address() as AddressInfo).port;
      s.close(() => resolve(port));
    });
  });
}

async function freeUdpPort(): Promise<number> {
  const udp = createSocket('udp4');
  const port = await new Promise<number>((resolve) => udp.bind(0, '127.0.0.1', () => resolve(udp.address().port)));
  await new Promise<void>((resolve) => udp.close(() => resolve()));
  return port;
}

function selfSigned(dir: string): { cert: string; key: string } {
  const keyPath = join(dir, 'key.pem');
  const certPath = join(dir, 'cert.pem');
  execFileSync('openssl', [
    'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', keyPath, '-out', certPath, '-days', '1', '-subj', '/CN=localhost',
  ], { stdio: 'ignore' });
  return { cert: readFileSync(certPath, 'utf8'), key: readFileSync(keyPath, 'utf8') };
}

/** `[status, alt-svc]` for one GET over TLS (the certificate is throwaway). */
function get(port: number, path: string): Promise<[number, string | null]> {
  return new Promise((resolve, reject) => {
    const req = httpsRequest({ host: '127.0.0.1', port, path, method: 'GET', rejectUnauthorized: false, agent: false }, (res) => {
      res.resume();
      res.on('end', () => {
        const value = res.headers['alt-svc'];
        resolve([res.statusCode ?? 0, value === undefined ? null : [value].flat().join(', ')]);
      });
    });
    req.on('error', reject);
    req.end();
  });
}

/** The requests, and what each answers in both runtimes. */
const CASES: { name: string; path: string; status: number; altSvc: string | null }[] = [
  { name: 'a forwarded response', path: '/api/ok', status: 200, altSvc: OURS },
  { name: 'a backend\'s own Alt-Svc is kept', path: '/api/own', status: 200, altSvc: BACKENDS },
  { name: 'a plugin\'s own answer (a module answering, as a hook does)', path: '/reply', status: 200, altSvc: OURS },
  { name: 'a module\'s refusal (the route\'s allow list)', path: '/api/nope', status: 404, altSvc: OURS },
  { name: 'the router\'s no-route 404', path: '/nowhere', status: 404, altSvc: OURS },
  { name: 'a control endpoint, answered before any route: none', path: '/_/ready', status: 200, altSvc: null },
];

describe.runIf(ready)('Alt-Svc with HTTP/3 on — TypeScript and Rust', () => {
  let dir: string;
  let backend: HttpServer;
  let ts: StartServerResult;
  let rust: ChildProcess;
  let tsPort: number;
  let rustPort: number;

  beforeAll(async () => {
    dir = mkdtempSync(join(tmpdir(), 'gatecast-alt-svc-parity-'));
    const tls = selfSigned(dir);
    backend = createHttpServer((req, res) => {
      res.writeHead(200, req.url === '/api/own' ? { 'alt-svc': BACKENDS } : {});
      res.end('backend');
    });
    const backendPort = await new Promise<number>((resolve) => backend.listen(0, '127.0.0.1', () => resolve((backend.address() as AddressInfo).port)));
    const plugins = join(dir, 'plugins');
    mkdirSync(plugins);
    copyFileSync(SANDBOX, join(plugins, 'sandbox.wasm'));

    const handlers = join(dir, 'handlers');
    mkdirSync(handlers);
    writeFileSync(join(handlers, 'plug.js'), 'export default { name: \'plug\', shouldHandle: \'/reply\', backend: \'echo\', auth: false, plugins: [\'sandbox\'] };');
    writeFileSync(join(handlers, 'api.js'), 'export default { name: \'api\', shouldHandle: \'/api\', backend: \'echo\', auth: false, allowPaths: [\'/api/ok\', \'/api/own\'] };');
    ts = await startServer({
      port: 0,
      logPrefix: 'alt-svc-parity',
      handlersDir: handlers,
      builtinPlugins: false,
      backends: { echo: `http://127.0.0.1:${backendPort}` },
      pluginsDir: plugins,
      pluginLimits: { timeoutMs: 5000 },
      listener: { http3: true, http3Port: ADVERTISED, http3BindPort: await freeUdpPort() },
      tls,
    });
    tsPort = (ts.server.address() as AddressInfo).port;

    rustPort = await freePort();
    const config = join(dir, 'rust.json');
    writeFileSync(config, JSON.stringify({
      port: rustPort,
      backend: `127.0.0.1:${backendPort}`,
      backends: { echo: `127.0.0.1:${backendPort}` },
      pluginsDir: plugins,
      pluginLimits: { timeoutMs: 5000 },
      tls: { cert: tls.cert, key: tls.key, http3Port: ADVERTISED, http3BindPort: await freeUdpPort() },
      routes: [
        { name: 'plug', path: '/reply', backend: 'echo', plugins: ['sandbox'] },
        { name: 'api', path: '/api', backend: 'echo', allowPaths: ['/api/ok', '/api/own'] },
      ],
    }));
    rust = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
    let output = '';
    await new Promise<void>((resolve, reject) => {
      // A debug build compiles the component slowly.
      const t = setTimeout(() => reject(new Error(`gatecast-server did not start:\n${output}`)), 90_000);
      const seen = (chunk: Buffer) => {
        output += chunk.toString();
        if (output.includes('listening on tcp')) { clearTimeout(t); resolve(); }
      };
      rust.stdout!.on('data', seen);
      rust.stderr!.on('data', seen);
      rust.on('exit', (code) => { clearTimeout(t); reject(new Error(`gatecast-server exited ${code}:\n${output}`)); });
    });
  }, 120_000);

  afterAll(async () => {
    await ts?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    rust?.kill('SIGKILL');
    backend?.close();
    rmSync(dir, { recursive: true, force: true });
  });

  for (const c of CASES) {
    it(c.name, async () => {
      const expected = [c.status, c.altSvc];
      expect(await get(tsPort, c.path), 'TypeScript').toEqual(expected);
      expect(await get(rustPort, c.path), 'Rust').toEqual(expected);
    });
  }
});
