/**
 * `stripPrefix` and `upstreamTls` on every listener: the same requests through
 * a TypeScript server on the JavaScript listener, the same server on the
 * native one, and `gatecast-server` (when built) — compared by what the
 * BACKEND receives: the path, the forwarded caller-certificate headers, and
 * which certificate the proxy presented to it.
 *
 * ⚠ The forwarded headers are an identity assertion a backend trusts, so the
 * spoof cases matter most: an inbound value is stripped from every request
 * (with no certificate, with an unverified one, and overwritten under a
 * verified one) on every listener.
 *
 * The backend requires a client certificate issued by its own CA, so a proxy
 * that did not present `upstreamTls.clientCert` gets no answer at all.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { createServer as createHttpsServer, request as httpsRequest, type Server } from 'node:https';
import type { IncomingMessage } from 'node:http';
import type { TLSSocket } from 'node:tls';
import { execFileSync, spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createServer as createNetServer, type AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { startServer, type StartServerOptions, type StartServerResult } from '../../src/server.js';
import { nativeAvailable } from '../../src/native.js';

const RUST_BIN = new URL('../../../../target/debug/gatecast-server', import.meta.url).pathname;
const rustBuilt = existsSync(RUST_BIN);

let dir: string;
let backend: Server;
let backendPort: number;
const read = (name: string) => readFileSync(join(dir, name), 'utf8');

const FORWARD = { subjectHeader: 'x-client-subject', issuerHeader: 'x-client-issuer', fingerprintHeader: 'x-client-fingerprint' };

function freePort(): Promise<number> {
  return new Promise((resolve) => {
    const s = createNetServer();
    s.listen(0, '127.0.0.1', () => {
      const port = (s.address() as AddressInfo).port;
      s.close(() => resolve(port));
    });
  });
}

beforeAll(async () => {
  dir = mkdtempSync(join(tmpdir(), 'gatecast-upstream-tls-'));
  const run = (args: string[]) => execFileSync('openssl', args, { cwd: dir, stdio: 'ignore' });
  const ca = (name: string) => run(['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', `${name}.key`, '-out', `${name}.pem`, '-days', '1', '-subj', `/O=Example/CN=${name}`, '-addext', 'basicConstraints=critical,CA:TRUE']);
  const leaf = (name: string, issuer: string, subject: string, san?: string) => {
    run(['req', '-newkey', 'rsa:2048', '-nodes', '-keyout', `${name}.key`, '-out', `${name}.csr`, '-subj', subject]);
    if (san) writeFileSync(join(dir, `${name}.ext`), `subjectAltName=${san}\n`);
    run(['x509', '-req', '-in', `${name}.csr`, '-CA', `${issuer}.pem`, '-CAkey', `${issuer}.key`, '-CAcreateserial', '-out', `${name}.pem`, '-days', '1', ...(san ? ['-extfile', `${name}.ext`] : [])]);
  };
  // Callers: verified by the proxy's client CA.
  ca('client-ca');
  leaf('alice', 'client-ca', '/O=Example/CN=alice');
  leaf('device', 'client-ca', '/C=US/ST=CA/O=Example Devices/OU=Fleet/OU=Edge/CN=device-42');
  leaf('comma', 'client-ca', '/O=Example\\, Inc./CN=Smith\\, John');
  run(['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', 'stranger.key', '-out', 'stranger.pem', '-days', '1', '-subj', '/CN=alice']);
  // The proxy's listener, and the backend side: its own CA, its server
  // certificate, and the certificate the proxy presents to it.
  ca('server-ca');
  leaf('proxy-server', 'server-ca', '/CN=localhost', 'DNS:localhost,IP:127.0.0.1');
  ca('backend-ca');
  leaf('backend', 'backend-ca', '/CN=backend', 'IP:127.0.0.1');
  leaf('proxy-client', 'backend-ca', '/O=Example/CN=gatecast-proxy');

  backend = createHttpsServer({
    cert: read('backend.pem'), key: read('backend.key'),
    ca: read('backend-ca.pem'), requestCert: true, rejectUnauthorized: true,
  }, (req: IncomingMessage, res) => {
    req.resume();
    const presented = (req.socket as TLSSocket).getPeerCertificate();
    res.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify({
      path: req.url,
      proxyPresented: presented?.subject?.CN,
      subject: req.headers['x-client-subject'],
      issuer: req.headers['x-client-issuer'],
      fingerprint: req.headers['x-client-fingerprint'],
    }));
  });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  backendPort = (backend.address() as AddressInfo).port;
}, 30_000);

afterAll(async () => {
  await new Promise<void>((r) => backend.close(() => r()));
  rmSync(dir, { recursive: true, force: true });
});

interface Target { port: number; stop(): Promise<void> }

function options(): StartServerOptions {
  const routes = join(dir, 'routes');
  mkdirSync(routes, { recursive: true });
  writeFileSync(join(routes, 'api.js'), `export default { name: 'api', shouldHandle: '/', backend: 'web', auth: false };`);
  return {
    handlersDir: routes,
    backends: { web: `https://127.0.0.1:${backendPort}` },
    stripPrefix: '/api',
    upstreamTls: { clientCert: { cert: read('proxy-client.pem'), key: read('proxy-client.key'), ca: read('backend-ca.pem') }, forward: FORWARD },
    tls: { cert: read('proxy-server.pem'), key: read('proxy-server.key'), clientCa: read('client-ca.pem'), clientCert: 'optional' },
  };
}

async function typescript(engine: 'js' | 'native'): Promise<Target & { served: string }> {
  const log = vi.spyOn(console, 'log');
  let server: StartServerResult;
  let served = '';
  try {
    server = await startServer({ ...options(), port: 0, logPrefix: `upstream-tls-${engine}`, ...(engine === 'native' ? { listener: { engine: 'native' } } : {}) });
    served = log.mock.calls.map((c) => String(c[0])).find((l) => l.includes('native listener on tcp/')) ?? '';
  } finally {
    log.mockRestore();
  }
  return { port: (server.server.address() as AddressInfo).port, served, stop: () => server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }) };
}

async function rust(): Promise<Target> {
  const port = await freePort();
  const config = join(dir, 'gatecast-server.json');
  writeFileSync(config, JSON.stringify({
    port,
    backend: `https://127.0.0.1:${backendPort}`,
    backends: { web: `https://127.0.0.1:${backendPort}` },
    routes: [{ name: 'api', path: '/', backend: 'web', auth: false }],
    stripPrefix: '/api',
    upstreamTls: { clientCert: { cert: join(dir, 'proxy-client.pem'), key: join(dir, 'proxy-client.key'), ca: join(dir, 'backend-ca.pem') }, forward: FORWARD },
    tls: { cert: join(dir, 'proxy-server.pem'), key: join(dir, 'proxy-server.key'), clientCa: [join(dir, 'client-ca.pem')], clientCert: 'optional' },
  }));
  const child: ChildProcess = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
  await new Promise<void>((resolve, reject) => {
    const t = setTimeout(() => reject(new Error('gatecast-server did not start')), 10_000);
    child.stdout!.on('data', (chunk: Buffer) => { if (chunk.toString().includes('listening on tcp')) { clearTimeout(t); resolve(); } });
    child.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}`)));
  });
  return { port, stop: async () => { child.kill(); } };
}

/** One request over TLS, as `who` (a caller certificate, or none). */
function send(port: number, path: string, who?: string, headers: Record<string, string> = {}): Promise<unknown> {
  return new Promise((resolve) => {
    httpsRequest({
      host: '127.0.0.1', port, path, headers, agent: false, servername: 'localhost', ca: read('server-ca.pem'),
      ...(who ? { cert: read(`${who}.pem`), key: read(`${who}.key`) } : {}),
    }, (res) => {
      let body = '';
      res.on('data', (c: Buffer) => { body += c.toString(); });
      res.on('end', () => {
        try { resolve({ status: res.statusCode, ...JSON.parse(body) }); } catch { resolve({ status: res.statusCode, body }); }
      });
    }).on('error', (err: NodeJS.ErrnoException) => resolve({ error: err.code ?? err.message })).end();
  });
}

const SPOOF = { 'x-client-subject': 'O=Example,CN=admin', 'x-client-issuer': 'CN=trusted', 'x-client-fingerprint': 'AA:BB' };

async function transcript(port: number): Promise<[string, unknown][]> {
  const out: [string, unknown][] = [];
  for (const [label, path, who, headers] of [
    ['alice', '/api/v1?x=1', 'alice', {}],
    ['several OUs', '/api/v1', 'device', {}],
    ['escaped commas', '/api/v1', 'comma', {}],
    ['⚠ no certificate, spoofed headers', '/api/v1', undefined, SPOOF],
    ['⚠ alice, spoofed headers', '/api/v1', 'alice', SPOOF],
    ['the prefix alone', '/api', undefined, {}],
    ['the prefix and a query', '/api?x=1', undefined, {}],
    ['not at a boundary', '/apiary', undefined, {}],
    ['another path', '/other', undefined, {}],
  ] as const) {
    out.push([label, await send(port, path, who, { ...headers })]);
  }
  return out;
}

describe.skipIf(!nativeAvailable())('stripPrefix and upstreamTls — the same requests on every listener', () => {
  let js: Awaited<ReturnType<typeof typescript>>;
  let native: Awaited<ReturnType<typeof typescript>>;
  let gatecastServer: Target | undefined;

  beforeAll(async () => {
    js = await typescript('js');
    native = await typescript('native');
    if (rustBuilt) gatecastServer = await rust();
  }, 30_000);

  afterAll(async () => {
    await js?.stop();
    await native?.stop();
    await gatecastServer?.stop();
  });

  it('the native listener serves the route itself (neither setting turns it off)', () => {
    expect(native.served).toContain('served in Rust: api');
  });

  it('⚠ the backend receives the same path, certificate headers and proxy certificate', async () => {
    const fromJs = await transcript(js.port);
    const fromNative = await transcript(native.port);
    if (process.env.PARITY_DUMP) console.log(JSON.stringify(fromJs, null, 1));
    expect(fromNative).toEqual(fromJs);
    if (gatecastServer) expect(await transcript(gatecastServer.port)).toEqual(fromJs);

    const byLabel = Object.fromEntries(fromJs) as Record<string, Record<string, unknown>>;
    expect(byLabel.alice).toMatchObject({ status: 200, path: '/v1?x=1', proxyPresented: 'gatecast-proxy', subject: 'O=Example,CN=alice', issuer: 'O=Example,CN=client-ca' });
    expect(byLabel.alice.fingerprint).toMatch(/^([0-9A-F]{2}:){31}[0-9A-F]{2}$/);
    expect(byLabel['several OUs'].subject).toBe('C=US,ST=CA,O=Example Devices,OU=Fleet,Edge,CN=device-42');
    expect(byLabel['escaped commas'].subject).toBe('O=Example, Inc.,CN=Smith, John');
    expect(byLabel['⚠ no certificate, spoofed headers'].status).toBe(200);
    for (const field of ['subject', 'issuer', 'fingerprint']) expect(byLabel['⚠ no certificate, spoofed headers']).not.toHaveProperty(field);
    expect(byLabel['⚠ alice, spoofed headers']).toMatchObject({ subject: 'O=Example,CN=alice', issuer: 'O=Example,CN=client-ca' });
    expect(byLabel['⚠ alice, spoofed headers'].fingerprint).toBe(byLabel.alice.fingerprint);
    expect(Object.fromEntries(Object.entries(byLabel).map(([l, r]) => [l, r.path]))).toMatchObject({
      'the prefix alone': '/', 'the prefix and a query': '/?x=1', 'not at a boundary': '/apiary', 'another path': '/other',
    });
  }, 30_000);

  it('⚠ a certificate no trusted CA issued never yields the headers', async () => {
    const results = [await send(js.port, '/api/v1', 'stranger', SPOOF), await send(native.port, '/api/v1', 'stranger', SPOOF)];
    if (gatecastServer) results.push(await send(gatecastServer.port, '/api/v1', 'stranger', SPOOF));
    for (const result of results) {
      // Refused at the handshake, or served with the headers stripped — never asserted.
      expect(JSON.stringify(result)).not.toContain('alice');
      expect(JSON.stringify(result)).not.toContain('admin');
    }
  });
});
