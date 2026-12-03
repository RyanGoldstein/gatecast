/**
 * `createServer`'s `ports` (`src/server-ports.ts`): HTTP/1.1, HTTP/2 and
 * HTTP/3 on the ports asked for, every version reaching the app and gatecast
 * alike; `Alt-Svc` on the TLS ports pointing at the HTTP/3 listener; `close`
 * frees them all. And every rule that fails at `createServer`, not at `listen`.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createRequire } from 'node:module';
import { connect as connectHttp2 } from 'node:http2';
import { request as httpRequest } from 'node:http';
import { request as httpsRequest } from 'node:https';
import { createConnection } from 'node:net';
import { createServer, type GatecastServer } from '../src/create-server.js';
import { protocolVersion } from '../src/h3-socket.js';
import { nativeAvailable, nativeBindings, type NativeHttp3Client } from '../src/native.js';
import type { ListenerAddress } from '../src/server-ports.js';

let dir: string;
let tls: { cert: string; key: string };

beforeAll(() => {
  dir = mkdtempSync(join(tmpdir(), 'gatecast-ports-'));
  execFileSync('openssl', [
    'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', join(dir, 'key.pem'), '-out', join(dir, 'cert.pem'), '-days', '1',
    '-subj', '/CN=localhost', '-addext', 'subjectAltName=DNS:localhost,IP:127.0.0.1', '-addext', 'basicConstraints=critical,CA:FALSE',
  ], { stdio: 'ignore' });
  tls = { cert: readFileSync(join(dir, 'cert.pem'), 'utf8'), key: readFileSync(join(dir, 'key.pem'), 'utf8') };
});

afterAll(() => rmSync(dir, { recursive: true, force: true }));

/** The app: says which version it was reached over. */
const app = (req: Parameters<typeof protocolVersion>[0] & { url?: string }, res: { end(s: string): void }) =>
  res.end(`app ${protocolVersion(req)} ${req.url}`);

const base = { logPrefix: 'ports', handlersDir: false as const, builtinPlugins: false, hooks: { messaging: true } };

async function start(options: Parameters<typeof createServer>[0]): Promise<GatecastServer> {
  const server = await createServer({ ...base, ...options }, app as never);
  await new Promise<void>((r) => server.listen(r));
  return server;
}

async function stop(server: GatecastServer): Promise<void> {
  await server.gatecast.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  server.closeAllConnections();
  await new Promise<void>((r) => server.close(() => r()));
}

const portOf = (server: GatecastServer, transport: 'tcp' | 'udp', i = 0): number =>
  server.gatecast.addresses().filter((a) => a.transport === transport)[i].port;

function h1(port: number, path: string): Promise<{ status: number; body: string; headers: Record<string, unknown> }> {
  return new Promise((resolve, reject) => {
    httpRequest({ host: '127.0.0.1', port, path, agent: false }, (res) => {
      let body = '';
      res.on('data', (c: Buffer) => { body += c.toString(); });
      res.on('end', () => resolve({ status: res.statusCode!, body, headers: res.headers }));
    }).on('error', reject).end();
  });
}

function h1s(port: number, path: string): Promise<{ status: number; body: string; headers: Record<string, unknown> }> {
  return new Promise((resolve, reject) => {
    httpsRequest({ host: '127.0.0.1', port, path, agent: false, ca: tls.cert, servername: 'localhost' }, (res) => {
      let body = '';
      res.on('data', (c: Buffer) => { body += c.toString(); });
      res.on('end', () => resolve({ status: res.statusCode!, body, headers: res.headers }));
    }).on('error', reject).end();
  });
}

function h2(url: string, path: string): Promise<{ status: number; body: string; headers: Record<string, unknown> }> {
  return new Promise((resolve, reject) => {
    const session = connectHttp2(url, { ca: tls.cert, servername: 'localhost' });
    session.on('error', reject);
    const stream = session.request({ ':path': path });
    let body = '';
    let headers: Record<string, unknown> = {};
    stream.on('response', (h) => { headers = h; });
    stream.on('data', (c: Buffer) => { body += c.toString(); });
    stream.on('end', () => { session.close(); resolve({ status: Number(headers[':status']), body, headers }); });
    stream.on('error', reject);
    stream.end();
  });
}

describe('ports: plaintext', () => {
  it('⚠ HTTP/1.1, HTTP/2 (prior knowledge) and both, each on its port; gatecast on every one', async () => {
    const server = await start({ ports: [{ port: 0, versions: ['1.1'] }, { port: 0, versions: ['2'] }, { port: 0, versions: ['1.1', '2'] }] });
    try {
      const [one, two, both] = [0, 1, 2].map((i) => portOf(server, 'tcp', i));
      expect((await h1(one, '/x')).body).toBe('app 1.1 /x');
      expect((await h2(`http://127.0.0.1:${two}`, '/y')).body).toBe('app 2 /y');
      expect((await h1(both, '/z')).body).toBe('app 1.1 /z');
      expect((await h2(`http://127.0.0.1:${both}`, '/z')).body).toBe('app 2 /z');
      // gatecast's own paths, over HTTP/2 too.
      expect((await h2(`http://127.0.0.1:${two}`, '/_/client.js')).status).toBe(302);
      expect(server.gatecast.addresses().map((a) => [a.transport, a.versions, a.tls])).toEqual([
        ['tcp', ['1.1'], false], ['tcp', ['2'], false], ['tcp', ['1.1', '2'], false],
      ]);
      expect(server.listening).toBe(true);
      expect(server.address()).toMatchObject({ port: one });
    } finally {
      await stop(server);
    }
    expect(server.listening).toBe(false);
  });

  it('an HTTP/1.1 client on an HTTP/2-only port gets nothing it can read as HTTP/1.1', async () => {
    const server = await start({ ports: [{ port: 0, versions: ['2'] }] });
    try {
      const reply = await new Promise<string>((resolve) => {
        const socket = createConnection(portOf(server, 'tcp'), '127.0.0.1', () => socket.write('GET / HTTP/1.1\r\nHost: x\r\n\r\n'));
        let got = '';
        socket.on('data', (c: Buffer) => { got += c.toString('latin1'); });
        socket.on('close', () => resolve(got));
        socket.on('error', () => resolve(got));
      });
      expect(reply.startsWith('HTTP/1.1')).toBe(false);
    } finally {
      await stop(server);
    }
  });

  it('close frees every port', async () => {
    const server = await start({ ports: [{ port: 0, versions: ['1.1'] }] });
    const port = portOf(server, 'tcp');
    await stop(server);
    await expect(h1(port, '/')).rejects.toThrow();
  });
});

describe('ports: TLS', () => {
  it('HTTP/1.1 and HTTP/2 by ALPN on one port; no Alt-Svc without HTTP/3', async () => {
    const server = await start({ https: tls, ports: { 0: ['1.1', '2'] } });
    try {
      const port = portOf(server, 'tcp');
      const one = await h1s(port, '/a');
      expect(one.body).toBe('app 1.1 /a');
      expect(one.headers['alt-svc']).toBeUndefined();
      expect((await h2(`https://127.0.0.1:${port}`, '/b')).body).toBe('app 2 /b');
      expect(server.gatecast.addresses()[0]).toMatchObject({ transport: 'tcp', tls: true });
    } finally {
      await stop(server);
    }
  });

  it('a plaintext port beside a TLS one (tls: false)', async () => {
    const server = await start({ https: tls, ports: [{ port: 0, versions: ['1.1'], tls: false }, { port: 0, versions: ['1.1'] }] });
    try {
      expect((await h1(portOf(server, 'tcp', 0), '/plain')).body).toBe('app 1.1 /plain');
      expect((await h1s(portOf(server, 'tcp', 1), '/secure')).body).toBe('app 1.1 /secure');
    } finally {
      await stop(server);
    }
  });
});

describe.skipIf(!nativeAvailable() || nativeBindings()?.Http3Listener === undefined)('ports: HTTP/3', () => {
  it('⚠ 1.1, 2 and 3 on one port number: Alt-Svc names the QUIC port, and HTTP/3 reaches the app and gatecast', async () => {
    const server = await start({ https: tls, ports: { 0: ['1.1', '2', '3'] } });
    try {
      const tcp = portOf(server, 'tcp');
      const udp = portOf(server, 'udp');
      const addresses: ListenerAddress[] = server.gatecast.addresses();
      expect(addresses.map((a) => [a.transport, a.versions])).toEqual([['tcp', ['1.1', '2']], ['udp', ['3']]]);

      const one = await h1s(tcp, '/a');
      expect(one.headers['alt-svc']).toBe(`h3=":${udp}"; ma=86400`);
      // gatecast's own answers carry it too.
      expect((await h1s(tcp, '/_/client.js')).headers['alt-svc']).toBe(`h3=":${udp}"; ma=86400`);
      const two = await h2(`https://127.0.0.1:${tcp}`, '/b');
      expect([two.body, two.headers['alt-svc']]).toEqual(['app 2 /b', `h3=":${udp}"; ma=86400`]);

      const client = (createRequire(import.meta.url)('@gatecast/native') as {
        Http3Client: { create(o: { caPem: string }): NativeHttp3Client };
      }).Http3Client.create({ caPem: tls.cert });
      const three = await client.request(`127.0.0.1:${udp}`, 'GET', 'https://localhost/c', {}, null);
      expect([three.status, three.body.toString()]).toEqual([200, 'app 3 /c']);
      expect((await client.request(`127.0.0.1:${udp}`, 'GET', 'https://localhost/_/client.js', {}, null)).status).toBe(302);
    } finally {
      await stop(server);
    }
  }, 20_000);

  it('advertise: the port Alt-Svc names, for a load balancer in front', async () => {
    const server = await start({ https: tls, ports: [{ port: 0, versions: ['1.1'] }, { port: 0, versions: ['3'], advertise: 443 }] });
    try {
      expect((await h1s(portOf(server, 'tcp'), '/')).headers['alt-svc']).toBe('h3=":443"; ma=86400');
    } finally {
      await stop(server);
    }
  }, 20_000);
});

describe('ports: refused at createServer', () => {
  const refuse = (options: Parameters<typeof createServer>[0], message: RegExp) =>
    expect(createServer({ ...base, ...options })).rejects.toThrow(message);

  it.each([
    [{ ports: {} }, /names no port/],
    [{ ports: { 80: [] } }, /at least one HTTP version/],
    [{ ports: { 80: ['1.0'] } }, /unknown HTTP version "1.0"/],
    [{ ports: { 70000: ['1.1'] } }, /not a port number/],
    [{ ports: [{ port: 443, versions: ['1.1'], tls: true }] }, /tls needs the `https` option/],
    [{ ports: { 443: ['3'] } }, /HTTP\/3 needs the `https` option/],
    [{ https: { key: 'k', cert: 'c' }, ports: [{ port: 443, versions: ['3'], tls: false }] }, /HTTP\/3 is always TLS/],
    [{ https: { key: 'k', cert: 'c' }, ports: [{ port: 443, versions: ['3'], host: '10.0.0.1' }] }, /host is for TCP/],
    [{ ports: [{ port: 80, versions: ['1.1'], advertise: 443 }] }, /advertise is for an HTTP\/3 port/],
    [{ ports: [{ port: 80, versions: ['1.1'] }, { port: 80, versions: ['2'] }] }, /listed twice for TCP/],
  ] as const)('%j', async (options, message) => {
    await refuse(options as Parameters<typeof createServer>[0], message);
  });

  it('a PEM it cannot hand to QUIC', async () => {
    await refuse({ https: { key: 'not pem', cert: 'not pem' }, ports: { 443: ['3'] } }, /HTTP\/3 takes one PEM/);
  });

  it('listen with a port, when ports are given', async () => {
    const server = await createServer({ ...base, ports: { 0: ['1.1'] } });
    try {
      expect(() => server.listen(3000)).toThrow(/call listen\(\) without a port/);
    } finally {
      await server.gatecast.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    }
  });
});
