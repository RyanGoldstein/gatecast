import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { createServer, request as httpRequest, type Server } from 'node:http';
import { connect, type ClientHttp2Session, type IncomingHttpHeaders } from 'node:http2';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import WebSocket from 'ws';
import { startServer, type StartServerResult } from '../src/server.js';

/**
 * HTTP/2 on the TypeScript listener, through the whole gateway: prior
 * knowledge over plaintext (what gRPC clients send), ALPN over TLS, beside
 * HTTP/1.1 and WebSockets on the same port. See `src/http2.ts`.
 */

/** What the backend saw, per request. */
const seen: Array<{ method: string; url: string; headers: Record<string, string | string[] | undefined>; bytes: number }> = [];

let backend: Server;
let backendPort: number;

beforeAll(async () => {
  backend = createServer((req, res) => {
    let bytes = 0;
    req.on('data', (c: Buffer) => { bytes += c.length; });
    req.on('end', () => {
      seen.push({ method: req.method!, url: req.url!, headers: { ...req.headers }, bytes });
      // Connection-specific headers HTTP/2 forbids, as any HTTP/1.1 backend
      // sends them: Node adds `Connection: keep-alive` and chunked encoding.
      res.writeHead(200, { 'content-type': 'text/plain', connection: 'keep-alive', 'keep-alive': 'timeout=5' });
      res.write(`${req.method} ${req.url} `);
      res.end(`bytes=${bytes}`);
    });
  });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  backendPort = (backend.address() as { port: number }).port;
});

afterAll(async () => {
  await new Promise<void>((r) => backend.close(() => r()));
});

async function gateway(extra: Record<string, unknown> = {}): Promise<{ proxy: StartServerResult; port: number }> {
  const proxy = await startServer({
    // Plaintext HTTP/2 (prior knowledge) is opt-in.
    h2c: true,
    port: 0,
    logPrefix: 'http2',
    handlersDir: false,
    hooks: { messaging: true },
    builtinPlugins: false,
    backends: { default: `http://127.0.0.1:${backendPort}` },
    ...extra,
  });
  return { proxy, port: (proxy.server.address() as { port: number }).port };
}

async function stop(proxy: StartServerResult): Promise<void> {
  await new Promise<void>((r) => proxy.server.close(() => r()));
}

function h2(session: ClientHttp2Session, headers: Record<string, string>, body?: Buffer): Promise<{ headers: IncomingHttpHeaders; text: string }> {
  return new Promise((resolve, reject) => {
    const stream = session.request(headers, { endStream: body === undefined });
    let responseHeaders: IncomingHttpHeaders = {};
    let text = '';
    stream.on('response', (h) => { responseHeaders = h; });
    stream.on('data', (c: Buffer) => { text += c.toString(); });
    stream.on('end', () => resolve({ headers: responseHeaders, text }));
    stream.on('error', reject);
    if (body !== undefined) stream.end(body);
  });
}

describe('plaintext: HTTP/2 with prior knowledge beside HTTP/1.1', () => {
  let proxy: StartServerResult;
  let port: number;
  beforeAll(async () => ({ proxy, port } = await gateway()));
  afterAll(async () => stop(proxy));

  it('forwards an HTTP/2 GET with the forwarding headers and no pseudo-headers', async () => {
    const session = connect(`http://127.0.0.1:${port}`);
    try {
      const r = await h2(session, { ':method': 'GET', ':path': '/things?x=1' });
      expect(r.headers[':status']).toBe(200);
      expect(r.text).toBe('GET /things?x=1 bytes=0');
      // The backend's Connection/Keep-Alive did not break the HTTP/2 response.
      expect(r.headers.connection).toBeUndefined();
      const last = seen.at(-1)!;
      // `:authority` stood in for Host, as the client's Host would on HTTP/1.1.
      expect(last.headers['x-forwarded-host']).toBe(`127.0.0.1:${port}`);
      expect(last.headers['x-forwarded-proto']).toBe('http');
      expect(String(last.headers['x-forwarded-for'])).toMatch(/127\.0\.0\.1/);
      expect(Object.keys(last.headers).filter((name) => name.startsWith(':'))).toEqual([]);
    } finally {
      session.close();
    }
  });

  it('streams a 1 MiB request body over HTTP/2', async () => {
    const session = connect(`http://127.0.0.1:${port}`);
    try {
      const r = await h2(session, { ':method': 'POST', ':path': '/upload', 'content-type': 'application/octet-stream' }, Buffer.alloc(1024 * 1024, 7));
      expect(r.text).toBe('POST /upload bytes=1048576');
    } finally {
      session.close();
    }
  });

  it('HTTP/1.1 on the same port, its body arriving in pieces, is intact', async () => {
    // The listener reads a plaintext connection's first bytes to tell the
    // protocols apart; nothing it read may be lost or reordered.
    const status = await new Promise<string>((resolve, reject) => {
      const req = httpRequest({ host: '127.0.0.1', port, method: 'POST', path: '/pieces', headers: { 'content-length': String(3 * 65536) } }, (res) => {
        let text = '';
        res.on('data', (c: Buffer) => { text += c.toString(); });
        res.on('end', () => resolve(text));
      });
      req.on('error', reject);
      let sent = 0;
      const tick = (): void => {
        req.write(Buffer.alloc(65536, 1));
        sent += 1;
        if (sent < 3) setTimeout(tick, 20);
        else req.end();
      };
      tick();
    });
    expect(status).toBe('POST /pieces bytes=196608');
  });

  it('serves server-sent events over HTTP/2', async () => {
    const session = connect(`http://127.0.0.1:${port}`);
    try {
      const headers = await new Promise<IncomingHttpHeaders>((resolve, reject) => {
        const stream = session.request({ ':path': '/', accept: 'text/event-stream' });
        stream.on('response', (h) => { resolve(h); stream.close(); });
        stream.on('error', reject);
      });
      expect(headers[':status']).toBe(200);
      expect(String(headers['content-type'])).toContain('text/event-stream');
    } finally {
      session.close();
    }
  });

  it('WebSockets still upgrade over HTTP/1.1 on the same port', async () => {
    const outcome = await new Promise<string>((resolve) => {
      const socket = new WebSocket(`ws://127.0.0.1:${port}/`, 'gatecast.json.v1');
      socket.on('open', () => { socket.close(); resolve('open'); });
      socket.on('error', (err: Error) => resolve(err.message));
      setTimeout(() => resolve('timeout'), 3000);
    });
    expect(outcome).toBe('open');
  });

  it('a draining listener sends GOAWAY: an idle HTTP/2 client does not hold it open', async () => {
    const own = await gateway();
    const session = connect(`http://127.0.0.1:${own.port}`);
    await h2(session, { ':path': '/before' });
    const goaway = new Promise<void>((r) => session.once('goaway', () => r()));
    const closed = new Promise<void>((r) => own.proxy.server.close(() => r()));
    await goaway;
    await closed;
    session.destroy();
  });
});

describe('TLS: HTTP/2 by ALPN, HTTP/1.1 for clients that want it', () => {
  let proxy: StartServerResult;
  let port: number;
  let dir: string;
  beforeAll(async () => {
    dir = mkdtempSync(join(tmpdir(), 'gatecast-h2-'));
    execFileSync('openssl', ['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', join(dir, 'key.pem'), '-out', join(dir, 'cert.pem'), '-days', '1', '-subj', '/CN=localhost'], { stdio: 'ignore' });
    ({ proxy, port } = await gateway({ tls: { cert: readFileSync(join(dir, 'cert.pem'), 'utf8'), key: readFileSync(join(dir, 'key.pem'), 'utf8') } }));
  });
  afterAll(async () => {
    await stop(proxy);
    rmSync(dir, { recursive: true, force: true });
  });

  it('serves HTTP/2 over TLS', async () => {
    const session = connect(`https://127.0.0.1:${port}`, { rejectUnauthorized: false });
    try {
      const r = await h2(session, { ':path': '/secure' });
      expect(r.headers[':status']).toBe(200);
      expect(r.text).toBe('GET /secure bytes=0');
      expect(session.alpnProtocol).toBe('h2');
      expect(seen.at(-1)!.headers['x-forwarded-proto']).toBe('https');
    } finally {
      session.close();
    }
  });

  it('serves HTTP/1.1 over TLS to a client that offers only that', async () => {
    const { request } = await import('node:https');
    const text = await new Promise<string>((resolve, reject) => {
      const req = request({ host: '127.0.0.1', port, path: '/old', rejectUnauthorized: false, ALPNProtocols: ['http/1.1'] }, (res) => {
        let body = '';
        res.on('data', (c: Buffer) => { body += c.toString(); });
        res.on('end', () => resolve(body));
      });
      req.on('error', reject);
      req.end();
    });
    expect(text).toBe('GET /old bytes=0');
  });
});

describe('http2: false', () => {
  it('serves HTTP/1.1 only: an HTTP/2 client is refused', async () => {
    const { proxy, port } = await gateway({ http2: false });
    try {
      const session = connect(`http://127.0.0.1:${port}`);
      const outcome = await new Promise<string>((resolve) => {
        session.on('error', (err: NodeJS.ErrnoException) => resolve(err.code ?? 'error'));
        const stream = session.request({ ':path': '/' });
        stream.on('response', () => resolve('served'));
        stream.on('error', () => resolve('refused'));
        setTimeout(() => resolve('timeout'), 3000);
      });
      session.destroy();
      expect(outcome).not.toBe('served');
      expect(outcome).not.toBe('timeout');
    } finally {
      await stop(proxy);
    }
  });
});


describe('TLS client certificates over HTTP/2', () => {
  it('the verified certificate reaches the request, as on HTTP/1.1', async () => {
    const { createListener } = await import('../src/tls.js');
    const { verifiedClientCert } = await import('../src/upstream.js');
    const dir = mkdtempSync(join(tmpdir(), 'gatecast-h2-mtls-'));
    const p = (n: string) => join(dir, n);
    const run = (args: string[]) => execFileSync('openssl', args, { stdio: 'ignore' });
    try {
      run(['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', p('ca.key'), '-out', p('ca.pem'), '-days', '1', '-subj', '/CN=h2-ca', '-addext', 'basicConstraints=critical,CA:TRUE']);
      run(['req', '-newkey', 'rsa:2048', '-nodes', '-keyout', p('alice.key'), '-out', p('alice.csr'), '-subj', '/CN=alice']);
      run(['x509', '-req', '-in', p('alice.csr'), '-CA', p('ca.pem'), '-CAkey', p('ca.key'), '-CAcreateserial', '-out', p('alice.pem'), '-days', '1']);
      run(['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', p('server.key'), '-out', p('server.pem'), '-days', '1', '-subj', '/CN=localhost']);
      const read = (n: string) => readFileSync(p(n), 'utf8');
      const server = createListener((req, res) => {
        res.end(verifiedClientCert(req)?.subject ?? 'none');
      }, { cert: read('server.pem'), key: read('server.key'), clientCa: read('ca.pem'), clientCert: 'optional' });
      await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
      const port = (server.address() as { port: number }).port;
      try {
        const withCert = connect(`https://127.0.0.1:${port}`, { rejectUnauthorized: false, cert: read('alice.pem'), key: read('alice.key') });
        const without = connect(`https://127.0.0.1:${port}`, { rejectUnauthorized: false });
        expect((await h2(withCert, { ':path': '/' })).text).toBe('CN=alice');
        expect((await h2(without, { ':path': '/' })).text).toBe('none');
        expect(withCert.alpnProtocol).toBe('h2');
        withCert.close();
        without.close();
      } finally {
        server.close();
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
