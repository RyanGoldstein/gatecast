/**
 * The exchange bridge on its own: a NativeListener (Rust) owning the port,
 * handing every request to a Node server that is NOT listening — as data
 * (`src/exchange.ts` ⇄ `gatecast-napi/src/exchange.rs`). What the Node
 * handlers see must be the client's request on the client's connection.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createServer, request as httpRequest, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import { connect as connectHttp2 } from 'node:http2';
import { request as httpsRequest } from 'node:https';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { X509Certificate } from 'node:crypto';
import { createRequire } from 'node:module';
import type { AddressInfo } from 'node:net';
import { WebSocket, WebSocketServer } from 'ws';
import { serveExchange, type NativeExchange } from '../src/exchange.js';
import { nativeAvailable } from '../src/native.js';
import { verifiedClientCert } from '../src/upstream.js';

interface Native {
  NativeListener: { start(o: Record<string, unknown>): Promise<{ port: number; stop(): void }> };
  ExchangeHandler: new (fn: (exchange: NativeExchange) => void) => { id: number; release(): void };
}

describe.runIf(nativeAvailable())('the exchange bridge: Rust owns the port, Node serves', () => {
  const seen: { req: IncomingMessage; body: number }[] = [];
  let server: Server;
  let listener: { port: number; stop(): void };
  let handler: { id: number; release(): void };
  let port: number;

  beforeAll(async () => {
    server = createServer((req: IncomingMessage, res: ServerResponse) => {
      let body = 0;
      req.on('data', (c: Buffer) => { body += c.length; });
      req.on('end', () => {
        seen.push({ req, body });
        res.setHeader('x-handled', 'node');
        res.setHeader('set-cookie', ['a=1', 'b=2']);
        res.writeHead(201, { 'content-type': 'text/plain' });
        res.write('bytes=');
        res.addTrailers({ 'x-done': 'yes' });
        res.end(String(body));
      });
    });
    const wss = new WebSocketServer({ noServer: true });
    server.on('upgrade', (req, socket, head) => {
      wss.handleUpgrade(req, socket as never, head, (ws) => {
        ws.send(`hello ${req.socket.remoteAddress}`);
        ws.on('message', (m) => ws.send(`echo ${String(m)}`));
      });
    });
    const native = createRequire(import.meta.url)('@gatecast/native') as Native;
    handler = new native.ExchangeHandler((exchange) => serveExchange(server, exchange));
    // `h2c`: the HTTP/2 case below speaks plaintext prior knowledge, which is opt-in.
    listener = await native.NativeListener.start({ port: 0, delegate: '127.0.0.1:9', routes: '[]', exchangeHandler: handler.id, preStopMs: 0, drainTimeoutMs: 100, h2c: true });
    port = listener.port;
  });

  afterAll(() => {
    listener?.stop();
    handler?.release();
  });

  it('HTTP/1.1: the client\'s address and port, the head as sent, the body streamed both ways', async () => {
    const result = await new Promise<{ status: number; headers: Record<string, unknown>; body: string; clientPort: number }>((resolve, reject) => {
      const req = httpRequest({ host: '127.0.0.1', port, method: 'POST', path: '/x?y=1', headers: { 'x-client': 'c1', cookie: 'k=v' } }, (res) => {
        let body = '';
        res.on('data', (c: Buffer) => { body += c.toString(); });
        res.on('end', () => resolve({ status: res.statusCode!, headers: res.headers, body, clientPort: (req.socket!.address() as AddressInfo).port }));
      });
      req.on('error', reject);
      req.end(Buffer.alloc(300_000, 1));
    });
    expect(result).toMatchObject({ status: 201, body: 'bytes=300000' });
    expect(result.headers).toMatchObject({ 'x-handled': 'node', 'content-type': 'text/plain', 'set-cookie': ['a=1', 'b=2'] });
    const { req, body } = seen.at(-1)!;
    expect(body).toBe(300_000);
    expect([req.method, req.url, req.httpVersion]).toEqual(['POST', '/x?y=1', '1.1']);
    expect(req.headers).toMatchObject({ 'x-client': 'c1', cookie: 'k=v' });
    // ⚠ The CLIENT, not the listener: an `internal` CIDR rule must see this.
    expect(req.socket.remoteAddress).toMatch(/127\.0\.0\.1$/);
    expect(req.socket.remotePort).toBe(result.clientPort);
    expect(req.socket.localPort).toBe(port);
    expect('encrypted' in req.socket).toBe(false);
    expect(req.headers['x-forwarded-for']).toBeUndefined();
  });

  it('HTTP/2: the version crosses, and trailers come back', async () => {
    const session = connectHttp2(`http://127.0.0.1:${port}`);
    const r = await new Promise<{ status: unknown; trailers: Record<string, unknown>; body: string }>((resolve, reject) => {
      const stream = session.request({ ':path': '/h2' });
      let status: unknown;
      let trailers: Record<string, unknown> = {};
      let body = '';
      stream.on('response', (h) => { status = h[':status']; });
      stream.on('trailers', (t) => { trailers = t; });
      stream.on('data', (c: Buffer) => { body += c.toString(); });
      stream.on('end', () => resolve({ status, trailers, body }));
      stream.on('error', reject);
    });
    session.close();
    expect(r).toMatchObject({ status: 201, body: 'bytes=0', trailers: { 'x-done': 'yes' } });
    expect(seen.at(-1)!.req.httpVersion).toBe('2.0');
  });

  it('a WebSocket upgrade is served by Node\'s own upgrade listener, frames relayed', async () => {
    const ws = new WebSocket(`ws://127.0.0.1:${port}/ws`);
    const messages: string[] = [];
    await new Promise<void>((resolve, reject) => {
      ws.on('message', (m) => {
        messages.push(String(m));
        if (messages.length === 1) ws.send('ping');
        if (messages.length === 2) resolve();
      });
      ws.on('error', reject);
    });
    ws.close();
    expect(messages[0]).toMatch(/^hello .*127\.0\.0\.1$/);
    expect(messages[1]).toBe('echo ping');
  });
});

describe.runIf(nativeAvailable())('the exchange bridge over TLS: every connection fact crosses', () => {
  const seen: IncomingMessage[] = [];
  let listener: { port: number; stop(): void };
  let handler: { id: number; release(): void };
  let dir: string;
  const read = (n: string) => readFileSync(join(dir, n), 'utf8');

  beforeAll(async () => {
    dir = mkdtempSync(join(tmpdir(), 'gatecast-exchange-tls-'));
    const run = (args: string[]) => execFileSync('openssl', args, { stdio: 'ignore', cwd: dir });
    run(['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', 'ca.key', '-out', 'ca.pem', '-days', '1', '-subj', '/CN=exchange-ca', '-addext', 'basicConstraints=critical,CA:TRUE']);
    run(['req', '-newkey', 'rsa:2048', '-nodes', '-keyout', 'alice.key', '-out', 'alice.csr', '-subj', '/O=Example/CN=alice']);
    run(['x509', '-req', '-in', 'alice.csr', '-CA', 'ca.pem', '-CAkey', 'ca.key', '-CAcreateserial', '-out', 'alice.pem', '-days', '1']);
    run(['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', 'server.key', '-out', 'server.pem', '-days', '1', '-subj', '/CN=localhost', '-addext', 'subjectAltName=DNS:localhost']);
    const server = createServer((req, res) => { seen.push(req); req.resume(); req.on('end', () => res.end('ok')); });
    const native = createRequire(import.meta.url)('@gatecast/native') as Native;
    handler = new native.ExchangeHandler((exchange) => serveExchange(server, exchange));
    listener = await native.NativeListener.start({
      port: 0, delegate: '127.0.0.1:9', routes: '[]', exchangeHandler: handler.id, preStopMs: 0, drainTimeoutMs: 100,
      tlsCert: read('server.pem'), tlsKey: read('server.key'), tlsClientCa: [read('ca.pem')], tlsClientCert: 'optional',
    });
  });

  afterAll(() => {
    listener?.stop();
    handler?.release();
    rmSync(dir, { recursive: true, force: true });
  });

  async function get(withCert: boolean): Promise<IncomingMessage> {
    await new Promise<void>((resolve, reject) => {
      httpsRequest({
        host: '127.0.0.1', port: listener.port, path: '/', servername: 'localhost', ca: read('server.pem'),
        ALPNProtocols: ['http/1.1'],
        ...(withCert ? { cert: read('alice.pem'), key: read('alice.key') } : {}),
      }, (res) => { res.resume(); res.on('end', () => resolve()); }).on('error', reject).end();
    });
    return seen.at(-1)!;
  }

  it('a verified client certificate, TLS version, ALPN and SNI — as a TLSSocket shows them', async () => {
    const req = await get(true);
    const socket = req.socket as unknown as {
      encrypted?: boolean; authorized: boolean; alpnProtocol: string | false; servername?: string;
      getProtocol(): string | null; getPeerCertificate(detailed?: boolean): Record<string, unknown>;
    };
    expect(socket.encrypted).toBe(true);
    expect(socket.authorized).toBe(true);
    expect(socket.getProtocol()).toBe('TLSv1.3');
    expect(socket.alpnProtocol).toBe('http/1.1');
    expect(socket.servername).toBe('localhost');
    const cert = socket.getPeerCertificate();
    expect(cert.subject).toEqual({ O: 'Example', CN: 'alice' });
    expect(cert.fingerprint256).toBe(new X509Certificate(read('alice.pem')).fingerprint256);
    // The gateway's own reading of it — what `mtls` and the upstream hop use.
    expect(verifiedClientCert(req)?.subject).toBe('O=Example,CN=alice');
  });

  it('no certificate: encrypted, not authorized, no identity', async () => {
    const req = await get(false);
    const socket = req.socket as unknown as { encrypted?: boolean; authorized: boolean; getPeerCertificate(): Record<string, unknown> };
    expect(socket.encrypted).toBe(true);
    expect(socket.authorized).toBe(false);
    expect(socket.getPeerCertificate()).toEqual({});
    expect(verifiedClientCert(req)).toBeUndefined();
  });
});
