/**
 * ⚠ HTTP/3 is served by THIS server's pipeline, as its real client.
 *
 * The addon's QUIC listener hands each HTTP/3 request (and RFC 9220
 * WebSocket) to `startServer` as a private in-memory connection carrying the
 * QUIC client's address (`h3-socket.ts`). Two layers:
 *
 * - end to end over real HTTP/3 (the addon's own client): the request reaches
 *   the backend through the pipeline, body streamed, with the client's address;
 * - the socket half directly, with a fake pipe: an address outside
 *   `INTERNAL_CIDRS` is not internal, and a WebSocket upgrade is served.
 *
 * The Rust half (extended CONNECT, streaming, the bridge) is
 * `tests/http3_forwarding.rs` in gatecast-native.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createServer, type Server } from 'node:http';
import { createSocket } from 'node:dgram';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createRequire } from 'node:module';
import type { AddressInfo } from 'node:net';

import { startServer, type StartServerResult } from '../src/server.js';
import { serveHttp3Pipe, type Http3Pipe } from '../src/h3-socket.js';
import { nativeAvailable, type NativeHttp3Client } from '../src/native.js';

function selfSigned(): { cert: string; key: string } {
  const dir = mkdtempSync(join(tmpdir(), 'dp-h3pipe-'));
  const keyPath = join(dir, 'key.pem');
  const certPath = join(dir, 'cert.pem');
  execFileSync('openssl', [
    'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', keyPath, '-out', certPath, '-days', '1',
    '-subj', '/CN=localhost', '-addext', 'subjectAltName=DNS:localhost,IP:127.0.0.1',
    '-addext', 'basicConstraints=critical,CA:FALSE',
  ], { stdio: 'ignore' });
  return { cert: readFileSync(certPath, 'utf8'), key: readFileSync(keyPath, 'utf8') };
}

async function freeUdpPort(): Promise<number> {
  const s = createSocket('udp4');
  await new Promise<void>((r) => s.bind(0, '127.0.0.1', () => r()));
  const port = s.address().port;
  await new Promise<void>((r) => s.close(() => r()));
  return port;
}

/** A pipe whose far end the test plays: bytes in, bytes out. */
function fakePipe(): Http3Pipe & { send(bytes: string): void; received(): string; finish(): void } {
  const inbound: (Buffer | null)[] = [];
  let wake: (() => void) | undefined;
  let out = '';
  return {
    read: async () => {
      while (inbound.length === 0) await new Promise<void>((r) => { wake = r; });
      return inbound.shift() ?? null;
    },
    write: async (chunk) => { out += chunk.toString('latin1'); },
    end: async () => {},
    send: (bytes) => { inbound.push(Buffer.from(bytes, 'latin1')); wake?.(); },
    finish: () => { inbound.push(null); wake?.(); },
    received: () => out,
  };
}

async function until(check: () => boolean): Promise<void> {
  for (let i = 0; i < 200 && !check(); i++) await new Promise((r) => setTimeout(r, 10));
  expect(check()).toBe(true);
}

describe('HTTP/3 through the pipeline', () => {
  let backend: Server;
  let proxy: StartServerResult;
  let h3Port = 0;
  let tls: { cert: string; key: string };
  const seen: { xff?: string; body: string; path?: string }[] = [];

  beforeAll(async () => {
    backend = createServer((req, res) => {
      let body = '';
      req.on('data', (c: Buffer) => { body += c.toString(); });
      req.on('end', () => {
        seen.push({ xff: req.headers['x-forwarded-for'] as string | undefined, body, path: req.url });
        res.end('ok');
      });
    });
    await new Promise<void>((r) => backend.listen(0, '127.0.0.1', () => r()));
    tls = selfSigned();
    h3Port = await freeUdpPort();
    proxy = await startServer({
      port: 0,
      logPrefix: 'h3-pipe',
      handlersDir: false,
      hooks: { messaging: true },
      // Callers from 10/8 and loopback (the real QUIC client); never 8.8.8.8.
      auth: 'internal',
      authConfig: { internal: { cidrs: '10.0.0.0/8,127.0.0.0/8' } },
      backends: { default: `http://127.0.0.1:${(backend.address() as AddressInfo).port}` },
      tls,
      listener: nativeAvailable() ? { http3: true, http3BindPort: h3Port } : undefined,
    });
  });
  afterAll(async () => {
    await proxy?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    backend?.close();
  });

  it('⚠ a client outside INTERNAL_CIDRS is refused, one inside is served as itself', async () => {
    const outside = fakePipe();
    serveHttp3Pipe(proxy.server, outside, '8.8.8.8', 50000);
    outside.send('GET /x HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n');
    await until(() => outside.received().includes('\r\n\r\n'));
    expect(outside.received()).toMatch(/^HTTP\/1\.1 401/);

    const inside = fakePipe();
    serveHttp3Pipe(proxy.server, inside, '10.1.2.3', 50001);
    inside.send('POST /x HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello');
    await until(() => inside.received().includes('ok'));
    expect(inside.received()).toMatch(/^HTTP\/1\.1 200/);
    expect(seen.at(-1)).toMatchObject({ body: 'hello' });
    expect(seen.at(-1)!.xff).toContain('10.1.2.3');
  });

  it('a WebSocket upgrade over the pipe is the server\'s own (RFC 9220 arrives this way)', async () => {
    const pipe = fakePipe();
    serveHttp3Pipe(proxy.server, pipe, '10.9.9.9', 50002);
    pipe.send('GET /rooms HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Protocol: gatecast.json.v1\r\n'
      + 'Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n');
    await until(() => pipe.received().includes('connectionId'));
    expect(pipe.received()).toMatch(/^HTTP\/1\.1 101/);
  });

  it.runIf(nativeAvailable())('⚠ end to end over real HTTP/3: the pipeline serves it, as the QUIC client, body streamed', async () => {
    const client = (createRequire(import.meta.url)('@gatecast/native') as {
      Http3Client: { create(o: { caPem: string }): NativeHttp3Client };
    }).Http3Client.create({ caPem: tls.cert });
    const body = Buffer.alloc(1024 * 1024, 'q');
    const r = await client.request(`127.0.0.1:${h3Port}`, 'POST', 'https://localhost/h3', { 'content-type': 'text/plain' }, body);
    expect(r.status).toBe(200);
    expect(seen.at(-1)!.path).toBe('/h3');
    expect(seen.at(-1)!.body.length).toBe(body.length);
    expect(seen.at(-1)!.xff).toContain('127.0.0.1');
  });
});
