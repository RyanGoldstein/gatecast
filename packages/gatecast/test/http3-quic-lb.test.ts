/**
 * HTTP/3 behind an AWS Network Load Balancer (docs/HTTP3.md "Behind an AWS
 * NLB"): `listener.quicServerId` makes every QUIC connection ID carry the
 * target's server ID (the layout itself is pinned on the wire by
 * `crates/gatecast-http3/tests/quic_lb.rs`), and a renewed certificate reaches
 * the QUIC listener as it reaches TCP.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createServer, type Server } from 'node:http';
import { createSocket } from 'node:dgram';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { startServer, type StartServerResult } from '../src/server.js';
import { nativeAvailable, nativeBindings, type NativeHttp3Client } from '../src/native.js';
import { watchTlsFiles } from '../src/tls.js';

const dir = mkdtempSync(join(tmpdir(), 'gc-quic-lb-'));
afterAll(() => rmSync(dir, { recursive: true, force: true }));

/** A self-signed pair on disk, for localhost and 127.0.0.1. */
function selfSigned(name: string): { cert: string; key: string; certPem: string; keyPem: string } {
  const key = join(dir, `${name}.key`);
  const cert = join(dir, `${name}.crt`);
  execFileSync('openssl', [
    'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', key, '-out', cert, '-days', '1',
    '-subj', '/CN=localhost', '-addext', 'subjectAltName=DNS:localhost,IP:127.0.0.1', '-addext', 'basicConstraints=critical,CA:FALSE',
  ], { stdio: 'ignore' });
  return { cert, key, certPem: readFileSync(cert, 'utf8'), keyPem: readFileSync(key, 'utf8') };
}

async function freeUdpPort(): Promise<number> {
  const s = createSocket('udp4');
  await new Promise<void>((r) => s.bind(0, '127.0.0.1', () => r()));
  const port = s.address().port;
  await new Promise<void>((r) => s.close(() => r()));
  return port;
}

const h3Client = (caPem: string): NativeHttp3Client =>
  (createRequire(import.meta.url)('@gatecast/native') as { Http3Client: { create(o: { caPem: string }): NativeHttp3Client } }).Http3Client.create({ caPem });

const withAddon = nativeAvailable() && typeof (nativeBindings()?.Http3Listener as unknown as { prototype?: { setCertificate?: unknown } } | undefined)?.prototype?.setCertificate === 'function';

describe.runIf(withAddon)('listener.quicServerId', () => {
  let backend: Server;
  let proxy: StartServerResult;
  let h3Port = 0;
  const pair = selfSigned('server');

  beforeAll(async () => {
    backend = createServer((_req, res) => res.end('through'));
    await new Promise<void>((r) => backend.listen(0, '127.0.0.1', () => r()));
    h3Port = await freeUdpPort();
    proxy = await startServer({
      port: 0, logPrefix: 'quic-lb', handlersDir: false, auth: false,
      hooks: { name: 'all', shouldHandle: '/', auth: false },
      backends: { default: `http://127.0.0.1:${(backend.address() as AddressInfo).port}` },
      tls: { cert: pair.cert, key: pair.key },
      listener: { http3: true, http3BindPort: h3Port, quicServerId: 'MS59owmI8pk=' },
    });
  });
  afterAll(async () => {
    await proxy?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    backend?.close();
  });

  it('HTTP/3 is served with QUIC-LB connection IDs, end to end', async () => {
    const r = await h3Client(pair.certPem).request(`127.0.0.1:${h3Port}`, 'GET', 'https://localhost/x', {}, Buffer.alloc(0));
    expect(r.status).toBe(200);
    expect(Buffer.from(r.body).toString()).toBe('through');
  });

  it('a server ID that is neither base64 of 8 bytes nor 0x hex refuses to start, naming it', async () => {
    await expect(startServer({
      port: 0, handlersDir: false, auth: false, backends: { default: 'http://127.0.0.1:9' },
      tls: { cert: pair.cert, key: pair.key },
      listener: { http3: true, http3BindPort: await freeUdpPort(), quicServerId: 'AAAA' },
    })).rejects.toThrow(/QUIC server ID "AAAA": 3 bytes, not 8/);
  });
});

describe.runIf(withAddon)('a renewed certificate on the QUIC listener', () => {
  it('setCertificate: new handshakes get the new certificate, not the old', async () => {
    const [a, b] = [selfSigned('a'), selfSigned('b')];
    const port = await freeUdpPort();
    const Listener = nativeBindings()!.Http3Listener!;
    // ⚠ The handler answers once it has READ the request, as an HTTP server
    // does: an answer written before the bridge sent its request (the pipe is
    // opened first) is a response to nothing, and the bridge's client drops
    // the connection and answers 502 (about 9 runs in 10 on a fast machine).
    const listener = Listener.start({ port, cert: a.certPem, key: a.keyPem, preStopMs: 0, drainTimeoutMs: 100 }, (pipe) => {
      void (async () => {
        let seen = '';
        while (!seen.includes('\r\n\r\n')) {
          const chunk = await pipe.read();
          if (!chunk) return;
          seen += Buffer.from(chunk).toString('latin1');
        }
        await pipe.write(Buffer.from('HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok'));
        await pipe.end();
      })();
    });
    try {
      const get = (ca: string) => h3Client(ca).request(`127.0.0.1:${port}`, 'GET', 'https://localhost/', {}, Buffer.alloc(0)).then((r) => r.status, () => 'refused');
      expect(await get(a.certPem)).toBe(200);
      listener.setCertificate!(b.certPem, b.keyPem);
      expect(await get(b.certPem)).toBe(200);
      expect(await get(a.certPem)).toBe('refused');
      expect(() => listener.setCertificate!('not pem', 'not pem')).toThrow(/cert: no certificates/);
      expect(await get(b.certPem)).toBe(200);
    } finally {
      listener.stop();
    }
  });
});

describe('watchTlsFiles', () => {
  it('applies a change once, and retries a change that failed to apply', async () => {
    const pair = selfSigned('watched');
    let applied = 0;
    let failNext = false;
    const logs: string[] = [];
    const stop = watchTlsFiles({ cert: pair.cert, key: pair.key }, () => {
      if (failNext) { failNext = false; throw new Error('half-written'); }
      applied++;
    }, { intervalMs: 20, label: 'HTTP/3', log: (m) => logs.push(m) });
    try {
      await new Promise((r) => setTimeout(r, 60));
      expect(applied).toBe(0);
      failNext = true;
      const next = selfSigned('next');
      writeFileSync(pair.cert, next.certPem);
      writeFileSync(pair.key, next.keyPem);
      for (let i = 0; i < 100 && applied === 0; i++) await new Promise((r) => setTimeout(r, 10));
      expect(applied).toBe(1);
      expect(logs.some((l) => l.startsWith('tls (HTTP/3): reload FAILED'))).toBe(true);
      expect(logs.some((l) => l.startsWith('tls (HTTP/3): reloaded certificate material'))).toBe(true);
    } finally {
      stop();
    }
  });
});
