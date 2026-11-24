import { describe, it, expect, afterEach } from 'vitest';
import { respond } from '../src/hooks.js';
import { request as httpsRequest } from 'node:https';

import { execFileSync } from 'node:child_process';
import { writeFileSync, mkdtempSync, rmSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { startServer } from '../src/server.js';
import {
  resolveTls, readPem, describeTls, createListener, describeCertificate, watchTlsMaterial, tlsForHttp2,
} from '../src/tls.js';
import type { Server } from 'node:http';

/**
 * Optional TLS termination.
 *
 * Both modes exist on purpose: the load balancer holds the certificate (today,
 * and the default), or the proxy does — which is what mTLS and HTTP/3-on-443
 * require, because an NLB can do neither.
 */

const CLEAN = ['TLS_CERT', 'TLS_KEY', 'TLS_CLIENT_CA', 'TLS_REQUEST_CLIENT_CERT',
               'TLS_REJECT_UNAUTHORIZED', 'TLS_ALPN'];
afterEach(() => { for (const key of CLEAN) delete process.env[key]; });

/** A self-signed cert via openssl — real material, so the TLS stack is exercised. */
function selfSigned(): { cert: string; key: string; dir: string } {
  const dir = mkdtempSync(join(tmpdir(), 'dp-tls-'));
  const keyPath = join(dir, 'key.pem');
  const certPath = join(dir, 'cert.pem');
  execFileSync('openssl', [
    'req', '-x509', '-newkey', 'rsa:2048', '-nodes',
    '-keyout', keyPath, '-out', certPath, '-days', '1',
    '-subj', '/CN=localhost',
  ], { stdio: 'ignore' });
  return {
    cert: execFileSync('cat', [certPath]).toString(),
    key: execFileSync('cat', [keyPath]).toString(),
    dir,
  };
}

describe('resolveTls — the default is unchanged behaviour', () => {
  it('returns undefined when nothing is configured', () => {
    expect(resolveTls()).toBeUndefined();
  });

  it('THROWS when only half a pair is set', () => {
    // A deployment that meant to terminate TLS and silently starts in plaintext
    // is the kind of thing nobody notices until a client complains about the
    // scheme. Fail at startup instead.
    expect(() => resolveTls({ cert: '-----BEGIN CERTIFICATE-----x' } as never)).toThrow(/must be set together/);
  });

  it('treats an empty value as unset', () => {
    expect(resolveTls({ cert: '', key: '' } as never)).toBeUndefined();
  });

  it('turns on client certs when a CA is supplied, and not otherwise', () => {
    const base = { cert: '-----BEGIN CERTIFICATE-----a', key: '-----BEGIN PRIVATE KEY-----b' };
    expect(resolveTls(base)?.requestClientCert).toBe(false);
    expect(resolveTls({ ...base, clientCa: '-----BEGIN CERTIFICATE-----c' })?.requestClientCert).toBe(true);
  });

  it('does NOT reject unauthorized connections by default', () => {
    // Load-bearing: rejecting at the handshake means the mtls plugin never runs,
    // and `{ methods: ['mtls'], required: false }` becomes impossible.
    expect(resolveTls({
      cert: '-----BEGIN CERTIFICATE-----a',
      key: '-----BEGIN PRIVATE KEY-----b',
      clientCa: '-----BEGIN CERTIFICATE-----c',
    })?.rejectUnauthorized).toBe(false);
  });
});

describe('readPem — inline or a file', () => {
  it('passes inline PEM through', () => {
    const pem = '-----BEGIN CERTIFICATE-----\nabc\n-----END CERTIFICATE-----';
    expect(readPem(pem)).toBe(pem);
  });

  it('reads a path, because a Kubernetes Secret mounts as a FILE', () => {
    const dir = mkdtempSync(join(tmpdir(), 'dp-pem-'));
    const path = join(dir, 'tls.crt');
    writeFileSync(path, '-----BEGIN CERTIFICATE-----\nfromfile\n');
    expect(readPem(path)).toContain('fromfile');
    rmSync(dir, { recursive: true, force: true });
  });

  it('names the material when it is neither', () => {
    // An opaque TLS error at first connection is the alternative.
    expect(() => readPem('/nope/missing.pem')).toThrow(/neither inline PEM nor a readable file/);
  });
});

describe('describeTls — the summary says who holds the certificate', () => {
  it('reports upstream termination', () => {
    expect(describeTls(undefined)).toContain('terminated upstream');
  });

  it('reports local termination and the client-cert posture', () => {
    expect(describeTls({ cert: 'c', key: 'k' })).toContain('client certs: not requested');
    expect(describeTls({ cert: 'c', key: 'k', clientCa: 'ca' }))
      .toContain('decided by the auth layer');
    expect(describeTls({ cert: 'c', key: 'k', clientCa: 'ca', rejectUnauthorized: true }))
      .toContain('REQUIRED at the handshake');
  });
});

describe('an actual TLS listener', () => {
  let server: Server | undefined;
  let dir: string | undefined;

  afterEach(() => {
    server?.close();
    server = undefined;
    if (dir) rmSync(dir, { recursive: true, force: true });
    dir = undefined;
  });

  it('serves HTTPS when configured, and plaintext when not', async () => {
    const material = selfSigned();
    dir = material.dir;

    const started = await startServer({
      port: 0,
      backends: { default: 'http://127.0.0.1:19999' },
      logPrefix: 'tls-test',
      handlersDir: false,
      hooks: { onRequest: () => respond(200, Buffer.from('secure')) },
      tls: { cert: material.cert, key: material.key },
    });
    server = started.server;
    const port = (server.address() as { port: number }).port;

    const body = await new Promise<string>((resolve, reject) => {
      const req = httpsRequest(
        { hostname: '127.0.0.1', port, path: '/', rejectUnauthorized: false },
        (res) => {
          let out = '';
          res.on('data', (c) => { out += c; });
          res.on('end', () => resolve(out));
        },
      );
      req.on('error', reject);
      req.end();
    });

    expect(body).toBe('secure');
  });

  it('createListener returns a plain HTTP server with no options', () => {
    const plain = createListener((_req, res) => res.end('ok'));
    expect(plain.constructor.name).toBe('Server');
    plain.close();
  });
});


describe('describeCertificate', () => {
  // Generated here rather than fixtured: an expiry assertion against a checked-in
  // certificate stops testing anything the day that certificate expires.
  const makeCert = (subject: string, days: number): string => {
    const dir = mkdtempSync(join(tmpdir(), 'dp-cert-'));
    const key = join(dir, 'k.pem');
    const crt = join(dir, 'c.pem');
    execFileSync('openssl', [
      'req', '-x509', '-newkey', 'rsa:2048', '-nodes',
      '-keyout', key, '-out', crt,
      '-days', String(days), '-subj', subject,
    ], { stdio: 'ignore' });
    const pem = readFileSync(crt, 'utf-8');
    rmSync(dir, { recursive: true, force: true });
    return pem;
  };

  it('names the subject and flags a self-signed certificate', () => {
    const out = describeCertificate(makeCert('/CN=proxy.example.com', 30));
    expect(out).toContain('proxy.example.com');
    // Every openssl -x509 certificate is its own issuer, which is exactly the
    // case worth calling out rather than printing "issued by itself".
    expect(out).toContain('SELF-SIGNED');
    expect(out).not.toContain('issued by');
  });

  it('reports days remaining', () => {
    const out = describeCertificate(makeCert('/CN=a.example.com', 30));
    expect(out).toMatch(/expires .* \((29|30)d\)/);
  });

  it('says EXPIRED, and how long ago, rather than a negative day count', () => {
    // The interesting failure: an expired certificate loads and serves, and the
    // handshake error lands on the client, not in our logs.
    const pem = makeCert('/CN=old.example.com', 1);
    const twoDaysOn = Date.now() + 2 * 86_400_000;
    const out = describeCertificate(pem, twoDaysOn);
    expect(out).toContain('EXPIRED');
    expect(out).toMatch(/EXPIRED \dd ago/);
    expect(out).not.toContain('-1d');
  });

  it('never throws on unreadable material', () => {
    // A log line must not be able to kill a startup that is otherwise fine.
    expect(describeCertificate('not a certificate')).toContain('UNREADABLE');
    expect(describeCertificate('')).toContain('UNREADABLE');
  });

  it('appears in the policy summary so the wrong certificate is visible', () => {
    const dir = mkdtempSync(join(tmpdir(), 'dp-cert-'));
    const key = join(dir, 'k.pem');
    const crt = join(dir, 'c.pem');
    execFileSync('openssl', [
      'req', '-x509', '-newkey', 'rsa:2048', '-nodes',
      '-keyout', key, '-out', crt, '-days', '30',
      '-subj', '/CN=summary.example.com',
    ], { stdio: 'ignore' });

    const line = describeTls({ cert: crt, key });
    expect(line).toContain('terminated HERE');
    expect(line).toContain('summary.example.com');
    rmSync(dir, { recursive: true, force: true });
  });
});


describe('watchTlsMaterial — rotation without a restart', () => {
  const dirs: string[] = [];
  const stops: Array<() => void> = [];

  afterEach(() => {
    for (const stop of stops.splice(0)) stop();
    for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true });
  });

  /** A cert/key pair on disk, replaceable in place like a rotated Secret. */
  const pair = (cn: string): { dir: string; cert: string; key: string } => {
    const dir = mkdtempSync(join(tmpdir(), 'dp-rotate-'));
    dirs.push(dir);
    const cert = join(dir, 'tls.crt');
    const key = join(dir, 'tls.key');
    execFileSync('openssl', [
      'req', '-x509', '-newkey', 'rsa:2048', '-nodes',
      '-keyout', key, '-out', cert, '-days', '30', '-subj', `/CN=${cn}`,
    ], { stdio: 'ignore' });
    return { dir, cert, key };
  };

  const rewrite = (target: { cert: string; key: string }, cn: string) => {
    const next = pair(cn);
    // Both files at once, the way a Secret volume swap presents them.
    writeFileSync(target.cert, readFileSync(next.cert));
    writeFileSync(target.key, readFileSync(next.key));
  };

  const settle = () => new Promise((resolve) => setTimeout(resolve, 40));

  it('swaps the secure context when the files change', async () => {
    const p1 = pair('first.example.com');
    const server = createListener((_req, res) => res.end(), { cert: p1.cert, key: p1.key });

    const applied: string[] = [];
    const contexts: unknown[] = [];
    const target = server as unknown as { setSecureContext: (o: unknown) => void };
    target.setSecureContext = (o) => contexts.push(o);

    stops.push(watchTlsMaterial(server, { cert: p1.cert, key: p1.key }, {
      intervalMs: 10,
      log: (m) => applied.push(m),
    }));

    await settle();
    expect(contexts).toHaveLength(0); // nothing changed yet

    rewrite(p1, 'second.example.com');
    await settle();

    expect(contexts).toHaveLength(1);
    // The log names the certificate now in force, so a rotation is auditable.
    expect(applied.join('\n')).toContain('second.example.com');
  });

  it('does not swap repeatedly while the files sit still', async () => {
    const p1 = pair('steady.example.com');
    const server = createListener((_req, res) => res.end(), { cert: p1.cert, key: p1.key });
    const contexts: unknown[] = [];
    (server as unknown as { setSecureContext: (o: unknown) => void }).setSecureContext =
      (o) => contexts.push(o);

    stops.push(watchTlsMaterial(server, { cert: p1.cert, key: p1.key }, { intervalMs: 5 }));
    await settle();
    expect(contexts).toHaveLength(0);
  });

  it('keeps serving the old context when the new material will not load', async () => {
    // The failure that matters: half-written files must not take the listener
    // down, and must not be recorded as applied.
    const p1 = pair('good.example.com');
    const server = createListener((_req, res) => res.end(), { cert: p1.cert, key: p1.key });

    let calls = 0;
    (server as unknown as { setSecureContext: () => void }).setSecureContext = () => {
      calls += 1;
      throw new Error('key values mismatch');
    };

    const logs: string[] = [];
    stops.push(watchTlsMaterial(server, { cert: p1.cert, key: p1.key }, {
      intervalMs: 10,
      log: (m) => logs.push(m),
    }));

    rewrite(p1, 'broken.example.com');
    await settle();

    expect(calls).toBeGreaterThan(0);
    expect(logs.join('\n')).toContain('keeping the previous certificate');
    // Retried rather than recorded, so a transient failure self-heals.
    expect(calls).toBeGreaterThan(1);
  });

  it('carries requestCert through a reload, so mTLS survives renewal', async () => {
    const p1 = pair('mtls.example.com');
    const ca = join(p1.dir, 'ca.pem');
    writeFileSync(ca, readFileSync(p1.cert));

    const server = createListener((_req, res) => res.end(), {
      cert: p1.cert, key: p1.key, clientCa: ca,
    });
    const contexts: Array<{ requestCert?: boolean }> = [];
    (server as unknown as { setSecureContext: (o: { requestCert?: boolean }) => void })
      .setSecureContext = (o) => contexts.push(o);

    stops.push(watchTlsMaterial(server, { cert: p1.cert, key: p1.key, clientCa: ca }, {
      intervalMs: 10,
    }));

    rewrite(p1, 'mtls2.example.com');
    await settle();

    expect(contexts).toHaveLength(1);
    // A reload that dropped this would silently turn mTLS off at renewal.
    expect(contexts[0]?.requestCert).toBe(true);
  });

  it('watches the CA bundle, not just the certificate', async () => {
    // ops-ca rotates roots independently of our server certificate.
    const p1 = pair('ca-watch.example.com');
    const ca = join(p1.dir, 'ca-bundle.pem');
    writeFileSync(ca, readFileSync(p1.cert));

    const server = createListener((_req, res) => res.end(), {
      cert: p1.cert, key: p1.key, clientCa: ca,
    });
    const contexts: unknown[] = [];
    (server as unknown as { setSecureContext: (o: unknown) => void }).setSecureContext =
      (o) => contexts.push(o);

    stops.push(watchTlsMaterial(server, { cert: p1.cert, key: p1.key, clientCa: ca }, {
      intervalMs: 10,
    }));

    const second = pair('another-root.example.com');
    writeFileSync(ca, readFileSync(p1.cert) + readFileSync(second.cert));
    await settle();

    expect(contexts).toHaveLength(1);
  });

  it('does nothing for inline PEM, which cannot change underneath us', () => {
    const p1 = pair('inline.example.com');
    const server = createListener((_req, res) => res.end(), { cert: p1.cert, key: p1.key });
    let calls = 0;
    (server as unknown as { setSecureContext: () => void }).setSecureContext = () => { calls += 1; };

    const stop = watchTlsMaterial(server, {
      cert: readFileSync(p1.cert, 'utf-8'),
      key: readFileSync(p1.key, 'utf-8'),
    }, { intervalMs: 5 });
    stop();
    expect(calls).toBe(0);
  });
});

describe('⚠ ALPN advertises only what the listener serves', () => {
  async function negotiate(server: Server): Promise<string | false> {
    const { connect } = await import('node:tls');
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
    const port = (server.address() as { port: number }).port;
    return new Promise<string | false>((resolve, reject) => {
      const socket = connect({ host: '127.0.0.1', port, rejectUnauthorized: false, ALPNProtocols: ['h2', 'http/1.1'] }, () => {
        resolve(socket.alpnProtocol ?? false);
        socket.end();
      });
      socket.on('error', reject);
    });
  }

  it('negotiates h2 with a client that prefers it, and serves it', async () => {
    const { connect } = await import('node:http2');
    const material = selfSigned();
    const server = createListener((_req, res) => res.end('ok'), { cert: material.cert, key: material.key });
    try {
      expect(await negotiate(server)).toBe('h2');
      const port = (server.address() as { port: number }).port;
      const session = connect(`https://127.0.0.1:${port}`, { rejectUnauthorized: false });
      const body = await new Promise<string>((resolve, reject) => {
        const stream = session.request({ ':path': '/' });
        let text = '';
        stream.on('data', (c: Buffer) => { text += c.toString(); });
        stream.on('end', () => resolve(text));
        stream.on('error', reject);
      });
      session.close();
      expect(body).toBe('ok');
    } finally {
      server.close();
      rmSync(material.dir, { recursive: true, force: true });
    }
  });

  it('with http2 off, negotiates http/1.1 even with a client that prefers h2', async () => {
    const material = selfSigned();
    const tls = tlsForHttp2({ cert: material.cert, key: material.key }, false)!;
    const server = createListener((_req, res) => res.end('ok'), tls, false);
    try {
      // Advertising h2 without serving it fed HTTP/1.1 bytes to HTTP/2 clients.
      expect(await negotiate(server)).toBe('http/1.1');
    } finally {
      server.close();
      rmSync(material.dir, { recursive: true, force: true });
    }
  });

  it('refuses tls.alpnProtocols with h2 when http2 is off, at start', () => {
    expect(() => tlsForHttp2({ cert: 'c', key: 'k', alpnProtocols: ['h2', 'http/1.1'] }, false))
      .toThrow(/"h2" is advertised but http2 is false/);
  });
});
