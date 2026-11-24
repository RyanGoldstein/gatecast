/**
 * Client certificates on the inbound listener: asked for, required, or not.
 *
 * ⚠ Against a REAL TLS listener. The three modes differ only in what the
 * handshake does, and a unit test of the resolver would assert the booleans it
 * just computed rather than the behaviour they produce.
 */
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync } from 'node:fs';
import { connect } from 'node:tls';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';

import { createListener, describeTls, requestsClientCert, requiresClientCert, secureContext } from '../src/tls.js';
import type { Server } from 'node:http';

let servers: Array<{ close(): void }> = [];
afterEach(() => { for (const s of servers) s.close(); servers = []; });

function chain(): { ca: string; leaf: string; leafKey: string } {
  const dir = mkdtempSync(join(tmpdir(), 'dp-cc-'));
  const p = (n: string) => join(dir, n);
  const run = (args: string[]) => execFileSync('openssl', args, { stdio: 'ignore' });
  run(['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', p('ca.key'), '-out', p('ca.pem'),
    '-days', '1', '-subj', '/CN=dp-ca', '-addext', 'basicConstraints=critical,CA:TRUE']);
  run(['req', '-newkey', 'rsa:2048', '-nodes', '-keyout', p('leaf.key'), '-out', p('leaf.csr'),
    '-subj', '/CN=localhost']);
  run(['x509', '-req', '-in', p('leaf.csr'), '-CA', p('ca.pem'), '-CAkey', p('ca.key'),
    '-CAcreateserial', '-out', p('leaf.pem'), '-days', '1']);
  return {
    ca: readFileSync(p('ca.pem'), 'utf8'),
    leaf: readFileSync(p('leaf.pem'), 'utf8'),
    leafKey: readFileSync(p('leaf.key'), 'utf8'),
  };
}

async function listen(tls: Parameters<typeof createListener>[1]): Promise<number> {
  const server = createListener((_req, res) => { res.writeHead(200); res.end('ok'); }, tls) as Server;
  servers.push(server);
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
  return (server.address() as { port: number }).port;
}

/**
 * Connect with NO client certificate and try to use the connection.
 *
 * ⚠ Resolves on whether a RESPONSE came back, not on whether `secureConnect`
 * fired. Under TLS 1.3 the client certificate is exchanged AFTER the handshake
 * completes from the client's point of view, so a `required` server accepts the
 * connection and only then refuses — the failure surfaces on the first read,
 * not at connect. A test that resolved `true` in the connect callback reported
 * `required` as broken when it was working exactly as TLS 1.3 specifies.
 */
function servesWithoutCert(port: number): Promise<boolean> {
  return new Promise((resolve) => {
    const sock = connect({ port, host: '127.0.0.1', rejectUnauthorized: false }, () => {
      sock.write('GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n');
    });
    let got = '';
    sock.on('data', (chunk) => { got += chunk.toString(); });
    sock.on('end', () => resolve(got.includes('200')));
    sock.on('error', () => resolve(false));
    sock.setTimeout(3000, () => { sock.destroy(); resolve(false); });
  });
}

describe('the clientCert mode', () => {
  it('resolves the three states', () => {
    const base = { cert: 'c', key: 'k' };
    expect(requestsClientCert({ ...base, clientCert: 'none' })).toBe(false);
    expect(requestsClientCert({ ...base, clientCert: 'optional' })).toBe(true);
    expect(requiresClientCert({ ...base, clientCert: 'optional' })).toBe(false);
    expect(requestsClientCert({ ...base, clientCert: 'required' })).toBe(true);
    expect(requiresClientCert({ ...base, clientCert: 'required' })).toBe(true);
  });

  it('⚠ the mode WINS over the deprecated booleans', () => {
    // Silently honouring the older spelling would make the newer setting look
    // broken — the worst way to lose an argument between two config keys.
    const base = { cert: 'c', key: 'k', clientCa: 'ca' };
    expect(requestsClientCert({ ...base, clientCert: 'none', requestClientCert: true })).toBe(false);
    expect(requiresClientCert({ ...base, clientCert: 'optional', rejectUnauthorized: true })).toBe(false);
  });

  it('defaults to optional when a client CA is configured', () => {
    // Unchanged behaviour: asking, and letting the auth layer decide.
    const base = { cert: 'c', key: 'k', clientCa: 'ca' };
    expect(requestsClientCert(base)).toBe(true);
    expect(requiresClientCert(base)).toBe(false);
  });

  it('⚠ OPTIONAL admits a connection with no certificate', async () => {
    // The default, and load-bearing: refusing at the handshake means the mtls
    // plugin never runs, so "authenticate if offered, admit either way"
    // becomes impossible to express.
    const { ca, leaf, leafKey } = chain();
    const port = await listen({ cert: leaf, key: leafKey, clientCa: ca, clientCert: 'optional' });
    expect(await servesWithoutCert(port)).toBe(true);
  });

  it('⚠ REQUIRED refuses to SERVE without a certificate', async () => {
    // ⚠ "refuses to serve", not "refuses the handshake". Under TLS 1.3 the
    // certificate exchange happens after the handshake completes for the
    // client, so the connection opens and then fails — which matters for any
    // caller expecting a connect-time error, and for a health check that only
    // dials the port.
    const { ca, leaf, leafKey } = chain();
    const port = await listen({ cert: leaf, key: leafKey, clientCa: ca, clientCert: 'required' });
    expect(await servesWithoutCert(port)).toBe(false);
  });

  it('⚠ passes clientCa into the TLS context, which is what advertises the CA names', () => {
    // Node puts the `ca` option into the TLS CertificateRequest, so a client is
    // told WHICH issuers are acceptable and can pick the matching certificate
    // instead of prompting for every one it holds. That behaviour is free —
    // what is not free is `clientCa` actually reaching the context, which is
    // the part a refactor drops silently, because nothing else changes.
    //
    // Verified behaviourally against `openssl s_client`, which reported
    // `Acceptable client certificate CA names: CN=dp-test-ca`. Not asserted
    // through `s_client` here: it holds the connection open waiting on stdin
    // and hangs the run.
    const { ca, leaf, leafKey } = chain();
    const context = secureContext({ cert: leaf, key: leafKey, clientCa: ca, clientCert: 'optional' });

    expect(context.ca).toBeDefined();
    expect((context.ca as string[])[0]).toContain('BEGIN CERTIFICATE');
    expect(context.requestCert).toBe(true);
  });

  it('accepts several client CAs', () => {
    // A deployment mid-rotation trusts the old and new issuer at once, and
    // both must be advertised or clients holding one of them cannot choose.
    const a = chain();
    const b = chain();
    const context = secureContext({
      cert: a.leaf, key: a.leafKey, clientCa: [a.ca, b.ca], clientCert: 'optional',
    });
    expect((context.ca as string[])).toHaveLength(2);
  });

  it('the startup summary says which mode is in force', () => {
    expect(describeTls({ cert: 'c', key: 'k', clientCa: 'ca', clientCert: 'required' }))
      .toContain('REQUIRED');
    expect(describeTls({ cert: 'c', key: 'k', clientCa: 'ca', clientCert: 'optional' }))
      .toContain('decided by the auth layer');
    expect(describeTls({ cert: 'c', key: 'k', clientCert: 'none' }))
      .toContain('not requested');
  });
});

describe('upstream mTLS — the proxy presenting its own certificate', () => {
  it('⚠ authenticates to a backend that REQUIRES a client certificate', async () => {
    const { createServer: createHttpsServer } = await import('node:https');
    const { createProxyHandler } = await import('../src/proxy.js');
    const { createServer } = await import('node:http');
    const { defaultHooks, next } = await import('../src/hooks.js');

    const ca = chain();
    // A backend that will not serve anyone without a valid client certificate.
    const backend = createHttpsServer({
      cert: ca.leaf, key: ca.leafKey, ca: ca.ca,
      requestCert: true, rejectUnauthorized: true,
    }, (req, res) => {
      const peer = (req.socket as import('node:tls').TLSSocket).getPeerCertificate();
      res.writeHead(200, { 'content-type': 'text/plain' });
      res.end(`backend saw ${String((peer.subject as { CN?: string })?.CN ?? 'nobody')}`);
    });
    servers.push(backend);
    await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
    const backendPort = (backend.address() as { port: number }).port;

    const handler = createProxyHandler(
      {
        port: 0,
        backends: { default: `https://localhost:${backendPort}` },
        stripPrefix: '',
        upstreamTls: {
          // The proxy's own identity, and the CA it accepts FROM the backend.
          clientCert: { cert: ca.leaf, key: ca.leafKey, ca: ca.ca },
        },
      },
      {
        ...defaultHooks,
        // ⚠ Reading the body is what selects the BUFFERED forward path. A POST
        // alone does not: with no hook touching it the request is piped, so an
        // earlier version of this test exercised the streaming branch twice and
        // a mutation removing the certificate from the buffered one passed.
        onRequest: async (req: { path: string; body(): Promise<Buffer> }) => {
          if (req.path.includes('buffered')) await req.body();
          return next;
        },
      } as never,
    );
    const proxy = createServer((req, res) => {
      handler(req, res).catch((err: Error) => {
        if (!res.headersSent) { res.writeHead(502); res.end(err.message); }
      });
    });
    servers.push(proxy);
    await new Promise<void>((r) => proxy.listen(0, '127.0.0.1', r));
    const port = (proxy.address() as { port: number }).port;

    // The STREAMING path: nothing reads the body, so the request is piped.
    const streamed = await fetch(`http://127.0.0.1:${port}/streamed`);
    expect(streamed.status).toBe(200);
    expect(await streamed.text()).toBe('backend saw localhost');

    // The BUFFERED path: the hook reads the body, so it is sent as bytes.
    const buffered = await fetch(`http://127.0.0.1:${port}/buffered`, {
      method: 'POST', body: 'x',
    });
    expect(buffered.status).toBe(200);
    expect(await buffered.text()).toBe('backend saw localhost');
  });

  it('⚠ does not assert a client certificate the caller never presented', async () => {
    // End to end, over a PLAINTEXT listener where no client certificate is
    // possible. A caller sets the headers itself; the backend must see none of
    // them. The unit test covers the stripping function — this covers the
    // WIRING, which passed a mutation that claimed every caller was verified.
    const { createProxyHandler } = await import('../src/proxy.js');
    const { createServer } = await import('node:http');
    const { defaultHooks, next } = await import('../src/hooks.js');

    const seen: Array<Record<string, string | string[] | undefined>> = [];
    const backend = createServer((req, res) => { seen.push(req.headers); res.end('ok'); });
    servers.push(backend);
    await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
    const backendPort = (backend.address() as { port: number }).port;

    const handler = createProxyHandler(
      {
        port: 0,
        backends: { default: `http://127.0.0.1:${backendPort}` },
        stripPrefix: '',
        upstreamTls: { forward: { subjectHeader: 'client-subject' } },
      },
      { ...defaultHooks, onRequest: () => next } as never,
    );
    const proxy = createServer((req, res) => {
      handler(req, res).catch(() => { if (!res.headersSent) { res.writeHead(500); res.end(); } });
    });
    servers.push(proxy);
    await new Promise<void>((r) => proxy.listen(0, '127.0.0.1', r));
    const port = (proxy.address() as { port: number }).port;

    await fetch(`http://127.0.0.1:${port}/x`, { headers: { 'client-subject': 'CN=forged' } });
    expect(seen[0]['client-subject']).toBeUndefined();
  });
});

describe('forwarding what the proxy verified about the caller', () => {
  it('sets the configured headers and strips inbound values', async () => {
    const { applyForwardedClientCert } = await import('../src/upstream-tls.js');
    const headers: Record<string, string | string[] | undefined> = {
      'client-subject': 'CN=forged',
      'client-fingerprint': 'AA:BB',
    };
    applyForwardedClientCert(
      headers,
      { subject: 'CN=real', issuer: 'CN=ca', fingerprint: 'DE:AD' },
      { subjectHeader: 'client-subject', issuerHeader: 'client-issuer', fingerprintHeader: 'client-fingerprint' },
    );
    expect(headers['client-subject']).toBe('CN=real');
    expect(headers['client-fingerprint']).toBe('DE:AD');
    expect(headers['client-issuer']).toBe('CN=ca');
  });

  it('⚠ STRIPS inbound values when nothing was verified', async () => {
    // The dangerous case again: no verified certificate means no header, never
    // the caller's own claim about itself.
    const { applyForwardedClientCert } = await import('../src/upstream-tls.js');
    const headers: Record<string, string | string[] | undefined> = { 'client-subject': 'CN=forged' };
    applyForwardedClientCert(headers, undefined, { subjectHeader: 'client-subject' });
    expect(headers['client-subject']).toBeUndefined();
  });

  it('⚠ refuses a subject containing CR or LF', async () => {
    // A certificate subject is attacker-supplied text.
    const { applyForwardedClientCert } = await import('../src/upstream-tls.js');
    const headers: Record<string, string | string[] | undefined> = {};
    applyForwardedClientCert(
      headers,
      { subject: 'CN=x\r\nx-admin: true', issuer: 'i', fingerprint: 'f' },
      { subjectHeader: 'client-subject' },
    );
    expect(headers['client-subject']).toBeUndefined();
  });

  it('does nothing at all when forwarding is not configured', async () => {
    const { applyForwardedClientCert } = await import('../src/upstream-tls.js');
    const headers: Record<string, string | string[] | undefined> = { 'client-subject': 'untouched' };
    applyForwardedClientCert(headers, { subject: 's', issuer: 'i', fingerprint: 'f' }, undefined);
    expect(headers['client-subject']).toBe('untouched');
  });
});
