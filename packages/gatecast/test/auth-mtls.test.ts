import { describe, it, expect, vi } from 'vitest';
import plugin from '../src/auth/plugins/mtls.js';
import type { AuthPluginContext } from '../src/auth/types.js';
import type { IncomingMessage } from 'node:http';

/**
 * The security property under test is the header path: a forwarded client
 * certificate is only as trustworthy as the hop that forwarded it.
 */

function context(config: Record<string, unknown> = {}, trusted = false, surface = 'main'): AuthPluginContext<never> {
  return {
    config: config as never,
    log: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
    connection: { surface, trusted, remoteAddress: '203.0.113.9', encrypted: true, kind: 'http' },
  } as unknown as AuthPluginContext;
}

/** A request with no TLS peer certificate. */
function request(headers: Record<string, string> = {}): IncomingMessage {
  return { headers, socket: {}, url: '/' } as unknown as IncomingMessage;
}

/** A request whose socket presents a verified certificate. */
function tlsRequest(authorized: boolean, cert: Record<string, unknown>): IncomingMessage {
  return {
    headers: {},
    url: '/',
    socket: { authorized, getPeerCertificate: () => cert },
  } as unknown as IncomingMessage;
}

const PEER = {
  subject: { CN: 'service-a', O: 'Example' },
  issuer: { CN: 'Example Internal CA' },
  fingerprint256: 'AA:BB:CC:DD',
  subjectaltname: 'DNS:service-a.internal',
};

describe('the TLS socket path', () => {
  it('authenticates a verified peer certificate', () => {
    const result = plugin.authenticate(tlsRequest(true, PEER), context());
    expect(result).toMatchObject({ id: 'service-a' });
    expect(result?.claims).toMatchObject({
      cn: 'service-a',
      issuer: 'Example Internal CA',
      certificateSource: 'socket',
    });
  });

  it('REFUSES a certificate the TLS stack did not verify', () => {
    // `requestCert: true, rejectUnauthorized: false` is how a server accepts a
    // connection in order to decide about it — and it will hand over a
    // self-signed certificate quite happily. `authorized` is the only thing
    // that says the chain reached a trusted CA.
    expect(plugin.authenticate(tlsRequest(false, PEER), context())).toBeNull();
  });

  it('returns null when there is no peer certificate at all', () => {
    expect(plugin.authenticate(tlsRequest(true, {}), context())).toBeNull();
    expect(plugin.authenticate(request(), context())).toBeNull();
  });
});

describe('the forwarded-header path', () => {
  it('IGNORES the header on an untrusted surface', () => {
    // The whole point. Without this check anyone could set the header to a
    // certificate they generated and be authenticated as whoever it names —
    // turning mTLS into the weakest authentication available rather than the
    // strongest.
    const ctx = context({ header: 'x-amzn-mtls-clientcert' }, false);
    const result = plugin.authenticate(request({ 'x-amzn-mtls-clientcert': 'anything' }), ctx);
    expect(result).toBeNull();
    expect(ctx.log.warn).toHaveBeenCalledWith(expect.stringContaining('untrusted surface'));
  });

  it('reads no header at all when MTLS_HEADER is unset', () => {
    // Socket-only is the safe default: a deployment that has not opted in
    // cannot be attacked through a header it never looks at.
    const ctx = context({}, true);
    expect(plugin.authenticate(request({ 'x-amzn-mtls-clientcert': 'anything' }), ctx)).toBeNull();
    expect(ctx.log.warn).not.toHaveBeenCalled();
  });

  it('rejects an unparseable certificate on a trusted surface', () => {
    const ctx = context({ header: 'x-amzn-mtls-clientcert' }, true);
    expect(plugin.authenticate(request({ 'x-amzn-mtls-clientcert': 'not a cert' }), ctx)).toBeNull();
  });
});

describe('allowlists', () => {
  it('refuses a CN outside MTLS_ALLOWED_SUBJECTS', () => {
    const ctx = context({ allowedSubjects: 'service-b,service-c' });
    expect(plugin.authenticate(tlsRequest(true, PEER), ctx)).toBeNull();
    expect(ctx.log.warn).toHaveBeenCalledWith(expect.stringContaining('allowedSubjects'));
  });

  it('admits a CN inside it', () => {
    const ctx = context({ allowedSubjects: 'service-a,service-b' });
    expect(plugin.authenticate(tlsRequest(true, PEER), ctx)).toMatchObject({ id: 'service-a' });
  });

  it('refuses an issuer outside MTLS_ALLOWED_ISSUERS', () => {
    const ctx = context({ allowedIssuers: 'Some Other CA' });
    expect(plugin.authenticate(tlsRequest(true, PEER), ctx)).toBeNull();
  });

  it('allows any VERIFIED certificate when no allowlist is set', () => {
    // Not "allows anything": the certificate still had to chain to the CA the
    // server was configured with.
    expect(plugin.authenticate(tlsRequest(true, PEER), context())).not.toBeNull();
  });
});

describe('principal selection', () => {
  it('uses the CN by default', () => {
    expect(plugin.authenticate(tlsRequest(true, PEER), context())?.id).toBe('service-a');
  });

  it('can use the fingerprint', () => {
    const ctx = context({ principalFrom: 'fingerprint' });
    expect(plugin.authenticate(tlsRequest(true, PEER), ctx)?.id).toBe('AA:BB:CC:DD');
  });

  it('can use the SAN', () => {
    const ctx = context({ principalFrom: 'san' });
    expect(plugin.authenticate(tlsRequest(true, PEER), ctx)?.id).toBe('DNS:service-a.internal');
  });

  it('falls back to the fingerprint rather than admitting an anonymous caller', () => {
    // A certificate with no CN must still yield a stable identity — returning a
    // principal with an empty id would be worse than either failing or naming it.
    const noCn = { ...PEER, subject: { O: 'Example' } };
    expect(plugin.authenticate(tlsRequest(true, noCn), context())?.id).toBe('AA:BB:CC:DD');
  });
});
