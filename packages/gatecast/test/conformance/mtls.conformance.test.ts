import { describe, it, expect } from 'vitest';
import { createRequire } from 'node:module';
import { IncomingMessage } from 'node:http';
import mtls, { field } from '../../src/auth/plugins/mtls.js';
import { nativeAvailable } from '../../src/native.js';
import type { AuthPluginContext } from '../../src/auth/types.js';

/**
 * Client-certificate decisions, TypeScript against Rust.
 *
 * The property that matters most here is not *whether* a certificate is
 * refused but **why**. A forwarded certificate rejected for failing an allowlist
 * rather than for arriving on an untrusted surface is the right answer for the
 * wrong reason — and the wrong reason is what an operator reads during an
 * incident, and what a reviewer concludes the code does.
 */

interface NativeMtls {
  dnField(distinguishedName: string, key: string): string | null;
  mtlsAccept(
    subject: string,
    issuer: string,
    fingerprint: string,
    subjectAltName: string | undefined,
    source: string,
    principalFrom: string | undefined,
    allowedSubjects: string[],
    allowedIssuers: string[],
    surfaceTrusted: boolean,
  ): string;
}

function loadNative(): NativeMtls {
  const require = createRequire(import.meta.url);
  return require('@gatecast/native') as NativeMtls;
}

/** DNs spanning the three separator conventions and the awkward values. */
const DNS = [
  'CN=alice,O=Example',
  '/CN=alice/O=Example',
  'CN=alice\nO=Example',
  'O=Example',
  'CN=',
  'CN=a=b,O=c',
  'cn=lower',
  '  CN=padded  ',
  '',
  'CN=alice,CN=second',
  'notadn',
  'CN=a,b,c',
] as const;

describe('X.509 DN parsing — TypeScript vs Rust', () => {
  const available = nativeAvailable();

  it.skipIf(!available)('agrees on every DN × key', () => {
    const native = loadNative();
    const disagreements: string[] = [];

    for (const dn of DNS) {
      for (const key of ['CN', 'O', 'OU']) {
        const js = field(dn, key) ?? null;
        const rust = native.dnField(dn, key);
        if (js !== rust) {
          disagreements.push(`${JSON.stringify(dn)} ${key}: js=${js} rust=${rust}`);
        }
      }
    }

    expect(disagreements, disagreements.join('\n')).toEqual([]);
  });

  it.skipIf(!available)('parses all three separator conventions in both', () => {
    // A DN rendered `/CN=a/O=b` that yielded no CN would fall back to the
    // fingerprint and make an allowlist match nothing — a silent lockout.
    const native = loadNative();
    for (const dn of ['CN=alice,O=x', '/CN=alice/O=x', 'CN=alice\nO=x']) {
      expect(field(dn, 'CN'), `js ${dn}`).toBe('alice');
      expect(native.dnField(dn, 'CN'), `rust ${dn}`).toBe('alice');
    }
  });
});

/**
 * The plugin's own decision, driven through its real `authenticate`, against the
 * Rust `accept`.
 */
function socketRequest(cert: Record<string, unknown>, authorized: boolean): IncomingMessage {
  return {
    headers: {},
    url: '/',
    socket: { authorized, getPeerCertificate: () => cert },
  } as unknown as IncomingMessage;
}

function context(
  config: Record<string, unknown>,
  trusted: boolean,
): AuthPluginContext {
  return {
    config,
    connection: { surface: 'main', trusted, kind: 'http', remoteAddress: '10.0.0.1' },
    log: { warn: () => {}, info: () => {}, error: () => {} },
  } as unknown as AuthPluginContext;
}

const PEER = {
  subject: { CN: 'alice', O: 'Example' },
  issuer: { CN: 'Example CA' },
  fingerprint256: 'AA:BB:CC',
  subjectaltname: 'DNS:alice.devices.example',
};

describe('mTLS accept/reject — TypeScript vs Rust', () => {
  const available = nativeAvailable();

  it.skipIf(!available)('agrees on the principal for each principalFrom', () => {
    const native = loadNative();
    for (const [from, expected] of [
      ['cn', 'alice'],
      ['fingerprint', 'AA:BB:CC'],
      [undefined, 'alice'],
      ['typo', 'alice'],
    ] as Array<[string | undefined, string]>) {
      const js = mtls.authenticate?.(
        socketRequest(PEER, true),
        context({ principalFrom: from }, false),
      );
      const rust = native.mtlsAccept(
        'CN=alice,O=Example', 'CN=Example CA', 'AA:BB:CC',
        'DNS:alice.devices.example', 'socket', from, [], [], false,
      );
      expect(rust, `rust ${from}`).toBe(expected);
      expect((js as { id?: string } | null)?.id, `js ${from}`).toBe(expected);
    }
  });

  it.skipIf(!available)('both refuse a certificate outside the subject allowlist', () => {
    const native = loadNative();
    const js = mtls.authenticate?.(
      socketRequest(PEER, true),
      context({ allowedSubjects: ['bob'] }, false),
    );
    expect(js).toBeNull();
    expect(
      native.mtlsAccept('CN=alice,O=Example', 'CN=Example CA', 'AA:BB:CC',
        undefined, 'socket', undefined, ['bob'], [], false),
    ).toBe('reject:subject');
  });

  it.skipIf(!available)('both refuse a certificate outside the issuer allowlist', () => {
    const native = loadNative();
    const js = mtls.authenticate?.(
      socketRequest(PEER, true),
      context({ allowedIssuers: ['Other CA'] }, false),
    );
    expect(js).toBeNull();
    expect(
      native.mtlsAccept('CN=alice,O=Example', 'CN=Example CA', 'AA:BB:CC',
        undefined, 'socket', undefined, [], ['Other CA'], false),
    ).toBe('reject:issuer');
  });

  it.skipIf(!available)('an unverified socket certificate authenticates NOBODY', () => {
    // `requestCert: true, rejectUnauthorized: false` — how you accept a
    // connection in order to decide about it — hands over a self-signed
    // certificate perfectly happily. `authorized` is the only thing that says
    // the chain reached a trusted CA.
    const js = mtls.authenticate?.(socketRequest(PEER, false), context({}, false));
    expect(js).toBeNull();
  });

  it.skipIf(!available)('a forwarded certificate is refused for the RIGHT reason', () => {
    // Not merely refused: refused as `untrusted-source`, before any allowlist is
    // consulted. The trust check has to come first or a log blames the wrong
    // thing.
    const native = loadNative();
    expect(
      native.mtlsAccept('CN=alice', 'CN=Example CA', 'AA:BB:CC',
        undefined, 'header', undefined, ['nobody'], [], false),
    ).toBe('reject:untrusted-source');

    // …and is accepted on a trusted surface.
    expect(
      native.mtlsAccept('CN=alice', 'CN=Example CA', 'AA:BB:CC',
        undefined, 'header', undefined, [], [], true),
    ).toBe('alice');
  });

  it.skipIf(!available)('a missing field falls back to the fingerprint, not anonymity', () => {
    const native = loadNative();
    expect(
      native.mtlsAccept('O=Example', 'CN=Example CA', 'AA:BB:CC',
        undefined, 'socket', 'san', [], [], false),
    ).toBe('AA:BB:CC');
  });

  it.skipIf(!available)('an allowlist refuses a certificate with no CN at all', () => {
    // "Missing" must not read as "no opinion" — that would let a certificate
    // with no CN past a list of permitted CNs.
    const native = loadNative();
    expect(
      native.mtlsAccept('O=Example', 'CN=Example CA', 'AA:BB:CC',
        undefined, 'socket', undefined, ['alice'], [], false),
    ).toBe('reject:subject');
  });
});
