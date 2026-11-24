/**
 * A client certificate's identity, Node (`X509Certificate`, as the `mtls`
 * plugin reads a forwarded certificate) against Rust
 * (`gatecast_proxy::mtls::identity_from_header`). The principal is built from these
 * strings — `principalFrom: 'san'` uses the whole SAN string as the id — so a
 * formatting difference is a different user on the other engine.
 *
 * Fixtures: `test/fixtures/mtls/gen.sh`.
 */
import { describe, expect, it } from 'vitest';
import { createRequire } from 'node:module';
import { X509Certificate } from 'node:crypto';
import { readFileSync } from 'node:fs';

import { nativeAvailable } from '../../src/native.js';

interface NativeMtls { mtlsIdentityFromHeader(raw: string): string | null }
const native = (): NativeMtls => createRequire(import.meta.url)('@gatecast/native') as NativeMtls;

const pem = (name: string): string => readFileSync(new URL(`../fixtures/mtls/${name}.pem`, import.meta.url), 'utf8');

/** The plugin's `fromHeader`, with its failures as null. */
function node(raw: string): Record<string, unknown> | null {
  try {
    const decoded = raw.includes('%') ? decodeURIComponent(raw) : raw;
    const c = new X509Certificate(decoded);
    return { subject: c.subject, issuer: c.issuer, fingerprint: c.fingerprint256, subjectAltName: c.subjectAltName ?? null };
  } catch {
    return null;
  }
}

describe.runIf(nativeAvailable())('client certificate identity — Node vs Rust', () => {
  it('⚠ the same subject, issuer, fingerprint and SAN for every fixture, raw and URL-encoded', () => {
    const inputs: [string, string][] = [];
    for (const name of ['alice', 'device', 'nocn', 'comma', 'stranger', 'ca']) {
      inputs.push([name, pem(name)], [`${name} (ALB-encoded)`, encodeURIComponent(pem(name))]);
    }
    inputs.push(['garbage', 'not a certificate'], ['bad escape', '%zz'], ['empty PEM', '-----BEGIN CERTIFICATE-----\n-----END CERTIFICATE-----']);
    const disagreements: string[] = [];
    for (const [label, raw] of inputs) {
      const ts = node(raw);
      const rustRaw = native().mtlsIdentityFromHeader(raw);
      const rust = rustRaw === null ? null : JSON.parse(rustRaw) as unknown;
      try { expect(rust).toEqual(ts); } catch { disagreements.push(`${label}: node=${JSON.stringify(ts)} rust=${rustRaw}`); }
    }
    expect(disagreements).toEqual([]);
  });
});
