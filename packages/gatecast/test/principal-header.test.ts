/**
 * Telling a backend who the caller is — and never letting the caller say.
 */
import { readFileSync } from 'node:fs';
import { rustSource, rustSourcesPresent } from './support/rust-sources.js';
import { describe, expect, it } from 'vitest';
import { next } from '../src/hooks.js';

import { DEFAULT_PRINCIPAL_HEADER, applyPrincipalHeader } from '../src/principal-header.js';

type Headers = Record<string, string | string[] | undefined>;

describe('applyPrincipalHeader', () => {
  it('sets the verified principal', () => {
    const headers: Headers = {};
    applyPrincipalHeader(headers, { id: 'user-1' });
    expect(headers[DEFAULT_PRINCIPAL_HEADER]).toBe('user-1');
  });

  it('⚠ STRIPS a caller-supplied value and replaces it', () => {
    // Forwarding the caller's own claim would let anyone name themselves.
    const headers: Headers = { [DEFAULT_PRINCIPAL_HEADER]: 'admin' };
    applyPrincipalHeader(headers, { id: 'user-1' });
    expect(headers[DEFAULT_PRINCIPAL_HEADER]).toBe('user-1');
  });

  it('⚠ STRIPS it even when there is NO principal — the dangerous case', () => {
    // An unauthenticated request has no verified value to overwrite a forged
    // one, so stripping has to be unconditional. This is the case a `principal
    // ? set : skip` implementation gets wrong, and it is the exploitable one.
    const headers: Headers = { [DEFAULT_PRINCIPAL_HEADER]: 'admin' };
    applyPrincipalHeader(headers, undefined);
    expect(headers[DEFAULT_PRINCIPAL_HEADER]).toBeUndefined();
  });

  it('strips a repeated caller value', () => {
    const headers: Headers = { [DEFAULT_PRINCIPAL_HEADER]: ['admin', 'root'] };
    applyPrincipalHeader(headers, undefined);
    expect(headers[DEFAULT_PRINCIPAL_HEADER]).toBeUndefined();
  });

  it('uses a configured name, and strips THAT one', () => {
    const headers: Headers = { 'tenant-principal': 'admin' };
    applyPrincipalHeader(headers, { id: 'user-1' }, { name: 'tenant-principal' });
    expect(headers['tenant-principal']).toBe('user-1');
  });

  it('⚠ the default name carries no `x-` prefix', () => {
    // RFC 6648 deprecated the convention in 2012; the prefix promised a header
    // would stay unofficial, and the migration cost fell on everyone who had
    // special-cased it.
    expect(DEFAULT_PRINCIPAL_HEADER.startsWith('x-')).toBe(false);
    // ...and is namespaced rather than a bare generic name that a future
    // standard header could collide with.
    expect(DEFAULT_PRINCIPAL_HEADER).toContain('-');
  });

  it('omits claims unless a name is configured', () => {
    // Claims can carry personal data, and a header reaches every access log
    // between here and the backend.
    const headers: Headers = {};
    applyPrincipalHeader(headers, { id: 'u', claims: { email: 'a@b.c' } });
    expect(Object.values(headers).join(' ')).not.toContain('a@b.c');
  });

  it('sends claims when asked, and strips a caller-supplied set', () => {
    const headers: Headers = { 'proxy-claims': '{"role":"admin"}' };
    applyPrincipalHeader(headers, { id: 'u', claims: { role: 'viewer' } }, { claimsName: 'proxy-claims' });
    expect(JSON.parse(headers['proxy-claims'] as string)).toEqual({ role: 'viewer' });
  });

  it('⚠ REFUSES an id containing CR or LF', () => {
    // A principal id derived from a token claim is attacker-influenced. One
    // carrying a newline could inject a header — or a whole second request —
    // into the upstream connection. Refused rather than sanitised: an id we
    // rewrote is not the id that was verified.
    for (const evil of ['user\r\nx-admin: true', 'user\nfoo', 'user\r']) {
      const headers: Headers = { [DEFAULT_PRINCIPAL_HEADER]: 'stale' };
      applyPrincipalHeader(headers, { id: evil });
      expect(headers[DEFAULT_PRINCIPAL_HEADER]).toBeUndefined();
    }
  });
});

describe('⚠ the two engines must agree on the name', () => {
  it.skipIf(!rustSourcesPresent)('matches PRINCIPAL_HEADER in the Rust forwarder', () => {
    // A backend cannot tell which engine forwarded a request. Two names means
    // identity that reads correctly on one engine and is absent on the other —
    // and the symptom appears in the BACKEND, far from either.
    const rust = readFileSync(
      rustSource('crates/gatecast-proxy/src/auth.rs'),
      'utf8',
    );
    const match = /pub const PRINCIPAL_HEADER: &str = "([^"]+)"/.exec(rust);
    expect(match, 'PRINCIPAL_HEADER not found in auth.rs').not.toBeNull();
    expect(match![1]).toBe(DEFAULT_PRINCIPAL_HEADER);
  });
});

describe('reaching it from startServer', () => {
  it('honours a configured name end to end', async () => {
    const { startServer } = await import('../src/server.js');
    const { createServer } = await import('node:http');
    const seen: Record<string, string | string[] | undefined>[] = [];
    const backend = createServer((req, res) => { seen.push(req.headers); res.end('ok'); });
    await new Promise<void>((r) => backend.listen(0, r));
    const backendPort = (backend.address() as { port: number }).port;

    const started = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      logPrefix: 'ph-test',
      handlersDir: false,
      hooks: { onRequest: () => next },
      principalHeader: { name: 'tenant-principal' },
    });
    const port = (started.server.address() as { port: number }).port;

    // A caller trying to name itself, on the CONFIGURED header.
    await fetch(`http://127.0.0.1:${port}/x`, { headers: { 'tenant-principal': 'admin' } });

    // ⚠ The configured name must be the one that gets stripped. Stripping only
    // the default would leave the configured header forwardable — a setting
    // that silently disables the protection it is part of.
    expect(seen[0]['tenant-principal']).toBeUndefined();

    await started.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    backend.close();
  });
});
