import { describe, it, expect } from 'vitest';
import { readFileSync } from 'node:fs';
import { createOriginPolicy, matchesOrigin, originOf, sameOrigin, withOriginCheck } from '../src/origins.js';
import type { IncomingMessage } from 'node:http';
import type { ResolvedRoute } from '../src/proxy.js';

describe('matchesOrigin', () => {
  it('matches an exact origin', () => {
    expect(matchesOrigin('https://app.example.com', 'https://app.example.com')).toBe(true);
  });

  it('is case-insensitive on scheme and host', () => {
    // RFC 6454: scheme and host are case-insensitive, so a browser sending a
    // differently-cased host must not be turned away.
    expect(matchesOrigin('https://App.Example.COM', 'https://app.example.com')).toBe(true);
  });

  it('does not match a different port', () => {
    // The port is part of the origin. localhost:3000 and localhost:3001 are as
    // distinct as two different hosts.
    expect(matchesOrigin('http://localhost:3000', 'http://localhost:3001')).toBe(false);
  });

  it('does not match a different scheme', () => {
    expect(matchesOrigin('https://app.example.com', 'http://app.example.com')).toBe(false);
  });

  it('does not match on substring', () => {
    // The classic allowlist bug: `startsWith`/`includes` would admit both of
    // these, and either one is a full compromise.
    expect(matchesOrigin('https://example.com', 'https://example.com.evil.net')).toBe(false);
    expect(matchesOrigin('https://example.com', 'https://notexample.com')).toBe(false);
  });

  it('supports a subdomain glob', () => {
    expect(matchesOrigin('https://*.example.com', 'https://app.example.com')).toBe(true);
    expect(matchesOrigin('https://*.example.com', 'https://evil.net')).toBe(false);
  });

  it('does not let a glob leak past the host', () => {
    // `https://*.example.com` must not admit a host that merely contains it.
    expect(matchesOrigin('https://*.example.com', 'https://a.example.com.evil.net')).toBe(false);
  });
});

describe('createOriginPolicy', () => {
  it('is inactive and permissive when unconfigured', () => {
    const policy = createOriginPolicy();
    expect(policy.active).toBe(false);
    expect(policy.allows('https://evil.net')).toBe(true);
    expect(policy.allows(undefined)).toBe(true);
  });

  it('treats an empty string as unconfigured', () => {
    // Config renders a key for every declared knob, so "not set" arrives as "".
    expect(createOriginPolicy({ allow: '' }).active).toBe(false);
  });

  it('parses a comma-separated list and trims it', () => {
    const policy = createOriginPolicy({ allow: 'https://a.com, https://b.com' });
    expect(policy.rules).toEqual(['https://a.com', 'https://b.com']);
    expect(policy.allows('https://b.com')).toBe(true);
    expect(policy.allows('https://c.com')).toBe(false);
  });

  it('admits a request with no Origin by default', () => {
    // A non-browser client sends none, and could forge one anyway — so
    // rejecting here would cost real clients and buy nothing.
    const policy = createOriginPolicy({ allow: 'https://a.com' });
    expect(policy.allows(undefined)).toBe(true);
  });

  it('rejects a missing Origin when required', () => {
    const policy = createOriginPolicy({ allow: 'https://a.com', required: true });
    expect(policy.allows(undefined)).toBe(false);
    expect(policy.allows('https://a.com')).toBe(true);
  });

  it('permits everything under "*" while staying visibly active', () => {
    // Distinct from unconfigured: it shows up in the startup summary with a
    // warning, so an accidental "*" is discoverable.
    const policy = createOriginPolicy({ allow: '*' });
    expect(policy.active).toBe(true);
    expect(policy.allows('https://evil.net')).toBe(true);
  });

  it('can allow the literal null origin', () => {
    const policy = createOriginPolicy({ allow: 'null' });
    expect(policy.allows('null')).toBe(true);
    expect(policy.allows('https://evil.net')).toBe(false);
  });
});

describe('originOf', () => {
  it('reads the header', () => {
    expect(originOf({ origin: 'https://a.com' })).toBe('https://a.com');
  });

  it('normalises absent and empty to undefined', () => {
    expect(originOf({})).toBeUndefined();
    expect(originOf({ origin: '' })).toBeUndefined();
  });

  it('takes the first of a repeated header', () => {
    expect(originOf({ origin: ['https://a.com', 'https://evil.net'] })).toBe('https://a.com');
  });
});

const route = { onAuthorize: () => true } as unknown as ResolvedRoute;
const reqWith = (origin?: string) =>
  ({ headers: origin === undefined ? {} : { origin }, url: '/' }) as unknown as IncomingMessage;

describe('withOriginCheck', () => {
  const allow = createOriginPolicy({ allow: 'https://app.example.com' });
  const yes = async () => true;

  it('returns the gate untouched when inactive', () => {
    // The no-config path must keep exactly its previous call path.
    expect(withOriginCheck(yes, createOriginPolicy())).toBe(yes);
  });

  it('rejects a bad origin on the WebSocket upgrade', async () => {
    const gate = withOriginCheck(yes, allow);
    expect(await gate(reqWith('https://evil.net'), route, 'ws')).toBe(false);
  });

  it('rejects a bad origin on SSE and /message', async () => {
    const gate = withOriginCheck(yes, allow);
    expect(await gate(reqWith('https://evil.net'), route, 'sse')).toBe(false);
    expect(await gate(reqWith('https://evil.net'), route, 'message')).toBe(false);
  });

  it('lets proxied traffic through regardless of origin', async () => {
    // Gating 'http' would break routes that intentionally answer cross-origin
    // callers, and the upstream's CORS is the upstream's to enforce.
    const gate = withOriginCheck(yes, allow);
    expect(await gate(reqWith('https://evil.net'), route, 'http')).toBe(true);
    expect(await gate(reqWith('https://evil.net'), route)).toBe(true);
  });

  it('admits an allowed origin and then defers to the auth gate', async () => {
    const gate = withOriginCheck(async () => false, allow);
    // Origin passes; the wrapped gate still says no. Origin admits, it never
    // authorizes on its own.
    expect(await gate(reqWith('https://app.example.com'), route, 'ws')).toBe(false);
  });

  it('reports the rejection to the callback', async () => {
    const seen: Array<[string | undefined, string]> = [];
    const gate = withOriginCheck(yes, allow, (o, k) => seen.push([o, k]));
    await gate(reqWith('https://evil.net'), route, 'ws');
    expect(seen).toEqual([['https://evil.net', 'ws']]);
  });

  it('does not call the auth gate at all when the origin is refused', async () => {
    let called = false;
    const gate = withOriginCheck(async () => { called = true; return true; }, allow);
    await gate(reqWith('https://evil.net'), route, 'ws');
    expect(called).toBe(false);
  });
});

describe('sameOrigin: the request\'s own origin (shared corpus)', () => {
  const fixture = JSON.parse(readFileSync(new URL('./fixtures/same-origin.json', import.meta.url), 'utf8')) as {
    cases: { origin: string | null; host: string | null; scheme: string; same: boolean }[];
  };
  for (const c of fixture.cases) {
    it(`${c.origin} → ${c.host} (${c.scheme}): ${c.same}`, () => {
      expect(sameOrigin(c.origin ?? undefined, c.host ?? undefined, c.scheme)).toBe(c.same);
    });
  }
});
