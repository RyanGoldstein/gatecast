import { describe, it, expect } from 'vitest';
import { IncomingMessage } from 'node:http';
import { Socket } from 'node:net';
import {
  ALL_TOKEN_SOURCES,
  DEFAULT_TOKEN_SOURCES,
  extractToken,
  offeredSubprotocols,
  parseTokenSources,
  selectSubprotocol,
  setSubprotocolPrefix,
  unknownTokenSources,
} from '../src/auth/token-sources.js';
import { matchesRule, matchesAny, normalizeAddress, parseRules, PRIVATE_RANGES } from '../src/auth/net.js';

function req(headers: Record<string, string> = {}, url = '/'): IncomingMessage {
  const message = new IncomingMessage(new Socket());
  message.url = url;
  for (const [key, value] of Object.entries(headers)) {
    message.headers[key.toLowerCase()] = value;
  }
  return message;
}

// ── Allowlist parsing ────────────────────────────────────────────────

describe('parseTokenSources', () => {
  it('returns undefined for an absent value so the default applies', () => {
    expect(parseTokenSources(undefined)).toBeUndefined();
  });

  it('parses a comma-separated list', () => {
    expect(parseTokenSources('bearer,cookie')).toEqual(['bearer', 'cookie']);
  });

  it('normalises whitespace and case', () => {
    expect(parseTokenSources(' Bearer , COOKIE ')).toEqual(['bearer', 'cookie']);
  });

  it('drops unknown names rather than accepting them', () => {
    // A typo must never widen what is trusted.
    expect(parseTokenSources('bearer,telepathy')).toEqual(['bearer']);
    expect(unknownTokenSources('bearer,telepathy')).toEqual(['telepathy']);
  });

  it('is order-independent — config order cannot change precedence', () => {
    expect(parseTokenSources('query,bearer')).toEqual(parseTokenSources('bearer,query'));
  });

  it('treats an empty string as permitting nothing', () => {
    expect(parseTokenSources('')).toEqual([]);
  });

  it('excludes query from the default allowlist but not from the full set', () => {
    expect(DEFAULT_TOKEN_SOURCES).not.toContain('query');
    expect(ALL_TOKEN_SOURCES).toContain('query');
  });
});

// ── Extraction per transport ─────────────────────────────────────────

describe('extractToken', () => {
  it('reads a bearer token, case-insensitively', () => {
    expect(extractToken(req({ authorization: 'Bearer abc' }))).toEqual({ token: 'abc', source: 'bearer' });
    expect(extractToken(req({ authorization: 'bearer abc' }))?.token).toBe('abc');
  });

  it('ignores a non-Bearer Authorization scheme', () => {
    expect(extractToken(req({ authorization: 'Basic dXNlcjpwdw==' }))).toBeNull();
  });

  it('reads the default cookie', () => {
    expect(extractToken(req({ cookie: 'a=1; access_token=abc; b=2' })))
      .toEqual({ token: 'abc', source: 'cookie' });
  });

  it('reads a custom cookie name', () => {
    expect(extractToken(req({ cookie: 'fd_tok=abc' }), { cookieName: 'fd_tok' })?.token).toBe('abc');
  });

  it('url-decodes a cookie value', () => {
    expect(extractToken(req({ cookie: 'access_token=a%2Bb' }))?.token).toBe('a+b');
  });

  it('reads the custom header', () => {
    expect(extractToken(req({ 'x-access-token': 'abc' })))
      .toEqual({ token: 'abc', source: 'header' });
  });

  it('reads the WebSocket subprotocol', () => {
    expect(extractToken(req({ 'sec-websocket-protocol': 'bearer.abc' })))
      .toEqual({ token: 'abc', source: 'subprotocol' });
  });

  it('finds the credential subprotocol among several offered', () => {
    expect(extractToken(req({ 'sec-websocket-protocol': 'graphql-ws, bearer.abc' }))?.token).toBe('abc');
  });

  it('keeps dots in a JWT carried as a subprotocol', () => {
    const jwt = 'aaa.bbb.ccc';
    expect(extractToken(req({ 'sec-websocket-protocol': `bearer.${jwt}` }))?.token).toBe(jwt);
  });

  it('does not read a query token by default', () => {
    expect(extractToken(req({}, '/events?access_token=abc'))).toBeNull();
  });

  it('reads a query token when explicitly permitted', () => {
    expect(extractToken(req({}, '/events?access_token=abc'), { allow: ['query'] }))
      .toEqual({ token: 'abc', source: 'query' });
  });

  it('reads a custom query parameter', () => {
    expect(extractToken(req({}, '/events?tok=abc'), { allow: ['query'], queryParam: 'tok' })?.token).toBe('abc');
  });

  it('never reads a transport that is not permitted', () => {
    expect(extractToken(req({ authorization: 'Bearer abc' }), { allow: ['cookie'] })).toBeNull();
  });

  it('permits nothing when the allowlist is empty', () => {
    expect(extractToken(req({ authorization: 'Bearer abc' }), { allow: [] })).toBeNull();
  });

  it('resolves in a fixed order regardless of how the allowlist is written', () => {
    // bearer precedes cookie in ALL_TOKEN_SOURCES, so it wins either way.
    const message = req({ authorization: 'Bearer from-header', cookie: 'access_token=from-cookie' });
    expect(extractToken(message, { allow: ['cookie', 'bearer'] })?.token).toBe('from-header');
    expect(extractToken(message, { allow: ['bearer', 'cookie'] })?.token).toBe('from-header');
  });

  it('falls through to the next permitted transport when one is absent', () => {
    expect(extractToken(req({ cookie: 'access_token=abc' }))?.source).toBe('cookie');
  });

  it('returns null when nothing carries a credential', () => {
    expect(extractToken(req())).toBeNull();
  });

  it('ignores an empty credential value', () => {
    expect(extractToken(req({ cookie: 'access_token=' }))).toBeNull();
  });
});

// ── Subprotocol negotiation ──────────────────────────────────────────

describe('subprotocol negotiation', () => {
  it('lists the offered subprotocols in order', () => {
    expect(offeredSubprotocols(req({ 'sec-websocket-protocol': 'a, b ,c' }))).toEqual(['a', 'b', 'c']);
  });

  it('echoes the credential subprotocol back so the browser keeps the connection', () => {
    // A browser that offers a subprotocol and gets none back closes immediately.
    expect(selectSubprotocol(new Set(['graphql-ws', 'bearer.abc']))).toBe('bearer.abc');
  });

  it('falls back to the first offered protocol when none is a credential', () => {
    expect(selectSubprotocol(new Set(['graphql-ws', 'other']))).toBe('graphql-ws');
  });

  it('returns false when nothing was offered, so no header is sent', () => {
    expect(selectSubprotocol(new Set())).toBe(false);
  });

  it('honours a reconfigured prefix', () => {
    setSubprotocolPrefix('tok~');
    try {
      expect(selectSubprotocol(new Set(['x', 'tok~abc']))).toBe('tok~abc');
    } finally {
      setSubprotocolPrefix('bearer.');
    }
  });
});

// ── Network provenance ───────────────────────────────────────────────

describe('network matching', () => {
  it('normalises IPv4-mapped IPv6, which is what a dual-stack socket reports', () => {
    expect(normalizeAddress('::ffff:10.1.2.3')).toBe('10.1.2.3');
  });

  it('strips an IPv6 zone index', () => {
    expect(normalizeAddress('fe80::1%eth0')).toBe('fe80::1');
  });

  it('matches an IPv4 CIDR', () => {
    expect(matchesRule('10.1.2.3', '10.0.0.0/8')).toBe(true);
    expect(matchesRule('11.1.2.3', '10.0.0.0/8')).toBe(false);
  });

  it('matches a mapped address against an IPv4 CIDR', () => {
    expect(matchesRule('::ffff:10.1.2.3', '10.0.0.0/8')).toBe(true);
  });

  it('handles a /32 and a /0', () => {
    expect(matchesRule('10.1.2.3', '10.1.2.3/32')).toBe(true);
    expect(matchesRule('10.1.2.4', '10.1.2.3/32')).toBe(false);
    expect(matchesRule('8.8.8.8', '0.0.0.0/0')).toBe(true);
  });

  it('matches a bare address exactly', () => {
    expect(matchesRule('127.0.0.1', '127.0.0.1')).toBe(true);
    expect(matchesRule('127.0.0.2', '127.0.0.1')).toBe(false);
  });

  it('matches IPv6 loopback', () => {
    expect(matchesRule('::1', '::1')).toBe(true);
  });

  it('supports a wildcard', () => {
    expect(matchesRule('8.8.8.8', '*')).toBe(true);
  });

  it('rejects malformed rules rather than matching loosely', () => {
    expect(matchesRule('10.1.2.3', '10.0.0.0/99')).toBe(false);
    expect(matchesRule('10.1.2.3', 'not-an-address')).toBe(false);
    expect(matchesRule('10.1.2.3', '')).toBe(false);
  });

  it('treats an absent address as no match', () => {
    expect(matchesAny(undefined, ['*'])).toBe(false);
  });

  it('covers loopback and the RFC1918 ranges in PRIVATE_RANGES', () => {
    for (const address of ['127.0.0.1', '10.0.0.1', '172.16.5.4', '192.168.1.1', '::1']) {
      expect(matchesAny(address, PRIVATE_RANGES)).toBe(true);
    }
    expect(matchesAny('8.8.8.8', PRIVATE_RANGES)).toBe(false);
    // 172.32 is outside the /12 — a classic off-by-one in hand-rolled matchers.
    expect(matchesAny('172.32.0.1', PRIVATE_RANGES)).toBe(false);
  });

  it('parses and trims a rule list', () => {
    expect(parseRules(' 10.0.0.0/8 , ::1 ')).toEqual(['10.0.0.0/8', '::1']);
    expect(parseRules(undefined)).toEqual([]);
  });
});
