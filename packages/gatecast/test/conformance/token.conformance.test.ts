import { describe, it, expect } from 'vitest';
import { createRequire } from 'node:module';
import { IncomingMessage } from 'node:http';
import { Socket } from 'node:net';
import {
  extractToken,
  ALL_TOKEN_SOURCES,
  DEFAULT_TOKEN_SOURCES,
  DEFAULT_COOKIE_NAME,
  DEFAULT_QUERY_PARAM,
  DEFAULT_HEADER_NAME,
  getSubprotocolPrefix,
  type TokenSourceName,
} from '../../src/auth/token-sources.js';
import { nativeAvailable } from '../../src/native.js';

/**
 * Token extraction, TypeScript against Rust.
 *
 * Built on completely different primitives — TypeScript on `URLSearchParams`, a
 * regex and `decodeURIComponent`; Rust hand-rolled — so agreement here is
 * evidence rather than a shared bug inherited from a shared approach.
 *
 * Two security decisions live in this code and both are easy to get subtly
 * wrong: which transports a credential may arrive on (`query` leaks into access
 * logs, CDN logs, browser history and `Referer`), and which one wins when a
 * request carries two.
 */

interface NativeToken {
  defaultTokenSources(): string[];
  allTokenSources(): string[];
  extractToken(
    url: string,
    headerNames: string[],
    headerValues: string[],
    allow: string[],
    cookieName: string,
    queryParam: string,
    headerName: string,
    subprotocolPrefix: string,
  ): { token: string; source: string } | null;
}

function loadNative(): NativeToken {
  const require = createRequire(import.meta.url);
  return require('@gatecast/native') as NativeToken;
}

function makeReq(url: string, headers: Record<string, string>): IncomingMessage {
  const req = new IncomingMessage(new Socket());
  req.url = url;
  for (const [k, v] of Object.entries(headers)) req.headers[k.toLowerCase()] = v;
  return req;
}

const PREFIX = getSubprotocolPrefix();

/** Requests spanning every extractor, plus the shapes that should NOT match. */
const CASES: Array<{ label: string; url: string; headers: Record<string, string> }> = [
  { label: 'empty', url: '/', headers: {} },
  { label: 'bearer', url: '/', headers: { authorization: 'Bearer abc123' } },
  { label: 'bearer-lowercase', url: '/', headers: { authorization: 'bearer abc123' } },
  { label: 'bearer-BEARER', url: '/', headers: { authorization: 'BEARER abc123' } },
  { label: 'bearer-extra-space', url: '/', headers: { authorization: 'Bearer    abc123  ' } },
  { label: 'bearer-tab', url: '/', headers: { authorization: 'Bearer\tabc123' } },
  { label: 'bearer-no-space', url: '/', headers: { authorization: 'BearerXYZ' } },
  { label: 'bearer-empty', url: '/', headers: { authorization: 'Bearer   ' } },
  { label: 'bearer-other-scheme', url: '/', headers: { authorization: 'Basic abc123' } },
  { label: 'cookie', url: '/', headers: { cookie: 'access_token=abc123' } },
  { label: 'cookie-among-others', url: '/', headers: { cookie: 'a=1; access_token=abc; b=2' } },
  { label: 'cookie-spaces', url: '/', headers: { cookie: '  access_token = abc  ' } },
  { label: 'cookie-encoded', url: '/', headers: { cookie: 'access_token=a%2Eb%2Dc' } },
  { label: 'cookie-empty', url: '/', headers: { cookie: 'access_token=' } },
  { label: 'cookie-prefix-collision', url: '/', headers: { cookie: 'xaccess_token=nope' } },
  { label: 'cookie-no-equals', url: '/', headers: { cookie: 'novalue' } },
  { label: 'header', url: '/', headers: { 'x-access-token': 'abc123' } },
  { label: 'header-padded', url: '/', headers: { 'x-access-token': '  abc123  ' } },
  { label: 'header-empty', url: '/', headers: { 'x-access-token': '   ' } },
  { label: 'query', url: '/?access_token=abc123', headers: {} },
  { label: 'query-among-others', url: '/?a=1&access_token=abc&b=2', headers: {} },
  { label: 'query-empty', url: '/?access_token=', headers: {} },
  { label: 'query-encoded', url: '/?access_token=a%2Eb', headers: {} },
  { label: 'query-plus', url: '/?access_token=a+b', headers: {} },
  { label: 'query-no-value', url: '/?access_token', headers: {} },
  { label: 'query-prefix-collision', url: '/?xaccess_token=nope', headers: {} },
  { label: 'subprotocol', url: '/', headers: { 'sec-websocket-protocol': `${PREFIX}abc123` } },
  { label: 'subprotocol-among-others', url: '/', headers: { 'sec-websocket-protocol': `chat, ${PREFIX}abc` } },
  { label: 'subprotocol-bare-prefix', url: '/', headers: { 'sec-websocket-protocol': PREFIX } },
  { label: 'subprotocol-unrelated', url: '/', headers: { 'sec-websocket-protocol': 'chat, json' } },
  // Several at once — which wins is the interesting part.
  {
    label: 'all-at-once',
    url: '/?access_token=from-query',
    headers: {
      authorization: 'Bearer from-bearer',
      cookie: 'access_token=from-cookie',
      'x-access-token': 'from-header',
      'sec-websocket-protocol': `${PREFIX}from-subprotocol`,
    },
  },
  {
    label: 'cookie-and-query-only',
    url: '/?access_token=from-query',
    headers: { cookie: 'access_token=from-cookie' },
  },
];

/** Allowlists: the default, everything, each source alone, and a reordered pair. */
const ALLOWLISTS: Array<readonly TokenSourceName[]> = [
  DEFAULT_TOKEN_SOURCES,
  ALL_TOKEN_SOURCES,
  ...ALL_TOKEN_SOURCES.map((s) => [s] as readonly TokenSourceName[]),
  ['query', 'bearer'],
  ['cookie', 'bearer'],
  [],
];

describe('token extraction — TypeScript vs Rust', () => {
  const available = nativeAvailable();

  it.skipIf(!available)('agrees on every case × allowlist', () => {
    const native = loadNative();
    const disagreements: string[] = [];

    for (const { label, url, headers } of CASES) {
      for (const allow of ALLOWLISTS) {
        const js = extractToken(makeReq(url, headers), { allow });
        const rust = native.extractToken(
          url,
          Object.keys(headers),
          Object.values(headers),
          [...allow],
          DEFAULT_COOKIE_NAME,
          DEFAULT_QUERY_PARAM,
          DEFAULT_HEADER_NAME,
          PREFIX,
        );

        const a = js ? `${js.source}:${js.token}` : 'null';
        const b = rust ? `${rust.source}:${rust.token}` : 'null';
        if (a !== b) disagreements.push(`${label} allow=[${allow}]: js=${a} rust=${b}`);
      }
    }

    expect(disagreements, disagreements.join('\n')).toEqual([]);
  });

  it.skipIf(!available)('agrees on the DEFAULT allowlist itself', () => {
    // ⚠ Added after mutation testing found this hole. Every other test here
    // passes an explicit allowlist, so the Rust DEFAULT was never exercised:
    // flipping `query` into it — the credential-leaking change this module
    // exists to prevent — passed the whole suite untouched.
    //
    // A differential test only covers what it actually calls. The constants
    // have to be compared directly.
    const native = loadNative();
    expect(native.defaultTokenSources()).toEqual([...DEFAULT_TOKEN_SOURCES]);
    expect(native.defaultTokenSources()).not.toContain('query');
  });

  it.skipIf(!available)('agrees on EVALUATION ORDER itself', () => {
    // Same reasoning: order decides which credential wins when a request
    // carries two, and passing an explicit list to both sides hides a
    // divergence in the canonical order.
    const native = loadNative();
    expect(native.allTokenSources()).toEqual([...ALL_TOKEN_SOURCES]);
  });

  it.skipIf(!available)('both refuse a query token by default', () => {
    // Not just agreement — agreement on REFUSAL. Two implementations that both
    // allowed it would agree perfectly and both be wrong.
    const native = loadNative();
    const url = '/?access_token=leaky';
    expect(extractToken(makeReq(url, {}), {})).toBeNull();
    expect(
      native.extractToken(url, [], [], [...DEFAULT_TOKEN_SOURCES],
        DEFAULT_COOKIE_NAME, DEFAULT_QUERY_PARAM, DEFAULT_HEADER_NAME, PREFIX),
    ).toBeNull();
  });

  it.skipIf(!available)('both pick bearer over cookie whatever order the config lists', () => {
    // Evaluation order is fixed in both, so reordering configuration cannot
    // silently change which credential is used when a request carries two.
    const native = loadNative();
    const headers = { authorization: 'Bearer win', cookie: 'access_token=lose' };
    const reversed: readonly TokenSourceName[] = ['cookie', 'bearer'];

    expect(extractToken(makeReq('/', headers), { allow: reversed })?.source).toBe('bearer');
    expect(
      native.extractToken('/', Object.keys(headers), Object.values(headers), [...reversed],
        DEFAULT_COOKIE_NAME, DEFAULT_QUERY_PARAM, DEFAULT_HEADER_NAME, PREFIX)?.source,
    ).toBe('bearer');
  });
});
