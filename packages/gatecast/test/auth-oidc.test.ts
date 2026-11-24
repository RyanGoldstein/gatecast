import { describe, it, expect, beforeEach, vi } from 'vitest';
import { IncomingMessage } from 'node:http';
import { Socket } from 'node:net';
import type { AuthPlugin, AuthPluginContext } from '../src/auth/types.js';

// ── Test double for the optional `jose` peer dependency ──────────────

const jwtVerify = vi.fn();
const createRemoteJWKSet = vi.fn(() => ({ kind: 'jwks' }));
const jwksCache = Symbol('jwksCache');

vi.mock('jose', () => ({
  jwtVerify: (...args: unknown[]) => jwtVerify(...args),
  createRemoteJWKSet: (...args: unknown[]) => createRemoteJWKSet(...args),
  jwksCache,
}));

// ── Helpers ──────────────────────────────────────────────────────────

const logged: string[] = [];

function makeContext(config: Record<string, unknown> = {}): AuthPluginContext<never> {
  return {
    config: config as never,
    log: {
      info: (message) => logged.push(message),
      warn: (message) => logged.push(message),
      error: (message) => logged.push(message),
    },
  };
}

function fakeReq(headers: Record<string, string> = {}, url = '/'): IncomingMessage {
  const req = new IncomingMessage(new Socket());
  req.url = url;
  for (const [key, value] of Object.entries(headers)) {
    req.headers[key.toLowerCase()] = value;
  }
  return req;
}

/** Re-import the plugin with its cached JWKS reset. */
async function freshOidc(): Promise<AuthPlugin> {
  vi.resetModules();
  const mod = (await import('../src/auth/plugins/oidc.js')) as { default: AuthPlugin };
  return mod.default;
}

const CONFIG = {
  jwksUri: 'https://auth.example.com/.well-known/jwks.json',
  issuer: 'https://auth.example.com',
  audience: 'app',
};

beforeEach(() => {
  jwtVerify.mockReset();
  createRemoteJWKSet.mockClear();
  logged.length = 0;
});

describe('oidc plugin — activation', () => {
  it('activates when a JWKS URI is configured', async () => {
    const oidc = await freshOidc();
    expect(oidc.canActivate?.(makeContext(CONFIG))).toBe(true);
    expect(oidc.canActivate?.(makeContext({}))).toBe(false);
  });
});

describe('oidc plugin — credential extraction', () => {
  it('accepts a Bearer token and returns the configured user claim as the id', async () => {
    const oidc = await freshOidc();
    jwtVerify.mockResolvedValue({ payload: { uid: 'user-1', scope: 'read' } });

    const principal = await oidc.authenticate(
      fakeReq({ authorization: 'Bearer tok-abc' }),
      makeContext(CONFIG),
    );

    expect(principal).toEqual({
      id: 'user-1',
      claims: { uid: 'user-1', scope: 'read' },
      token: 'tok-abc',
    });
  });

  it('matches the Bearer scheme case-insensitively', async () => {
    const oidc = await freshOidc();
    jwtVerify.mockResolvedValue({ payload: { uid: 'user-1' } });
    const principal = await oidc.authenticate(
      fakeReq({ authorization: 'bearer tok' }),
      makeContext(CONFIG),
    );
    expect(principal?.id).toBe('user-1');
  });

  it('rejects a request with no credential', async () => {
    const oidc = await freshOidc();
    expect(await oidc.authenticate(fakeReq(), makeContext(CONFIG))).toBeNull();
    expect(jwtVerify).not.toHaveBeenCalled();
  });

  it('rejects a non-Bearer Authorization header', async () => {
    const oidc = await freshOidc();
    const principal = await oidc.authenticate(
      fakeReq({ authorization: 'Basic dXNlcjpwdw==' }),
      makeContext(CONFIG),
    );
    expect(principal).toBeNull();
  });

  it('reads the token from a cookie when JWT_COOKIE is configured', async () => {
    // EventSource and WebSocket cannot set headers, so a cookie is the only
    // credential a browser can present on a persistent connection.
    const oidc = await freshOidc();
    jwtVerify.mockResolvedValue({ payload: { uid: 'user-2' } });

    const principal = await oidc.authenticate(
      fakeReq({ cookie: 'other=1; access_token=tok-cookie; last=2' }),
      makeContext({ ...CONFIG, cookieName: 'access_token' }),
    );

    expect(principal?.id).toBe('user-2');
    expect(jwtVerify).toHaveBeenCalledWith('tok-cookie', expect.anything(), expect.anything());
  });

  it('url-decodes a cookie value', async () => {
    const oidc = await freshOidc();
    jwtVerify.mockResolvedValue({ payload: { uid: 'user-2' } });
    await oidc.authenticate(
      fakeReq({ cookie: 'access_token=a%2Bb' }),
      makeContext({ ...CONFIG, cookieName: 'access_token' }),
    );
    expect(jwtVerify).toHaveBeenCalledWith('a+b', expect.anything(), expect.anything());
  });

  it('prefers the Authorization header over the cookie', async () => {
    const oidc = await freshOidc();
    jwtVerify.mockResolvedValue({ payload: { uid: 'user-3' } });
    await oidc.authenticate(
      fakeReq({ authorization: 'Bearer from-header', cookie: 'access_token=from-cookie' }),
      makeContext({ ...CONFIG, cookieName: 'access_token' }),
    );
    expect(jwtVerify).toHaveBeenCalledWith('from-header', expect.anything(), expect.anything());
  });

  it('reads the default access_token cookie with no JWT_COOKIE configured', async () => {
    // `cookie` is permitted by default and defaults to the `access_token` name,
    // because a browser on EventSource/WebSocket has no other way to present one.
    const oidc = await freshOidc();
    jwtVerify.mockResolvedValue({ payload: { uid: 'user-cookie' } });
    const principal = await oidc.authenticate(
      fakeReq({ cookie: 'access_token=tok' }),
      makeContext(CONFIG),
    );
    expect(principal?.id).toBe('user-cookie');
  });

  it('ignores the cookie when the allowlist excludes it', async () => {
    const oidc = await freshOidc();
    const principal = await oidc.authenticate(
      fakeReq({ cookie: 'access_token=tok' }),
      makeContext({ ...CONFIG, tokenSources: 'bearer' }),
    );
    expect(principal).toBeNull();
    expect(jwtVerify).not.toHaveBeenCalled();
  });

  it('does not read a query token unless query is explicitly permitted', async () => {
    // Tokens in URLs reach access logs, CDN logs and Referer headers, so `query`
    // is the one transport left out of the default allowlist.
    const oidc = await freshOidc();
    const denied = await oidc.authenticate(
      fakeReq({}, '/events?access_token=tok'),
      makeContext(CONFIG),
    );
    expect(denied).toBeNull();

    jwtVerify.mockResolvedValue({ payload: { uid: 'user-query' } });
    const allowed = await oidc.authenticate(
      fakeReq({}, '/events?access_token=tok'),
      makeContext({ ...CONFIG, tokenSources: 'bearer,query' }),
    );
    expect(allowed?.id).toBe('user-query');
  });

  it('reads a token from the WebSocket subprotocol', async () => {
    const oidc = await freshOidc();
    jwtVerify.mockResolvedValue({ payload: { uid: 'user-ws' } });
    const principal = await oidc.authenticate(
      fakeReq({ 'sec-websocket-protocol': 'bearer.tok-ws' }),
      makeContext(CONFIG),
    );
    expect(principal?.id).toBe('user-ws');
    expect(jwtVerify).toHaveBeenCalledWith('tok-ws', expect.anything(), expect.anything());
  });

  it('reads a token from the custom header', async () => {
    const oidc = await freshOidc();
    jwtVerify.mockResolvedValue({ payload: { uid: 'user-hdr' } });
    const principal = await oidc.authenticate(
      fakeReq({ 'x-access-token': 'tok-hdr' }),
      makeContext(CONFIG),
    );
    expect(principal?.id).toBe('user-hdr');
  });
});

describe('oidc plugin — verification', () => {
  it('verifies against the configured issuer and audience', async () => {
    const oidc = await freshOidc();
    jwtVerify.mockResolvedValue({ payload: { uid: 'u' } });

    await oidc.authenticate(fakeReq({ authorization: 'Bearer t' }), makeContext(CONFIG));

    expect(createRemoteJWKSet).toHaveBeenCalledWith(
      new URL(CONFIG.jwksUri),
      expect.objectContaining({ [jwksCache]: {} }),
    );
    expect(jwtVerify).toHaveBeenCalledWith('t', { kind: 'jwks' }, {
      issuer: CONFIG.issuer,
      audience: CONFIG.audience,
    });
  });

  it('builds the remote JWKS once and reuses it', async () => {
    const oidc = await freshOidc();
    jwtVerify.mockResolvedValue({ payload: { uid: 'u' } });

    await oidc.authenticate(fakeReq({ authorization: 'Bearer a' }), makeContext(CONFIG));
    await oidc.authenticate(fakeReq({ authorization: 'Bearer b' }), makeContext(CONFIG));

    expect(createRemoteJWKSet).toHaveBeenCalledTimes(1);
  });

  it('rejects when verification fails', async () => {
    const oidc = await freshOidc();
    jwtVerify.mockRejectedValue(Object.assign(new Error('signature verification failed'), { code: 'ERR_JWS_SIGNATURE_VERIFICATION_FAILED' }));

    const principal = await oidc.authenticate(
      fakeReq({ authorization: 'Bearer bad' }),
      makeContext(CONFIG),
    );

    expect(principal).toBeNull();
  });

  it('⚠ RETHROWS when the token could not be checked (JWKS unreachable) — 503, not a refusal', async () => {
    const oidc = await freshOidc();
    jwtVerify.mockRejectedValue(new TypeError('fetch failed'));
    await expect(oidc.authenticate(fakeReq({ authorization: 'Bearer fine' }), makeContext(CONFIG)))
      .rejects.toThrow('fetch failed');
  });

  it('does not log the token itself when verification fails', async () => {
    const oidc = await freshOidc();
    jwtVerify.mockRejectedValue(Object.assign(new Error('expired'), { code: 'ERR_JWT_EXPIRED' }));
    await oidc.authenticate(
      fakeReq({ authorization: 'Bearer super-secret-token' }),
      makeContext(CONFIG),
    );
    expect(logged.join(' ')).not.toContain('super-secret-token');
  });

  it('rejects a verified token whose user claim is missing', async () => {
    const oidc = await freshOidc();
    jwtVerify.mockResolvedValue({ payload: { sub: 'no-uid-here' } });

    const principal = await oidc.authenticate(
      fakeReq({ authorization: 'Bearer t' }),
      makeContext(CONFIG),
    );

    expect(principal).toBeNull();
    expect(logged.join(' ')).toContain('uid');
  });

  it('honours a custom JWT_USER_CLAIM', async () => {
    const oidc = await freshOidc();
    jwtVerify.mockResolvedValue({ payload: { sub: 'subject-1' } });

    const principal = await oidc.authenticate(
      fakeReq({ authorization: 'Bearer t' }),
      makeContext({ ...CONFIG, userClaim: 'sub' }),
    );

    expect(principal?.id).toBe('subject-1');
  });

  it('rejects when the user claim is present but not a string', async () => {
    const oidc = await freshOidc();
    jwtVerify.mockResolvedValue({ payload: { uid: 12345 } });
    const principal = await oidc.authenticate(
      fakeReq({ authorization: 'Bearer t' }),
      makeContext(CONFIG),
    );
    expect(principal).toBeNull();
  });

  it('rejects when JWKS_URI is not configured', async () => {
    const oidc = await freshOidc();
    const principal = await oidc.authenticate(
      fakeReq({ authorization: 'Bearer t' }),
      makeContext({}),
    );
    expect(principal).toBeNull();
    expect(jwtVerify).not.toHaveBeenCalled();
  });
});

describe('the JWKS cache is keyed by URI', () => {
  it('builds one key set per issuer and reuses each', async () => {
    // It used to hold a single slot keyed by the last URI seen, which was fine
    // while every route shared an issuer. Per-route `authConfig` makes two
    // issuers possible, and a single slot would then evict on every request —
    // turning a cached lookup into a fetch against the IdP each time.
    const oidc = await freshOidc();
    jwtVerify.mockResolvedValue({ payload: { uid: 'u' } });

    const a = { ...CONFIG, jwksUri: 'https://a.example.com/jwks.json' };
    const b = { ...CONFIG, jwksUri: 'https://b.example.com/jwks.json' };

    // Alternate between them the way two routes would.
    for (const cfg of [a, b, a, b, a]) {
      await oidc.authenticate(fakeReq({ authorization: 'Bearer t' }), makeContext(cfg));
    }

    expect(createRemoteJWKSet).toHaveBeenCalledTimes(2);
    const uris = createRemoteJWKSet.mock.calls.map((c) => String(c[0]));
    expect(uris).toEqual([a.jwksUri, b.jwksUri]);
  });
});
