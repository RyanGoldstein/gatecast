/**
 * Authenticated routes under the native listener: the SAME requests against a
 * server on the JavaScript listener and the same server on the native one,
 * compared reply for reply — status, body, the headers a client reads, and the
 * principal headers the backend receives.
 *
 * ⚠ The failures are pinned as hard as the successes: a second implementation
 * of an auth decision is only safe if it refuses everything the first refuses.
 * Missing, expired (inside the 60 s leeway `gatecast-server` would allow),
 * not-yet-valid, wrong-audience, wrong-issuer, forged and unsigned tokens; a
 * token where its source is not allowed; signed tokens expired, for another
 * gateway, too long-lived or from another key; mtls without a certificate and
 * with one not allowed; internal from a source not allowed (with an asserted
 * identity); `authPaths`/`publicPaths` at their boundaries; 401 against 503.
 *
 * Each case also proves the route was SERVED in Rust (`served in Rust:` names
 * it), so the comparison is never JavaScript against itself.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { createServer, request as httpRequest, type IncomingMessage, type Server } from 'node:http';
import { request as httpsRequest } from 'node:https';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { SignJWT, exportJWK, generateKeyPair, type JWK } from 'jose';
import { startServer, type StartServerOptions, type StartServerResult } from '../src/server.js';
import { nativeAvailable } from '../src/native.js';

const native = nativeAvailable();

/** What the backend saw, by the request's `x-case`. */
const seen = new Map<string, Record<string, string | undefined>>();
let backend: Server;
let backendUrl: string;
let jwks: Server;
let jwksUrl: string;
let dir: string;

const ISSUER = 'https://idp.example';
const AUDIENCE = 'gateway';
const now = () => Math.floor(Date.now() / 1000);

let rsa: CryptoKey;
let otherRsa: CryptoKey;
let ed: CryptoKey;
let otherEd: CryptoKey;
let edPublic: JWK;

beforeAll(async () => {
  backend = createServer((req, res) => {
    req.resume();
    req.on('end', () => {
      const pick = (name: string) => req.headers[name] as string | undefined;
      seen.set(pick('x-case') ?? '?', { principal: pick('x-user'), claims: pick('x-user-claims'), legacy: pick('proxy-principal-id') });
      res.writeHead(200, { 'content-type': 'text/plain' }).end('backend');
    });
  });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  backendUrl = `http://127.0.0.1:${(backend.address() as AddressInfo).port}`;

  const keys = await generateKeyPair('RS256', { extractable: true });
  rsa = keys.privateKey;
  otherRsa = (await generateKeyPair('RS256')).privateKey;
  const publicJwk = { ...(await exportJWK(keys.publicKey)), kid: 'k1', alg: 'RS256', use: 'sig' };
  jwks = createServer((_req, res) => res.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify({ keys: [publicJwk] })));
  await new Promise<void>((r) => jwks.listen(0, '127.0.0.1', r));
  jwksUrl = `http://127.0.0.1:${(jwks.address() as AddressInfo).port}/jwks`;

  const edKeys = await generateKeyPair('EdDSA', { crv: 'Ed25519', extractable: true });
  ed = edKeys.privateKey;
  otherEd = (await generateKeyPair('EdDSA', { crv: 'Ed25519' })).privateKey;
  edPublic = { ...(await exportJWK(edKeys.publicKey)), kid: 'e1' };

  dir = mkdtempSync(join(tmpdir(), 'gatecast-native-auth-'));
});

afterAll(async () => {
  await new Promise<void>((r) => backend.close(() => r()));
  await new Promise<void>((r) => jwks.close(() => r()));
  rmSync(dir, { recursive: true, force: true });
});

function handlers(name: string, routes: Record<string, string>): string {
  const at = join(dir, name);
  mkdirSync(at, { recursive: true });
  for (const [file, body] of Object.entries(routes)) writeFileSync(join(at, `${file}.js`), `export default ${body};`);
  return at;
}

/** The same options on both listeners; `served` is what the native one says it serves in Rust. */
async function pair(name: string, options: StartServerOptions): Promise<{ js: StartServerResult; native: StartServerResult; served: string }> {
  const js = await startServer({ ...options, port: 0, logPrefix: `${name}-js` });
  const log = vi.spyOn(console, 'log');
  let nat: StartServerResult;
  let line = '';
  try {
    nat = await startServer({ ...options, port: 0, logPrefix: `${name}-native`, listener: { engine: 'native' } });
    line = log.mock.calls.map((c) => String(c[0])).find((l) => l.includes('native listener on tcp/')) ?? '';
  } finally {
    log.mockRestore();
  }
  return { js, native: nat, served: line };
}

const portOf = (s: StartServerResult) => (s.server.address() as AddressInfo).port;

interface Reply { status: number; body: string; challenge?: string; type?: string; backend?: Record<string, string | undefined> }

/** One request; `host` 127.0.0.1 or ::1 (the internal cases differ by source). */
function send(server: StartServerResult, label: string, path: string, headers: Record<string, string> = {}, tls?: { cert?: string; key?: string; ca: string }, host = '127.0.0.1'): Promise<Reply> {
  const id = `${label}:${Math.random().toString(36).slice(2)}`;
  return new Promise((resolve, reject) => {
    const request = tls ? httpsRequest : httpRequest;
    request({
      host, port: portOf(server), path, headers: { ...headers, 'x-case': id }, agent: false,
      ...(tls ? { servername: 'localhost', ca: tls.ca, cert: tls.cert, key: tls.key } : {}),
    }, (res: IncomingMessage) => {
      let body = '';
      res.on('data', (c: Buffer) => { body += c.toString(); });
      res.on('end', () => resolve({
        status: res.statusCode!,
        body,
        challenge: res.headers['www-authenticate'] as string | undefined,
        type: res.headers['content-type'] as string | undefined,
        backend: seen.get(id),
      }));
    }).on('error', reject).end();
  });
}

const oidcToken = (claims: Record<string, unknown> = {}, { key = rsa, kid = 'k1', iat = now(), exp = now() + 300 }: { key?: CryptoKey; kid?: string; iat?: number; exp?: number } = {}) =>
  new SignJWT({ uid: 'alice', ...claims }).setProtectedHeader({ alg: 'RS256', kid }).setIssuer(ISSUER).setAudience(AUDIENCE)
    .setIssuedAt(iat).setExpirationTime(exp).sign(key);

const signedToken = ({ key = ed, aud = 'gw', iat = now(), exp = now() + 60 }: { key?: CryptoKey; aud?: string; iat?: number; exp?: number } = {}) =>
  new SignJWT({}).setProtectedHeader({ alg: 'EdDSA', kid: 'e1' }).setAudience(aud).setIssuedAt(iat).setExpirationTime(exp).sign(key);

const bearer = (token: string) => ({ authorization: `Bearer ${token}` });
/** The `signed` method's own scheme. */
const signedAuth = (token: string) => ({ authorization: `Signed ${token}` });

/** Run `cases` against both servers; return both transcripts. */
async function both(p: { js: StartServerResult; native: StartServerResult }, cases: (s: StartServerResult) => Promise<[string, Reply][]>) {
  return { js: await cases(p.js), native: await cases(p.native) };
}

describe.skipIf(!native)('native listener auth — the same requests on both listeners', () => {
  let main: Awaited<ReturnType<typeof pair>>;

  beforeAll(async () => {
    main = await pair('native-auth', {
      handlersDir: handlers('main', {
        open: `{ name: 'open', shouldHandle: '/open', backend: 'web', auth: false }`,
        oidc: `{ name: 'oidc', shouldHandle: '/oidc', backend: 'web', auth: 'oidc' }`,
        optional: `{ name: 'optional', shouldHandle: '/optional', backend: 'web', auth: { methods: ['oidc'], required: false } }`,
        signed: `{ name: 'signed', shouldHandle: '/signed', backend: 'web', auth: 'signed' }`,
        internal: `{ name: 'internal', shouldHandle: '/internal', backend: 'web', auth: 'internal' }`,
        either: `{ name: 'either', shouldHandle: '/either', backend: 'web', auth: ['internal', 'oidc'] }`,
        deflt: `{ name: 'deflt', shouldHandle: '/default', backend: 'web' }`,
      }),
      builtinPlugins: true,
      backends: { web: backendUrl, default: backendUrl },
      auth: 'oidc',
      authPaths: ['/open/private'],
      publicPaths: ['/default/health'],
      authConfig: {
        oidc: { jwksUri: jwksUrl, issuer: ISSUER, audience: AUDIENCE },
        signed: { keys: [edPublic], audience: 'gw' },
        internal: { cidrs: '127.0.0.1/32' },
      },
      principalHeader: { name: 'X-User', claimsName: 'x-user-claims' },
    });
  }, 20_000);

  afterAll(async () => {
    await main?.js.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    await main?.native.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  });

  it('every route is served in Rust (so this compares two implementations)', () => {
    for (const route of ['open', 'oidc', 'optional', 'signed', 'internal', 'either', 'deflt']) expect(main.served).toContain(route);
  });

  it('⚠ oidc: the same verdict for every token, valid or not', async () => {
    const valid = await oidcToken();
    const cases = [
      ['valid', bearer(valid)],
      ['missing', {}],
      ['garbage', bearer('not.a.jwt')],
      ['expired 30s ago (inside a 60s leeway)', bearer(await oidcToken({}, { iat: now() - 400, exp: now() - 30 }))],
      ['not yet valid', bearer(await oidcToken({ nbf: now() + 30 }))],
      ['wrong audience', bearer(await new SignJWT({ uid: 'alice' }).setProtectedHeader({ alg: 'RS256', kid: 'k1' }).setIssuer(ISSUER).setAudience('elsewhere').setExpirationTime(now() + 300).sign(rsa))],
      ['wrong issuer', bearer(await new SignJWT({ uid: 'alice' }).setProtectedHeader({ alg: 'RS256', kid: 'k1' }).setIssuer('https://evil.example').setAudience(AUDIENCE).setExpirationTime(now() + 300).sign(rsa))],
      ['forged (another key, same kid)', bearer(await oidcToken({}, { key: otherRsa }))],
      ['unknown kid', bearer(await oidcToken({}, { kid: 'nope' }))],
      ['unsigned (alg none)', bearer(`${Buffer.from('{"alg":"none","kid":"k1"}').toString('base64url')}.${valid.split('.')[1]}.`)],
      ['no user claim', bearer(await oidcToken({ uid: undefined }))],
      ['in the query (not an allowed source)', {}, `?access_token=${valid}`],
      ['in a cookie', { cookie: `access_token=${valid}` }],
      ['spoofed principal header alone', { 'x-user': 'admin' }],
    ] as const;
    const run = async (s: StartServerResult): Promise<[string, Reply][]> => {
      const out: [string, Reply][] = [];
      for (const [label, headers, query] of cases) out.push([label, await send(s, label, `/oidc/x${query ?? ''}`, { ...headers })]);
      return out;
    };
    const { js, native: nat } = await both(main, run);
    expect(nat).toEqual(js);
    expect(js[0][1]).toMatchObject({ status: 200, backend: { principal: 'alice', legacy: undefined } });
    for (const [label, reply] of js.slice(1)) {
      if (label === 'in a cookie') expect(reply.status, label).toBe(200);
      else expect(reply.status, label).toBe(401);
    }
  });

  it('optional: anonymous admitted, a valid credential identified, a bad one admitted anonymously', async () => {
    // One token for both listeners: its `iat` reaches the backend's claims.
    const valid = bearer(await oidcToken());
    const run = async (s: StartServerResult): Promise<[string, Reply][]> => [
      ['none', await send(s, 'none', '/optional/x')],
      ['valid', await send(s, 'valid', '/optional/x', valid)],
      ['forged', await send(s, 'forged', '/optional/x', bearer(await oidcToken({}, { key: otherRsa })))],
      ['spoofed', await send(s, 'spoofed', '/optional/x', { 'x-user': 'admin', 'x-user-claims': '{"admin":true}' })],
    ];
    const { js, native: nat } = await both(main, run);
    expect(nat).toEqual(js);
    expect(js[1][1].backend?.principal).toBe('alice');
    expect(js[3][1].backend).toEqual({ principal: undefined, claims: undefined, legacy: undefined });
  });

  it('⚠ signed: valid, expired, another gateway, too long-lived, another key', async () => {
    const valid = signedAuth(await signedToken());
    const run = async (s: StartServerResult): Promise<[string, Reply][]> => [
      ['valid', await send(s, 'valid', '/signed/x', valid)],
      ['missing', await send(s, 'missing', '/signed/x')],
      ['expired', await send(s, 'expired', '/signed/x', signedAuth(await signedToken({ iat: now() - 400, exp: now() - 100 })))],
      ['another gateway', await send(s, 'aud', '/signed/x', signedAuth(await signedToken({ aud: 'other' })))],
      ['too long-lived', await send(s, 'long', '/signed/x', signedAuth(await signedToken({ exp: now() + 3600 })))],
      ['another key', await send(s, 'key', '/signed/x', signedAuth(await signedToken({ key: otherEd })))],
      ['an oidc token', await send(s, 'oidc', '/signed/x', bearer(await oidcToken()))],
    ];
    const { js, native: nat } = await both(main, run);
    expect(nat).toEqual(js);
    expect(js.map(([, r]) => r.status)).toEqual([200, 401, 401, 401, 401, 401, 401]);
  });

  it('⚠ internal: by source only — an asserted identity from outside is refused', async () => {
    const token = bearer(await oidcToken());
    const run = async (s: StartServerResult): Promise<[string, Reply][]> => [
      ['inside', await send(s, 'inside', '/internal/x')],
      ['inside, acting for bob', await send(s, 'bob', '/internal/x', { 'x-internal-principal': 'bob' })],
      ['outside (::1)', await send(s, 'outside', '/internal/x', {}, undefined, '::1')],
      ['outside, asserting bob', await send(s, 'outside-bob', '/internal/x', { 'x-internal-principal': 'bob' }, undefined, '::1')],
      ['either: outside with a token', await send(s, 'either-token', '/either/x', token, undefined, '::1')],
      ['either: inside without one', await send(s, 'either-inside', '/either/x')],
      ['either: outside without one', await send(s, 'either-none', '/either/x', {}, undefined, '::1')],
    ];
    const { js, native: nat } = await both(main, run);
    // The claims carry the remote address and surface, the same on both.
    expect(nat).toEqual(js);
    expect(js.map(([, r]) => r.status)).toEqual([200, 200, 401, 401, 200, 200, 401]);
    expect(js[1][1].backend?.principal).toBe('bob');
  });

  it('⚠ the default method, authPaths and publicPaths, at their boundaries', async () => {
    const token = bearer(await oidcToken());
    const paths = ['/open/x', '/open/private', '/open/private/x', '/open/private.json', '/open/privateer',
      '/default/x', '/default/health', '/default/health/x', '/default/healthz'];
    const run = async (s: StartServerResult): Promise<[string, Reply][]> => {
      const out: [string, Reply][] = [];
      for (const path of paths) {
        out.push([`${path} anonymous`, await send(s, path, path)]);
        out.push([`${path} with a token`, await send(s, path, path, token)]);
      }
      return out;
    };
    const { js, native: nat } = await both(main, run);
    if (process.env.PARITY_DUMP) for (const [i, [label, reply]] of js.entries()) console.error(label, reply.status, nat[i][1].status, reply.backend?.principal, nat[i][1].backend?.principal);
    expect(nat).toEqual(js);
    const anonymous = Object.fromEntries(js.filter(([l]) => l.endsWith('anonymous')).map(([l, r]) => [l.split(' ')[0], r.status]));
    expect(anonymous).toEqual({
      '/open/x': 200, '/open/private': 401, '/open/private/x': 401, '/open/private.json': 401, '/open/privateer': 200,
      '/default/x': 401, '/default/health': 200, '/default/health/x': 200, '/default/healthz': 401,
    });
  });

  it('⚠ the renamed principal headers are stripped on an unauthenticated route', async () => {
    const run = async (s: StartServerResult): Promise<[string, Reply][]> => [
      ['spoofed', await send(s, 'spoof', '/open/x', { 'x-user': 'admin', 'x-user-claims': '{"admin":true}', 'proxy-principal-id': 'root' })],
    ];
    const { js, native: nat } = await both(main, run);
    expect(nat).toEqual(js);
    // Only the configured names are the proxy's: the default one is not stripped by either.
    expect(js[0][1].backend).toEqual({ principal: undefined, claims: undefined, legacy: 'root' });
  });
});

describe.skipIf(!native)('native listener auth — 401 against 503', () => {
  let unreachable: Awaited<ReturnType<typeof pair>>;

  beforeAll(async () => {
    unreachable = await pair('native-auth-503', {
      handlersDir: handlers('unreachable', { oidc: `{ name: 'oidc', shouldHandle: '/oidc', backend: 'web', auth: 'oidc' }` }),
      backends: { web: backendUrl },
      // Nothing listens on port 9: the keys cannot be fetched.
      authConfig: { oidc: { jwksUri: 'http://127.0.0.1:9/jwks', issuer: ISSUER, audience: AUDIENCE } },
    });
  }, 20_000);

  afterAll(async () => {
    await unreachable?.js.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    await unreachable?.native.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  });

  it('⚠ no credential is 401; a credential that cannot be checked is 503, never 200 or 401', async () => {
    expect(unreachable.served).toContain('oidc');
    const token = bearer(await oidcToken());
    const run = async (s: StartServerResult): Promise<[string, Reply][]> => [
      ['missing', await send(s, 'missing', '/oidc/x')],
      ['uncheckable', await send(s, 'uncheckable', '/oidc/x', token)],
    ];
    const { js, native: nat } = await both(unreachable, run);
    expect(nat).toEqual(js);
    expect(js.map(([, r]) => r.status)).toEqual([401, 503]);
  });
});

describe.skipIf(!native)('native listener auth — mtls', () => {
  let tlsPair: Awaited<ReturnType<typeof pair>>;
  let certs: string;
  const read = (name: string) => readFileSync(join(certs, name), 'utf8');

  beforeAll(async () => {
    certs = join(dir, 'certs');
    mkdirSync(certs, { recursive: true });
    const run = (args: string[]) => execFileSync('openssl', args, { cwd: certs, stdio: 'ignore' });
    run(['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', 'ca.key', '-out', 'ca.pem', '-days', '1', '-subj', '/CN=auth-ca', '-addext', 'basicConstraints=critical,CA:TRUE']);
    for (const who of ['alice', 'mallory']) {
      run(['req', '-newkey', 'rsa:2048', '-nodes', '-keyout', `${who}.key`, '-out', `${who}.csr`, '-subj', `/CN=${who}`]);
      run(['x509', '-req', '-in', `${who}.csr`, '-CA', 'ca.pem', '-CAkey', 'ca.key', '-CAcreateserial', '-out', `${who}.pem`, '-days', '1']);
    }
    run(['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', 'server.key', '-out', 'server.pem', '-days', '1', '-subj', '/CN=localhost', '-addext', 'subjectAltName=DNS:localhost']);
    tlsPair = await pair('native-auth-mtls', {
      handlersDir: handlers('mtls', { secure: `{ name: 'secure', shouldHandle: '/secure', backend: 'web', auth: 'mtls' }` }),
      backends: { web: backendUrl },
      authConfig: { mtls: { allowedSubjects: ['alice'] } },
      principalHeader: { name: 'x-user' },
      tls: { cert: read('server.pem'), key: read('server.key'), clientCa: read('ca.pem'), clientCert: 'optional' },
    });
  }, 30_000);

  afterAll(async () => {
    await tlsPair?.js.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    await tlsPair?.native.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  });

  it('⚠ a certificate allowed, none, one not allowed, a forwarded one on an untrusted surface', async () => {
    expect(tlsPair.served).toContain('secure');
    const ca = read('server.pem');
    const run = async (s: StartServerResult): Promise<[string, Reply][]> => [
      ['alice', await send(s, 'alice', '/secure/x', {}, { ca, cert: read('alice.pem'), key: read('alice.key') })],
      ['no certificate', await send(s, 'none', '/secure/x', {}, { ca })],
      ['not allowed', await send(s, 'mallory', '/secure/x', {}, { ca, cert: read('mallory.pem'), key: read('mallory.key') })],
      ['a header naming alice', await send(s, 'header', '/secure/x', { 'x-amzn-mtls-clientcert': read('alice.pem').replace(/\n/g, '') }, { ca })],
      ['spoofed principal', await send(s, 'spoof', '/secure/x', { 'x-user': 'alice' }, { ca })],
    ];
    const { js, native: nat } = await both(tlsPair, run);
    expect(nat).toEqual(js);
    expect(js.map(([, r]) => r.status)).toEqual([200, 401, 401, 401, 401]);
    expect(js[0][1].backend?.principal).toBe('alice');
  });
});
