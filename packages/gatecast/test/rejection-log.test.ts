/**
 * The rejection line (`docs/REJECTIONS.md`): one warning per request the
 * gateway refuses itself, naming why. The line and the reason each verifier
 * gives are held to `fixtures/rejection-log.json`, which Rust
 * (`crates/gatecast-core/tests/rejection_log.rs`) is held to as well; the
 * server cases prove the line is written, once, and never carries the
 * credential or the query.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createServer, type Server } from 'node:http';
import { mkdtemp, writeFile, mkdir, rm } from 'node:fs/promises';
import { readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createLocalJWKSet, exportJWK, generateKeyPair, jwtVerify, SignJWT } from 'jose';
import { WebSocket } from 'ws';
import {
  REJECTION_REASONS,
  joseRefusal,
  preferRefusal,
  rejectionLine,
  type Refusal,
  type Rejection,
} from '../src/rejection-log.js';
import { verifySignedAny } from '../src/auth/plugins/signed.js';
import { setLogger } from '../src/log.js';
import { startServer, type StartServerResult } from '../src/server.js';
import { rustSource, rustSourcesPresent } from './support/rust-sources.js';

type Expected = null | string | { reason: string; expiredSecondsAgo: number } | { typescript: string; rust: string };

const fixture = JSON.parse(readFileSync(new URL('./fixtures/rejection-log.json', import.meta.url), 'utf8')) as {
  reasons: string[];
  lines: { rejection: Rejection; line: string }[];
  prefer: { current: Refusal | null; next: Refusal; expect: Refusal }[];
  oidcPolicies: Record<string, { issuer?: string; audience?: string }>;
  oidc: Record<string, Record<string, Expected>>;
  signed: Record<string, Expected>;
};

const asExpected = (r: Refusal | undefined): Expected =>
  r === undefined ? null : r.expiredSecondsAgo === undefined ? r.reason : { reason: r.reason, expiredSecondsAgo: r.expiredSecondsAgo };

describe('the rejection line (fixtures/rejection-log.json)', () => {
  it('lists every reason code, in order', () => {
    expect([...REJECTION_REASONS]).toEqual(fixture.reasons);
  });

  it('writes each line byte for byte, never the query', () => {
    for (const { rejection, line } of fixture.lines) {
      expect(rejectionLine(rejection)).toBe(line);
      expect(line).not.toContain('?');
    }
  });

  it('names the refusal that says the most when several methods refuse', () => {
    for (const c of fixture.prefer) {
      expect(preferRefusal(c.current ?? undefined, c.next)).toEqual(c.expect);
    }
  });
});

describe.runIf(rustSourcesPresent)('the reason each verifier gives (jose)', () => {
  const O = JSON.parse(readFileSync(rustSource('crates/gatecast-core/tests/fixtures/oidc.json'), 'utf8')) as {
    now: number; rs256Jwk: object; es256Jwk: object; tokens: Record<string, string>;
  };
  const S = JSON.parse(readFileSync(rustSource('crates/gatecast-core/tests/fixtures/signed.json'), 'utf8')) as {
    now: number; policy: { audience: string; maxLifetimeSec: number; leewaySec: number }; jwks: { keys: object[] }; tokens: Record<string, string>;
  };

  it('oidc: the code for every fixture token under every policy', async () => {
    const keys = createLocalJWKSet({ keys: [O.rs256Jwk, O.es256Jwk] } as Parameters<typeof createLocalJWKSet>[0]);
    for (const [label, policy] of Object.entries(fixture.oidcPolicies)) {
      for (const [name, token] of Object.entries(O.tokens)) {
        let got: Expected;
        try {
          const { payload } = await jwtVerify(token, keys, { ...policy, currentDate: new Date(O.now * 1000), clockTolerance: 60 });
          got = typeof payload.uid === 'string' && payload.uid.length > 0 ? null : 'claim_missing';
        } catch (err) {
          got = asExpected(joseRefusal(err, O.now));
        }
        const expected = fixture.oidc[label]![name];
        // A recorded difference names each runtime's reason.
        const mine = expected !== null && typeof expected === 'object' && 'typescript' in expected ? expected.typescript : expected;
        expect(got, `${label}/${name}`).toEqual(mine);
      }
    }
  });

  it('signed: the code for every fixture token', async () => {
    for (const [name, token] of Object.entries(S.tokens)) {
      const verdict = await verifySignedAny(token, S.jwks.keys as Record<string, unknown>[], S.policy, S.now);
      expect(verdict.ok ? null : asExpected(verdict.refusal), name).toEqual(fixture.signed[name]);
    }
  });
});

// ── Through the server ─────────────────────────────────────────────────────

let backend: Server;
let jwksServer: Server;
let proxy: StartServerResult;
let port: number;
let root: string;
let privateKey: CryptoKey;
const lines: { level: string; text: string }[] = [];

const capture = (level: string) => (message: string, ...rest: unknown[]) => {
  lines.push({ level, text: [message, ...rest.map(String)].join(' ') });
};

beforeAll(async () => {
  const pair = await generateKeyPair('RS256');
  privateKey = pair.privateKey as CryptoKey;
  const jwk = { ...(await exportJWK(pair.publicKey)), kid: 'k1', alg: 'RS256', use: 'sig' };
  jwksServer = createServer((_req, res) => {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ keys: [jwk] }));
  });
  await new Promise<void>((r) => jwksServer.listen(0, '127.0.0.1', r));
  const jwksPort = (jwksServer.address() as { port: number }).port;

  backend = createServer((_req, res) => res.end('ok'));
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  const backendPort = (backend.address() as { port: number }).port;

  root = await mkdtemp(join(tmpdir(), 'rejection-log-'));
  const handlersDir = join(root, 'handlers');
  await mkdir(handlersDir, { recursive: true });
  await writeFile(join(handlersDir, 'telemetry.js'),
    `export default { name: 'telemetry', shouldHandle: '/v1/', backend: 'api', auth: 'oidc', messaging: true };`);
  await writeFile(join(handlersDir, 'held.js'),
    `export default { name: 'held', shouldHandle: '/held/', backend: 'api', auth: 'oidc', onAuthorize: () => false };`);

  proxy = await startServer({
    port: 0,
    logger: { info: capture('info'), warn: capture('warn'), error: capture('error') },
    logPrefix: 'rejection-test',
    logPolicySummary: false,
    handlersDir,
    backends: { api: `http://127.0.0.1:${backendPort}` },
    authConfig: { oidc: { jwksUri: `http://127.0.0.1:${jwksPort}/jwks`, tokenSources: ['bearer', 'cookie', 'query'] } },
  });
  port = (proxy.server.address() as { port: number }).port;
});

afterAll(async () => {
  setLogger(undefined);
  await new Promise<void>((r) => proxy.server.close(() => r()));
  await new Promise<void>((r) => backend.close(() => r()));
  await new Promise<void>((r) => jwksServer.close(() => r()));
  await rm(root, { recursive: true, force: true });
});

const mint = (claims: Record<string, unknown>, expSecondsFromNow: number) =>
  new SignJWT(claims)
    .setProtectedHeader({ alg: 'RS256', kid: 'k1' })
    .setIssuedAt(Math.floor(Date.now() / 1000) - 7200)
    .setExpirationTime(Math.floor(Date.now() / 1000) + expSecondsFromNow)
    .sign(privateKey);

/** The rejection lines logged since `from`. */
const rejections = (from: number) => lines.slice(from).filter((l) => l.text.startsWith('rejection-test: rejected '));

describe('a refused request is logged once, with its reason', () => {
  it('⚠ an expired token: token_expired, how long ago, and nothing of the token, cookie or query', async () => {
    const token = await mint({ uid: 'user-secret-id', email: 'someone@example.test' }, -1800);
    const from = lines.length;
    const res = await fetch(`http://127.0.0.1:${port}/v1/traces?access_token=${token}&session=query-secret`, {
      method: 'POST',
      headers: { authorization: `Bearer ${token}`, cookie: `access_token=${token}; other=cookie-secret` },
      body: '{}',
    });
    await res.text();
    expect(res.status).toBe(401);

    const logged = rejections(from);
    expect(logged).toHaveLength(1);
    expect(logged[0]!.level).toBe('warn');
    expect(logged[0]!.text).toMatch(
      /^rejection-test: rejected 401 reason=token_expired kind=http method=POST path=\/v1\/traces route=telemetry expiredSecondsAgo=(18\d\d)$/,
    );
    const seconds = Number(/expiredSecondsAgo=(\d+)/.exec(logged[0]!.text)![1]);
    expect(seconds).toBeGreaterThanOrEqual(1800);
    expect(seconds).toBeLessThan(1860);

    // Nothing logged for this request — the rejection line or any other —
    // carries the credential, a cookie, the query, or a claim value.
    for (const { text } of lines.slice(from)) {
      for (const secret of [token, token.split('.')[1]!, token.split('.')[2]!, 'cookie-secret', 'query-secret', 'access_token=', 'user-secret-id', 'someone@example.test', 'Bearer']) {
        expect(text, text).not.toContain(secret);
      }
    }
  });

  it('no credential: token_missing', async () => {
    const from = lines.length;
    const res = await fetch(`http://127.0.0.1:${port}/v1/metrics`, { method: 'POST', body: '{}' });
    await res.text();
    expect(res.status).toBe(401);
    expect(rejections(from).map((l) => l.text)).toEqual([
      'rejection-test: rejected 401 reason=token_missing kind=http method=POST path=/v1/metrics route=telemetry',
    ]);
  });

  it("the route's onAuthorize says no: authorize_denied, 403", async () => {
    const token = await mint({ uid: 'u' }, 600);
    const from = lines.length;
    const res = await fetch(`http://127.0.0.1:${port}/held/x`, { headers: { authorization: `Bearer ${token}` } });
    await res.text();
    expect(res.status).toBe(403);
    expect(rejections(from).map((l) => l.text)).toEqual([
      'rejection-test: rejected 403 reason=authorize_denied kind=http method=GET path=/held/x route=held',
    ]);
  });

  it('a WebSocket upgrade with a token signed by another key: bad_signature, kind=ws', async () => {
    const stranger = await generateKeyPair('RS256');
    const forged = await new SignJWT({ uid: 'u' })
      .setProtectedHeader({ alg: 'RS256', kid: 'k1' })
      .setExpirationTime('10m')
      .sign(stranger.privateKey);
    const from = lines.length;
    const status = await new Promise<number>((resolve) => {
      const ws = new WebSocket(`ws://127.0.0.1:${port}/v1/live`, { headers: { authorization: `Bearer ${forged}` } });
      ws.on('unexpected-response', (_req, res) => resolve(res.statusCode ?? 0));
      ws.on('open', () => { ws.close(); resolve(101); });
      ws.on('error', () => resolve(-1));
    });
    expect(status).toBe(403);
    expect(rejections(from).map((l) => l.text)).toEqual([
      'rejection-test: rejected 403 reason=bad_signature kind=ws method=GET path=/v1/live route=telemetry',
    ]);
    for (const { text } of lines.slice(from)) expect(text).not.toContain(forged);
  });

  it('an accepted request logs no rejection', async () => {
    const token = await mint({ uid: 'u' }, 600);
    const from = lines.length;
    const res = await fetch(`http://127.0.0.1:${port}/v1/traces`, { method: 'POST', headers: { authorization: `Bearer ${token}` }, body: '{}' });
    await res.text();
    expect(res.status).toBe(200);
    expect(rejections(from)).toEqual([]);
  });
});
