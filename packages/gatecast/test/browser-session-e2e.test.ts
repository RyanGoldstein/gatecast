/**
 * The browser session helper against a real gateway (docs/SESSION.md): mint on
 * the site, hand over to the apm host, and the cookie then identifies the
 * caller on that host's `signed` route; `signOut` clears it. The fetch here
 * plays the browser: it sends each request to the gateway with the URL's host
 * as `Host`, adds the page's `Origin` on cross-origin requests, and keeps
 * cookies per host — as `credentials: 'include'` does.
 *
 * Then `diagnose` on the same setup: every check passes, and a host that
 * refuses this page's origin is named.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createServer, request as httpRequest, type Server } from 'node:http';
import { generateKeyPairSync } from 'node:crypto';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { startServer, type StartServerResult } from '../src/server.js';
import { localEd25519Signer } from '../src/session.js';
import { createSession } from '../src/browser/session.js';
import { diagnose } from '../src/browser/diagnose.js';

const COOKIE = '__Host-gatecast-session';
const PAGE = 'https://site.test';
const key = generateKeyPairSync('ed25519');
const spki = key.publicKey.export({ format: 'der', type: 'spki' }).toString('base64');
const jwk = key.publicKey.export({ format: 'jwk' });

let backend: Server;
let dir: string;
let gateway: StartServerResult;
const principals: (string | undefined)[] = [];

beforeAll(async () => {
  backend = createServer((req, res) => {
    principals.push(req.headers['proxy-principal-id'] as string | undefined);
    req.resume();
    res.end('ok');
  });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  dir = mkdtempSync(join(tmpdir(), 'gatecast-browser-session-'));
  writeFileSync(join(dir, 'apm.js'), `export default { name: 'apm', shouldHandle: { host: 'apm.test' }, backend: 'web', auth: 'signed' };`);
  gateway = await startServer({
    port: 0,
    logPrefix: 'browser-session-e2e',
    handlersDir: dir,
    backends: { web: `http://127.0.0.1:${(backend.address() as AddressInfo).port}` },
    authConfig: {
      internal: { cidrs: '127.0.0.1/32' },
      signed: { keys: [jwk], audience: 'apm', userClaim: 'uid', cookieName: COOKIE, maxLifetimeSec: 900 },
    },
    session: {
      mint: { hosts: ['site.test'], auth: 'internal', audience: 'apm', keyId: 'k1', sign: localEd25519Signer(key.privateKey.export({ format: 'pem', type: 'pkcs8' }) as string) },
      accept: { hosts: ['apm.test', 'other.test'], audience: 'apm', keys: [spki], origins: [PAGE] },
    },
  });
});

afterAll(async () => {
  await gateway.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  await new Promise<void>((r) => backend.close(() => r()));
  rmSync(dir, { recursive: true, force: true });
});

/** A browser's fetch, for a page on `PAGE`: cookies per host, Origin when cross-origin. */
function browserFetch(page: string = PAGE) {
  const jar = new Map<string, Map<string, string>>();
  const fn = (async (input: RequestInfo | URL, init: RequestInit = {}) => {
    const url = new URL(String(input));
    const headers: Record<string, string> = { host: url.host, ...(init.headers as Record<string, string> | undefined) };
    if (url.origin !== page) headers.origin = page;
    const cookies = jar.get(url.host);
    if (init.credentials !== 'omit' && cookies?.size) headers.cookie = [...cookies].map(([k, v]) => `${k}=${v}`).join('; ');
    const port = (gateway.server.address() as AddressInfo).port;
    return new Promise<Response>((resolve, reject) => {
      const req = httpRequest({ host: '127.0.0.1', port, method: init.method ?? 'GET', path: url.pathname + url.search, headers }, (res) => {
        const chunks: Buffer[] = [];
        res.on('data', (c: Buffer) => chunks.push(c));
        res.on('end', () => {
          for (const line of ([] as string[]).concat(res.headers['set-cookie'] ?? [])) {
            const [pair, ...attrs] = line.split(';');
            const [name, value] = pair.split('=');
            const host = jar.get(url.host) ?? new Map<string, string>();
            jar.set(url.host, host);
            if (attrs.some((a) => /^\s*max-age=0\s*$/i.test(a)) || value === '') host.delete(name.trim());
            else host.set(name.trim(), value);
          }
          const status = res.statusCode!;
          const body = status === 204 || status === 304 ? null : Buffer.concat(chunks);
          const h = new Headers();
          for (const [k, v] of Object.entries(res.headers)) if (typeof v === 'string') h.set(k, v);
          resolve(new Response(body, { status, headers: h }));
        });
      });
      req.on('error', reject);
      if (typeof init.body === 'string') req.write(init.body);
      req.end();
    });
  }) as typeof fetch;
  return { fn, jar };
}

describe('session against a real gateway', () => {
  it('⚠ mint, hand over, the cookie identifies the caller on the apm route; sign-out clears it', async () => {
    const browser = browserFetch();
    const session = createSession({ autoStart: false, mintUrl: `${PAGE}/_/session`, hosts: ['https://apm.test'], fetch: browser.fn });
    try {
      const state = await session.ready();
      expect(state.status).toBe('active');
      expect(state.hosts['https://apm.test']).toEqual({ ok: true, status: 204 });
      expect(state.expiresAt).toBeGreaterThan(Date.now());
      expect(browser.jar.get('apm.test')?.has(COOKIE)).toBe(true);

      principals.length = 0;
      const res = await session.fetch('https://apm.test/intake');
      expect(res.status).toBe(200);
      expect(principals[0]).toBeDefined();

      await session.signOut();
      expect(browser.jar.get('apm.test')?.has(COOKIE)).toBe(false);
      expect((await browser.fn('https://apm.test/intake', { credentials: 'include' })).status).toBe(401);
    } finally {
      session.close();
    }
  });

  it('⚠ a page whose origin may not hand over: the host is named, 403', async () => {
    const browser = browserFetch('https://evil.test');
    const session = createSession({ autoStart: false, mintUrl: `${PAGE}/_/session`, hosts: ['https://apm.test'], fetch: browser.fn });
    try {
      await expect(session.ready()).rejects.toMatchObject({ step: 'https://apm.test', status: 403 });
    } finally {
      session.close();
    }
  });
});

describe('diagnose against a real gateway', () => {
  it('all good: reach, mint, accept on each host', async () => {
    const browser = browserFetch();
    const report = await diagnose({
      hosts: ['https://apm.test', 'https://other.test'], session: true, mintUrl: `${PAGE}/_/session`, log: false, fetch: browser.fn,
      client: { isConnected: true, connectionId: 'c1' },
    });
    expect(report.ok).toBe(true);
    expect(report.checks.map((c) => [c.check, c.target, c.ok]).sort()).toEqual([
      ['messaging', 'connection', true],
      ['reach', 'https://apm.test', true],
      ['reach', 'https://other.test', true],
      ['session.accept', 'https://apm.test', true],
      ['session.accept', 'https://other.test', true],
      ['session.mint', 'mint', true],
    ]);
  });

  it('names the host that refuses this page', async () => {
    const browser = browserFetch('https://evil.test');
    const session = createSession({ autoStart: false, mintUrl: `${PAGE}/_/session`, hosts: ['https://apm.test'], fetch: browser.fn });
    try {
      const report = await diagnose({ hosts: ['https://apm.test'], session, log: false, fetch: browser.fn });
      expect(report.ok).toBe(false);
      expect(report.checks.find((c) => c.check === 'session.mint')).toMatchObject({ ok: true });
      expect(report.checks.find((c) => c.check === 'session.accept')).toMatchObject({ target: 'https://apm.test', ok: false, detail: expect.stringMatching(/^403/) });
    } finally {
      session.close();
    }
  });
});
