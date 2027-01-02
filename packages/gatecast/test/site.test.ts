/**
 * The site and the route presets (docs/SESSION.md, "Presets"), held to
 * `fixtures/site.json` — the file the Rust twin (`gatecast_core::site`,
 * crates/gatecast-core/tests/site.rs) reads too. The fixture's routes are
 * gatecast-server's JSON (`host` / `path` / `match`); here they are mapped to
 * a handler's `shouldHandle` and back.
 *
 * Then a server with the presets: one session shared by a minting route and
 * a browser route; the mint route serving only `<prefix>/session`; a mount.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createServer, request as httpRequest, type Server } from 'node:http';
import { generateKeyPairSync } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { browserCorsOrigins, checkMount, expandRoutePresets, hostPattern, siteOrigins } from '../src/site.js';
import { startServer, type StartServerResult } from '../src/server.js';
import type { RouteHandler, RouteMatch } from '../src/hooks.js';

// eslint-disable-next-line @typescript-eslint/no-explicit-any
const fixture = JSON.parse(readFileSync(new URL('./fixtures/site.json', import.meta.url), 'utf8')) as any;

/** gatecast-server's route JSON → a handler. */
function toHandler(route: Record<string, unknown>): RouteHandler {
  const { host, path, match, ...rest } = route;
  const shouldHandle = match !== undefined
    ? (match as Record<string, unknown>[]).map((m) => ({ ...(m.host !== undefined ? { host: m.host } : {}), ...(m.path !== undefined ? { path: m.path } : {}), ...(m.stripPrefix !== undefined ? { stripPrefix: m.stripPrefix } : {}) }))
    : host !== undefined ? { host } : path;
  return { ...rest, ...(shouldHandle !== undefined ? { shouldHandle } : {}) } as unknown as RouteHandler;
}

/** A handler → gatecast-server's route JSON. */
function toJson(handler: RouteHandler): Record<string, unknown> {
  const { shouldHandle, ...rest } = handler as unknown as Record<string, unknown>;
  if (Array.isArray(shouldHandle)) return { ...rest, match: (shouldHandle as RouteMatch[]).map((m) => ({ ...m })) };
  if (typeof shouldHandle === 'string') return { ...rest, path: shouldHandle };
  return { ...rest, host: (shouldHandle as { host: unknown }).host };
}

describe('the site (fixtures/site.json)', () => {
  it('origins are checked strictly', () => {
    for (const ok of fixture.siteOrigins.ok) expect(siteOrigins(ok.origins).hostnames).toEqual(ok.hostnames);
    for (const bad of fixture.siteOrigins.bad) expect(() => siteOrigins([bad]), bad).toThrow(/not an https origin/);
    expect(() => siteOrigins([])).toThrow(/no origins/);
  });

  it('mount paths', () => {
    for (const ok of fixture.checkMount.ok) expect(() => checkMount(ok)).not.toThrow();
    for (const bad of fixture.checkMount.bad) expect(() => checkMount(bad), bad).toThrow(/must be a path/);
  });

  it('hostPattern matches exactly these hosts, a port allowed', () => {
    const re = hostPattern(['app.example.com', 'www.example.com']);
    for (const ok of ['app.example.com', 'APP.example.com', 'www.example.com:8443']) expect(re.test(ok), ok).toBe(true);
    for (const bad of ['evil.app.example.com', 'app.example.com.evil.com', 'appXexample.com', 'app.example.com:']) expect(re.test(bad), bad).toBe(false);
  });

  it('CORS origins: the site\'s hostnames, then the extra ones', () => {
    expect(browserCorsOrigins(siteOrigins(fixture.context.site), ['b.com', 'app.example.com'])).toEqual(['app.example.com', 'www.example.com', 'b.com']);
  });
});

describe('route presets (fixtures/site.json)', () => {
  const site = siteOrigins(fixture.context.site);
  const context = (c: { signed: boolean; oidc: boolean }) => ({ site, session: fixture.context.session, signed: c.signed, oidc: c.oidc });
  for (const c of fixture.expand) {
    it(c.name, () => {
      expect(toJson(expandRoutePresets(toHandler(c.route), context(c)))).toEqual(c.expect);
    });
  }
  for (const c of fixture.refused) {
    it(`refused: ${c.name}`, () => {
      expect(() => expandRoutePresets(toHandler(c.route), context(c))).toThrow(c.error);
    });
  }
  it('refused: a preset without a site', () => {
    expect(() => expandRoutePresets(toHandler(fixture.noSite.route), { session: fixture.context.session, signed: true, oidc: true })).toThrow(fixture.noSite.error);
  });
});

describe('a server with the presets', () => {
  const key = generateKeyPairSync('ed25519');
  const pem = key.privateKey.export({ format: 'pem', type: 'pkcs8' }) as string;
  const spki = key.publicKey.export({ format: 'der', type: 'spki' }).toString('base64');
  let backend: Server;
  let dir: string;
  let server: StartServerResult;
  const seen: { url: string; host: string }[] = [];

  beforeAll(async () => {
    backend = createServer((req, res) => {
      seen.push({ url: req.url!, host: String(req.headers.host) });
      req.resume();
      req.on('end', () => res.end('ok'));
    });
    await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
    dir = mkdtempSync(join(tmpdir(), 'gatecast-site-'));
    const routes = join(dir, 'routes');
    mkdirSync(routes);
    // Last: it claims every other path on the site's hosts (404), so routes mounted there come first.
    writeFileSync(join(routes, 'z-mint.js'), `export default { name: 'mint', sessionMint: true };`);
    writeFileSync(join(routes, 'b-apm.js'), `export default { name: 'apm', shouldHandle: { host: 'apm.test' }, backend: 'web', browser: true, mount: '/_/apm' };`);
    server = await startServer({
      port: 0, handlersDir: routes, logPrefix: 'site-presets',
      backends: { web: `http://127.0.0.1:${(backend.address() as AddressInfo).port}` },
      authConfig: { internal: { cidrs: '127.0.0.1/32' } },
      site: { origins: ['https://app.test'] },
      session: {
        mint: { auth: 'internal', audience: 'apm', sign: (await import('../src/session.js')).localEd25519Signer(pem) },
        accept: { audience: 'apm', keys: [spki] },
      },
    });
  });

  afterAll(async () => {
    await server?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    await new Promise<void>((r) => backend.close(() => r()));
    rmSync(dir, { recursive: true, force: true });
  });

  const send = (method: string, host: string, path: string, headers: Record<string, string> = {}, body?: string) => new Promise<{ status: number; headers: Record<string, string | string[] | undefined>; body: string }>((resolve, reject) => {
    const req = httpRequest({ host: '127.0.0.1', port: (server.server.address() as AddressInfo).port, method, path, agent: false, headers: { host, ...headers } }, (res) => {
      let text = '';
      res.on('data', (c: Buffer) => { text += c.toString(); });
      res.on('end', () => resolve({ status: res.statusCode!, headers: res.headers, body: text }));
    });
    req.on('error', reject);
    req.end(body);
  });

  it('the mint route mints on the site\'s host; anything else there is 404 and never forwarded', async () => {
    const minted = await send('POST', 'app.test', '/_/session', { origin: 'https://app.test' });
    expect(minted.status).toBe(200);
    expect(JSON.parse(minted.body).token).toMatch(/^[\w-]+\.[\w-]+\.[\w-]+$/);
    seen.length = 0;
    expect((await send('GET', 'app.test', '/anything')).status).toBe(404);
    expect((await send('POST', 'app.test', '/_/other')).status).toBe(404);
    expect(seen).toEqual([]);
  });

  it('the browser route: the session is accepted on its host, and it authenticates with it', async () => {
    const { token } = JSON.parse((await send('POST', 'app.test', '/_/session', { origin: 'https://app.test' })).body);
    // Accepted on the APM host, cross-site from the site's origin (accept.origins defaults to the site's).
    const accepted = await send('PUT', 'apm.test', '/_/session', { origin: 'https://app.test', 'content-type': 'application/json' }, JSON.stringify({ token }));
    expect(accepted.status).toBe(204);
    const cookie = String(accepted.headers['set-cookie']).split(';')[0];
    // Without it: refused (a credential is required).
    expect((await send('GET', 'apm.test', '/intake')).status).toBe(401);
    seen.length = 0;
    const ok = await send('GET', 'apm.test', '/intake', { cookie, origin: 'https://app.test' });
    expect(ok.status).toBe(200);
    expect(ok.headers['access-control-allow-origin']).toBe('https://app.test');
    expect(ok.headers['access-control-allow-credentials']).toBe('true');
    expect(seen).toEqual([expect.objectContaining({ url: '/intake' })]);
  });

  it('mount: the browser route under /_/apm on the site\'s host, the prefix stripped', async () => {
    const { token } = JSON.parse((await send('POST', 'app.test', '/_/session', { origin: 'https://app.test' })).body);
    const accepted = await send('PUT', 'apm.test', '/_/session', { origin: 'https://app.test', 'content-type': 'application/json' }, JSON.stringify({ token }));
    const cookie = String(accepted.headers['set-cookie']).split(';')[0];
    seen.length = 0;
    expect((await send('GET', 'app.test', '/_/apm/intake/v2', { cookie })).status).toBe(200);
    expect(seen.map((s) => s.url)).toEqual(['/intake/v2']);
  });
});
