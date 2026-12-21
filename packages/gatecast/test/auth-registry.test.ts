import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { IncomingMessage } from 'node:http';
import { Socket } from 'node:net';
import { createAuthRuntime } from '../src/auth/registry.js';
import { createAuthPathPolicy } from '../src/paths.js';
import { createAuthorizer, defaultAuthorizer } from '../src/auth/gate.js';
import { getPrincipal } from '../src/auth/principal.js';
import type { ResolvedRoute } from '../src/proxy.js';
import { defaultHooks } from '../src/hooks.js';

function fakeReq(headers: Record<string, string> = {}): IncomingMessage {
  const req = new IncomingMessage(new Socket());
  req.url = '/';
  req.method = 'GET';
  for (const [key, value] of Object.entries(headers)) {
    req.headers[key.toLowerCase()] = value;
  }
  return req;
}

function route(overrides: Partial<ResolvedRoute> = {}): ResolvedRoute {
  return { ...defaultHooks, ...overrides };
}

describe('createAuthRuntime — discovery', () => {
  it('discovers the built-in oidc plugin', async () => {
    const auth = await createAuthRuntime({ config: {} });
    expect(auth.discovered.map((entry) => entry.name)).toContain('oidc');
    expect(auth.has('oidc')).toBe(true);
    expect(auth.has('saml')).toBe(false);
  });

  it('puts nothing in use until a default or a route names one', async () => {
    const auth = await createAuthRuntime({ config: {} });
    expect(auth.inUse).toEqual([]);
    expect(auth.defaultPlugin).toBeUndefined();
  });

  it('marks the server default as in use', async () => {
    const auth = await createAuthRuntime({ defaultPlugin: 'oidc', config: {} });
    expect(auth.inUse.map((entry) => entry.name)).toEqual(['oidc']);
    expect(auth.defaultPlugin).toBe('oidc');
  });

  it('marks a plugin named by a route as in use', async () => {
    const auth = await createAuthRuntime({ names: ['oidc'], config: {} });
    expect(auth.inUse.map((entry) => entry.name)).toEqual(['oidc']);
  });

  it('counts a plugin once when both the default and a route name it', async () => {
    const auth = await createAuthRuntime({
      defaultPlugin: 'oidc',
      names: ['oidc', undefined, false],
      config: {},
    });
    expect(auth.inUse).toHaveLength(1);
  });

  it('throws at startup when a route names an unknown plugin', async () => {
    await expect(
      createAuthRuntime({ names: ['saml'], config: {} }),
    ).rejects.toThrow(/Unknown auth plugin "saml"\. Available: .*oidc/);
  });

  it('throws at startup when the server default is unknown', async () => {
    await expect(
      createAuthRuntime({ defaultPlugin: 'saml', config: {} }),
    ).rejects.toThrow(/Unknown auth plugin "saml"/);
  });

  it('never selects a plugin automatically from the environment', async () => {
    // Unlike a pub-sub transport, an authentication scheme is not something to
    // infer from whichever variables happen to be set.
    const auth = await createAuthRuntime({
      env: (name) => (name === 'jwksUri' ? 'https://auth.example/jwks' : undefined),
    });
    expect(auth.inUse).toEqual([]);
  });
});

describe('createAuthRuntime — authenticate', () => {
  let dir: string;

  beforeEach(async () => {
    dir = await mkdtemp(join(tmpdir(), 'dp-auth-'));
  });

  afterEach(async () => {
    if (dir) await rm(dir, { recursive: true, force: true });
  });

  async function writeStatic(name: string, body: string): Promise<void> {
    await writeFile(join(dir, `${name}.js`), body);
  }

  it('passes a request through when no plugin applies', async () => {
    const auth = await createAuthRuntime({ config: {} });
    expect(await auth.authenticate(fakeReq(), undefined)).toEqual({ ok: true });
  });

  it('returns the principal from the plugin, tagged with the plugin name', async () => {
    await writeStatic('always', `export default { authenticate: () => ({ id: 'u1' }) };`);
    const auth = await createAuthRuntime({
      dirs: dir,
      builtins: false,
      names: ['always'],
      config: {},
    });
    const outcome = await auth.authenticate(fakeReq(), 'always');
    expect(outcome).toEqual({ ok: true, principal: { via: 'always', id: 'u1' } });
  });

  it('rejects when the plugin returns null', async () => {
    await writeStatic('never', `export default { authenticate: () => null };`);
    const auth = await createAuthRuntime({
      dirs: dir,
      builtins: false,
      names: ['never'],
      config: {},
    });
    // A plugin that refuses without saying why is logged as credential_rejected (docs/REJECTIONS.md).
    expect(await auth.authenticate(fakeReq(), 'never')).toEqual({ ok: false, refusal: { reason: 'credential_rejected' } });
  });

  it('treats a throwing plugin as UNAVAILABLE (503), never a server error', async () => {
    const error = vi.spyOn(console, 'error').mockImplementation(() => {});
    try {
      await writeStatic(
        'boom',
        `export default { authenticate() { throw new Error('bad token'); } };`,
      );
      const auth = await createAuthRuntime({
        dirs: dir,
        builtins: false,
        names: ['boom'],
        config: {},
      });
      // A throw means the method could not CHECK the credential: refused as
      // unavailable (503 on the HTTP path), never escaping as a 500.
      expect(await auth.authenticate(fakeReq(), 'boom')).toEqual({ ok: false, unavailable: true, refusal: { reason: 'auth_unavailable' } });
      expect(error).toHaveBeenCalled();
    } finally {
      error.mockRestore();
    }
  });

  it('applies the server default to a route that names nothing', async () => {
    await writeStatic('always', `export default { authenticate: () => ({ id: 'u1' }) };`);
    const auth = await createAuthRuntime({
      dirs: dir,
      builtins: false,
      defaultPlugin: 'always',
      config: {},
    });
    const outcome = await auth.authenticate(fakeReq(), undefined);
    expect(outcome.principal?.id).toBe('u1');
  });

  it('lets a route opt out of the server default with auth: false', async () => {
    await writeStatic('never', `export default { authenticate: () => null };`);
    const auth = await createAuthRuntime({
      dirs: dir,
      builtins: false,
      defaultPlugin: 'never',
      config: {},
    });
    expect(await auth.authenticate(fakeReq(), false)).toEqual({ ok: true });
  });

  it('lets a route override the server default with its own plugin', async () => {
    await writeStatic('never', `export default { authenticate: () => null };`);
    await writeStatic('always', `export default { authenticate: () => ({ id: 'u9' }) };`);
    const auth = await createAuthRuntime({
      dirs: dir,
      builtins: false,
      defaultPlugin: 'never',
      names: ['always'],
      config: {},
    });
    const outcome = await auth.authenticate(fakeReq(), 'always');
    expect(outcome.principal?.id).toBe('u9');
  });

  it('starts and stops only the plugins in use', async () => {
    await writeStatic(
      'used',
      `export const calls = [];
       export default {
         authenticate: () => ({ id: 'u' }),
         start() { calls.push('start'); },
         stop() { calls.push('stop'); },
       };`,
    );
    await writeStatic(
      'unused',
      `export const calls = [];
       export default {
         authenticate: () => null,
         start() { calls.push('start'); },
       };`,
    );
    const auth = await createAuthRuntime({
      dirs: dir,
      builtins: false,
      names: ['used'],
      config: {},
    });
    await auth.start();
    await auth.stop();

    const used = await import(join(dir, 'used.js'));
    const unused = await import(join(dir, 'unused.js'));
    expect(used.calls).toEqual(['start', 'stop']);
    expect(unused.calls).toEqual([]);
  });

  it('skips a module that cannot authenticate', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    try {
      await writeStatic('notes', `export default { name: 'notes' };`);
      const auth = await createAuthRuntime({ dirs: dir, builtins: false, config: {} });
      expect(auth.discovered).toEqual([]);
      expect(warn).toHaveBeenCalledWith(
        expect.stringContaining('does not define authenticate()'),
      );
    } finally {
      warn.mockRestore();
    }
  });
});

describe('the authorization gate', () => {
  let dir: string;

  beforeEach(async () => {
    dir = await mkdtemp(join(tmpdir(), 'dp-gate-'));
  });

  afterEach(async () => {
    if (dir) await rm(dir, { recursive: true, force: true });
  });

  it('defers to the route hook when no plugin layer is configured', async () => {
    const allowed = await defaultAuthorizer(fakeReq(), route({ onAuthorize: () => true }));
    const denied = await defaultAuthorizer(fakeReq(), route({ onAuthorize: () => false }));
    expect(allowed).toBe(true);
    expect(denied).toBe(false);
  });

  it('records the principal on the request so onAuthorize can read it', async () => {
    await writeFile(
      join(dir, 'always.js'),
      `export default { authenticate: () => ({ id: 'u1', claims: { role: 'admin' } }) };`,
    );
    const auth = await createAuthRuntime({
      dirs: dir,
      builtins: false,
      names: ['always'],
      config: {},
    });
    const authorize = createAuthorizer(auth);

    const req = fakeReq();
    let seen: string | undefined;
    const allowed = await authorize(
      req,
      route({
        auth: 'always',
        onAuthorize: (r) => {
          seen = getPrincipal(r)?.id;
          return true;
        },
      }),
    );

    expect(allowed).toBe(true);
    expect(seen).toBe('u1');
    expect(getPrincipal(req)?.claims).toEqual({ role: 'admin' });
  });

  it('rejects before the route hook runs when the plugin denies', async () => {
    await writeFile(join(dir, 'never.js'), `export default { authenticate: () => null };`);
    const auth = await createAuthRuntime({
      dirs: dir,
      builtins: false,
      names: ['never'],
      config: {},
    });
    const authorize = createAuthorizer(auth);

    const onAuthorize = vi.fn(() => true);
    const allowed = await authorize(fakeReq(), route({ auth: 'never', onAuthorize }));

    expect(allowed).toBe(false);
    expect(onAuthorize).not.toHaveBeenCalled();
  });

  it('lets the route hook veto a caller the plugin accepted', async () => {
    await writeFile(
      join(dir, 'always.js'),
      `export default { authenticate: () => ({ id: 'u1' }) };`,
    );
    const auth = await createAuthRuntime({
      dirs: dir,
      builtins: false,
      names: ['always'],
      config: {},
    });
    const authorize = createAuthorizer(auth);

    const allowed = await authorize(
      fakeReq(),
      route({ auth: 'always', onAuthorize: () => false }),
    );
    expect(allowed).toBe(false);
  });
});

describe('AUTH_PATHS over an optional auth selector', () => {
  let dir: string;

  beforeEach(async () => {
    dir = await mkdtemp(join(tmpdir(), 'dp-authpaths-'));
    // Two methods that are each other's opposite, so which one ran is visible.
    await writeFile(
      join(dir, 'cert.js'),
      `export default { authenticate: (req) => req.headers['x-cert'] ? { id: 'cert:' + req.headers['x-cert'] } : null };`,
    );
    await writeFile(
      join(dir, 'token.js'),
      `export default { authenticate: (req) => req.headers['x-token'] ? { id: 'token' } : null };`,
    );
  });

  afterEach(async () => {
    if (dir) await rm(dir, { recursive: true, force: true });
  });

  const runtime = () => createAuthRuntime({
    dirs: dir,
    builtins: false,
    names: [{ methods: ['cert', 'token'] }],
    config: {},
  });

  const optional = { methods: ['cert', 'token'], required: false } as const;

  it('admits an anonymous caller on a path no rule covers', async () => {
    const auth = await runtime();
    const authorize = createAuthorizer(auth, createAuthPathPolicy({ require: ['/admin'] }));
    const req = fakeReq();
    req.url = '/public';
    expect(await authorize(req, route({ auth: optional }))).toBe(true);
    expect(getPrincipal(req)).toBeUndefined();
  });

  it('DEMANDS a principal on a required path, despite required: false', async () => {
    // The regression this guards: an AuthSpec used to pass through the `require`
    // branch untouched, so the path looked protected and admitted everyone.
    const auth = await runtime();
    const authorize = createAuthorizer(auth, createAuthPathPolicy({ require: ['/admin'] }));
    const req = fakeReq();
    req.url = '/admin/users';
    expect(await authorize(req, route({ auth: optional }))).toBe(false);
  });

  it('still accepts EITHER method on a required path', async () => {
    // Forcing the requirement must not narrow the methods to the server default.
    const auth = await runtime();
    const authorize = createAuthorizer(auth, createAuthPathPolicy({ require: ['/admin'] }));

    const byCert = fakeReq({ 'x-cert': 'alice' });
    byCert.url = '/admin/users';
    expect(await authorize(byCert, route({ auth: optional }))).toBe(true);
    expect(getPrincipal(byCert)?.id).toBe('cert:alice');

    const byToken = fakeReq({ 'x-token': 'yes' });
    byToken.url = '/admin/users';
    expect(await authorize(byToken, route({ auth: optional }))).toBe(true);
    expect(getPrincipal(byToken)?.id).toBe('token');
  });

  it('identifies an optional caller without demanding one', async () => {
    const auth = await runtime();
    const authorize = createAuthorizer(auth, createAuthPathPolicy({ require: ['/admin'] }));
    const req = fakeReq({ 'x-cert': 'bob' });
    req.url = '/metrics';
    expect(await authorize(req, route({ auth: optional }))).toBe(true);
    expect(getPrincipal(req)?.id).toBe('cert:bob');
  });

  it('PUBLIC_PATHS skips the methods entirely', async () => {
    const auth = await runtime();
    const authorize = createAuthorizer(auth, createAuthPathPolicy({ public: ['/health'] }));
    const req = fakeReq({ 'x-cert': 'bob' });
    req.url = '/health';
    expect(await authorize(req, route({ auth: optional }))).toBe(true);
    // Exempt means not attempted — no plugin ran, so there is no principal even
    // though the caller presented a credential that would have worked.
    expect(getPrincipal(req)).toBeUndefined();
  });

  it('require still beats public for the same path', async () => {
    const auth = await runtime();
    const authorize = createAuthorizer(
      auth,
      createAuthPathPolicy({ require: ['/admin'], public: ['/admin'] }),
    );
    const req = fakeReq();
    req.url = '/admin';
    expect(await authorize(req, route({ auth: optional }))).toBe(false);
  });
});

describe('per-route auth config', () => {
  /** A plugin that simply reports what config it was handed. */
  const probe = (seen: Array<Record<string, unknown>>) => ({
    name: 'probe',
    canActivate: () => true,
    authenticate: (_req: unknown, ctx: { config: Record<string, unknown> }) => {
      seen.push(ctx.config);
      return { id: 'someone' };
    },
  });

  const req = () => ({ headers: {}, url: '/' }) as never;
  const conn = () => ({ encrypted: false, surface: 'main', trusted: false, kind: 'http' }) as never;

  it('uses the global config when a route overrides nothing', async () => {
    const seen: Array<Record<string, unknown>> = [];
    const auth = await createAuthRuntime({
      builtins: false,
      inline: [probe(seen) as never],
      names: ['probe'],
      config: { probe: { issuer: 'https://global', audience: 'api' } },
    });
    await auth.authenticate(req(), 'probe', conn());
    expect(seen[0]).toEqual({ issuer: 'https://global', audience: 'api' });
  });

  it('merges a route override OVER the global, field by field', async () => {
    // `{ audience }` means "that field, everything else as configured" — not
    // "discard the rest", which would silently drop the issuer check.
    const seen: Array<Record<string, unknown>> = [];
    const auth = await createAuthRuntime({
      builtins: false,
      inline: [probe(seen) as never],
      names: ['probe'],
      config: { probe: { issuer: 'https://global', audience: 'api' } },
    });
    await auth.authenticate(req(), 'probe', conn(), { probe: { audience: 'admin-api' } });
    expect(seen[0]).toEqual({ issuer: 'https://global', audience: 'admin-api' });
  });

  it('leaves the global untouched for the next request', async () => {
    const seen: Array<Record<string, unknown>> = [];
    const auth = await createAuthRuntime({
      builtins: false,
      inline: [probe(seen) as never],
      names: ['probe'],
      config: { probe: { audience: 'api' } },
    });
    await auth.authenticate(req(), 'probe', conn(), { probe: { audience: 'admin-api' } });
    await auth.authenticate(req(), 'probe', conn());
    expect(seen[0]).toEqual({ audience: 'admin-api' });
    expect(seen[1]).toEqual({ audience: 'api' });
  });

  it('ignores an override aimed at a different plugin', async () => {
    const seen: Array<Record<string, unknown>> = [];
    const auth = await createAuthRuntime({
      builtins: false,
      inline: [probe(seen) as never],
      names: ['probe'],
      config: { probe: { audience: 'api' } },
    });
    await auth.authenticate(req(), 'probe', conn(), { somethingElse: { audience: 'x' } });
    expect(seen[0]).toEqual({ audience: 'api' });
  });
});
