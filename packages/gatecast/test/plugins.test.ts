/**
 * The plugins' shared decisions and the pieces around them:
 *
 * - the WIT is one file, shipped twice (the crate and the npm package);
 * - what a plugin may hand back (`plugins/values.ts` ⇄ `gatecast_core::plugin_values`)
 *   and where its outgoing HTTP may go (`pluginHttpAllowed` ⇄
 *   `gatecast_components::http_allowed`), pinned by the fixtures both read;
 * - the plugin stage: an invalid answer fails the request with 500, an
 *   unchanged principal keeps what did not cross, a JavaScript plugin is
 *   classified `node` unless it declares `portable`;
 * - startServer refuses a route naming a plugin it does not have.
 */
import { describe, expect, it } from 'vitest';
import { mkdtempSync, readFileSync, rmSync, utimesSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { claimsValid, headerNameValid, headerValueValid, jsPluginRefusal, methodValid, pathValid, pluginHttpAllowed, statusValid } from '../src/plugins/values.js';
import { pluginAuthStage, pluginHookStage, PLUGIN_FAILED_BODY } from '../src/plugins/stage.js';
import { loadJsPlugin } from '../src/plugins/js-host.js';
import { PluginSet, routePlugins, type CallOutcome, type HostedPlugin } from '../src/plugins/index.js';
import { nodeModulesOf } from '../src/module-host.js';
import { startServer } from '../src/server.js';
import type { Context, Flow } from '../src/module.js';
import type { Principal } from '../src/auth/types.js';

const here = (path: string) => new URL(path, import.meta.url);

describe('the WIT', () => {
  it('is the same file in the crate and in the package', () => {
    const crate = readFileSync(here('../../../crates/gatecast-components/wit/module.wit'), 'utf8');
    const pkg = readFileSync(here('../wit/module.wit'), 'utf8');
    expect(pkg).toBe(crate);
    expect(crate).toContain('package gatecast:module@0.6.0;');
  });
});

describe('what a plugin may hand back — the shared fixture', () => {
  const values = JSON.parse(readFileSync(here('./fixtures/plugin-values.json'), 'utf8')) as Record<string, [string | number, boolean][]>;
  const checks: Record<string, (value: never) => boolean> = {
    headerName: headerNameValid, headerValue: headerValueValid, method: methodValid, path: pathValid, claims: claimsValid, status: statusValid,
  };
  for (const [kind, cases] of Object.entries(values)) {
    it.each(cases)(`${kind} %j → %s`, (value, valid) => {
      expect(checks[kind](value as never)).toBe(valid);
    });
  }

  const allow = JSON.parse(readFileSync(here('./fixtures/plugin-http-allow.json'), 'utf8')) as { allow: string[]; authority: string; allowed: boolean }[];
  it.each(allow)('outgoing HTTP: allow $allow, $authority → $allowed', ({ allow: list, authority, allowed }) => {
    expect(pluginHttpAllowed(list, authority)).toBe(allowed);
  });

  it('the worker\'s own copy of the allowlist (it imports nothing of ours) answers the fixture the same', async () => {
    const source = readFileSync(here('../src/plugins/worker.ts'), 'utf8');
    const start = source.indexOf('function httpAllowed(');
    const end = source.indexOf('\n}\n', start) + 2;
    const { transform } = await import('esbuild');
    const js = (await transform(source.slice(start, end), { loader: 'ts' })).code;
    const workerAllowed = new Function(`${js}; return httpAllowed;`)() as typeof pluginHttpAllowed;
    for (const { allow: list, authority, allowed } of allow) expect(workerAllowed(list, authority), `${list} ${authority}`).toBe(allowed);
  });

  it('refuses a JavaScript plugin under gatecast-server with the compile command, in Rust\'s words', () => {
    expect(jsPluginRefusal('tenant.js')).toBe('plugin tenant.js is JavaScript, which runs only when gatecast runs under Node — compile it to a component with `gatecast compile tenant.js -o tenant.wasm`');
  });
});

/** A plugin answering with whatever `answer` gives. */
function fake(answer: (phase: string) => unknown, phases: HostedPlugin['phases'] = ['authenticate', 'on-request', 'on-response']): HostedPlugin {
  return {
    name: 'fake', phases, engine: 'wasm', host: 'portable', file: 'fake.wasm', size: 0, compileMs: 0,
    call: async (phase): Promise<CallOutcome> => ({ result: answer(phase) }),
    close: async () => {},
  };
}

function context(principal?: Principal): Context {
  return {
    method: 'GET', path: '/x', headers: { a: '1' }, backend: 'default', principal,
    body: async () => Buffer.alloc(0), bodyWasRead: () => false, setBody: () => {},
  } as Context;
}

const run = async (flow: Flow | Promise<Flow>) => flow;

describe('the plugin stage', () => {
  it.each([
    ['a status outside 100-599', { flow: { tag: 'reply', val: { status: 700, headers: [], body: new Uint8Array() } } }],
    ['a header name that is not a token', { flow: { tag: 'continue' }, context: { method: 'GET', path: '/x', headers: [['bad name', 'v']] } }],
    ['a header value with a line break', { flow: { tag: 'continue' }, context: { method: 'GET', path: '/x', headers: [['x', 'a\nb']] } }],
    ['a method that is not a token', { flow: { tag: 'continue' }, context: { method: 'G T', path: '/x', headers: [] } }],
    ['an empty path', { flow: { tag: 'continue' }, context: { method: 'GET', path: '', headers: [] } }],
    ['claims that are not a JSON object', { flow: { tag: 'continue' }, context: { method: 'GET', path: '/x', headers: [], principal: { id: 'u', claims: '[1]', internal: false } } }],
    ['a flow it does not know', { flow: { tag: 'maybe' } }],
  ])('fails the request with 500 on %s, and changes nothing', async (_label, answer) => {
    const stage = pluginHookStage(fake(() => answer), 'r', 0, false)!;
    const ctx = context();
    const flow = await run(stage.onRequest(ctx));
    expect(flow).toMatchObject({ kind: 'respond', status: 500, headers: { 'content-type': 'application/json' } });
    expect((flow as { body: Buffer }).body.toString()).toBe(PLUGIN_FAILED_BODY);
    expect(ctx.headers).toEqual({ a: '1' });
  });

  it('fails the request with 500 when the plugin throws', async () => {
    const stage = pluginHookStage({ ...fake(() => undefined), call: async () => { throw new Error('trapped'); } }, 'r', 0, false)!;
    expect(await run(stage.onRequest(context()))).toMatchObject({ kind: 'respond', status: 500 });
  });

  it('keeps an unchanged principal as it was — its token and via did not cross', async () => {
    const principal: Principal = { id: 'u1', claims: { role: 'admin' }, token: 'secret-token-value', via: 'oidc' };
    const stage = pluginHookStage(fake(() => ({
      flow: { tag: 'continue' },
      context: { method: 'GET', path: '/x', headers: [['a', '1']], backend: 'default', principal: { id: 'u1', claims: '{"role":"admin"}', internal: false } },
    })), 'r', 0, false)!;
    const ctx = context(principal);
    expect(await run(stage.onRequest(ctx))).toEqual({ kind: 'next' });
    expect(ctx.principal).toBe(principal);
  });

  it('replaces a changed principal, via the plugin', async () => {
    const stage = pluginHookStage(fake(() => ({
      flow: { tag: 'continue' },
      context: { method: 'GET', path: '/x', headers: [], principal: { id: 'u2', claims: '{}', internal: false } },
    })), 'r', 0, false)!;
    const ctx = context({ id: 'u1', token: 't' });
    await run(stage.onRequest(ctx));
    expect(ctx.principal).toEqual({ id: 'u2', claims: {}, via: 'fake' });
  });

  it('authenticates: allow sets the principal, unauthenticated is 401, deny its status, pass nothing', async () => {
    const auth = (result: unknown) => pluginAuthStage(fake(() => result), 'r', false)!;
    const allowed = context();
    expect(await run(auth({ tag: 'allow', val: { id: 'u1', claims: '{"a":1}', internal: true } }).onRequest(allowed))).toEqual({ kind: 'next' });
    expect(allowed.principal).toEqual({ id: 'u1', claims: { a: 1 }, via: 'fake', internal: true });
    expect(await run(auth({ tag: 'unauthenticated' }).onRequest(context()))).toMatchObject({ kind: 'reject', status: 401 });
    expect(await run(auth({ tag: 'deny', val: { status: 429, reason: 'slow down' } }).onRequest(context()))).toEqual({ kind: 'reject', status: 429, reason: 'slow down' });
    expect(await run(auth({ tag: 'pass' }).onRequest(context()))).toEqual({ kind: 'next' });
  });

  it('is two modules, each only where the plugin has phases', () => {
    expect(pluginAuthStage(fake(() => undefined, ['on-request']), 'r', false)).toBeUndefined();
    expect(pluginHookStage(fake(() => undefined, ['authenticate']), 'r', 0, false)).toBeUndefined();
    const hooks = pluginHookStage(fake(() => undefined, ['on-response']), 'r', 3, false)!;
    expect(hooks).toMatchObject({ name: 'plugin:fake', engine: 'wasm', host: 'portable', local: 3, hasResponsePhase: true });
  });

  it('does not run on-response over a response the backend did not produce', async () => {
    let called = 0;
    const stage = pluginHookStage(fake(() => { called += 1; return { flow: { tag: 'continue' } }; }), 'r', 0, false)!;
    const ctx = context();
    ctx.response = { status: 200, headers: {} };
    ctx.respondedBy = 'plugin:fake';
    expect(await run(stage.onResponse!(ctx))).toEqual({ kind: 'next' });
    expect(called).toBe(0);
  });
});

describe('JavaScript plugins and the engine rule', () => {
  it('classifies a JavaScript plugin node unless it declares portable, naming the modules it becomes', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'gatecast-js-plugins-'));
    try {
      writeFileSync(join(dir, 'audit.mjs'), "export default { name: 'audit', authenticate: () => undefined, onRequest: () => ({ kind: 'next' }) };");
      writeFileSync(join(dir, 'tenant.mjs'), "export default { name: 'tenant', host: 'portable', onRequest: () => ({ kind: 'next' }) };");
      const set = new PluginSet(new Map([
        ['audit', await loadJsPlugin(join(dir, 'audit.mjs'))],
        ['tenant', await loadJsPlugin(join(dir, 'tenant.mjs'))],
      ]));
      expect(nodeModulesOf({ plugins: ['audit', 'tenant'] }, { plugin: (name) => set.get(name) })).toEqual([
        { module: 'auth:audit', host: 'node', why: 'a JavaScript plugin not declared portable' },
        { module: 'plugin:audit', host: 'node', why: 'a JavaScript plugin not declared portable' },
      ]);
      expect(routePlugins(set, 'r', ['tenant']).map((p) => p.name)).toEqual(['tenant']);
      expect(() => routePlugins(set, 'r', ['missing'])).toThrow('route "r" names plugin "missing", which the plugins folder does not have (it has audit, tenant)');
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('runs a phase that reads a body it did not have again, with the body', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'gatecast-js-plugins-'));
    try {
      writeFileSync(join(dir, 'upper.mjs'), `let runs = 0;
        export default { name: 'upper', onRequest(ctx, request) { runs += 1; ctx.headers['x-runs'] = String(runs); request.setBody(request.bodyText().toUpperCase()); } };`);
      const plugin = await loadJsPlugin(join(dir, 'upper.mjs'));
      let reads = 0;
      const outcome = await plugin.call('onRequest', { method: 'POST', path: '/', headers: [] }, {
        url: '/', readBody: async () => { reads += 1; return new TextEncoder().encode('abc'); }, readResponseBody: async () => new Uint8Array(),
      });
      expect(new TextDecoder().decode(outcome.setBody)).toBe('ABC');
      expect(reads).toBe(1);
      // The rerun's context, not a mix of both runs.
      expect((outcome.result as { context: { headers: [string, string][] } }).context.headers).toEqual([['x-runs', '2']]);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe('startServer and the plugins folder', () => {
  const route = (dir: string, plugins: string[]) => {
    writeFileSync(join(dir, 'api.js'), `export default { name: 'api', shouldHandle: '/', auth: false, plugins: ${JSON.stringify(plugins)} };`);
  };

  it('reads the folder again on a reconfigure when its files changed, and keeps the set when it does not load', async () => {
    const plugins = mkdtempSync(join(tmpdir(), 'gatecast-plugin-folder-'));
    const version = (v: string, when: number) => {
      const file = join(plugins, 'version.mjs');
      writeFileSync(file, `export default { name: 'version', onRequest: () => ({ kind: 'respond', status: 200, body: '${v}' }) };`);
      utimesSync(file, when, when);
    };
    version('v1', 1_000_000);
    const server = await startServer({
      port: 0, logPrefix: 'plugins-reload', handlersDir: false, builtinPlugins: false,
      backends: { default: 'http://127.0.0.1:9' },
      hooks: { name: 'api', plugins: ['version'] },
      surfaces: { main: { endpoints: ['config'], proxy: true } },
      pluginsDir: plugins,
    } as never);
    const base = `http://127.0.0.1:${(server.server.address() as { port: number }).port}`;
    const reconfigure = () => fetch(`${base}/_/config`, { method: 'POST', body: JSON.stringify({ http3OptOut: [] }) });
    try {
      expect(await (await fetch(`${base}/x`)).text()).toBe('v1');
      version('v2', 2_000_000);
      // Changed, but not yet reconfigured: the set in force.
      expect(await (await fetch(`${base}/x`)).text()).toBe('v1');
      expect((await reconfigure()).status).toBe(200);
      expect(await (await fetch(`${base}/x`)).text()).toBe('v2');
      // A folder that no longer fits the routes: the set in force stays.
      rmSync(join(plugins, 'version.mjs'));
      writeFileSync(join(plugins, 'other.mjs'), "export default { name: 'other', onRequest: () => undefined };");
      expect((await reconfigure()).status).toBe(200);
      expect(await (await fetch(`${base}/x`)).text()).toBe('v2');
    } finally {
      await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
      rmSync(plugins, { recursive: true, force: true });
    }
  });

  it('refuses a route naming a plugin the folder does not have', async () => {
    const handlers = mkdtempSync(join(tmpdir(), 'gatecast-plugin-handlers-'));
    const plugins = mkdtempSync(join(tmpdir(), 'gatecast-plugin-folder-'));
    try {
      route(handlers, ['tenant']);
      await expect(startServer({ port: 0, logPrefix: 'plugins-missing', handlersDir: handlers, builtinPlugins: false, backends: { default: 'http://127.0.0.1:9' }, pluginsDir: plugins }))
        .rejects.toThrow('route "api" names plugin "tenant", which the plugins folder does not have (it has none)');
      await expect(startServer({ port: 0, logPrefix: 'plugins-none', handlersDir: handlers, builtinPlugins: false, backends: { default: 'http://127.0.0.1:9' } }))
        .rejects.toThrow('route "api" names plugins, but no plugins folder is configured (pluginsDir)');
    } finally {
      rmSync(handlers, { recursive: true, force: true });
      rmSync(plugins, { recursive: true, force: true });
    }
  });
});
