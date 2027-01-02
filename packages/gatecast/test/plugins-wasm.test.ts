/**
 * The Node host (jco) against `crates/gatecast-components/tests/fixtures/sandbox.wasm`
 * — the same Rust-authored component, and the same assertions, as the Rust
 * host's `crates/gatecast-components/tests/sandbox.rs`: the phases, and the
 * sandbox (no files, no environment, outgoing HTTP only to the allowlist, a
 * runaway loop stopped, the memory cap).
 */
import { afterAll, describe, expect, it } from 'vitest';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createServer, type Server } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  capMemory, loadPlugins, loadWasmPlugin, PLUGIN_LIMIT_DEFAULTS, PluginCallError,
  type CallIo, type HostedPlugin, type PluginLimits,
} from '../src/plugins/index.js';
import type { WitContext } from '../src/plugin.js';

const FIXTURE = new URL('../../../crates/gatecast-components/tests/fixtures/sandbox.wasm', import.meta.url).pathname;
const bytes = new Uint8Array(readFileSync(FIXTURE));
const loaded: HostedPlugin[] = [];

async function plugin(limits: PluginLimits = {}): Promise<HostedPlugin> {
  // A generous time limit unless a test sets one: the default (100 ms) is far
  // above a call's cost, not above a worker's scheduling delay while the whole
  // suite runs in parallel.
  const p = await loadWasmPlugin('sandbox.wasm', bytes, { ...PLUGIN_LIMIT_DEFAULTS, timeoutMs: 5000, ...limits });
  loaded.push(p);
  return p;
}

afterAll(async () => {
  await Promise.all(loaded.map((p) => p.close()));
});

function ctx(path: string, headers: [string, string][] = []): WitContext {
  return { method: 'POST', path, headers };
}

function io(path: string, body?: () => Promise<Uint8Array>): CallIo & { reads: number } {
  const state = {
    url: path,
    clientAddress: '10.0.0.1',
    reads: 0,
    readBody: async () => {
      state.reads += 1;
      return body === undefined ? new Uint8Array(0) : body();
    },
    readResponseBody: async () => new Uint8Array(0),
  };
  return state;
}

function bodyOf(result: unknown): string {
  const flow = (result as { flow: { tag: string; val?: { body: Uint8Array } } }).flow;
  expect(flow.tag).toBe('reply');
  return new TextDecoder().decode(flow.val!.body);
}

describe('WebAssembly plugins under Node (jco)', () => {
  it('reads the manifest at load', async () => {
    const p = await plugin();
    expect(p.name).toBe('sandbox');
    expect(p.phases).toEqual(['authenticate', 'on-request', 'on-response']);
    expect(p.engine).toBe('wasm');
    expect(p.host).toBe('portable');
    expect(p.size).toBe(bytes.length);
  });

  it('changes the context and reads the body lazily', async () => {
    const p = await plugin();
    const upper = io('/upper', async () => new TextEncoder().encode('hello'));
    const call = await p.call('onRequest', ctx('/upper', [['x-upper', '1'], ['x-remove-me', 'y']]), upper);
    const result = call.result as { flow: { tag: string }; context: WitContext };
    expect(result.flow.tag).toBe('continue');
    expect(result.context.headers).toEqual([['x-upper', '1'], ['x-plugin', 'example']]);
    expect(result.context.local).toBe('POST');
    expect(new TextDecoder().decode(call.setBody)).toBe('HELLO');
    expect(upper.reads).toBe(1);

    // Not asked for: never read.
    const plain = io('/plain');
    const untouched = await p.call('onRequest', ctx('/plain'), plain);
    expect(untouched.setBody).toBeUndefined();
    expect(plain.reads).toBe(0);
  });

  it('denies, replies and authenticates', async () => {
    const p = await plugin();
    const denied = await p.call('onRequest', ctx('/x', [['x-deny', 'no entry']]), io('/x'));
    expect(denied.result).toMatchObject({ flow: { tag: 'deny', val: { status: 403, reason: 'no entry' } } });
    const replied = await p.call('onRequest', ctx('/reply'), io('/reply'));
    expect(bodyOf(replied.result)).toBe('{"replied":true,"method":"POST","who":"anonymous"}');
    const good = await p.call('authenticate', ctx('/x', [['authorization', 'Bearer good']]), io('/x'));
    expect(good.result).toEqual({ tag: 'allow', val: { id: 'u1', claims: '{"role":"admin"}', internal: false } });
    const bad = await p.call('authenticate', ctx('/x', [['authorization', 'Bearer bad']]), io('/x'));
    expect(bad.result).toEqual({ tag: 'unauthenticated' });
    const none = await p.call('authenticate', ctx('/x'), io('/x'));
    expect(none.result).toEqual({ tag: 'pass' });
  });

  it('grants no file', async () => {
    const p = await plugin();
    expect(bodyOf((await p.call('onRequest', ctx('/fs'), io('/fs'))).result)).toBe('fs: denied');
  });

  it('grants no environment', async () => {
    const p = await plugin();
    expect(bodyOf((await p.call('onRequest', ctx('/env'), io('/env'))).result)).toBe('env: 0');
  });

  it('stops a runaway loop at the time limit, and the next call gets a fresh instance', async () => {
    const p = await plugin({ timeoutMs: 50 });
    const started = performance.now();
    const outcome = await p.call('onRequest', ctx('/spin'), io('/spin')).then(() => undefined, (err: unknown) => err);
    expect(outcome).toBeInstanceOf(PluginCallError);
    expect((outcome as PluginCallError).kind).toBe('timeout');
    expect(performance.now() - started).toBeLessThan(2000);
    expect(bodyOf((await p.call('onRequest', ctx('/env'), io('/env'))).result)).toBe('env: 0');
  });

  it('stops the runaway thread itself, not just the wait for it', async () => {
    const p = await plugin({ timeoutMs: 50, instances: 1 });
    await p.call('onRequest', ctx('/spin'), io('/spin')).catch(() => undefined);
    await new Promise((resolve) => setTimeout(resolve, 300));
    // A loop still spinning on a worker thread burns about a core: the whole
    // process's CPU time over the next 300 ms would be close to 300 ms.
    const before = process.cpuUsage();
    await new Promise((resolve) => setTimeout(resolve, 300));
    const spent = process.cpuUsage(before);
    expect((spent.user + spent.system) / 1000).toBeLessThan(150);
  });

  it('enforces the memory cap', async () => {
    const capped = await plugin({ memoryBytes: 32 << 20 });
    const outcome = await capped.call('onRequest', ctx('/grow'), io('/grow')).then(() => undefined, (err: unknown) => err);
    expect(outcome).toBeInstanceOf(PluginCallError);
    expect((outcome as PluginCallError).kind).toBe('trap');
    const roomy = await plugin({ memoryBytes: 512 << 20, timeoutMs: 5000 });
    expect(bodyOf((await roomy.call('onRequest', ctx('/grow'), io('/grow'))).result)).toBe(`grew ${256 << 20}`);
  }, 20_000);

  describe('outgoing HTTP', () => {
    let server: Server;
    let authority: string;

    afterAll(() => new Promise<void>((resolve) => { server.close(() => resolve()); }));

    it('reaches only the allowlist', async () => {
      server = createServer((_req, res) => res.writeHead(204).end());
      await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', () => resolve()));
      authority = `127.0.0.1:${(server.address() as { port: number }).port}`;
      const path = `/http?url=http://${authority}/ping`;
      const denied = await plugin({ timeoutMs: 5000 });
      expect(bodyOf((await denied.call('onRequest', ctx(path), io(path))).result)).toBe('http: denied');
      const allowed = await plugin({ timeoutMs: 5000, allowHttp: [authority] });
      expect(bodyOf((await allowed.call('onRequest', ctx(path), io(path))).result)).toBe('http: 204');
    }, 20_000);
  });

  it('refuses a malformed component at load, naming it', async () => {
    const refuse = (content: Uint8Array) => loadWasmPlugin('bad.wasm', content, PLUGIN_LIMIT_DEFAULTS)
      .then(() => 'loaded', (err: Error) => err.message);
    expect(await refuse(new TextEncoder().encode('not wasm at all'))).toMatch(/^plugin bad\.wasm is not a WebAssembly component/);
    expect(await refuse(Uint8Array.from([0, 0x61, 0x73, 0x6d, 1, 0, 0, 0]))).toMatch(/^plugin bad\.wasm is not a WebAssembly component/);
    expect(await refuse(Uint8Array.from([0, 0x61, 0x73, 0x6d, 0x0d, 0, 1, 0]))).toMatch(/^plugin bad\.wasm does not implement the world gatecast:module\/module@0\.6\.0/);
  });

  it('caps a core module\'s memory', () => {
    // (module (memory 1)) — no maximum.
    const module = Uint8Array.from([0, 0x61, 0x73, 0x6d, 1, 0, 0, 0, 5, 3, 1, 0, 1]);
    const capped = capMemory(module, 4 * 65536);
    expect([...capped.subarray(8)]).toEqual([5, 4, 1, 1, 1, 4]);
    // A smaller maximum is kept.
    const small = Uint8Array.from([0, 0x61, 0x73, 0x6d, 1, 0, 0, 0, 5, 4, 1, 1, 1, 2]);
    expect([...capMemory(small, 4 * 65536).subarray(8)]).toEqual([5, 4, 1, 1, 1, 2]);
    // A minimum above the cap cannot be instantiated.
    expect(() => capMemory(Uint8Array.from([0, 0x61, 0x73, 0x6d, 1, 0, 0, 0, 5, 3, 1, 0, 8]), 4 * 65536)).toThrow(/above pluginLimits\.memoryBytes/);
    expect(WebAssembly.validate(capped as Uint8Array<ArrayBuffer>)).toBe(true);
  });
});

describe('the plugins folder under Node', () => {
  const dirs: string[] = [];
  afterAll(() => { for (const dir of dirs) rmSync(dir, { recursive: true, force: true }); });
  const folder = (files: Record<string, string | Uint8Array>): string => {
    const dir = mkdtempSync(join(tmpdir(), 'gatecast-plugins-'));
    dirs.push(dir);
    for (const [name, content] of Object.entries(files)) writeFileSync(join(dir, name), content);
    return dir;
  };

  it('loads components and JavaScript plugins, by name', async () => {
    const dir = folder({
      'sandbox.wasm': bytes,
      'tenant.mjs': "export default { name: 'tenant', host: 'portable', onRequest: (ctx) => ({ kind: 'next' }) };",
      'README.md': 'not a plugin',
    });
    const set = await loadPlugins(dir);
    try {
      expect(set.names()).toEqual(['sandbox', 'tenant']);
      expect(set.get('tenant')).toMatchObject({ engine: 'js', host: 'portable', phases: ['on-request'] });
      expect(set.get('sandbox')).toMatchObject({ engine: 'wasm', host: 'portable' });
    } finally {
      await set.close();
    }
  });

  it('classifies a JavaScript plugin node unless it declares portable', async () => {
    const set = await loadPlugins(folder({ 'audit.js': "export default { name: 'audit', onRequest: () => ({ kind: 'next' }) };" }));
    expect(set.get('audit')?.host).toBe('node');
  });

  it('refuses two plugins with one name, and a TypeScript source', async () => {
    const twice = folder({ 'a.mjs': "export default { name: 'same' };", 'b.mjs': "export default { name: 'same' };" });
    await expect(loadPlugins(twice)).rejects.toThrow(/are both named "same"/);
    await expect(loadPlugins(folder({ 'hook.ts': 'export default {}' }))).rejects.toThrow(/is TypeScript: build it to \.js, or compile it to a component with `gatecast compile hook\.ts`/);
  });
});
