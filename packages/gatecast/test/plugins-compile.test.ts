/**
 * `gatecast compile`: a TypeScript plugin to a WebAssembly component, and the
 * Node-API check that refuses to compile one that uses Node — with the same
 * wording as a route's node module.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { existsSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { bundlePlugin, compilePlugin, nodePluginWarning } from '../src/cli/compile.js';
import { main } from '../src/cli/index.js';
import { loadWasmPlugin, PLUGIN_LIMIT_DEFAULTS, type HostedPlugin } from '../src/plugins/index.js';
import { nodeModuleWarning } from '../src/module-host.js';

const EXAMPLE = new URL('./fixtures/plugins/example.ts', import.meta.url).pathname;
let dir: string;

beforeAll(() => { dir = mkdtempSync(join(tmpdir(), 'gatecast-compile-test-')); });
afterAll(() => rmSync(dir, { recursive: true, force: true }));

function source(name: string, text: string): string {
  const file = join(dir, name);
  writeFileSync(file, text);
  return file;
}

describe('gatecast compile — the Node-API check', () => {
  const cases: [string, string, string][] = [
    ['node-import.ts', "import { readFileSync } from 'node:fs';\nexport default { name: 'a', onRequest() { readFileSync('/x'); } };", 'imports node:fs'],
    ['bare-builtin.ts', "import * as path from 'path';\nexport default { name: 'b', onRequest() { path.join('a'); } };", 'imports node:path'],
    ['process.ts', "export default { name: 'c', onRequest() { return process.env.X ? undefined : undefined; } };", 'process'],
    ['buffer.ts', "export default { name: 'd', onRequest(ctx) { ctx.headers.x = Buffer.from('a').toString('hex'); } };", 'Buffer'],
    // CommonJS: `module` is the wrapper's own binding; `require` is free.
    ['require.cjs', "module.exports = { name: 'e', onRequest() { require('os'); } };", 'require'],
    ['dirname.ts', "export default { name: 'f', onRequest(ctx) { ctx.headers.x = __dirname; } };", '__dirname'],
  ];

  for (const [name, text, why] of cases) {
    it(`finds ${why} in ${name}`, async () => {
      const file = source(name, text);
      const { node } = await bundlePlugin(file);
      const found = [...(node.imports.length > 0 ? [`imports ${node.imports.join(', ')}`] : []), ...node.globals].join(', ');
      expect(found).toBe(why);
    });
  }

  it('does not flag a local binding or a property with a Node global\'s name', async () => {
    const file = source('clean.ts', `
      const process = (s: string) => s.toUpperCase();
      export default { name: 'clean', onRequest(ctx: { headers: Record<string, string> }) {
        const Buffer = 1;
        ctx.headers.process = process('x') + Buffer;
        ctx.headers.y = ({ require: 1 }).require.toString();
      } };`);
    const { node } = await bundlePlugin(file);
    expect(node).toEqual({ imports: [], globals: [] });
  });

  it('warns with the node-module wording, compiles nothing, and exits 1 only with --strict', async () => {
    const file = source('uses-node.ts', "import { hostname } from 'node:os';\nexport default { name: 'n', onRequest(ctx) { ctx.headers.h = hostname(); } };");
    const out = join(dir, 'uses-node.wasm');
    const lines: string[] = [];
    expect(await compilePlugin(file, out, false, (line) => lines.push(line))).toBe(0);
    expect(lines[0]).toBe(`warning: ${file} uses Node APIs (imports node:os); it runs only when gatecast runs under Node — gatecast-server (Rust) will refuse it`);
    expect(existsSync(out)).toBe(false);
    expect(await compilePlugin(file, out, true, () => {})).toBe(1);
    // The same wording as a route's node module, but for a file.
    expect(nodeModuleWarning('r', 'hooks', 'onRequest').replace('hooks on route "r"', 'X').replace(' this route', ' it'))
      .toBe(nodePluginWarning('X', 'onRequest'));
  });

  it('is called wrongly without -o', async () => {
    const stderr = process.stderr.write;
    process.stderr.write = (() => true) as typeof process.stderr.write;
    try {
      expect(await main(['compile', EXAMPLE])).toBe(2);
    } finally {
      process.stderr.write = stderr;
    }
  });
});

describe('gatecast compile — a TypeScript plugin to a component', () => {
  let out: string;
  let plugin: HostedPlugin;

  beforeAll(async () => {
    out = join(dir, 'example.wasm');
    const lines: string[] = [];
    const status = await compilePlugin(EXAMPLE, out, true, (line) => lines.push(line));
    expect(status, lines.join('\n')).toBe(0);
    plugin = await loadWasmPlugin(out, new Uint8Array(readFileSync(out)), { ...PLUGIN_LIMIT_DEFAULTS, timeoutMs: 5000 });
  }, 120_000);

  afterAll(() => plugin?.close());

  it('exports its name and phases', () => {
    expect(statSync(out).size).toBeGreaterThan(0);
    expect(plugin.name).toBe('example');
    expect(plugin.phases).toEqual(['authenticate', 'on-request', 'on-response']);
  });

  it('runs under Node', async () => {
    const call = await plugin.call('onRequest', { method: 'GET', path: '/reply', headers: [] }, {
      url: '/reply', readBody: async () => new Uint8Array(0), readResponseBody: async () => new Uint8Array(0),
    });
    const flow = (call.result as { flow: { tag: string; val: { body: Uint8Array } } }).flow;
    expect(flow.tag).toBe('reply');
    expect(new TextDecoder().decode(flow.val.body)).toBe('{"replied":true,"method":"GET","who":"anonymous"}');
  });
});
