/**
 * Plugins from the plugins folder against the TypeScript gateway
 * (`startServer`, components through jco) and the Rust one (`gatecast-server`,
 * components through wasmtime): the requests of `fixtures/plugin-cases.json`,
 * each answered as the fixture says, by
 *
 * - `example.wasm` — `fixtures/plugins/example.ts`, compiled here with
 *   `gatecast compile` (ComponentizeJS);
 * - `sandbox.wasm` — the Rust-authored component of
 *   `crates/gatecast-components/tests/guest`, the same behaviour;
 * - and under Node only, `example.ts` as a JavaScript plugin (`.mjs`).
 *
 * One `.wasm` file, one folder, both runtimes, identical results.
 *
 * Needs the Rust binary: `cargo build -p gatecast-server` at the repository root.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { spawn, type ChildProcess } from 'node:child_process';
import { copyFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createServer as createHttpServer, request as httpRequest, type Server as HttpServer } from 'node:http';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { startServer, type StartServerResult } from '../../src/server.js';
import { compilePlugin } from '../../src/cli/compile.js';

const RUST_BIN = new URL('../../../../target/debug/gatecast-server', import.meta.url).pathname;
const rustBuilt = existsSync(RUST_BIN);
// The default time limit (100 ms) is far above a call's cost, but not above a
// worker thread's scheduling delay while the whole suite runs in parallel.
const PARITY_TIMEOUT_MS = 5000;
const EXAMPLE = new URL('../fixtures/plugins/example.ts', import.meta.url).pathname;
const SANDBOX = new URL('../../../../crates/gatecast-components/tests/fixtures/sandbox.wasm', import.meta.url).pathname;
const PLUGIN_MODULE = new URL('../../src/plugin.ts', import.meta.url).pathname;

interface Case {
  name: string;
  request: { method: string; path: string; headers: Record<string, string>; body?: string };
  expect: { status: number; headers: Record<string, string | null>; body: string };
}
const CASES = JSON.parse(readFileSync(new URL('../fixtures/plugin-cases.json', import.meta.url), 'utf8')) as Case[];

function freePort(): Promise<number> {
  return new Promise((resolve) => {
    const s = createServer();
    s.listen(0, '127.0.0.1', () => {
      const port = (s.address() as { port: number }).port;
      s.close(() => resolve(port));
    });
  });
}

interface Observed { status: number; headers: Record<string, string | null>; body: string }

function send(base: string, c: Case): Promise<Observed> {
  return new Promise((resolve, reject) => {
    const url = new URL(c.request.path, base);
    const req = httpRequest(url, { method: c.request.method, headers: c.request.headers }, (res) => {
      const chunks: Buffer[] = [];
      res.on('data', (chunk: Buffer) => chunks.push(chunk));
      res.on('end', () => {
        const headers: Record<string, string | null> = {};
        for (const name of Object.keys(c.expect.headers)) {
          const value = res.headers[name];
          headers[name] = value === undefined ? null : Array.isArray(value) ? value.join(', ') : value;
        }
        resolve({ status: res.statusCode ?? 0, headers, body: Buffer.concat(chunks).toString('utf8') });
      });
    });
    req.on('error', reject);
    req.end(c.request.body);
  });
}

/** Two backends answering with what they received. */
async function echoBackends(): Promise<{ servers: HttpServer[]; ports: Record<string, number> }> {
  const servers: HttpServer[] = [];
  const ports: Record<string, number> = {};
  for (const name of ['echo', 'alt']) {
    const server = createHttpServer((req, res) => {
      const chunks: Buffer[] = [];
      req.on('data', (chunk: Buffer) => chunks.push(chunk));
      req.on('end', () => {
        const one = (h: string) => (req.headers[h] === undefined ? null : String(req.headers[h]));
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({
          backend: name,
          method: req.method,
          path: req.url,
          xPlugin: one('x-plugin'),
          xPluginUser: one('x-plugin-user'),
          xRemoveMe: one('x-remove-me'),
          body: Buffer.concat(chunks).toString('utf8'),
        }));
      });
    });
    ports[name] = await new Promise<number>((resolve) => server.listen(0, '127.0.0.1', () => resolve((server.address() as { port: number }).port)));
    servers.push(server);
  }
  return { servers, ports };
}

async function startRust(folder: string, plugin: string, ports: Record<string, number>, dir: string): Promise<{ child: ChildProcess; base: string }> {
  const port = await freePort();
  const config = join(dir, `rust-${plugin}.json`);
  writeFileSync(config, JSON.stringify({
    port,
    backend: `127.0.0.1:${ports.echo}`,
    backends: { echo: `127.0.0.1:${ports.echo}`, alt: `127.0.0.1:${ports.alt}` },
    pluginsDir: folder,
    pluginLimits: { timeoutMs: PARITY_TIMEOUT_MS },
    routes: [{ name: 'api', path: '/', backend: 'echo', plugins: [plugin] }],
  }));
  const child = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
  let output = '';
  await new Promise<void>((resolve, reject) => {
    // A debug build compiles an 11 MB component slowly.
    const t = setTimeout(() => reject(new Error(`gatecast-server did not start:\n${output}`)), 90_000);
    const seen = (chunk: Buffer) => {
      output += chunk.toString();
      if (output.includes('listening on tcp')) { clearTimeout(t); resolve(); }
    };
    child.stdout!.on('data', seen);
    child.stderr!.on('data', seen);
    child.on('exit', (code) => { clearTimeout(t); reject(new Error(`gatecast-server exited ${code}:\n${output}`)); });
  });
  return { child, base: `http://127.0.0.1:${port}` };
}

async function startTs(folder: string, plugin: string, ports: Record<string, number>, dir: string): Promise<{ server: StartServerResult; base: string }> {
  const handlers = join(dir, `handlers-${plugin}`);
  mkdirSync(handlers, { recursive: true });
  writeFileSync(join(handlers, 'api.js'), `export default { name: 'api', shouldHandle: '/', backend: 'echo', auth: false, plugins: [${JSON.stringify(plugin)}] };`);
  const server = await startServer({
    port: 0,
    logPrefix: `plugins-parity-${plugin}`,
    handlersDir: handlers,
    builtinPlugins: false,
    backends: { echo: `http://127.0.0.1:${ports.echo}`, alt: `http://127.0.0.1:${ports.alt}` },
    pluginsDir: folder,
    pluginLimits: { timeoutMs: PARITY_TIMEOUT_MS },
  });
  return { server, base: `http://127.0.0.1:${(server.server.address() as { port: number }).port}` };
}

describe('plugins — the same requests against TypeScript and Rust', () => {
  let dir: string;
  let backends: { servers: HttpServer[]; ports: Record<string, number> };
  const started: { ts: StartServerResult[]; rust: ChildProcess[] } = { ts: [], rust: [] };

  beforeAll(async () => {
    dir = mkdtempSync(join(tmpdir(), 'gatecast-plugins-parity-'));
    backends = await echoBackends();
    // The TypeScript plugin, compiled; the Rust one, as built; each alone in a folder.
    mkdirSync(join(dir, 'example'));
    mkdirSync(join(dir, 'sandbox'));
    mkdirSync(join(dir, 'js'));
    const lines: string[] = [];
    const status = await compilePlugin(EXAMPLE, join(dir, 'example', 'example.wasm'), true, (line) => lines.push(line));
    if (status !== 0) throw new Error(lines.join('\n'));
    copyFileSync(SANDBOX, join(dir, 'sandbox', 'sandbox.wasm'));
    // The same source as a JavaScript plugin: bundled, `gatecast/plugin` included.
    const esbuild = await import('esbuild');
    await esbuild.build({
      entryPoints: [EXAMPLE], bundle: true, format: 'esm', platform: 'neutral', outfile: join(dir, 'js', 'example.mjs'),
      alias: { 'gatecast/plugin': PLUGIN_MODULE }, logLevel: 'silent',
    });
  }, 120_000);

  afterAll(async () => {
    await Promise.all(started.ts.map((server) => server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 })));
    for (const child of started.rust) child.kill('SIGKILL');
    for (const server of backends?.servers ?? []) server.close();
    rmSync(dir, { recursive: true, force: true });
  });

  const components = [
    { label: 'a TypeScript plugin compiled to a component', folder: 'example', plugin: 'example' },
    { label: 'a Rust-authored component', folder: 'sandbox', plugin: 'sandbox' },
  ];

  for (const component of components) {
    describe(component.label, () => {
      let ts: string;
      let rust: string | undefined;

      beforeAll(async () => {
        const folder = join(dir, component.folder);
        const t = await startTs(folder, component.plugin, backends.ports, dir);
        started.ts.push(t.server);
        ts = t.base;
        if (rustBuilt) {
          const r = await startRust(folder, component.plugin, backends.ports, dir);
          started.rust.push(r.child);
          rust = r.base;
        }
      }, 120_000);

      for (const c of CASES) {
        it(`${c.name} — under Node (jco)`, async () => {
          expect(await send(ts, c)).toEqual(c.expect);
        });
        it.skipIf(!rustBuilt)(`${c.name} — gatecast-server (wasmtime)`, async () => {
          expect(await send(rust!, c)).toEqual(c.expect);
        });
      }
    });
  }

  describe('the TypeScript source as a JavaScript plugin under Node', () => {
    let ts: string;
    beforeAll(async () => {
      const t = await startTs(join(dir, 'js'), 'example', backends.ports, dir);
      started.ts.push(t.server);
      ts = t.base;
    }, 60_000);

    for (const c of CASES) {
      it(c.name, async () => {
        expect(await send(ts, c)).toEqual(c.expect);
      });
    }
  });
});
