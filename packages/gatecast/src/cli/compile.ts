/**
 * `gatecast compile <plugin.ts> -o <plugin.wasm>` — a plugin written with
 * `gatecast/plugin` as a WebAssembly component of the world
 * `gatecast:module/module@0.6.0`, which both runtimes load from their plugins
 * folder (docs/PLUGINS.md).
 *
 * 1. **Bundle** with esbuild: the plugin and everything it imports, as one
 *    ES module exporting the world's interfaces (`plugin`, `http`) through
 *    `toComponentExports` — the same conversions Node runs a `.js` plugin
 *    through.
 * 2. **Check for Node APIs** while bundling: an import of a Node builtin
 *    (`node:fs`, `fs`, …) and a use of a Node global (`process`, `Buffer`,
 *    `require`, `__dirname`, …) as a free variable. A plugin that uses Node
 *    is not compiled — a component runs where there is no Node — and the
 *    same warning as a route's node module is printed. Exit 0, or 1 with
 *    `--strict`.
 * 3. **Componentize** with ComponentizeJS (`@bytecodealliance/componentize-js`,
 *    an optional peer dependency, loaded only here).
 */
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { builtinModules } from 'node:module';
import { tmpdir } from 'node:os';
import { basename, dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { checkFlags, has, one, parseArgs, UsageError } from './args.js';

export const COMPILE_USAGE = 'gatecast compile <plugin.ts|plugin.js> -o|--out <plugin.wasm> [--strict]';

/** The Node globals a component does not have. */
export const NODE_GLOBALS = ['process', 'Buffer', 'require', 'module', 'exports', '__dirname', '__filename', 'global', 'setImmediate', 'clearImmediate'] as const;

const MARK = '__gatecast_node_global_';
const BUILTINS = new Set(builtinModules.flatMap((name) => [name, name.split('/')[0]]));

/** The warning for a plugin that uses Node — the wording of a route's node module (module-host.ts). */
export function nodePluginWarning(file: string, why: string): string {
  return `warning: ${file} uses Node APIs (${why}); it runs only when gatecast runs under Node — gatecast-server (Rust) will refuse it`;
}

interface Esbuild {
  build(options: Record<string, unknown>): Promise<{ outputFiles?: { text: string }[] }>;
}

async function optional<T>(specifier: string, what: string): Promise<T> {
  try {
    return (await import(specifier)) as T;
  } catch (err) {
    if ((err as { code?: string }).code === 'ERR_MODULE_NOT_FOUND') {
      throw new MissingTool(`gatecast compile needs ${specifier} (${what}) — npm install --save-dev ${specifier}`);
    }
    throw err;
  }
}

class MissingTool extends Error {}

/** `gatecast/plugin`, from this package: `dist/plugin.js`, or `src/plugin.ts` under the tests. */
function pluginModule(): string {
  const here = dirname(fileURLToPath(import.meta.url));
  const built = join(here, '..', 'plugin.js');
  return existsSync(built) ? built : join(here, '..', 'plugin.ts');
}

/** What a bundle found that needs Node. */
export interface NodeUse {
  imports: string[];
  globals: string[];
}

/** Bundle a plugin to one ES module exporting the world's interfaces, noting what needs Node. */
export async function bundlePlugin(file: string): Promise<{ source: string; node: NodeUse }> {
  const esbuild = await optional<Esbuild>('esbuild', 'to bundle the plugin');
  const imports = new Set<string>();
  const entry = `import definition from ${JSON.stringify(resolve(file))};
import { toComponentExports } from 'gatecast/plugin';
const world = toComponentExports(definition);
export const plugin = world.plugin;
export const http = world.http;
`;
  const result = await esbuild.build({
    stdin: { contents: entry, resolveDir: dirname(resolve(file)), sourcefile: 'gatecast-plugin-entry.js', loader: 'js' },
    bundle: true,
    write: false,
    format: 'esm',
    platform: 'neutral',
    target: 'es2022',
    mainFields: ['module', 'main'],
    conditions: ['import', 'default'],
    logLevel: 'silent',
    alias: { 'gatecast/plugin': pluginModule() },
    // A free use of a Node global becomes a marked name, found below.
    define: Object.fromEntries(NODE_GLOBALS.map((name) => [name, `${MARK}${name}`])),
    plugins: [{
      name: 'gatecast-node-builtins',
      setup(build: { onResolve(options: { filter: RegExp }, callback: (args: { path: string }) => unknown): void }) {
        build.onResolve({ filter: /.*/ }, (args) => {
          const bare = args.path.startsWith('node:') ? args.path.slice(5) : args.path;
          if (args.path.startsWith('node:') || BUILTINS.has(bare) || BUILTINS.has(bare.split('/')[0])) {
            imports.add(args.path.startsWith('node:') ? args.path : `node:${args.path}`);
            return { path: args.path, external: true };
          }
          return undefined;
        });
      },
    }],
  });
  const source = result.outputFiles?.[0]?.text ?? '';
  const globals = NODE_GLOBALS.filter((name) => source.includes(`${MARK}${name}`));
  return { source, node: { imports: [...imports].sort(), globals: [...globals] } };
}

/** The reason text for the warning: `imports node:fs, process`. */
export function nodeUseWhy(node: NodeUse): string {
  const parts: string[] = [];
  if (node.imports.length > 0) parts.push(`imports ${node.imports.join(', ')}`);
  parts.push(...node.globals);
  return parts.join(', ');
}

/** The WIT folder: `wit/` at the package root (shipped in the package). */
function witDir(): string {
  const here = dirname(fileURLToPath(import.meta.url));
  // dist/cli → ../../wit; src/cli → ../../wit
  return resolve(here, '..', '..', 'wit');
}

/** Compile a plugin to a component. Returns the exit status. */
export async function compilePlugin(file: string, out: string, strict: boolean, log = (line: string) => process.stderr.write(`${line}\n`)): Promise<number> {
  if (!existsSync(file)) {
    log(`gatecast compile: ${file} does not exist`);
    return 1;
  }
  let bundle;
  try {
    bundle = await bundlePlugin(file);
  } catch (err) {
    log(`gatecast compile: ${err instanceof MissingTool ? err.message : `${file} did not bundle: ${err instanceof Error ? err.message : String(err)}`}`);
    return 1;
  }
  if (bundle.node.imports.length > 0 || bundle.node.globals.length > 0) {
    log(nodePluginWarning(file, nodeUseWhy(bundle.node)));
    log(`gatecast compile: ${file} not compiled; as JavaScript it runs from the plugins folder under Node`);
    return strict ? 1 : 0;
  }
  let componentize: (options: Record<string, unknown>) => Promise<{ component: Uint8Array }>;
  try {
    ({ componentize } = await optional<{ componentize: typeof componentize }>('@bytecodealliance/componentize-js', 'to make the component'));
  } catch (err) {
    log(`gatecast compile: ${err instanceof Error ? err.message : String(err)}`);
    return 1;
  }
  const work = mkdtempSync(join(tmpdir(), 'gatecast-compile-'));
  try {
    const source = join(work, `${basename(file).replace(/\.[cm]?[jt]s$/, '')}.js`);
    writeFileSync(source, bundle.source);
    const { component } = await componentize({
      sourcePath: source,
      witPath: witDir(),
      worldName: 'module',
      // A plugin is called, it serves nothing itself.
      disableFeatures: ['fetch-event'],
    });
    writeFileSync(out, component);
    log(`gatecast compile: ${out} (${component.length} bytes)`);
    return 0;
  } catch (err) {
    log(`gatecast compile: ${file} did not compile: ${err instanceof Error ? err.message : String(err)}`);
    return 1;
  } finally {
    rmSync(work, { recursive: true, force: true });
  }
}

/** The command. */
export async function compile(argv: readonly string[]): Promise<number> {
  // `-o` is `--out`.
  const p = parseArgs(argv.map((arg) => (arg === '-o' ? '--out' : arg)), new Set(['out']));
  checkFlags(p, new Set(['out', 'strict']));
  const file = p.positional[0];
  const out = one(p, 'out');
  if (file === undefined) throw new UsageError('a plugin file is required');
  if (out === undefined) throw new UsageError('-o <plugin.wasm> is required');
  if (p.positional.length > 1) throw new UsageError(`one plugin at a time (also given: ${p.positional.slice(1).join(' ')})`);
  return compilePlugin(file, out, has(p, 'strict'));
}
