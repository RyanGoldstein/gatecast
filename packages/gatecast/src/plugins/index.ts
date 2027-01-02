/**
 * The plugins folder under Node — `startServer({ pluginsDir })`, the same
 * folder gatecast-server reads as `pluginsDir` (docs/PLUGINS.md).
 *
 * - `.wasm` — a WebAssembly component (`wasm-host.ts`), sandboxed: the
 *   same file gatecast-server runs.
 * - `.js`, `.mjs`, `.cjs` — a JavaScript plugin (`js-host.ts`), in-process,
 *   `node` unless it declares `host: 'portable'`. gatecast-server refuses it.
 * - anything else — not a plugin; ignored (a `.ts` source is refused: build
 *   it, or compile it with `gatecast compile`).
 *
 * Loaded when the pipelines compile: at startup, and again on a reconfigure
 * (the folder is read afresh; a folder that no longer loads keeps the set in
 * force). A route names its plugins in `plugins`.
 */
import { readdir, readFile } from 'node:fs/promises';
import { extname, join } from 'node:path';
import { loadJsPlugin } from './js-host.js';
import { loadWasmPlugin, PLUGIN_LIMIT_DEFAULTS, PluginLoadError, type HostedPlugin, type PluginLimits, type PluginObserver } from './wasm-host.js';

export { capMemory, PLUGIN_LIMIT_DEFAULTS, PluginCallError, PluginLoadError, WORLD, loadWasmPlugin } from './wasm-host.js';
export type { CallIo, CallOutcome, HostedPlugin, PhaseName, PluginLimits, PluginObserver } from './wasm-host.js';
export { loadJsPlugin } from './js-host.js';
export { jsPluginRefusal, pluginHttpAllowed } from './values.js';

/** Every plugin in a folder, by name. */
export class PluginSet {
  constructor(private readonly byName: ReadonlyMap<string, HostedPlugin>) {}

  static empty(): PluginSet {
    return new PluginSet(new Map());
  }

  get(name: string): HostedPlugin | undefined {
    return this.byName.get(name);
  }

  names(): string[] {
    return [...this.byName.keys()].sort();
  }

  get size(): number {
    return this.byName.size;
  }

  plugins(): HostedPlugin[] {
    return [...this.byName.values()];
  }

  /** Stop every instance. */
  async close(): Promise<void> {
    await Promise.all(this.plugins().map((plugin) => plugin.close()));
  }
}

/** The limits with their defaults filled in. */
export function resolvePluginLimits(limits: PluginLimits = {}): Readonly<Required<PluginLimits>> {
  const resolved = { ...PLUGIN_LIMIT_DEFAULTS, ...Object.fromEntries(Object.entries(limits).filter(([, v]) => v !== undefined)) } as Required<PluginLimits>;
  if (!Number.isInteger(resolved.instances) || resolved.instances < 1) throw new PluginLoadError('pluginLimits.instances must be at least 1');
  if (!(resolved.timeoutMs > 0)) throw new PluginLoadError('pluginLimits.timeoutMs must be above 0');
  if (!(resolved.memoryBytes > 0)) throw new PluginLoadError('pluginLimits.memoryBytes must be above 0');
  return Object.freeze(resolved);
}

const JS = new Set(['.js', '.mjs', '.cjs']);
const TS = new Set(['.ts', '.mts', '.cts']);

/**
 * Load every plugin in `dir` (not recursively), in name order. Fails on the
 * first file that is not a plugin, naming it — a folder that quietly skipped
 * one would serve its routes without it. What loaded before the failure is
 * closed.
 */
export async function loadPlugins(dir: string, limits: PluginLimits = {}, observer: PluginObserver = {}): Promise<PluginSet> {
  const resolved = resolvePluginLimits(limits);
  let entries: string[];
  try {
    entries = (await readdir(dir)).sort();
  } catch (err) {
    throw new PluginLoadError(`plugins folder ${dir}: ${err instanceof Error ? err.message : String(err)}`);
  }
  const loaded = new Map<string, HostedPlugin>();
  try {
    for (const entry of entries) {
      const file = join(dir, entry);
      const ext = extname(entry);
      let plugin: HostedPlugin;
      if (ext === '.wasm') plugin = await loadWasmPlugin(file, new Uint8Array(await readFile(file)), resolved, observer);
      else if (JS.has(ext)) plugin = await loadJsPlugin(file);
      else if (TS.has(ext)) throw new PluginLoadError(`plugin ${file} is TypeScript: build it to .js, or compile it to a component with \`gatecast compile ${entry}\``);
      else continue;
      const existing = loaded.get(plugin.name);
      if (existing !== undefined) {
        await plugin.close();
        throw new PluginLoadError(`plugins ${existing.file} and ${file} are both named "${plugin.name}"`);
      }
      loaded.set(plugin.name, plugin);
    }
  } catch (err) {
    await Promise.all([...loaded.values()].map((plugin) => plugin.close()));
    throw err;
  }
  return new PluginSet(loaded);
}

/**
 * The plugins a route names, from the set — or why not: a name the folder
 * does not have refuses the start, never a route served without it.
 * ⇄ Rust `gatecast_proxy::plugin::route_plugins`.
 */
export function routePlugins(set: PluginSet, route: string, names: readonly string[]): HostedPlugin[] {
  return names.map((name) => {
    const plugin = set.get(name);
    if (plugin === undefined) {
      const known = set.names();
      throw new PluginLoadError(`route "${route}" names plugin "${name}", which the plugins folder does not have (${known.length === 0 ? 'it has none' : `it has ${known.join(', ')}`})`);
    }
    return plugin;
  });
}
