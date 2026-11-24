import { readdir } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, extname, join, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { logPrefix } from '../log.js';

/**
 * Generic plugin autoloader.
 *
 * Every plugin collection in this package follows the same shape as the route
 * handlers in `router.ts` and the cdktf builders in infrastructure code: a directory of
 * modules, each default-exporting one object that satisfies a plugin interface,
 * collected into a typed array. Adding a plugin means adding a file — there is no
 * registration list to keep in sync.
 */

/** A plugin as it was found on disk. */
export interface LoadedPlugin<T> {
  /** Plugin identity — the plugin's own `name`, else the filename without extension. */
  name: string;
  /** Absolute path of the module it was loaded from. */
  file: string;
  /** The default export. */
  plugin: T;
}

/** Extensions treated as loadable modules. `.ts` is included so the built-in
 *  plugins autoload under vitest/tsx without a build step. */
const MODULE_EXTENSIONS = new Set(['.js', '.mjs', '.ts', '.mts']);

/**
 * Decide whether a directory entry is a plugin module.
 * Declaration files, test files, source maps and `_`-prefixed partials are skipped
 * so a plugin directory can hold helpers alongside the plugins themselves.
 */
function isPluginFile(file: string): boolean {
  if (file.startsWith('_') || file.startsWith('.')) return false;
  if (file.endsWith('.d.ts') || file.endsWith('.d.mts')) return false;
  if (/\.(test|spec)\.[cm]?[jt]s$/.test(file)) return false;
  return MODULE_EXTENSIONS.has(extname(file));
}

/** Strip the extension to derive a fallback plugin name from its filename. */
function nameFromFile(file: string): string {
  return file.slice(0, file.length - extname(file).length);
}

export interface LoadPluginDirOptions {
  /** Collection label used in log lines, e.g. `'pubsub'` or `'auth'`. */
  kind: string;
  /**
   * Reject a module that does not satisfy the plugin interface.
   * Return a human-readable reason to skip it, or `null` when it is valid.
   */
  validate(candidate: unknown): string | null;
}

/**
 * Load every plugin module in a directory into a typed collection.
 *
 * A missing directory yields an empty array — a consumer that has no plugins of a
 * given kind is not an error. A module that fails `validate` is skipped with a
 * warning rather than throwing, so one malformed file cannot stop the server from
 * booting; a module that throws on *import* is a genuine defect and propagates.
 */
export async function loadPluginDir<T extends { name?: string }>(
  dir: string,
  options: LoadPluginDirOptions,
): Promise<LoadedPlugin<T>[]> {
  const pfx = logPrefix();

  let files: string[];
  try {
    files = await readdir(dir);
  } catch {
    return [];
  }

  const loaded: LoadedPlugin<T>[] = [];

  for (const file of files.sort()) {
    if (!isPluginFile(file)) continue;

    const modulePath = join(dir, file);
    // pathToFileURL so absolute Windows paths (C:\...) remain importable.
    const mod = (await import(pathToFileURL(modulePath).href)) as { default?: unknown };
    const candidate = mod.default;

    const reason = options.validate(candidate);
    if (reason !== null) {
      console.warn(`${pfx}: skipping ${options.kind} plugin ${file} — ${reason}`);
      continue;
    }

    const plugin = candidate as T;
    const name = plugin.name ?? nameFromFile(file);
    loaded.push({ name, file: modulePath, plugin });
  }

  return loaded;
}

/**
 * Load several plugin directories into one collection.
 *
 * Later directories win: a plugin whose name already exists replaces the earlier
 * one, so a consumer can override a built-in by shipping a file of the same name.
 */
export async function loadPluginDirs<T extends { name?: string }>(
  dirs: string[],
  options: LoadPluginDirOptions,
): Promise<LoadedPlugin<T>[]> {
  const byName = new Map<string, LoadedPlugin<T>>();

  for (const dir of dirs) {
    for (const entry of await loadPluginDir<T>(dir, options)) {
      byName.set(entry.name, entry);
    }
  }

  return Array.from(byName.values());
}

/**
 * Locate the built-in plugin directory for a collection.
 *
 * Mirrors `resolveBrowserDir` in `browser-bundle.ts` and exists for the same
 * reason: when a consumer esbuild-bundles this package into their own output
 * (the host application does), `import.meta.url` points at *their* file, so the sibling
 * `plugins/` directory is not ours — or does not exist at all. In that case we
 * resolve the installed package through node_modules instead.
 *
 * The `log` sibling check guards the first branch: it confirms we are looking at
 * this package's own `src/`/`dist/` layout rather than a coincidentally-named
 * `plugins/` directory next to a consumer's bundle.
 *
 * Returns `null` when no built-in directory can be found, which is not fatal —
 * a consumer can still supply plugins from their own directories.
 */
export function resolveBuiltinPluginDir(metaUrl: string, kind: string): string | null {
  const here = dirname(fileURLToPath(metaUrl));
  const local = join(here, 'plugins');
  const parent = dirname(here);
  const isOwnLayout = existsSync(join(parent, 'log.js')) || existsSync(join(parent, 'log.ts'));

  if (isOwnLayout && existsSync(local)) return local;

  try {
    const req = createRequire(metaUrl);
    const pkgDir = dirname(req.resolve('gatecast/package.json'));
    const fromPackage = resolve(pkgDir, 'dist', kind, 'plugins');
    if (existsSync(fromPackage)) return fromPackage;
  } catch {
    // Not resolvable as an installed package — fall through.
  }

  return null;
}
