import { buildSync } from 'esbuild';
import { createRequire } from 'node:module';
import { dirname, resolve } from 'node:path';
import { existsSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

export interface BrowserBundleOptions {
  minify?: boolean;
  /** Control prefix (without leading slash). Injected into browser bundles at compile time. Default: '_proxy'. */
  controlPrefix?: string;
  /** Default connection path (e.g. '/events'). Injected into browser bundles at compile time. Default: '/'. */
  connectionPath?: string;
}

export interface BrowserBundles {
  clientJs: Buffer;
  workerJs: Buffer;
}

/**
 * Resolve the browser source directory.
 * When running from source (tests, standalone), import.meta.url points to this file
 * and the browser dir is a sibling. When bundled by a consumer (e.g. the host application),
 * import.meta.url points to the consumer's output, so we fall back to resolving
 * the gatecast package via node_modules.
 */
function resolveBrowserDir(): string {
  const local = resolve(dirname(fileURLToPath(import.meta.url)), 'browser');
  if (existsSync(resolve(local, 'client.ts'))) return local;

  const _require = createRequire(import.meta.url);
  const pkgDir = dirname(_require.resolve('gatecast/package.json'));
  return resolve(pkgDir, 'src', 'browser');
}

const browserDir = resolveBrowserDir();

const cache = new Map<string, BrowserBundles>();

export function buildBrowserBundles(options?: BrowserBundleOptions): BrowserBundles {
  const minify = options?.minify ?? false;
  const prefix = options?.controlPrefix ?? '_proxy';
  const path = options?.connectionPath ?? '/';
  const key = `${minify}:${prefix}:${path}`;

  const existing = cache.get(key);
  if (existing) return existing;

  const define = {
    '__CONTROL_PREFIX__': JSON.stringify('/' + prefix),
    '__DEFAULT_PATH__': JSON.stringify(path),
  };

  const client = buildSync({
    entryPoints: [resolve(browserDir, 'global.ts')],
    bundle: true,
    format: 'iife',
    target: 'es2022',
    write: false,
    minifyWhitespace: minify,
    minifySyntax: minify,
    logLevel: 'silent',
    define,
  });

  const worker = buildSync({
    entryPoints: [resolve(browserDir, 'worker.ts')],
    bundle: true,
    format: 'iife',
    target: 'es2022',
    write: false,
    minifyWhitespace: minify,
    minifySyntax: minify,
    logLevel: 'silent',
    define,
  });

  const bundles: BrowserBundles = {
    clientJs: Buffer.from(client.outputFiles[0].text),
    workerJs: Buffer.from(worker.outputFiles[0].text),
  };

  cache.set(key, bundles);
  return bundles;
}

/** Convenience accessor for the client bundle. */
export function getClientJS(options?: BrowserBundleOptions): Buffer {
  return buildBrowserBundles(options).clientJs;
}

/** Convenience accessor for the worker bundle. */
export function getWorkerJS(options?: BrowserBundleOptions): Buffer {
  return buildBrowserBundles(options).workerJs;
}
