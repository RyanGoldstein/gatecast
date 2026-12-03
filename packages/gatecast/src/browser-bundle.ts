import { createRequire } from 'node:module';
import { dirname, resolve } from 'node:path';
import { existsSync, readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { createHash } from 'node:crypto';

export interface BrowserBundleOptions {
  minify?: boolean;
  /** Control prefix (without leading slash). Injected into browser bundles at compile time. Default: '_'. */
  controlPrefix?: string;
  /** Default connection path (e.g. '/events'). Injected into browser bundles at compile time. Default: '/'. */
  connectionPath?: string;
}

export interface BrowserBundles {
  clientJs: Buffer;
  workerJs: Buffer;
  /** `<prefix>/client.d.ts`: the served script's types (`clientTypes`). */
  clientTypes: Buffer;
  /** Each file's `bundleHash`, its versioned URL's (`client.<hash>.js`). */
  hashes: { client: string; worker: string; types: string };
}

/** A versioned bundle URL's cache: a year, never revalidated. */
export const BUNDLE_IMMUTABLE_CACHE = 'public, max-age=31536000, immutable';
/** `client.js`'s redirect, and the unversioned worker and types: five minutes. */
export const BUNDLE_REDIRECT_CACHE = 'public, max-age=300';
export const BUNDLE_SHORT_CACHE = BUNDLE_REDIRECT_CACHE;

/**
 * A bundle's version in its URL: the first 16 hex digits of the SHA-256 of
 * the bytes served. Rust twin: `gatecast_core::surfaces::bundle_hash`.
 */
export function bundleHash(bytes: Buffer | string): string {
  return createHash('sha256').update(bytes).digest('hex').slice(0, 16);
}

/**
 * The served bundles (`/_/client.js`, `/_/worker.js`) are built ONCE,
 * when the package is built (`scripts/build-client.mjs`), so esbuild is a build
 * tool, never a runtime dependency of the apps that install gatecast. The two
 * values a server decides — the control prefix and the connection path — are
 * read from a parameter (`__gatecastServed`) that serving wraps around the
 * bundle (`wrapServed`). A parameter, not text spliced into string literals:
 * the minifier cannot fold an expression over it, and JSON does the escaping.
 */
export const SERVED_DEFINE = {
  __CONTROL_PREFIX__: '__gatecastServed.controlPrefix',
  __DEFAULT_PATH__: '__gatecastServed.connectionPath',
  __WORKER_HASH__: '__gatecastServed.workerHash',
} as const;

/** The served types' file name, beside the bundles in `dist/served`. */
export const CLIENT_TYPES_FILE = 'client.d.ts';

/**
 * `<prefix>/client.d.ts`: the client's types (`src/react/types.ts`, which is
 * declarations only) and the global the served script installs. The same for
 * every prefix, so it is built once with the package (`scripts/build-client.mjs`
 * calls this) and served as is by both runtimes.
 */
export function clientTypes(typesSource: string): string {
  return `// gatecast browser client: the types of the script served at <prefix>/client.js.
// Generated from gatecast's src/react/types.ts.

${typesSource.trimEnd()}

declare global {
  interface Window {
    gatecast: IGatecast;
    /** Alias of \`gatecast.MessageClient\`. */
    MessageClient: IMessageClientConstructor;
  }
  var gatecast: IGatecast;
  var MessageClient: IMessageClientConstructor;
}
`;
}

/** Where the prebuilt bundles are: `dist/served`, beside this module once built. */
export const SERVED_DIR = 'served';

/** The four prebuilt files, by bundle and minification. */
export function servedFile(bundle: 'client' | 'worker', minify: boolean): string {
  return `${bundle}${minify ? '.min' : ''}.js`;
}

/**
 * A built bundle, given its values: one function around it, called with them.
 * `workerHash` (the client only): its worker's versioned URL, so the worker is
 * cached as long as the client.
 */
export function wrapServed(bundle: string, controlPrefix: string, connectionPath: string, workerHash?: string): string {
  const values = workerHash === undefined ? { controlPrefix, connectionPath } : { controlPrefix, connectionPath, workerHash };
  return `(function (__gatecastServed) {\n${bundle}\n})(${JSON.stringify(values)});\n`;
}

const here = dirname(fileURLToPath(import.meta.url));
/** Running from TypeScript source (tests, development) rather than the built package. */
const fromSource = fileURLToPath(import.meta.url).endsWith('.ts');

/**
 * The prebuilt bundles' directory. Beside this module in the built package; when
 * a consumer bundles gatecast into its own output, `import.meta.url` points
 * there instead, so the package is found through node_modules (its `dist` must
 * be shipped with the app).
 */
function servedDir(): string {
  const local = resolve(here, SERVED_DIR);
  if (existsSync(local)) return local;
  const pkgDir = dirname(createRequire(import.meta.url).resolve('gatecast/package.json'));
  return resolve(pkgDir, 'dist', SERVED_DIR);
}

/** From source: built on the spot with esbuild (a devDependency), so tests never see a stale build. */
function buildFromSource(bundle: 'client' | 'worker', minify: boolean): string {
  const { buildSync } = createRequire(import.meta.url)('esbuild') as typeof import('esbuild');
  const result = buildSync({
    entryPoints: [resolve(here, 'browser', bundle === 'client' ? 'global.ts' : 'worker.ts')],
    bundle: true,
    format: 'iife',
    target: 'es2022',
    write: false,
    minifyWhitespace: minify,
    minifySyntax: minify,
    logLevel: 'silent',
    define: SERVED_DEFINE,
  });
  return result.outputFiles[0].text;
}

const cache = new Map<string, BrowserBundles>();

export function buildBrowserBundles(options?: BrowserBundleOptions): BrowserBundles {
  const minify = options?.minify ?? false;
  const prefix = '/' + (options?.controlPrefix ?? '_');
  const path = options?.connectionPath ?? '/';
  const key = `${minify}:${prefix}:${path}`;

  const existing = cache.get(key);
  if (existing) return existing;

  const one = (bundle: 'client' | 'worker', workerHash?: string): Buffer => Buffer.from(wrapServed(
    fromSource
      ? buildFromSource(bundle, minify)
      : readFileSync(resolve(servedDir(), servedFile(bundle, minify)), 'utf8'),
    prefix,
    path,
    workerHash,
  ));
  const types = Buffer.from(fromSource
    ? clientTypes(readFileSync(resolve(here, 'react', 'types.ts'), 'utf8'))
    : readFileSync(resolve(servedDir(), CLIENT_TYPES_FILE), 'utf8'));
  // The worker first: the client names it by its hash, so the client's own
  // hash changes when the worker's does.
  const workerJs = one('worker');
  const workerHash = bundleHash(workerJs);
  const clientJs = one('client', workerHash);
  const bundles: BrowserBundles = {
    clientJs, workerJs, clientTypes: types,
    hashes: { client: bundleHash(clientJs), worker: workerHash, types: bundleHash(types) },
  };
  cache.set(key, bundles);
  return bundles;
}

/** Convenience accessor for the client bundle. */
export function getClientJS(options?: BrowserBundleOptions): Buffer {
  return buildBrowserBundles(options).clientJs;
}

/** The served script's types (`<prefix>/client.d.ts`). */
export function getClientTypes(): Buffer {
  return buildBrowserBundles().clientTypes;
}

/** Convenience accessor for the worker bundle. */
export function getWorkerJS(options?: BrowserBundleOptions): Buffer {
  return buildBrowserBundles(options).workerJs;
}
