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
  /**
   * `<prefix>/yjs.js`: the embedded Yjs a served client loads for
   * `client.collab(topic)` with no adapter (`yjsBundle`). The same for every
   * prefix; never part of `client.js`.
   */
  yjsJs: Buffer;
  /** Each file's `bundleHash`, its versioned URL's (`client.<hash>.js`). */
  hashes: { client: string; worker: string; types: string; yjs: string };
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

/** The embedded Yjs's file name, beside the bundles in `dist/served`. */
export const YJS_FILE = 'yjs.js';

/**
 * The embedded Yjs's source: the `yjs` dependency (MIT), set as
 * `globalThis.__gatecastYjs` for the served client's loader
 * (`browser/yjs-loader.ts`). Built with the package (`scripts/build-client.mjs`).
 */
export const YJS_ENTRY = 'browser/yjs-entry.ts';

/** The esbuild options of the embedded Yjs (kept in step with `scripts/build-client.mjs`; `scripts/check-served.mjs` holds the built file to them). */
export const YJS_BUILD = { bundle: true, format: 'iife', target: 'es2022', minify: true, legalComments: 'inline', logLevel: 'silent' } as const;

/** The packages the embedded Yjs bundles, whose license notices it carries: yjs and lib0 (both MIT). */
export const YJS_PACKAGES = ['yjs', 'lib0'] as const;

/**
 * The license notices first in the built asset: Yjs and lib0 are MIT, and
 * their notices travel with their code. `notices`: each package's name,
 * version and LICENSE text, read from the installed packages (`yjsNotices`).
 */
export function yjsBanner(notices: readonly { name: string; version: string; license: string }[]): string {
  const body = notices.map((n) => `${n.name} ${n.version}\n${n.license.trim().replace(/\*\//g, '* /')}`).join('\n\n');
  return `/*! Yjs, embedded by gatecast for client.collab(topic) with no adapter.\n\n${body}\n*/`;
}

/** The notices of `YJS_PACKAGES`, as installed beside `from` (a module URL). */
export function yjsNotices(from: string): { name: string; version: string; license: string }[] {
  const require = createRequire(from);
  return YJS_PACKAGES.map((name) => {
    const dir = dirname(require.resolve(`${name}/package.json`, { paths: [dirname(require.resolve('yjs/package.json'))] }));
    const pkg = JSON.parse(readFileSync(resolve(dir, 'package.json'), 'utf8')) as { version: string };
    return { name, version: pkg.version, license: readFileSync(resolve(dir, 'LICENSE'), 'utf8') };
  });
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

/** The embedded Yjs from source: built on the spot with esbuild (a devDependency). */
function buildYjsFromSource(): string {
  const { buildSync } = createRequire(import.meta.url)('esbuild') as typeof import('esbuild');
  const result = buildSync({
    ...YJS_BUILD,
    entryPoints: [resolve(here, YJS_ENTRY)],
    write: false,
    banner: { js: yjsBanner(yjsNotices(import.meta.url)) },
  });
  return result.outputFiles[0].text;
}

let yjsCache: Buffer | undefined;
/** `<prefix>/yjs.js`: the same bytes for every prefix. */
function yjsBundle(): Buffer {
  yjsCache ??= Buffer.from(fromSource ? buildYjsFromSource() : readFileSync(resolve(servedDir(), YJS_FILE), 'utf8'));
  return yjsCache;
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
  const yjsJs = yjsBundle();
  const bundles: BrowserBundles = {
    clientJs, workerJs, clientTypes: types, yjsJs,
    hashes: { client: bundleHash(clientJs), worker: workerHash, types: bundleHash(types), yjs: bundleHash(yjsJs) },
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

/** The embedded Yjs (`<prefix>/yjs.js`). */
export function getYjsJS(): Buffer {
  return yjsBundle();
}

/** Convenience accessor for the worker bundle. */
export function getWorkerJS(options?: BrowserBundleOptions): Buffer {
  return buildBrowserBundles(options).workerJs;
}
