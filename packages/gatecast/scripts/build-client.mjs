#!/usr/bin/env node
// Builds the browser client, twice over:
// - `gatecast/client` (dist/client): one ESM file for an app's bundler, plus
//   its declarations — the import-it-yourself form;
// - the bundles a gateway serves (dist/served: client and worker, plain and
//   minified, and the client's types), reading their two server-decided values from a parameter a
//   server wraps around them (`browser-bundle.ts`), so esbuild is never needed
//   at runtime.
import { buildSync } from 'esbuild';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { dirname, resolve } from 'node:path';
import { createRequire } from 'node:module';
import { copyFileSync, readFileSync, writeFileSync } from 'node:fs';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
buildSync({
  entryPoints: [resolve(root, 'src/browser/index.ts')],
  outfile: resolve(root, 'dist/client/index.js'),
  bundle: true,
  format: 'esm',
  target: 'es2022',
  platform: 'neutral',
  logLevel: 'warning',
});
// Kept in step with `SERVED_DEFINE` and `servedFile` in src/browser-bundle.ts
// (scripts/check-served.mjs holds the built files to it).
const SERVED_DEFINE = { __CONTROL_PREFIX__: '__gatecastServed.controlPrefix', __DEFAULT_PATH__: '__gatecastServed.connectionPath', __WORKER_HASH__: '__gatecastServed.workerHash' };
for (const bundle of ['client', 'worker']) {
  for (const minify of [false, true]) {
    buildSync({
      entryPoints: [resolve(root, 'src/browser', bundle === 'client' ? 'global.ts' : 'worker.ts')],
      outfile: resolve(root, 'dist/served', `${bundle}${minify ? '.min' : ''}.js`),
      bundle: true,
      format: 'iife',
      target: 'es2022',
      minifyWhitespace: minify,
      minifySyntax: minify,
      logLevel: 'warning',
      define: SERVED_DEFINE,
    });
  }
}

// The served types (`<prefix>/client.d.ts`). `npm run build` has compiled
// src/ by now, so the one definition is used.
const { clientTypes, CLIENT_TYPES_FILE } = await import('../dist/browser-bundle.js');
writeFileSync(resolve(root, 'dist/served', CLIENT_TYPES_FILE), clientTypes(readFileSync(resolve(root, 'src/react/types.ts'), 'utf8')));

const tsc = createRequire(import.meta.url).resolve('typescript/bin/tsc');
execFileSync(process.execPath, [tsc, '-p', resolve(root, 'src/browser/tsconfig.build.json')], { stdio: 'inherit' });

// Topic leadership's Redis script lives in the Rust core crate; both runtimes
// load that one file (docs/LEADERSHIP.md). `leadership.ts` reads dist's copy.
copyFileSync(resolve(root, '../../crates/gatecast-core/src/leadership.lua'), resolve(root, 'dist/leadership.lua'));
