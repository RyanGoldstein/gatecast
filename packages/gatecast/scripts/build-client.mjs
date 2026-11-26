#!/usr/bin/env node
// Builds `gatecast/client` (dist/client): the browser client as one ESM file
// for an app's bundler, plus its declarations. The same source is served by a
// gateway as an IIFE (`browser-bundle.ts`); this is the import-it-yourself form.
import { buildSync } from 'esbuild';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { dirname, resolve } from 'node:path';
import { createRequire } from 'node:module';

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
const tsc = createRequire(import.meta.url).resolve('typescript/bin/tsc');
execFileSync(process.execPath, [tsc, '-p', resolve(root, 'src/browser/tsconfig.build.json')], { stdio: 'inherit' });
