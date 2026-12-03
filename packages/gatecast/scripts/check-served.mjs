#!/usr/bin/env node
// After `npm run build`: the BUILT package serves its browser bundles from
// dist/served — without loading esbuild (a devDependency only) — and those
// files are what building from source gives.
import { strict as assert } from 'node:assert';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { Script } from 'node:vm';
import { CLIENT_TYPES_FILE, SERVED_DEFINE, buildBrowserBundles, clientTypes, servedFile } from '../dist/browser-bundle.js';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const require = createRequire(import.meta.url);
const esbuildLoaded = () => Object.keys(require.cache).some((file) => file.includes('/esbuild/'));

for (const minify of [false, true]) {
  const { clientJs, workerJs, hashes } = buildBrowserBundles({ minify, controlPrefix: '_gc', connectionPath: '/_' });
  for (const js of [clientJs.toString(), workerJs.toString()]) {
    assert.ok(js.length > 1000, 'a bundle was served');
    assert.ok(js.includes('{"controlPrefix":"/_gc","connectionPath":"/_"'), 'the values were passed');
    new Script(js); // compiles
  }
  assert.ok(clientJs.toString().includes(`"workerHash":"${hashes.worker}"`), 'the client names its worker by hash');
}
assert.ok(!esbuildLoaded(), 'serving loaded esbuild');

// The build script's define and options match the source build's.
const { buildSync } = require('esbuild');
for (const bundle of ['client', 'worker']) {
  for (const minify of [false, true]) {
    const fresh = buildSync({
      entryPoints: [resolve(root, 'src/browser', bundle === 'client' ? 'global.ts' : 'worker.ts')],
      bundle: true, format: 'iife', target: 'es2022', write: false,
      minifyWhitespace: minify, minifySyntax: minify, logLevel: 'silent', define: SERVED_DEFINE,
    }).outputFiles[0].text;
    assert.equal(readFileSync(resolve(root, 'dist/served', servedFile(bundle, minify)), 'utf8'), fresh, `dist/served/${servedFile(bundle, minify)} is stale or built differently`);
  }
}
// The served types: built, current, and what the built package serves.
const types = clientTypes(readFileSync(resolve(root, 'src/react/types.ts'), 'utf8'));
assert.equal(readFileSync(resolve(root, 'dist/served', CLIENT_TYPES_FILE), 'utf8'), types, `dist/served/${CLIENT_TYPES_FILE} is stale`);
assert.equal(buildBrowserBundles().clientTypes.toString(), types, 'the built package serves other types');
console.log('served bundles: ok (prebuilt, current, served without esbuild)');
