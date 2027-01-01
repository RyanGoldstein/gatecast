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
import { CLIENT_TYPES_FILE, SERVED_DEFINE, YJS_BUILD, YJS_ENTRY, YJS_FILE, buildBrowserBundles, clientTypes, servedFile, yjsBanner, yjsNotices } from '../dist/browser-bundle.js';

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
// The embedded Yjs (`<prefix>/yjs.js`): built, current, served as built, its
// license notice first — and never inside the client or the worker.
const yjsFresh = buildSync({
  ...YJS_BUILD, write: false,
  entryPoints: [resolve(root, 'src', YJS_ENTRY)],
  banner: { js: yjsBanner(yjsNotices(import.meta.url)) },
}).outputFiles[0].text;
const yjsBuilt = readFileSync(resolve(root, 'dist/served', YJS_FILE), 'utf8');
assert.equal(yjsBuilt, yjsFresh, `dist/served/${YJS_FILE} is stale or built differently`);
assert.ok(yjsBuilt.startsWith('/*! Yjs, embedded') && yjsBuilt.includes('yjs ') && yjsBuilt.includes('lib0 ') && yjsBuilt.includes('MIT License'), 'the embedded Yjs carries its license notices first');
assert.ok(yjsBuilt.includes('__gatecastYjs'), 'the embedded Yjs sets its global');
new Script(yjsBuilt);
const bundles = buildBrowserBundles({ minify: true });
assert.equal(bundles.yjsJs.toString(), yjsBuilt, 'the built package serves another Yjs');
for (const js of [bundles.clientJs.toString(), bundles.workerJs.toString()]) {
  assert.ok(!js.includes('Yjs was already imported'), 'Yjs is bundled into the client or the worker');
}
console.log('served bundles: ok (prebuilt, current, served without esbuild; yjs.js apart, with its notice)');
