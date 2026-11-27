/**
 * The served browser bundles are built once, at package build time, and read
 * the two values a server decides — control prefix, connection path — from a
 * parameter serving wraps around them (`browser-bundle.ts`), so esbuild is
 * never a runtime dependency. (scripts/check-served.mjs checks the BUILT files.)
 */
import { describe, expect, it } from 'vitest';
import { Script, createContext, runInContext } from 'node:vm';
import { buildSync } from 'esbuild';
import { SERVED_DEFINE, buildBrowserBundles, wrapServed } from '../src/browser-bundle.js';

const AWKWARD: [string, string][] = [['/_proxy', '/'], ['/_gc', '/_gatecast'], ['/we"ird\\pre', "/it's/a path\n</script>"], ['', '']];

describe('served bundles take their values from the wrapper', () => {
  for (const minify of [false, true]) {
    for (const [prefix, path] of AWKWARD) {
      it(`minify ${minify}: ${JSON.stringify([prefix, path])} arrives exactly`, () => {
        // The same define and options as the real bundles, on a probe that reports what it sees.
        const probe = buildSync({
          stdin: { contents: `declare const __CONTROL_PREFIX__: string; declare const __DEFAULT_PATH__: string;
            const p = typeof __CONTROL_PREFIX__ !== 'undefined' ? __CONTROL_PREFIX__ : 'fallback';
            const d = typeof __DEFAULT_PATH__ !== 'undefined' ? __DEFAULT_PATH__ : 'fallback';
            (globalThis as any).seen = [p, d, p + '/worker.js', (d || 'empty'), p.length];`, loader: 'ts' },
          bundle: true, format: 'iife', target: 'es2022', write: false,
          minifyWhitespace: minify, minifySyntax: minify, logLevel: 'silent', define: SERVED_DEFINE,
        }).outputFiles[0].text;
        const context = createContext({});
        runInContext(wrapServed(probe, prefix, path), context);
        expect(context.seen).toEqual([prefix, path, prefix + '/worker.js', path || 'empty', prefix.length]);
      });
    }
  }

  for (const minify of [false, true]) {
    it(`the real bundles (minify ${minify}) compile wrapped, values in, nothing left to fill`, () => {
      const { clientJs, workerJs } = buildBrowserBundles({ minify, controlPrefix: '_gc', connectionPath: '/_gatecast' });
      for (const js of [clientJs.toString(), workerJs.toString()]) {
        expect(() => new Script(js)).not.toThrow();
        expect(js).toContain(JSON.stringify({ controlPrefix: '/_gc', connectionPath: '/_gatecast' }));
        expect(js).not.toMatch(/__CONTROL_PREFIX__|__DEFAULT_PATH__/);
      }
    });
  }
});
