import { configDefaults, defineConfig } from 'vitest/config';

// JSX as `src/react` is built (`jsx: react-jsx`): the automatic runtime, so
// components and tests need no `React` in scope. Everything else is vitest's
// default.
// `test/browser` holds the Playwright specs (`npm run test:browser`), which
// need real browsers and the built bundles: vitest leaves them out.
export default defineConfig({
  esbuild: { jsx: 'automatic' },
  test: { exclude: [...configDefaults.exclude, 'test/browser/**'] },
});
