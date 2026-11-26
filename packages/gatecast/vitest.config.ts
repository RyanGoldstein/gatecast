import { defineConfig } from 'vitest/config';

// JSX as `src/react` is built (`jsx: react-jsx`): the automatic runtime, so
// components and tests need no `React` in scope. Everything else is vitest's
// default.
export default defineConfig({
  esbuild: { jsx: 'automatic' },
});
