import { defineConfig } from '@playwright/test';

/**
 * Browser tests (`npm run test:browser`): the shared connection in real
 * Chromium tabs, against a gateway built from `dist` (run `npm run build`
 * first; `npm run checks` does). One-time setup: `npx playwright install chromium`.
 */
export default defineConfig({
  testDir: 'test/browser',
  testMatch: '*.spec.ts',
  timeout: 30_000,
  workers: 1,
  reporter: 'list',
  use: { browserName: 'chromium', headless: true, baseURL: 'http://127.0.0.1:4791' },
  webServer: {
    command: 'node test/browser/server.mjs',
    url: 'http://127.0.0.1:4791/page',
    reuseExistingServer: false,
    timeout: 30_000,
  },
});
