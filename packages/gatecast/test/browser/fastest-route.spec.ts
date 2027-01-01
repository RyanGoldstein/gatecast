/**
 * The fastest route in real Chromium tabs, against `server.mjs`:
 * - tabs with a connection each (`?shared=off`) get each other's publishes
 *   over the tab channel (docs/SHARED-CONNECTION.md, "Tabs without a shared
 *   connection"): at once, `via: 'tab'`, once — the gateway's copy is the
 *   duplicate; a tab posts copies only once the gateway accepted a publish of
 *   its own on the topic;
 * - `client.collab(topic)` with no adapter loads the embedded Yjs the gateway
 *   serves (`/_/yjs.js`, never part of client.js) and converges with another
 *   browser (README, "Collaborative Editing").
 */
import { expect, test, type Browser, type Page } from '@playwright/test';

declare global {
  interface Window {
    demo: {
      client: { isConnected: boolean; connectionId: string | null; subscribe(topic: string): Promise<unknown>; publish(topic: string, data: unknown): Promise<unknown> };
      via: string[];
      duplicates: string[];
    };
    embed(topic: string, options?: Record<string, unknown>): void;
    editor: { loaded: boolean; text(): string | null; insert(i: number, s: string): void; collab: { synced: boolean; whenSynced(ms?: number): Promise<void>; flush(): Promise<void> } };
    Y?: unknown;
    __gatecastYjs?: unknown;
  }
}

async function open(page: Page, query = ''): Promise<Page> {
  await page.goto(`/page${query}`);
  await expect.poll(() => page.evaluate(() => window.demo?.client.isConnected)).toBe(true);
  return page;
}
const newBrowser = async (browser: Browser, query = '') => open(await (await browser.newContext()).newPage(), query);
const via = (page: Page) => page.evaluate(() => window.demo.via);
const duplicates = (page: Page) => page.evaluate(() => window.demo.duplicates);
const publish = (page: Page, topic: string, data: unknown) => page.evaluate(([t, d]) => window.demo.client.publish(t as string, d), [topic, data] as const);

test.describe('the tab channel: tabs with a connection each', () => {
  test('⚠ a tab\'s publish reaches its sibling via the tab channel, once; the gateway\'s copy is the duplicate', async ({ context }) => {
    const a = await open(await context.newPage(), '?shared=off');
    const b = await open(await context.newPage(), '?shared=off');
    const ids = await Promise.all([a, b].map((p) => p.evaluate(() => window.demo.client.connectionId)));
    expect(ids[0]).not.toBe(ids[1]);
    for (const p of [a, b]) await p.evaluate(() => window.demo.client.subscribe('room.tabs'));

    // The first: the gateway's copy only (it is not yet known to take this tab's publishes).
    await publish(a, 'room.tabs', 'one');
    await expect.poll(() => via(b)).toEqual(['room.tabs:"one":server']);
    // From then on, the tab channel first.
    await publish(a, 'room.tabs', 'two');
    await expect.poll(() => duplicates(b)).toEqual(['room.tabs:"two":server']);
    expect(await via(b)).toEqual(['room.tabs:"one":server', 'room.tabs:"two":tab']);
    // The publisher gets nothing of its own.
    expect(await via(a)).toEqual([]);
  });

  test('another browser (another origin partition) gets the gateway\'s copy only', async ({ context, browser }) => {
    const a = await open(await context.newPage(), '?shared=off');
    const other = await newBrowser(browser, '?shared=off');
    await other.evaluate(() => window.demo.client.subscribe('room.far'));
    await a.evaluate(() => window.demo.client.subscribe('room.far'));
    await publish(a, 'room.far', 'one');
    await publish(a, 'room.far', 'two');
    await expect.poll(() => via(other)).toEqual(['room.far:"one":server', 'room.far:"two":server']);
    expect(await duplicates(other)).toEqual([]);
  });
});

test.describe('client.collab(topic) with no adapter', () => {
  test('⚠ loads the embedded Yjs from the gateway (/_/yjs.js) and converges with another browser', async ({ browser }) => {
    const a = await newBrowser(browser, '?shared=off');
    const b = await newBrowser(browser);
    const scripts: string[] = [];
    for (const p of [a, b]) p.on('request', (r) => { if (/\/_\/(client|worker|yjs)[.\w]*\.js$/.test(r.url())) scripts.push(new URL(r.url()).pathname); });
    for (const p of [a, b]) {
      await p.evaluate(() => window.embed('co.embedded', { batchMs: 5 }));
      await expect.poll(() => p.evaluate(() => window.editor.loaded)).toBe(true);
      await p.evaluate(() => window.editor.collab.whenSynced(10_000));
      // Not the test's own Yjs: the page never loaded it.
      expect(await p.evaluate(() => typeof window.Y)).toBe('undefined');
      expect(await p.evaluate(() => typeof window.__gatecastYjs)).toBe('object');
    }
    expect(scripts.some((s) => /^\/_\/yjs(\.[0-9a-f]{16})?\.js$/.test(s))).toBe(true);

    await a.evaluate(() => window.editor.insert(0, 'hello'));
    await expect.poll(() => b.evaluate(() => window.editor.text())).toBe('hello');
    await b.evaluate(() => window.editor.insert(5, ' world'));
    await expect.poll(() => a.evaluate(() => window.editor.text())).toBe('hello world');
  });
});
