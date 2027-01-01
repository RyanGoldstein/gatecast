/**
 * Collaborative editing in real Chromium tabs (README, "Collaborative
 * Editing"; docs/SHARED-CONNECTION.md), against `server.mjs` with Yjs loaded
 * from the test server (`?yjs=1`): two tabs on one SharedWorker connection and
 * a browser of its own edit one Y.Text and converge; one tab per browser
 * answers for the topic's leadership, and closing it hands that over.
 */
import { expect, test, type Browser, type Page } from '@playwright/test';

interface Editor {
  synced: { state: string; isLeader: boolean }[];
  text(): string;
  insert(index: number, text: string): void;
  collab: { synced: boolean; isLeader: boolean; pending: number; flush(): Promise<void>; close(): Promise<void> };
}

declare global {
  interface Window {
    demo: { client: { sharedMode: string; isConnected: boolean; connectionId: string | null } };
    edit(topic: string, options?: Record<string, unknown>): void;
    editor: Editor;
  }
}

async function open(page: Page, query = ''): Promise<Page> {
  await page.goto(`/page?yjs=1${query}`);
  await expect.poll(() => page.evaluate(() => window.demo?.client.isConnected)).toBe(true);
  return page;
}
const newBrowser = async (browser: Browser, query = '') => open(await (await browser.newContext()).newPage(), query);

const edit = async (page: Page, topic: string) => {
  await page.evaluate((t) => window.edit(t, { stateIntervalMs: 1000 }), topic);
  await expect.poll(() => page.evaluate(() => window.editor.collab.synced)).toBe(true);
};
const text = (page: Page) => page.evaluate(() => window.editor.text());
const isLeader = (page: Page) => page.evaluate(() => window.editor.collab.isLeader);
/** Type `s` at a random place, a character at a time, then wait until it is acknowledged. */
const type = (page: Page, s: string) => page.evaluate(async (chars) => {
  for (const ch of chars) {
    window.editor.insert(Math.floor(Math.random() * (window.editor.text().length + 1)), ch);
    await new Promise((r) => setTimeout(r, 3));
  }
  await window.editor.collab.flush();
}, s);

test.describe('collab on the shared connection', () => {
  for (const mode of ['worker', 'leader'] as const) {
  test(`⚠ (${mode}) two tabs and another browser edit at once and converge; closing the answering tab hands the answering over, and a joiner still gets the document`, async ({ context, browser }) => {
    const topic = `co.pw-${mode}`;
    const a = await open(await context.newPage(), `&shared=${mode}`);
    const b = await open(await context.newPage(), `&shared=${mode}`);
    expect(await a.evaluate(() => window.demo.client.sharedMode)).toBe(mode);
    await edit(a, topic);
    await edit(b, topic);
    const other = await newBrowser(browser, '&shared=off');
    await edit(other, topic);
    // One connection for both tabs: it leads, and the first tab that opened collab answers for it.
    await expect.poll(() => isLeader(a)).toBe(true);
    expect(await isLeader(b)).toBe(false);
    expect(await isLeader(other)).toBe(false);

    await Promise.all([type(a, 'aaaaaaaaaa'), type(b, 'bbbbbbbbbb'), type(other, 'oooooooooo')]);
    await expect.poll(async () => new Set([await text(a), await text(b), await text(other)]).size).toBe(1);
    expect((await text(a)).length).toBe(30);

    // The answering tab closes: tab B answers now. With a SharedWorker the connection stays, so B leads. In leader
    // mode, when A held the socket, B opens a new connection as the hub and the topic's next leader may be the other browser.
    await a.close();
    if (mode === 'worker') await expect.poll(() => isLeader(b)).toBe(true);
    else await expect.poll(async () => [await isLeader(b), await isLeader(other)].filter(Boolean).length).toBe(1);
    await type(b, 'BB');
    await type(other, 'OO');
    await expect.poll(async () => [await text(b), (await text(b)).length]).toEqual([await text(other), 34]);

    // A browser joining now gets the whole document.
    const late = await newBrowser(browser, '&shared=off');
    await edit(late, topic);
    await expect.poll(() => text(late)).toBe(await text(b));
    expect((await text(late)).length).toBe(34);
  });
  }
});
