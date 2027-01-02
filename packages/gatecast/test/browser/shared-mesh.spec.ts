/**
 * The peer mesh on the shared connection (docs/SHARED-CONNECTION.md, "The
 * peer mesh"), in real Chromium tabs with real WebRTC, against `server.mjs`
 * (mesh on, host candidates only). Two browsers (contexts) of two tabs each,
 * in the worker mode and the leader mode. The direct copy and the gateway's
 * race on one machine: each message is delivered once in every tab, and the
 * other copy is its duplicate.
 * - each browser is ONE member of the topic's mesh, run by the first tab
 *   that joined it; a direct publish from any tab reaches every tab of the
 *   other browser, with a copy `via: 'direct'`;
 * - closing the tab that runs the member hands it to the next tab, and
 *   direct delivery resumes — in the leader mode also when that tab holds
 *   the socket (a new hub and connection: the member joins again on it);
 * - a read-only browser sends nothing directly.
 */
import { expect, test, type Browser, type BrowserContext, type Page } from '@playwright/test';

interface MeshPeer { connectionId: string; route: 'direct' | 'relay'; key: string; writer: boolean }
interface Mesh {
  state: string; writer: boolean; runsMesh?: boolean; peers: MeshPeer[];
  join(): Promise<void>; send(data: unknown): void;
  on(event: 'message', handler: (m: { data: unknown; via: string }) => void): () => void;
}

declare global {
  interface Window {
    demo: {
      client: {
        sharedMode: string; isLeader?: boolean; isConnected: boolean; connectionId: string | null;
        subscribe(topic: string): Promise<unknown>;
        publish(topic: string, data: unknown, options?: { direct?: boolean }): Promise<unknown>;
        mesh(topic: string): Mesh;
      };
      via: string[];
      duplicates: string[];
    };
    heard?: unknown[];
  }
}

/** A topic per test, and the test's browsers closed after it. */
let TOPIC = '';
let seq = 0;
const contexts: BrowserContext[] = [];
test.beforeEach(() => { TOPIC = `mesh.room${++seq}`; });
test.afterEach(async () => { for (const c of contexts.splice(0)) await c.close(); });
async function newContext(browser: Browser): Promise<BrowserContext> {
  const context = await browser.newContext();
  contexts.push(context);
  return context;
}

async function open(page: Page, query: string): Promise<Page> {
  await page.goto(`/page${query}`);
  await expect.poll(() => page.evaluate(() => window.demo?.client.isConnected)).toBe(true);
  return page;
}

/** A tab subscribed to the topic, then joined to its mesh. */
async function tab(page: Page, query: string): Promise<Page> {
  await open(page, query);
  return join(page);
}
async function join(page: Page): Promise<Page> {
  await page.evaluate(async (t) => {
    await window.demo.client.subscribe(t);
    await window.demo.client.mesh(t).join();
  }, TOPIC);
  return page;
}

/** A browser: a context of its own, two tabs, joined in order. */
async function browserOf(browser: Browser, query: string): Promise<Page[]> {
  const context = await newContext(browser);
  return [await tab(await context.newPage(), query), await tab(await context.newPage(), query)];
}

const id = (p: Page) => p.evaluate(() => window.demo.client.connectionId!);
const mesh = (p: Page) => p.evaluate((t) => {
  const m = window.demo.client.mesh(t);
  return { state: m.state, writer: m.writer, runsMesh: m.runsMesh ?? null, peers: m.peers.map((x) => ({ connectionId: x.connectionId, route: x.route, key: x.key, writer: x.writer })) };
}, TOPIC);
const via = (p: Page) => p.evaluate(() => window.demo.via);
const duplicates = (p: Page) => p.evaluate(() => window.demo.duplicates);
/**
 * A message's copies in a tab: delivered once, and its duplicate — the
 * direct copy and the gateway's, in whichever order they came (on one
 * machine the gateway's may win).
 */
async function deliveredOnce(p: Page, data: unknown): Promise<void> {
  const mine = (list: string[]) => list.filter((v) => v.startsWith(`${TOPIC}:${JSON.stringify(data)}:`)).map((v) => v.slice(v.lastIndexOf(':') + 1));
  await expect.poll(async () => mine(await duplicates(p)).length).toBe(1);
  expect(mine(await via(p))).toHaveLength(1);
  expect([...mine(await via(p)), ...mine(await duplicates(p))].sort()).toEqual(['direct', 'server']);
}
const publishDirect = (p: Page, data: unknown) => p.evaluate(([t, d]) => window.demo.client.publish(t as string, d, { direct: true }).then(() => 'ok', (e: { code?: string; message?: string }) => e.code ?? e.message), [TOPIC, data] as const);

/** Every tab sees exactly one member, the other browser, over an open channel. */
async function meshed(tabs: Page[], other: string): Promise<void> {
  for (const p of tabs) {
    await expect.poll(async () => (await mesh(p)).peers.map((x) => `${x.connectionId}:${x.route}`), { timeout: 15_000 }).toEqual([`${other}:direct`]);
  }
}

for (const [mode, query] of [['worker', ''], ['leader', '?shared=leader']] as const) {
  test.describe(`${mode}: the peer mesh on the shared connection`, () => {
    test('⚠ each browser is one member; a direct publish from a tab that does not run it reaches every tab of the other browser, direct, once', async ({ browser }) => {
      const a = await browserOf(browser, query);
      const b = await browserOf(browser, query);
      expect(await a[0].evaluate(() => window.demo.client.sharedMode)).toBe(mode);
      const [idA, idB] = [await id(a[0]), await id(b[0])];
      expect(await id(a[1])).toBe(idA);
      expect((await mesh(a[0])).runsMesh).toBe(true);
      expect((await mesh(a[1])).runsMesh).toBe(false);
      await meshed(a, idB);
      await meshed(b, idA);

      expect(await publishDirect(a[1], { n: 1 })).toBe('ok');
      for (const p of b) await deliveredOnce(p, { n: 1 });
      // The sibling in the publishing browser: through the shared connection, once.
      await expect.poll(() => via(a[0])).toEqual([`${TOPIC}:{"n":1}:tab`]);
      expect(await via(a[1])).toEqual([]);

      // Mesh messages too: sent from either tab, heard in both tabs of the other browser.
      for (const p of b) await p.evaluate((t) => { window.heard = []; window.demo.client.mesh(t).on('message', (m) => window.heard!.push(`${JSON.stringify(m.data)}:${m.via}`)); }, TOPIC);
      await a[1].evaluate((t) => window.demo.client.mesh(t).send({ cursor: 7 }), TOPIC);
      for (const p of b) await expect.poll(() => p.evaluate(() => window.heard)).toEqual(['{"cursor":7}:direct']);
    });

    test('⚠ closing the tab that runs the member hands it to the next tab, and direct delivery resumes', async ({ browser }) => {
      const a = await browserOf(browser, query);
      const b = await browserOf(browser, query);
      const [idA, idB] = [await id(a[0]), await id(b[0])];
      await meshed(b, idA);
      await meshed(a, idB);
      const keyBefore = (await mesh(a[0])).peers[0].key;

      // In the leader mode, the first tab also holds the socket: the connection moves with it.
      await b[0].close();
      await expect.poll(async () => (await mesh(b[1])).runsMesh, { timeout: 15_000 }).toBe(true);
      // ⚠ In the leader mode the closing tab's bye reaches its own hub first:
      // the next tab runs the member there, on the OLD connection, until that
      // hub closes and the new leader connects (a slow machine sees it). So
      // the test waits for the new connection itself: connected, another id.
      const connectedId = () => b[1].evaluate(() => (window.demo.client.isConnected ? window.demo.client.connectionId : null));
      if (mode === 'worker') await expect.poll(connectedId, { timeout: 15_000 }).toBe(idB);
      else await expect.poll(async () => { const now = await connectedId(); return now !== null && now !== idB; }, { timeout: 15_000 }).toBe(true);
      const idB2 = await id(b[1]);
      for (const p of a) {
        await expect.poll(async () => (await mesh(p)).peers.map((x) => `${x.connectionId}:${x.route}`), { timeout: 15_000 }).toEqual([`${idB2}:direct`]);
      }
      expect((await mesh(a[0])).peers[0].key).not.toBe(keyBefore);

      expect(await publishDirect(a[1], { n: 2 })).toBe('ok');
      await deliveredOnce(b[1], { n: 2 });
      // And the other way: from the tab that now runs the member.
      expect(await publishDirect(b[1], { n: 3 })).toBe('ok');
      for (const p of a) await deliveredOnce(p, { n: 3 });
    });

    if (mode === 'leader') {
      test('closing the tab that runs the member, not the socket: the next tab runs it on the same connection', async ({ browser }) => {
        const a = await browserOf(browser, query);
        const context = await newContext(browser);
        const leader = await open(await context.newPage(), query);
        const host = await tab(await context.newPage(), query);
        await join(leader);
        expect(await leader.evaluate(() => window.demo.client.isLeader)).toBe(true);
        expect((await mesh(host)).runsMesh).toBe(true);
        const [idA, idB] = [await id(a[0]), await id(leader)];
        await meshed([leader, host], idA);
        await meshed(a, idB);

        await host.close();
        await expect.poll(async () => (await mesh(leader)).runsMesh, { timeout: 15_000 }).toBe(true);
        expect(await id(leader)).toBe(idB);
        await meshed([leader], idA);
        await meshed(a, idB);
        expect(await publishDirect(a[0], { n: 6 })).toBe('ok');
        await deliveredOnce(leader, { n: 6 });
      });
    }

    test('⚠ a read-only browser sends nothing directly, and still receives direct copies in every tab', async ({ browser }) => {
      const w = await browserOf(browser, query);
      const context = await newContext(browser);
      const r0 = await open(await context.newPage(), query);
      const idR = await id(r0);
      expect((await r0.request.get(`/__reader/${encodeURIComponent(idR)}`)).status()).toBe(204);
      const r = [await join(r0), await tab(await context.newPage(), query)];
      const idW = await id(w[0]);
      await meshed(r, idW);
      await meshed(w, idR);
      for (const p of r) expect((await mesh(p)).writer).toBe(false);
      for (const p of w) expect((await mesh(p)).peers[0].writer).toBe(false);

      for (const p of r) {
        expect(await p.evaluate((t) => { try { window.demo.client.mesh(t).send('x'); return 'sent'; } catch (e) { return (e as Error).message; } }, TOPIC)).toMatch(/read-only/);
      }
      expect(await publishDirect(r[1], { n: 4 })).toBe('forbidden');

      expect(await publishDirect(w[1], { n: 5 })).toBe('ok');
      for (const p of r) await deliveredOnce(p, { n: 5 });
      for (const p of w) expect((await via(p)).filter((v) => v.includes('"n":4'))).toEqual([]);
    });
  });
}
