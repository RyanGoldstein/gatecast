/**
 * One connection per browser (docs/SHARED-CONNECTION.md), in real Chromium
 * tabs: each mode forced through the page-wide override, as the Verifier
 * would, against `server.mjs`.
 */
import { expect, test, type Page } from '@playwright/test';

declare global {
  interface Window {
    demo: {
      client: {
        sharedMode: string; isLeader?: boolean; isConnected: boolean; connectionId: string | null;
        subscribe(topic: string): Promise<unknown>; unsubscribe(topic: string): Promise<unknown>; publish(topic: string, data: unknown): Promise<unknown>;
      };
      got: string[];
    };
  }
}

async function open(page: Page, query = ''): Promise<Page> {
  await page.goto(`/page${query}`);
  await expect.poll(() => page.evaluate(() => window.demo?.client.isConnected)).toBe(true);
  return page;
}

const state = (page: Page) => page.evaluate(() => ({
  mode: window.demo.client.sharedMode,
  leader: window.demo.client.isLeader ?? false,
  id: window.demo.client.connectionId,
}));
const got = (page: Page) => page.evaluate(() => window.demo.got);
const subscribe = (page: Page, topic: string) => page.evaluate((t) => window.demo.client.subscribe(t), topic);
const publish = (page: Page, topic: string, data: unknown) => page.evaluate(([t, d]) => window.demo.client.publish(t as string, d), [topic, data] as const);

test.describe('worker: a same-origin SharedWorker', () => {
  test('tabs share one connection, and a publish reaches only the tabs subscribed', async ({ context }) => {
    const a = await open(await context.newPage());
    const b = await open(await context.newPage());
    const c = await open(await context.newPage());
    expect((await state(a)).mode).toBe('worker');
    expect(new Set([(await state(a)).id, (await state(b)).id, (await state(c)).id]).size).toBe(1);

    await subscribe(a, 'room.w');
    await publish(b, 'room.w', { from: 'b' });
    await expect.poll(() => got(a)).toEqual(['room.w:{"from":"b"}']);
    expect(await got(c)).toEqual([]);
    expect(await got(b)).toEqual([]);
  });

  test('subscriptions are counted: one tab leaving a topic does not drop it for another', async ({ context, browser }) => {
    const a = await open(await context.newPage());
    const b = await open(await context.newPage());
    await subscribe(a, 'room.count');
    await subscribe(b, 'room.count');
    await a.evaluate(() => window.demo.client.unsubscribe('room.count'));

    // From another browser: a socket of its own, through the gateway.
    const other = await open(await (await browser.newContext()).newPage(), '?shared=off');
    await publish(other, 'room.count', { n: 1 });
    await expect.poll(() => got(b)).toEqual(['room.count:{"n":1}']);
    expect(await got(a)).toEqual([]);
  });

  test('a worker that does not start falls back to the leader, same client', async ({ context }) => {
    const a = await open(await context.newPage(), '?brokenWorker=1');
    expect(await state(a)).toMatchObject({ mode: 'leader', leader: true });
  });
});

test.describe('frame: the gateway on another origin', () => {
  const CROSS = 'http://127.0.0.1:4792/page';

  test('tabs share one connection through the gateway\'s frame, with delivery between them', async ({ context }) => {
    const a = await context.newPage();
    const b = await context.newPage();
    await a.goto(CROSS);
    await b.goto(CROSS);
    for (const p of [a, b]) await expect.poll(() => p.evaluate(() => window.demo?.client.isConnected)).toBe(true);
    expect((await state(a)).mode).toBe('frame');
    expect(await a.evaluate(() => document.querySelectorAll('iframe[src*="/_/frame.html"]').length)).toBe(1);
    expect((await state(a)).id).toBe((await state(b)).id);
    expect(await a.evaluate(() => location.origin)).toBe('http://127.0.0.1:4792');

    await subscribe(a, 'room.f');
    await publish(b, 'room.f', { from: 'b' });
    await expect.poll(() => got(a)).toEqual(['room.f:{"from":"b"}']);
  });
});

test.describe('leader: one tab holds the socket', () => {
  test('one leader, one connection, delivery both ways', async ({ context }) => {
    const a = await open(await context.newPage(), '?shared=leader');
    const b = await open(await context.newPage(), '?shared=leader');
    const [sa, sb] = [await state(a), await state(b)];
    expect([sa.leader, sb.leader].filter(Boolean)).toHaveLength(1);
    expect(sa.id).toBe(sb.id);

    await subscribe(a, 'room.l');
    await subscribe(b, 'room.l');
    await publish(a, 'room.l', { from: 'a' });
    await publish(b, 'room.l', { from: 'b' });
    await expect.poll(() => got(a)).toEqual(['room.l:{"from":"b"}']);
    await expect.poll(() => got(b)).toEqual(['room.l:{"from":"a"}']);
  });

  test('when the leader closes, a follower takes over, reconnects and keeps its topics', async ({ context }) => {
    const a = await open(await context.newPage(), '?shared=leader');
    const b = await open(await context.newPage(), '?shared=leader');
    const leader = (await state(a)).leader ? a : b;
    const follower = leader === a ? b : a;
    const before = (await state(follower)).id;
    await subscribe(follower, 'room.handover');

    await leader.close();
    await expect.poll(async () => (await state(follower)).leader).toBe(true);
    await expect.poll(async () => (await state(follower)).id).not.toBe(before);

    const c = await open(await context.newPage(), '?shared=leader');
    await publish(c, 'room.handover', { from: 'c' });
    await expect.poll(() => got(follower)).toEqual(['room.handover:{"from":"c"}']);
  });
});

test.describe('off: a socket per tab', () => {
  test('the override gives each tab its own connection', async ({ context }) => {
    const a = await open(await context.newPage(), '?shared=off');
    const b = await open(await context.newPage(), '?shared=off');
    expect((await state(a)).mode).toBe('tab');
    expect((await state(a)).id).not.toBe((await state(b)).id);
  });
});
