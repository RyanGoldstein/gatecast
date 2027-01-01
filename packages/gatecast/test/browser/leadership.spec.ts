/**
 * Topic leadership and byRef frames in real Chromium tabs, against
 * `server.mjs` (docs/LEADERSHIP.md "In the browser", docs/BY-REFERENCE.md
 * "The client"): the leadership is the connection's, so on the shared
 * connection every tab of a browser shares it; a byRef frame is fetched where
 * the socket lives (the SharedWorker, the leader tab) and handed over in order.
 */
import { expect, test, type Browser, type Page } from '@playwright/test';

interface Seen { changes: ({ connectionId: string; term: number; you: boolean } | null)[]; states: ({ size: number; first: number; covers: string } | null)[]; wanted: number }
interface Lead {
  isLeader: boolean;
  leader: { connectionId: string; term: number; you: boolean } | null;
  on(event: string, handler: (value?: unknown) => void): () => void;
  setState(data: Uint8Array, covers: string): Promise<void>;
  close(): void;
}

declare global {
  interface Window {
    demo: {
      client: { sharedMode: string; isLeader?: boolean; isConnected: boolean; connectionId: string | null; subscribe(topic: string): Promise<unknown>; publish(topic: string, data: unknown): Promise<unknown>; leadership(topic: string): Lead };
      got: string[];
      errors: { message: string; status?: number; bytes: number; topic?: string }[];
    };
    lead: Lead;
    seen: Seen;
  }
}

async function open(page: Page, query = ''): Promise<Page> {
  await page.goto(`/page${query}`);
  await expect.poll(() => page.evaluate(() => window.demo?.client.isConnected)).toBe(true);
  return page;
}
const newBrowser = async (browser: Browser, query = '') => open(await (await browser.newContext()).newPage(), query);

/** Open `topic`'s leadership in the page as `window.lead`, its events recorded in `window.seen`. */
const lead = (page: Page, topic: string) => page.evaluate((t) => {
  const l = window.demo.client.leadership(t);
  const seen: Seen = { changes: [], states: [], wanted: 0 };
  l.on('change', (v) => seen.changes.push(v as Seen['changes'][number]));
  l.on('state', (v) => {
    const s = v as { data: Uint8Array; covers: string } | null;
    seen.states.push(s ? { size: s.data.length, first: s.data[0], covers: s.covers } : null);
  });
  l.on('stateWanted', () => { seen.wanted++; });
  window.lead = l;
  window.seen = seen;
}, topic);
const seen = (page: Page) => page.evaluate(() => window.seen);
const isLeader = (page: Page) => page.evaluate(() => window.lead.isLeader);
const subscribe = (page: Page, topic: string) => page.evaluate((t) => window.demo.client.subscribe(t), topic);
const setState = (page: Page, size: number, fill: number, covers: string) =>
  page.evaluate(([n, f, c]) => window.lead.setState(new Uint8Array(n as number).fill(f as number), c as string), [size, fill, covers] as const);

test.describe('leadership on the shared connection (SharedWorker)', () => {
  test('⚠ two tabs share the leadership: change, stateWanted in each, setState from either, small on the socket and large by POST', async ({ context, browser, request }) => {
    const a = await open(await context.newPage());
    const b = await open(await context.newPage());
    expect(await a.evaluate(() => window.demo.client.sharedMode)).toBe('worker');
    await lead(a, 'doc.pw');
    await lead(b, 'doc.pw');
    await subscribe(a, 'doc.pw');
    await expect.poll(() => isLeader(a)).toBe(true);
    await expect.poll(() => isLeader(b)).toBe(true);
    expect((await seen(b)).changes.at(-1)).toMatchObject({ term: 1, you: true });

    // Another browser joins: no state yet, so it waits, and the leader (both tabs) is asked.
    const other = await newBrowser(browser, '?shared=off');
    await lead(other, 'doc.pw');
    await subscribe(other, 'doc.pw');
    await expect.poll(async () => (await seen(other)).states).toEqual([null]);
    expect(await isLeader(other)).toBe(false);
    await expect.poll(async () => [(await seen(a)).wanted, (await seen(b)).wanted]).toEqual([1, 1]);

    // Tab B sets a small state, over the worker's socket.
    await setState(b, 3, 1, '');
    await expect.poll(async () => (await seen(other)).states.at(-1)).toEqual({ size: 3, first: 1, covers: '' });

    // A third browser (its own SharedWorker) joins after: it waits again, and tab A
    // sets a 1.5 MiB state: POSTed as bytes, then sent to the joiner by reference.
    const third = await newBrowser(browser);
    await lead(third, 'doc.pw');
    await subscribe(third, 'doc.pw');
    await expect.poll(async () => (await seen(a)).wanted).toBe(2);
    const before = (await (await request.get('/__uploads')).json() as string[]).length;
    await setState(a, 1536 * 1024, 7, 'r-big');
    await expect.poll(async () => (await seen(third)).states.at(-1)).toEqual({ size: 1536 * 1024, first: 7, covers: 'r-big' });
    expect((await (await request.get('/__uploads')).json() as string[]).slice(before)).toEqual(['doc.pw']);

    // A follower is refused.
    await expect(setState(other, 1, 1, 'r')).rejects.toThrow('not_leader');
  });
});

test.describe('leadership on the shared connection (leader tab)', () => {
  // Worker mode has no such test: a SharedWorker outlives any one tab, and the
  // worker strategy has no handover (nothing calls rejoin there) to exercise.
  test('⚠ the tab holding the socket closes: the other becomes the hub, its leadership reopens, it is told it leads and the state, and its setState succeeds', async ({ context, browser }) => {
    const a = await open(await context.newPage(), '?shared=leader');
    const b = await open(await context.newPage(), '?shared=leader');
    const holdsSocket = (page: Page) => page.evaluate(() => window.demo.client.isLeader === true);
    const holder = (await holdsSocket(a)) ? a : b;
    const other = holder === a ? b : a;
    expect(await holdsSocket(other)).toBe(false);
    for (const page of [a, b]) { await lead(page, 'doc.x'); await subscribe(page, 'doc.x'); }
    await expect.poll(() => isLeader(other)).toBe(true);
    const firstTerm = (await seen(other)).changes.at(-1)!.term;
    await setState(holder, 4, 3, 'r-1');
    // The connection joined with `state: null`, so it waited: it is sent the state it set, in both tabs.
    await expect.poll(async () => (await seen(other)).states.at(-1)).toEqual({ size: 4, first: 3, covers: 'r-1' });
    const statesBefore = (await seen(other)).states.length;

    await holder.close();
    await expect.poll(() => holdsSocket(other)).toBe(true);
    // Its leadership reopened on the new hub: the new connection leads, under a new term, and was sent the kept state.
    await expect.poll(async () => { const c = (await seen(other)).changes.at(-1); return c?.you === true && c.term > firstTerm; }).toBe(true);
    await expect.poll(async () => (await seen(other)).states.length).toBeGreaterThan(statesBefore);
    expect((await seen(other)).states.at(-1)).toEqual({ size: 4, first: 3, covers: 'r-1' });
    expect(await isLeader(other)).toBe(true);

    await setState(other, 2, 9, 'r-2');
    const joiner = await newBrowser(browser, '?shared=off');
    await lead(joiner, 'doc.x');
    await subscribe(joiner, 'doc.x');
    await expect.poll(async () => (await seen(joiner)).states.at(-1)).toEqual({ size: 2, first: 9, covers: 'r-2' });
  });
});

test.describe('byRef frames in the browser', () => {
  for (const mode of ['worker', 'leader', 'off'] as const) {
    test(`⚠ (${mode}) a large message is fetched and handed over in order; a refused fetch fires error and releases the frames behind it`, async ({ browser }) => {
      const topic = `room.ref.${mode}`;
      const reader = await newBrowser(browser, `?shared=${mode}`);
      const failing = await newBrowser(browser, `?shared=${mode}&failRefs=1`);
      const writer = await newBrowser(browser, '?shared=off');
      await subscribe(reader, topic);
      await subscribe(failing, topic);
      await writer.evaluate(async (t) => {
        await window.demo.client.publish(t, { n: 1 });
        await window.demo.client.publish(t, { n: 2, pad: 'x'.repeat(10_000) });
        await window.demo.client.publish(t, { n: 3 });
      }, topic);
      const order = (page: Page) => page.evaluate(() => window.demo.got.map((g) => { const d = JSON.parse(g.slice(g.indexOf(':') + 1)) as { n: number; pad?: string }; return `${d.n}:${d.pad?.length ?? 0}`; }));
      await expect.poll(() => order(reader)).toEqual(['1:0', '2:10000', '3:0']);
      await expect.poll(() => order(failing)).toEqual(['1:0', '3:0']);
      const errors = await failing.evaluate(() => window.demo.errors);
      expect(errors).toHaveLength(1);
      expect(errors[0].status).toBe(403);
      // The frame names its topic.
      expect(errors[0].topic).toBe(topic);
      expect(errors[0].bytes).toBeGreaterThan(10_000);
    });
  }
});
