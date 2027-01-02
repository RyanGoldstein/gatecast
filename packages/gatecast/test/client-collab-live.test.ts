/**
 * Collaborative editing against a real gateway (docs/LEADERSHIP.md,
 * "Collaborative editing"): clients with real Yjs documents converge; a late
 * joiner gets the leader's state and the replay after it; the next leader
 * serves joiners when the first leaves; a large document arrives by
 * reference; a writer that joins before any state exists gets the document
 * through the waiting rule; tabs on one shared connection converge with the
 * others. `client-collab.test.ts` holds the rules against a mock socket.
 */
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import type { AddressInfo } from 'node:net';
import * as Y from 'yjs';
import { startServer, type StartServerResult } from '../src/server.js';
import { next, reject } from '../src/hooks.js';
import { MessageClient, yjsAdapter, type Collab, type CollabSynced } from '../src/browser/index';
import { createHub, type Hub } from '../src/browser/shared/hub';
import { SharedClient } from '../src/browser/shared/shared-client';
import { localLinkPair } from '../src/browser/shared/links';

let server: StartServerResult;
let base: string;
const hubs: Hub[] = [];
const clients: { disconnect(): void }[] = [];
const collabs: Collab[] = [];
const failedOnce = new Set<string>();

beforeAll(async () => {
  server = await startServer({
    port: 0, logPrefix: 'client-collab', handlersDir: false, builtinPlugins: false, auth: false,
    backends: { default: 'http://127.0.0.1:9' },
    hooks: {
      name: 'rooms', shouldHandle: '/', auth: false,
      messaging: { byReference: { minBytes: 4096 } },
      protocols: ['json', 'binary'],
      replay: true,
      leadership: { topics: { 'co.*': { state: { maxBytes: 4 * 1024 * 1024 } } } },
      onTopicAuth: () => true,
      // A client that asks for it has its first byRef GET refused: a dropped frame.
      onRequest: (ctx) => {
        const once = ctx.headers['x-fail-byref-once'];
        if (ctx.method !== 'GET' || typeof once !== 'string' || failedOnce.has(once)) return next;
        failedOnce.add(once);
        return reject(403, 'refused by the test');
      },
    },
  });
  base = `http://127.0.0.1:${(server.server.address() as AddressInfo).port}`;
});
afterAll(async () => { await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }); });
afterEach(async () => {
  await Promise.all(collabs.splice(0).map((c) => c.close()));
  for (const h of hubs.splice(0)) h.close();
  for (const c of clients.splice(0)) c.disconnect();
});

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function until(check: () => boolean, what: string, ms = 8000): Promise<void> {
  const end = Date.now() + ms;
  while (!check()) {
    if (Date.now() > end) throw new Error(`timed out: ${what}`);
    await sleep(10);
  }
}

async function client(options: ConstructorParameters<typeof MessageClient>[0] = {}): Promise<MessageClient> {
  const c = new MessageClient({ baseUrl: base, reconnect: false, ...options });
  clients.push(c);
  await new Promise<void>((resolve) => { const off = c.on('connect', () => { off(); resolve(); }); c.connect(); });
  return c;
}

async function tab(h: Hub): Promise<SharedClient> {
  const [tabEnd, hubEnd] = localLinkPair();
  h.attach(hubEnd);
  const c = new SharedClient(tabEnd, 'test', { baseUrl: base, reconnect: false });
  clients.push(c);
  await new Promise<void>((resolve) => { const off = c.on('connect', () => { off(); resolve(); }); c.connect(); });
  return c;
}

interface Editor { doc: Y.Doc; collab: Collab; synced: CollabSynced[]; text(): string }
function edit(c: { collab: MessageClient['collab'] }, topic: string, options: Parameters<MessageClient['collab']>[2] = {}): Editor {
  const doc = new Y.Doc();
  const collab = c.collab(topic, yjsAdapter(Y, doc), { coversLagMs: 100, ...options });
  collabs.push(collab);
  const synced: CollabSynced[] = [];
  collab.on('synced', (s) => synced.push(s));
  return { doc, collab, synced, text: () => doc.getText('t').toString() };
}
const synced = (...editors: Editor[]) => until(() => editors.every((e) => e.collab.synced), 'synced');
const converged = async (editors: Editor[], length?: number) => {
  await until(() => editors.every((e) => e.text() === editors[0].text()) && (length === undefined || editors[0].text().length === length), `converged: ${editors.map((e) => e.text().length).join(', ')}`);
};
/** `n` single-character inserts at random places, a few ms apart. */
async function type(e: Editor, ch: string, n: number): Promise<void> {
  for (let i = 0; i < n; i++) {
    const t = e.doc.getText('t');
    t.insert(Math.floor(Math.random() * (t.length + 1)), ch);
    await sleep(Math.random() * 8);
  }
}

describe('client.collab() against a gateway', () => {
  it('⚠ three clients (JSON and binary sockets) editing one Y.Text at once converge; a late joiner gets the state and the replay after it at once', async () => {
    const [ca, cb, cc] = [await client(), await client({ protocol: 'binary' }), await client()];
    const a = edit(ca, 'co.1', { stateIntervalMs: 300 });
    const b = edit(cb, 'co.1');
    const c = edit(cc, 'co.1');
    await synced(a, b, c);
    expect(a.synced).toEqual([{ state: 'none', isLeader: true }]);
    expect(b.synced[0].isLeader).toBe(false);
    expect(a.collab.isLeader && !b.collab.isLeader && !c.collab.isLeader).toBe(true);
    await Promise.all([type(a, 'a', 30), type(b, 'b', 30), type(c, 'c', 30)]);
    await Promise.all([a.collab.flush(), b.collab.flush(), c.collab.flush()]);
    await converged([a, b, c], 90);
    expect([...a.text()].sort().join('')).toBe('a'.repeat(30) + 'b'.repeat(30) + 'c'.repeat(30));

    // The leader's interval state covers most of it; more typing after it is in the replay.
    await sleep(700);
    const kept = await server.topicState('co.1');
    expect(kept?.covers).toMatch(/./);
    await type(b, 'B', 5);
    await b.collab.flush();
    await until(() => a.text().length === 95, 'the leader has it');

    const cd = await client();
    const doc = new Y.Doc();
    const d = cd.collab('co.1', yjsAdapter(Y, doc), { stateWaitMs: 20_000 });
    collabs.push(d);
    const atSync: string[] = [];
    const started = Date.now();
    d.on('synced', (s) => atSync.push(`${s.state}:${doc.getText('t').toString()}`));
    await until(() => atSync.length === 1, 'the joiner synced', 15_000);
    // Synced on the subscribe reply, holding everything: the state, then the replay after its covers.
    expect(Date.now() - started).toBeLessThan(5000);
    expect(atSync[0]).toBe(`applied:${a.text()}`);
  }, 20_000);

  it('⚠ the leader leaves (close sets a last state and unsubscribes): the next leader answers, and a joiner gets the whole document', async () => {
    const [ca, cb] = [await client(), await client()];
    const a = edit(ca, 'co.2');
    const b = edit(cb, 'co.2');
    await synced(a, b);
    await type(a, 'x', 10);
    await type(b, 'y', 10);
    await Promise.all([a.collab.flush(), b.collab.flush()]);
    await converged([a, b], 20);
    const leaders: (boolean | undefined)[] = [];
    b.collab.on('leader', (l) => leaders.push(l?.you));
    const before = a.text();
    await a.collab.close();
    expect(a.text()).toBe(before);
    await until(() => b.collab.isLeader, 'b leads');
    expect(leaders.at(-1)).toBe(true);
    await type(b, 'z', 5);
    await b.collab.flush();

    const cc = await client();
    const c = edit(cc, 'co.2', { stateWaitMs: 20_000 });
    await synced(c);
    await converged([b, c], 25);
    expect(c.synced[0].state).toBe('applied');
  });

  it('⚠ a large document: the update and the joiner\'s state go by reference, and still converge', async () => {
    const [ca, cb] = [await client(), await client()];
    const a = edit(ca, 'co.3');
    const b = edit(cb, 'co.3');
    await synced(a, b);
    const gets = vi.spyOn(globalThis, 'fetch');
    a.doc.getText('t').insert(0, 'L'.repeat(20_000));
    await a.collab.flush();
    await converged([a, b], 20_000);
    const refGets = () => gets.mock.calls.filter(([url, init]) => String(url).includes('ref=') && (init?.method ?? 'GET') === 'GET').length;
    expect(refGets()).toBe(1);
    // The leader sets its state (stateWanted when the joiner waits, or the joiner gets the last one): over 4 KiB, by reference.
    const cc = await client();
    const c = edit(cc, 'co.3', { stateWaitMs: 20_000 });
    await synced(c);
    await converged([a, b, c], 20_000);
    expect(refGets()).toBeGreaterThanOrEqual(2);
    gets.mockRestore();
  });

  it('⚠ a writer that joins before any state exists, and seeds nothing, still gets the document: it waits, the leader is asked, the state is pushed, and the replay after it fills what the state missed', async () => {
    const ca = await client();
    // The leader's first state is slow to land: encoded at its sync, set 600 ms later.
    // Every leadership handle sets the state through the client: slow that down.
    const port = ca as unknown as { _setState: (...args: unknown[]) => Promise<void> };
    const set = port._setState.bind(ca);
    port._setState = (...args: unknown[]) => sleep(600).then(() => set(...args));
    const a = edit(ca, 'co.4', { coversLagMs: 0 });
    await synced(a);
    expect(a.synced).toEqual([{ state: 'none', isLeader: true }]);
    a.doc.getText('t').insert(0, 'hello');
    await a.collab.flush();

    // B joins while that state is on its way: state null, so it waits.
    const cb = await client();
    const b = edit(cb, 'co.4', { stateWaitMs: 20_000 });
    await sleep(100);
    expect(b.collab.synced).toBe(false);
    await synced(b);
    expect(b.synced).toEqual([{ state: 'applied', isLeader: false }]);
    // The pushed state was encoded before "hello"; the replay after its covers carried it.
    expect(b.text()).toBe('hello');
    port._setState = set;
  });

  it('⚠ the shared connection: two tabs and another client converge; a tab opened later gets a sibling\'s document; the answering tab closing hands the answering over', async () => {
    const h = createHub({ mode: 'test' });
    hubs.push(h);
    const [t1, t2] = [await tab(h), await tab(h)];
    const a = edit(t1, 'co.5', { stateIntervalMs: 500 });
    await synced(a);
    expect(a.collab.isLeader).toBe(true);
    const b = edit(t2, 'co.5');
    await synced(b);
    // Same connection: it leads in both tabs, but only the first answers.
    expect(b.collab.isLeader).toBe(false);
    const cx = await client();
    const x = edit(cx, 'co.5');
    await synced(x);
    await Promise.all([type(a, '1', 15), type(b, '2', 15), type(x, '3', 15)]);
    await Promise.all([a.collab.flush(), b.collab.flush(), x.collab.flush()]);
    await converged([a, b, x], 45);

    // A third tab: the connection is not sent the state again; a sibling sends its document.
    const t3 = await tab(h);
    const c = edit(t3, 'co.5');
    await synced(c);
    expect(c.synced[0].state).toBe('applied');
    await converged([a, b, c, x], 45);

    await a.collab.close();
    await until(() => b.collab.isLeader, 'tab b answers now');
    expect(c.collab.isLeader).toBe(false);
    await type(b, '4', 3);
    await b.collab.flush();
    const cy = await client();
    const y = edit(cy, 'co.5', { stateWaitMs: 20_000 });
    await synced(y);
    await converged([b, c, x, y], 48);
  });
  it('⚠ a dropped byRef frame on a replayed topic: the error names the topic, and the client resumes from before the hole, so the replay re-sends it', async () => {
    const failing = await client({ headers: { 'x-fail-byref-once': 'rr' } });
    const got: string[] = [];
    const errors: (Error & { topic?: string })[] = [];
    failing.on('topic', (m) => got.push(String((m.data as { n: number }).n)));
    failing.on('error', (e) => errors.push(e as Error));
    await failing.subscribe('rr.1');
    const writer = await client();
    await writer.publish('rr.1', { n: 1 });
    await writer.publish('rr.1', { n: 2, pad: 'x'.repeat(10_000) });
    await writer.publish('rr.1', { n: 3 });
    await until(() => got.length === 3, 'the dropped message, replayed');
    expect(got).toEqual(['1', '3', '2']);
    expect(errors).toHaveLength(1);
    expect(errors[0].topic).toBe('rr.1');
  });

  it('⚠ a dropped byRef update on a collab topic: the client joins it afresh (the state and the replay after it), and the document converges', async () => {
    const ca = await client();
    const a = edit(ca, 'co.6');
    await synced(a);
    const cb = await client({ headers: { 'x-fail-byref-once': 'co' } });
    const b = edit(cb, 'co.6');
    const errors: unknown[] = [];
    b.collab.on('error', (e) => errors.push(e));
    await synced(b);
    a.doc.getText('t').insert(0, 'B'.repeat(10_000));
    await a.collab.flush();
    a.doc.getText('t').insert(0, 'small');
    await a.collab.flush();
    await converged([a, b], 10_005);
    expect(errors).toHaveLength(1);
    expect((errors[0] as { topic?: string }).topic).toBe('co.6');
  }, 30_000);
  it('⚠ payloads: one writer compresses, every client shares an async codec (a stand-in for encryption); they converge, the gateway sees only encoded bytes, and a late joiner that does not compress reads the compressed state', async () => {
    const key = 0x5a;
    const xor = (bytes: Uint8Array) => bytes.map((b) => b ^ key);
    const codec = { encode: async (b: Uint8Array) => xor(b), decode: (b: Uint8Array) => xor(b) };
    const seen: { contentType?: string; bytes?: Uint8Array }[] = [];
    const a = edit(await client(), 'co.7', { ...codec, compress: true, stateIntervalMs: 300 });
    const synA = await a.collab.whenSynced();
    expect(synA).toEqual({ state: 'none', isLeader: true });
    // A plain subscriber (after A, so A leads): what the gateway carries.
    const spy = await client();
    spy.on('topic', 'co.7', (m) => seen.push({ contentType: m.contentType, bytes: m.bytes }));
    await spy.subscribe('co.7');
    const b = edit(await client({ protocol: 'binary' }), 'co.7', { ...codec });
    await b.collab.whenSynced();
    const text = 'All work and no play makes Jack a dull boy. '.repeat(60);
    a.doc.getText('t').insert(0, text);
    await a.collab.flush();
    b.doc.getText('t').insert(0, 'B');
    await b.collab.flush();
    await converged([a, b], text.length + 1);
    // The big change went compressed, the one-letter one not (it would grow); both encoded.
    const big = seen.find((m) => m.contentType === 'application/vnd.gatecast.collab+gzip');
    expect(big?.bytes?.length).toBeLessThan(text.length / 4);
    expect(seen.some((m) => m.contentType === 'application/vnd.gatecast.collab')).toBe(true);
    expect(new TextDecoder().decode(big!.bytes!)).not.toContain('dull boy');
    // The leader's (A's) state: compressed, then encoded.
    await sleep(800);
    const state = await server.topicState('co.7');
    expect(state && state.bytes.length).toBeLessThan(text.length / 4);
    const c = edit(await client(), 'co.7', { ...codec });
    expect((await c.collab.whenSynced()).state).toBe('applied');
    await converged([a, b, c], text.length + 1);
  }, 20_000);

  for (const shared of [false, true]) {
    it(`⚠ a reader closes a field and opens it again on the same connection, with a fresh document: it converges (${shared ? 'a tab on the shared connection' : 'a connection of its own'})`, async () => {
      const topic = `co.reopen-${shared}`;
      // The leader sets its state rarely: a joiner gets an older state and the replay after it.
      const a = edit(await client(), topic, { stateIntervalMs: 60_000 });
      await a.collab.whenSynced();
      a.doc.getText('t').insert(0, 'one ');
      await a.collab.flush();
      let rc: { collab: MessageClient['collab'] };
      if (shared) { const h = createHub({ mode: 'test' }); hubs.push(h); rc = await tab(h); } else rc = await client();
      const first = edit(rc, topic, { readOnly: true });
      await first.collab.whenSynced();
      // Delivered to the reader live, with their message ids.
      a.doc.getText('t').insert(4, 'two ');
      await a.collab.flush();
      a.doc.getText('t').insert(8, 'three');
      await a.collab.flush();
      await converged([a, first], 13);
      await first.collab.close();
      collabs.splice(collabs.indexOf(first.collab), 1);

      // The same connection, a fresh document: the state and the replay after it fill it — none of it a "copy already delivered".
      const again = edit(rc, topic, { readOnly: true });
      await again.collab.whenSynced();
      await converged([a, again], 13);
      expect(again.text()).toBe('one two three');
    }, 20_000);
  }

  it('⚠ covers: a state set soon after a change names the id before it; once the newest settles the leader sets it again, so a joiner replays nothing it has', async () => {
    const a = edit(await client(), 'co.covers', { stateIntervalMs: 200, coversLagMs: 400 });
    const watcher = await client();
    const ids: string[] = [];
    watcher.on('topic', 'co.covers', (m) => { if (m.id) ids.push(m.id); });
    await watcher.subscribe('co.covers');
    await a.collab.whenSynced();
    for (const word of ['one', 'two', 'three']) {
      a.doc.getText('t').insert(0, word);
      await a.collab.flush();
      await sleep(50);
    }
    await until(() => ids.length === 3, 'the watcher has the three');
    // The interval set the state within the lag of the last change; after it, the newest id settles and the state names it.
    // Polled, not one fixed wait: on a loaded machine the follow-up state lands later than the lag.
    const end = Date.now() + 8000;
    let covers: string | undefined;
    while ((covers = (await server.topicState('co.covers'))?.covers) !== ids[2] && Date.now() < end) await sleep(50);
    expect(covers).toBe(ids[2]);
  }, 20_000);
});
