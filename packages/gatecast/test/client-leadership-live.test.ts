/**
 * The browser client's topic leadership and `byRef` resolution against a
 * real gateway (docs/LEADERSHIP.md "In the browser", docs/BY-REFERENCE.md
 * "The client"): plain clients, a binary socket, and the shared connection's
 * hub with two tabs over in-memory links. `client-leadership.test.ts` holds
 * the same rules against a mock socket.
 */
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import type { AddressInfo } from 'node:net';
import { startServer, type StartServerResult } from '../src/server.js';
import { next, reject } from '../src/hooks.js';
import { MessageClient } from '../src/browser/index';
import type { TopicLeader, TopicState } from '../src/browser/leadership';
import { createHub, type Hub } from '../src/browser/shared/hub';
import { SharedClient } from '../src/browser/shared/shared-client';
import { localLinkPair } from '../src/browser/shared/links';

let server: StartServerResult;
let base: string;
const hubs: Hub[] = [];
const clients: { disconnect(): void }[] = [];

beforeAll(async () => {
  server = await startServer({
    port: 0, logPrefix: 'client-lead', handlersDir: false, builtinPlugins: false, auth: false,
    backends: { default: 'http://127.0.0.1:9' },
    hooks: {
      name: 'rooms', shouldHandle: '/', auth: false,
      messaging: { byReference: { minBytes: 4096 } },
      protocols: ['json', 'binary'],
      leadership: { topics: { 'doc.*': { state: { maxBytes: 4 * 1024 * 1024 } } } },
      onTopicAuth: () => true,
      // A page that asks for it has its byRef GETs refused: a failed fetch.
      onRequest: (ctx) => (ctx.method === 'GET' && ctx.headers['x-fail-byref'] !== undefined ? reject(403, 'refused by the test') : next),
    },
  });
  base = `http://127.0.0.1:${(server.server.address() as AddressInfo).port}`;
});
afterAll(async () => { await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }); });
afterEach(() => {
  for (const h of hubs.splice(0)) h.close();
  for (const c of clients.splice(0)) c.disconnect();
});

async function until(check: () => boolean, what: string, ms = 5000): Promise<void> {
  const end = Date.now() + ms;
  while (!check()) {
    if (Date.now() > end) throw new Error(`timed out: ${what}`);
    await new Promise((r) => setTimeout(r, 10));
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

/** A leadership's events, recorded. */
function watch(lead: { on(e: 'change', h: (l: TopicLeader | null) => void): () => void; on(e: 'state', h: (s: TopicState | null) => void): () => void; on(e: 'stateWanted', h: () => void): () => void }) {
  const seen = { changes: [] as (TopicLeader | null)[], states: [] as (TopicState | null)[], wanted: 0 };
  lead.on('change', (l) => seen.changes.push(l));
  lead.on('state', (s) => seen.states.push(s));
  lead.on('stateWanted', () => { seen.wanted++; });
  return seen;
}

const bytes = (n: number, fill: number) => new Uint8Array(n).fill(fill);

describe('client.leadership() against a gateway', () => {
  it('⚠ the first subscriber leads; a joiner waits and the leader is asked; a small state goes on the socket, a large one by POST (and to the joiner by reference)', async () => {
    const a = await client();
    const lead = a.leadership('doc.1');
    const seenA = watch(lead);
    await a.subscribe('doc.1');
    expect(lead.leader).toMatchObject({ connectionId: a.connectionId, term: 1, you: true });

    const b = await client();
    const seenB = watch(b.leadership('doc.1'));
    await b.subscribe('doc.1');
    await until(() => seenB.states.length === 1, 'the joiner told there is no state');
    expect(seenB.states).toEqual([null]);
    expect(seenB.changes.at(-1)).toMatchObject({ connectionId: a.connectionId, term: 1, you: false });
    await until(() => seenA.wanted === 1, 'the leader asked');

    await lead.setState(new Uint8Array([1, 2, 3]), '');
    await until(() => seenB.states.length === 2, 'the waiting joiner sent the state');
    expect(seenB.states[1]).toEqual({ data: new Uint8Array([1, 2, 3]), covers: '', term: 1 });
    expect((await server.topicState('doc.1'))?.bytes).toEqual(Buffer.from([1, 2, 3]));

    // A joiner after it: the state, then a gap (no replay), so it waits and the leader is asked again.
    const c = await client();
    const seenC = watch(c.leadership('doc.1'));
    await c.subscribe('doc.1');
    await until(() => seenA.wanted === 2, 'the leader asked again');
    const large = bytes(1536 * 1024, 7);
    const posts = vi.spyOn(globalThis, 'fetch');
    await lead.setState(large, 'r-big');
    expect(posts.mock.calls.filter(([, init]) => (init?.headers as Record<string, string> | undefined)?.['Gatecast-Topic'] === 'doc.1')).toHaveLength(1);
    posts.mockRestore();
    await until(() => seenC.states.length === 2, 'the large state, fetched by reference');
    expect(seenC.states[1]?.data).toEqual(large);
    expect((await server.topicState('doc.1'))?.bytes.length).toBe(large.length);

    // A follower is refused at once.
    await expect(b.leadership('doc.1').setState(new Uint8Array(1), 'r')).rejects.toMatchObject({ code: 'not_leader' });
    // An unsubscribe gives the place up: the next member leads.
    await a.unsubscribe('doc.1');
    expect(lead.isLeader).toBe(false);
    await until(() => seenB.changes.at(-1)?.you === true, 'handover');
  }, 20_000); // ~4 s under load: the 5 s default left no room (CI)

  it('a binary socket carries the state as the frame\'s payload; an empty state goes by POST', async () => {
    const a = await client({ protocol: 'binary' });
    const lead = a.leadership('doc.bin');
    await a.subscribe('doc.bin');
    await lead.setState(bytes(300, 3), 'r-1');
    expect(await server.topicState('doc.bin')).toMatchObject({ bytes: Buffer.from(bytes(300, 3)), covers: 'r-1', term: 1 });
    await lead.setState(new Uint8Array(0), 'r-2');
    expect(await server.topicState('doc.bin')).toMatchObject({ covers: 'r-2', term: 1 });
    expect((await server.topicState('doc.bin'))?.bytes.length).toBe(0);
  });

  it('⚠ the shared connection: every tab that opens a topic\'s leadership sees it, each is asked for the state, any of them sets it', async () => {
    const h = createHub({ mode: 'test' });
    hubs.push(h);
    const ta = await tab(h);
    const tb = await tab(h);
    const leadA = ta.leadership('doc.sh', { socketMaxBytes: 64 });
    const leadB = tb.leadership('doc.sh');
    const seenA = watch(leadA);
    const seenB = watch(leadB);
    await ta.subscribe('doc.sh');
    await until(() => leadA.isLeader && leadB.isLeader, 'both tabs lead (one connection)');
    expect(leadB.leader?.connectionId).toBe(ta.connectionId);

    const joiner = await client();
    const seenJ = watch(joiner.leadership('doc.sh'));
    await joiner.subscribe('doc.sh');
    await until(() => seenA.wanted === 1 && seenB.wanted === 1, 'every tab asked');

    await leadB.setState(new Uint8Array([9]), '');
    await until(() => seenJ.states.length === 2, 'the joiner sent the state set by tab B');
    expect(seenJ.states[1]?.data).toEqual(new Uint8Array([9]));

    // Tab A's limit sends even a small state by POST, through the hub's connection.
    const joiner2 = await client();
    const seenJ2 = watch(joiner2.leadership('doc.sh'));
    await joiner2.subscribe('doc.sh');
    await until(() => seenA.wanted === 2, 'asked again');
    await leadA.setState(bytes(100, 5), 'r-1');
    await until(() => seenJ2.states.length === 2, 'the joiner sent the state set by tab A');
    expect(seenJ2.states[1]?.data).toEqual(bytes(100, 5));

    // A tab opening it later starts from what the connection knows.
    const tc = await tab(h);
    const leadC = tc.leadership('doc.sh');
    await until(() => leadC.isLeader, 'tab C told');

    // One tab closing its leadership leaves the others theirs.
    leadA.close();
    const joiner3 = await client();
    await joiner3.subscribe('doc.sh');
    await until(() => seenB.wanted === 3, 'tab B still asked');
    expect(seenA.wanted).toBe(2);
    expect(seenA.changes.every((l) => l === null || l.you)).toBe(true);

    // Two handles in one tab: closing one leaves the other its handlers (the tab keeps the hub's leadership).
    const leadB2 = tb.leadership('doc.sh');
    expect(leadB2).not.toBe(leadB);
    expect(leadB2.isLeader).toBe(true);
    const seenB2 = watch(leadB2);
    leadB.close();
    // A state set re-arms the ask (no replay here, so every joiner waits).
    await leadB2.setState(new Uint8Array([7]), '');
    const joiner4 = await client();
    await joiner4.subscribe('doc.sh');
    await until(() => seenB2.wanted === 1, 'the second handle still asked');
    expect(seenB.wanted).toBe(3);
  });
});

describe('whileLeader on the shared connection', () => {
  it('⚠ the work runs in one tab of the browser: the first that asked, then the next when it stops asking or its tab goes', async () => {
    const h = createHub({ mode: 'test' });
    hubs.push(h);
    const ta = await tab(h);
    const tb = await tab(h);
    const log: string[] = [];
    const leadA = ta.leadership('doc.wl');
    const offA = leadA.whileLeader(() => { log.push('a start'); return () => { log.push('a stop'); }; });
    const leadB = tb.leadership('doc.wl');
    await until(() => true, 'asked');
    leadB.whileLeader(() => { log.push('b start'); return () => { log.push('b stop'); }; });
    await ta.subscribe('doc.wl');
    await leadA.whenLeader();
    await leadB.whenLeader();
    await until(() => log.length === 1, 'one tab started');
    expect(log).toEqual(['a start']);
    offA();
    await until(() => log.length === 3, 'handed over');
    expect(log).toEqual(['a start', 'a stop', 'b start']);
  });
});

describe('byRef frames from a gateway', () => {
  it('⚠ a large message is fetched and handed over in its place; a refused GET fires error and releases the frames behind it', async () => {
    const reader = await client();
    const failing = await client({ headers: { 'x-fail-byref': '1' } });
    const got: string[] = [];
    const failedGot: string[] = [];
    const errors: (Error & { status?: number; topic?: string; byRef?: { bytes: number } })[] = [];
    reader.on('topic', (m) => got.push(`${(m.data as { n: number }).n}:${String((m.data as { pad?: string }).pad?.length ?? 0)}`));
    failing.on('topic', (m) => failedGot.push(String((m.data as { n: number }).n)));
    failing.on('error', (e) => errors.push(e as Error));
    const gaps: string[] = [];
    failing.on('gap', (t: string) => gaps.push(t));
    await reader.subscribe('room.big');
    await failing.subscribe('room.big');
    const writer = await client();
    await writer.publish('room.big', { n: 1 });
    await writer.publish('room.big', { n: 2, pad: 'x'.repeat(10_000) });
    await writer.publish('room.big', { n: 3 });
    await until(() => got.length === 3, 'three messages');
    expect(got).toEqual(['1:0', '2:10000', '3:0']);
    await until(() => failedGot.length === 2 && errors.length === 1, 'the failing reader');
    expect(failedGot).toEqual(['1', '3']);
    expect(errors[0]).toMatchObject({ status: 403, topic: 'room.big' });
    expect(errors[0].byRef?.bytes).toBeGreaterThan(10_000);
    // No replay on room.big, so nowhere to resume from: the app is told to reload it.
    await until(() => gaps.length === 1, 'gap');
    expect(gaps).toEqual(['room.big']);
  });
});
