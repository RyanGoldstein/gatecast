/**
 * The browser client's collaborative editing (`client.collab(topic, adapter)`,
 * docs/LEADERSHIP.md "Collaborative editing") against a mock socket, with real
 * Yjs documents: batching, the wire, the sync rules, the leader's state and
 * its `covers`, errors. `client-collab-live.test.ts` runs it against a real
 * gateway.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import * as Y from 'yjs';
import { MessageClient } from '../src/browser/client';
import { COLLAB_CONTENT_TYPE, COLLAB_ORIGIN, yjsAdapter, type Collab, type CollabSynced } from '../src/browser/collab';
import type { TopicLeader } from '../src/browser/leadership';

type Frame = Record<string, unknown>;

class FakeWebSocket {
  static last: FakeWebSocket | undefined;
  readonly sent: Frame[] = [];
  readyState = 0;
  binaryType = 'blob';
  onopen: (() => void) | null = null;
  onmessage: ((e: { data: unknown }) => void) | null = null;
  onclose: (() => void) | null = null;
  onerror: (() => void) | null = null;
  /** Called with each frame the client sends (the test's gateway). */
  onSend: ((frame: Frame) => void) | null = null;
  constructor(readonly url: string, readonly protocols?: string[]) {
    FakeWebSocket.last = this;
    queueMicrotask(() => { this.readyState = 1; this.onopen?.(); });
  }
  send(data: string) { const f = JSON.parse(data) as Frame; this.sent.push(f); this.onSend?.(f); }
  close() { this.readyState = 3; this.onclose?.(); }
  deliver(frame: Frame) { this.onmessage?.({ data: JSON.stringify(frame) }); }
  all(action: string): Frame[] { return this.sent.filter((f) => f.action === action); }
  lastSent(action: string): Frame { return this.all(action).at(-1)!; }
  /** The publishes the client sent (no action, a payload). */
  get publishes(): Frame[] { return this.sent.filter((f) => f.action === undefined && typeof f.topic === 'string' && ('dataBase64' in f || 'data' in f)); }
  reply(to: Frame, frame: Frame) { this.deliver({ topic: to.topic, _ref: to._ref, ...frame }); }
}

interface FetchCall { url: string; init: RequestInit; answer: (status: number, body?: string | Uint8Array) => void }
let fetches: FetchCall[] = [];

beforeEach(() => {
  fetches = [];
  vi.stubGlobal('WebSocket', FakeWebSocket);
  vi.stubGlobal('location', { origin: 'http://proxy.test', href: 'http://proxy.test/' });
  vi.stubGlobal('fetch', (url: string, init: RequestInit) => new Promise<Response>((resolve) => {
    fetches.push({ url, init, answer: (status, body) => resolve(new Response(body ?? null, { status })) });
  }));
});
afterEach(() => { vi.useRealTimers(); vi.unstubAllGlobals(); });

const tick = () => new Promise((r) => setTimeout(r, 0));
const flush = async () => { for (let i = 0; i < 5; i++) await tick(); };
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function until(check: () => boolean, what: string, ms = 2000): Promise<void> {
  const end = Date.now() + ms;
  while (!check()) {
    if (Date.now() > end) throw new Error(`timed out: ${what}`);
    await sleep(5);
  }
}

const b64 = (u: Uint8Array) => Buffer.from(u).toString('base64');
const bytesOf = (f: Frame) => new Uint8Array(Buffer.from(f.dataBase64 as string, 'base64'));
const me = (term: number): TopicLeader => ({ connectionId: 'me', term, you: true });
const other = (term: number): TopicLeader => ({ connectionId: 'c-other', term, you: false });
const stateFrame = (topic: string, doc: Y.Doc | null, covers = '', term = 1): Frame =>
  ({ topic, action: 'state', state: doc ? { dataBase64: b64(Y.encodeStateAsUpdate(doc)), covers, term } : null, '$gatecast': true });
const text = (doc: Y.Doc) => doc.getText('t').toString();

async function connected(): Promise<{ client: MessageClient; ws: FakeWebSocket }> {
  const client = new MessageClient({ baseUrl: 'http://proxy.test', reconnect: false });
  client.connect();
  await flush();
  const ws = FakeWebSocket.last!;
  ws.deliver({ connectionId: 'me', callbackUrl: 'http://proxy.test/_/callback/me', messageUrl: 'http://proxy.test/_/message/me' });
  return { client, ws };
}

/** Acknowledge every publish at once, ids `p1`, `p2`, … */
function ackAll(ws: FakeWebSocket): void {
  let n = 0;
  ws.onSend = (f) => {
    if (f.action === undefined && 'dataBase64' in f) queueMicrotask(() => ws.reply(f, { action: 'published', data: { recipients: 1, id: `p${++n}` } }));
  };
}

/** Open collab on `topic` and answer its subscribe: `before` first (the state, the replay), then the reply naming `leader`. */
async function joined(client: MessageClient, ws: FakeWebSocket, topic: string, doc: Y.Doc, leader: TopicLeader | null, before: Frame[] = [], options: Parameters<MessageClient['collab']>[2] = {}, reply: Frame = {}): Promise<{ collab: Collab; synced: CollabSynced[] }> {
  const collab = client.collab(topic, yjsAdapter(Y, doc), options);
  const synced: CollabSynced[] = [];
  collab.on('synced', (s) => synced.push(s));
  await until(() => ws.all('subscribe').some((f) => f.topic === topic), 'the subscribe');
  for (const f of before) ws.deliver(f);
  ws.reply(ws.all('subscribe').filter((f) => f.topic === topic).at(-1)!, { action: 'subscribed', leader, ...reply });
  await flush();
  return { collab, synced };
}

describe('client.collab(topic, yjsAdapter(Y, doc))', () => {
  it('⚠ the state then the replay fill the document; local changes within batchMs go as one merged message; others\' changes are applied and not sent back', async () => {
    const { client, ws } = await connected();
    ackAll(ws);
    const theirs = new Y.Doc();
    theirs.getText('t').insert(0, 'hello');
    const replayed = new Y.Doc();
    Y.applyUpdate(replayed, Y.encodeStateAsUpdate(theirs));
    const before = Y.encodeStateVector(replayed);
    replayed.getText('t').insert(5, ' world');
    const update = Y.encodeStateAsUpdate(replayed, before);

    const doc = new Y.Doc();
    const { collab, synced } = await joined(client, ws, 'doc.1', doc, other(1), [
      stateFrame('doc.1', theirs, 'r-1'),
      { topic: 'doc.1', contentType: COLLAB_CONTENT_TYPE, dataBase64: b64(update), id: 'r-2' },
    ], { batchMs: 30 });
    expect(synced).toEqual([{ state: 'applied', isLeader: false }]);
    expect(collab.synced).toBe(true);
    expect(text(doc)).toBe('hello world');
    expect(ws.publishes).toHaveLength(0);

    const pending: number[] = [];
    collab.on('pending', (n) => pending.push(n));
    doc.getText('t').insert(0, 'A');
    doc.getText('t').insert(0, 'B');
    doc.getText('t').insert(0, 'C');
    expect(collab.pending).toBe(3);
    await sleep(10);
    expect(ws.publishes).toHaveLength(0);
    await until(() => ws.publishes.length === 1 && collab.pending === 0, 'one batch');
    await sleep(60);
    expect(ws.publishes).toHaveLength(1);
    const sent = ws.publishes[0];
    expect(sent).toMatchObject({ topic: 'doc.1', contentType: COLLAB_CONTENT_TYPE });
    const check = new Y.Doc();
    Y.applyUpdate(check, Y.encodeStateAsUpdate(theirs));
    Y.applyUpdate(check, update);
    Y.applyUpdate(check, bytesOf(sent));
    expect(text(check)).toBe(text(doc));
    expect(pending).toEqual([1, 2, 3, 0]);

    // Another client's change: applied, never published again (the origin filter).
    const remote = new Y.Doc();
    Y.applyUpdate(remote, Y.encodeStateAsUpdate(doc));
    const sv = Y.encodeStateVector(remote);
    remote.getText('t').insert(0, '>');
    ws.deliver({ topic: 'doc.1', contentType: COLLAB_CONTENT_TYPE, dataBase64: b64(Y.encodeStateAsUpdate(remote, sv)), id: 'r-3' });
    expect(text(doc)).toBe('>CBAhello world');
    await sleep(60);
    expect(ws.publishes).toHaveLength(1);
  });

  it('ordinary messages on the topic still reach the app\'s listeners; collab ignores them', async () => {
    const { client, ws } = await connected();
    const got: unknown[] = [];
    client.on('topic', 'doc.2', (m) => got.push(m.data ?? m.contentType));
    const doc = new Y.Doc();
    await joined(client, ws, 'doc.2', doc, me(1), [stateFrame('doc.2', null)]);
    ws.deliver({ topic: 'doc.2', data: { cursor: 4 }, id: 'r-1' });
    expect(got).toEqual([{ cursor: 4 }]);
    expect(text(doc)).toBe('');
    // An ephemeral message is never part of the document, even in collab's own type.
    const other = new Y.Doc();
    other.getText('t').insert(0, 'x');
    ws.deliver({ topic: 'doc.2', contentType: COLLAB_CONTENT_TYPE, dataBase64: b64(Y.encodeStateAsUpdate(other)), ephemeral: true });
    expect(text(doc)).toBe('');
    expect(got).toHaveLength(2);
  });

  it('⚠ seeding: with no state anywhere, `synced` says none BEFORE the queue goes, so a handler\'s seed is published; changes made before synced wait', async () => {
    const { client, ws } = await connected();
    ackAll(ws);
    const doc = new Y.Doc();
    const collab = client.collab('doc.3', yjsAdapter(Y, doc), { batchMs: 5 });
    doc.getText('t').insert(0, 'early');
    const order: string[] = [];
    collab.on('synced', (s) => {
      order.push(`synced:${s.state}:${s.isLeader}:${ws.publishes.length}`);
      doc.getText('t').insert(0, 'seed ');
    });
    await until(() => ws.all('subscribe').length === 1, 'subscribe');
    await sleep(20);
    expect(ws.publishes).toHaveLength(0);
    expect(collab.pending).toBe(1);
    await expect(collab.flush()).rejects.toThrow('not_synced');
    ws.deliver(stateFrame('doc.3', null));
    ws.reply(ws.lastSent('subscribe'), { action: 'subscribed', leader: me(1) });
    await until(() => collab.pending === 0, 'both sent');
    expect(order).toEqual(['synced:none:true:0']);
    const check = new Y.Doc();
    for (const p of ws.publishes) Y.applyUpdate(check, bytesOf(p));
    expect(text(check)).toBe('seed early');
    // A late handler is told at once.
    const late: CollabSynced[] = [];
    collab.on('synced', (s) => late.push(s));
    await tick();
    expect(late).toEqual([{ state: 'none', isLeader: true }]);
  });

  it('⚠ a joiner sent `state: null` while another leads waits: the state the leader sets (pushed) syncs it; with none within stateWaitMs, it syncs anyway', async () => {
    const { client, ws } = await connected();
    const doc = new Y.Doc();
    const { collab, synced } = await joined(client, ws, 'doc.4', doc, other(1), [stateFrame('doc.4', null)], { stateWaitMs: 300 });
    expect(collab.synced).toBe(false);
    const theirs = new Y.Doc();
    theirs.getText('t').insert(0, 'kept by the leader');
    ws.deliver(stateFrame('doc.4', theirs, 'r-9'));
    expect(text(doc)).toBe('kept by the leader');
    // Pushed, it may have been encoded before this client subscribed: the replay after its covers first.
    await until(() => ws.all('subscribe').filter((f) => f.topic === 'doc.4').length === 2, 'the catch-up');
    expect(ws.lastSent('subscribe')).toMatchObject({ topic: 'doc.4', since: 'r-9' });
    expect(synced).toEqual([]);
    const missed = new Y.Doc();
    Y.applyUpdate(missed, Y.encodeStateAsUpdate(theirs));
    const sv = Y.encodeStateVector(missed);
    missed.getText('t').insert(0, '(missed) ');
    ws.deliver({ topic: 'doc.4', contentType: COLLAB_CONTENT_TYPE, dataBase64: b64(Y.encodeStateAsUpdate(missed, sv)), id: 'r-10' });
    ws.reply(ws.lastSent('subscribe'), { action: 'subscribed', leader: other(1), data: { replayed: 1 } });
    await until(() => synced.length === 1, 'synced');
    expect(synced).toEqual([{ state: 'applied', isLeader: false }]);
    expect(text(doc)).toBe('(missed) kept by the leader');

    const doc2 = new Y.Doc();
    const second = await joined(client, ws, 'doc.5', doc2, other(1), [stateFrame('doc.5', null)], { stateWaitMs: 100 });
    expect(second.synced).toEqual([]);
    await until(() => second.synced.length === 1, 'the wait ends');
    expect(second.synced).toEqual([{ state: 'none', isLeader: false }]);

    // A state followed by a gap waits too; the leader leaving ends the wait (nobody else could send it).
    const doc3 = new Y.Doc();
    const third = await joined(client, ws, 'doc.6', doc3, other(1), [stateFrame('doc.6', theirs, 'r-old')], { stateWaitMs: 5000 }, { data: { replayed: 0, gap: true } });
    expect(third.synced).toEqual([]);
    ws.deliver({ topic: 'doc.6', action: 'leader', leader: me(2), '$gatecast': true });
    expect(third.synced).toEqual([{ state: 'applied', isLeader: true }]);
  });

  it('⚠ the leader sets the state on stateWanted, on taking over, every stateIntervalMs only when it changed, and on close (then unsubscribes)', async () => {
    const { client, ws } = await connected();
    ackAll(ws);
    const states = () => ws.all('state');
    ws.onSend = ((inner) => (f: Frame) => {
      inner?.(f);
      if (f.action === 'state') queueMicrotask(() => ws.reply(f, { action: 'state', ok: true }));
      if (f.action === 'unsubscribe') queueMicrotask(() => ws.reply(f, { action: 'unsubscribed' }));
    })(ws.onSend);
    const doc = new Y.Doc();
    const { collab } = await joined(client, ws, 'doc.7', doc, other(1), [stateFrame('doc.7', null)], { stateIntervalMs: 150, coversLagMs: 0, stateWaitMs: 50 });
    await until(() => collab.synced, 'synced');
    expect(states()).toHaveLength(0);
    // Not leading: stateWanted is not for it.
    ws.deliver({ topic: 'doc.7', action: 'stateWanted', stateWanted: true, '$gatecast': true });
    await flush();
    expect(states()).toHaveLength(0);

    // Taking over: a state at once, under the new term.
    doc.getText('t').insert(0, 'abc');
    await until(() => collab.pending === 0, 'sent');
    const leaders: (TopicLeader | null)[] = [];
    collab.on('leader', (l) => leaders.push(l));
    ws.deliver({ topic: 'doc.7', action: 'leader', leader: me(2), '$gatecast': true });
    await until(() => states().length === 1, 'takeover state');
    expect(leaders).toEqual([me(2)]);
    expect(collab.isLeader).toBe(true);
    expect(states()[0]).toMatchObject({ topic: 'doc.7', term: 2, covers: 'p1' });
    const s0 = new Y.Doc();
    Y.applyUpdate(s0, bytesOf(states()[0]));
    expect(text(s0)).toBe('abc');

    // stateWanted: at once.
    ws.deliver({ topic: 'doc.7', action: 'stateWanted', stateWanted: true, '$gatecast': true });
    await until(() => states().length === 2, 'wanted state');

    // The interval: nothing changed, nothing set; a change, then one set.
    await sleep(400);
    expect(states()).toHaveLength(2);
    doc.getText('t').insert(3, 'd');
    await until(() => states().length === 3, 'interval state');
    await sleep(400);
    expect(states()).toHaveLength(3);

    // close(): the last state, then the unsubscribe; the document is left alone.
    doc.getText('t').insert(4, 'e');
    await collab.close();
    expect(states()).toHaveLength(4);
    const last = new Y.Doc();
    Y.applyUpdate(last, bytesOf(states()[3]));
    expect(text(last)).toBe('abcde');
    expect(ws.sent.findIndex((f) => f.action === 'unsubscribe')).toBeGreaterThan(ws.sent.indexOf(states()[3]));
    expect(collab.closed).toBe(true);
    const published = ws.publishes.length;
    doc.getText('t').insert(0, 'after');
    await sleep(60);
    expect(text(doc)).toBe('afterabcde');
    expect(ws.publishes).toHaveLength(published);
  });

  it('readOnly: applies the state and others\' changes, never publishes or sets the state', async () => {
    const { client, ws } = await connected();
    const theirs = new Y.Doc();
    theirs.getText('t').insert(0, 'x');
    const doc = new Y.Doc();
    const { collab } = await joined(client, ws, 'doc.8', doc, me(1), [stateFrame('doc.8', theirs, 'r-1')], { readOnly: true, batchMs: 5 });
    expect(text(doc)).toBe('x');
    doc.getText('t').insert(0, 'local');
    ws.deliver({ topic: 'doc.8', action: 'stateWanted', stateWanted: true, '$gatecast': true });
    await sleep(40);
    expect(ws.publishes).toHaveLength(0);
    expect(ws.all('state')).toHaveLength(0);
    expect(collab.pending).toBe(0);
    await expect(collab.flush()).resolves.toBeUndefined();
  });

  it('⚠ errors: a failed publish (flush rejects, the change stays pending and goes again), a too_large state, a dropped byRef frame (joins afresh); not_leader is quiet', async () => {
    const { client, ws } = await connected();
    const doc = new Y.Doc();
    const { collab } = await joined(client, ws, 'doc.9', doc, me(1), [stateFrame('doc.9', null)], { batchMs: 5, coversLagMs: 0 });
    const errors: (Error & { code?: string })[] = [];
    collab.on('error', (e) => errors.push(e));
    // The sync-time state: refused as too large.
    ws.reply(ws.lastSent('state'), { action: 'error', error: 'too_large' });
    await until(() => errors.length === 1, 'too_large');
    expect(errors[0].code).toBe('too_large');

    doc.getText('t').insert(0, 'q');
    const flushed = collab.flush();
    await until(() => ws.publishes.length === 1, 'publish');
    ws.reply(ws.publishes[0], { action: 'error', data: 'Forbidden' });
    await expect(flushed).rejects.toThrow('Forbidden');
    expect(errors.at(-1)?.message).toBe('Forbidden');
    expect(collab.pending).toBe(1);
    // The next change takes it along.
    doc.getText('t').insert(1, 'r');
    await until(() => ws.publishes.length === 2, 'again');
    ws.reply(ws.publishes[1], { action: 'published', data: { id: 'p1' } });
    await until(() => collab.pending === 0, 'acknowledged');
    const check = new Y.Doc();
    Y.applyUpdate(check, bytesOf(ws.publishes[1]));
    expect(text(check)).toBe('qr');

    // not_leader: no error (the leader frame says who leads).
    ws.deliver({ topic: 'doc.9', action: 'stateWanted', stateWanted: true, '$gatecast': true });
    await until(() => ws.all('state').length === 2, 'state');
    ws.reply(ws.lastSent('state'), { action: 'error', error: 'not_leader', leader: other(2) });
    await flush();
    expect(errors.filter((e) => e.code === 'not_leader')).toHaveLength(0);

    // A byRef frame from a gateway that does not name its topic, whose GET fails: an error, and a fresh subscribe (no `since`).
    ws.deliver({ topic: 'doc.9', data: 'x', id: 'r-5' });
    let subscribes = ws.all('subscribe').length;
    ws.deliver({ byRef: { url: 'http://proxy.test/_/message/me?ref=a', bytes: 9000, contentType: 'application/json' }, '$gatecast': true });
    await until(() => fetches.length === 1, 'fetch');
    fetches[0].answer(410);
    await until(() => ws.all('subscribe').length === subscribes + 1, 'joined again');
    expect(ws.lastSent('subscribe').since).toBeUndefined();
    expect(errors.at(-1)?.message).toMatch(/may have been dropped/);
    ws.reply(ws.lastSent('subscribe'), { action: 'subscribed', leader: me(1) });
    await flush();

    // One that names another topic: nothing here.
    const before = errors.length;
    subscribes = ws.all('subscribe').length;
    ws.deliver({ byRef: { url: 'http://proxy.test/_/message/me?ref=b', bytes: 9000, contentType: 'application/json', topic: 'doc.other' }, '$gatecast': true });
    await until(() => fetches.length === 2, 'fetch b');
    fetches[1].answer(410);
    await flush();
    expect(errors.length).toBe(before);
    expect(ws.all('subscribe').length).toBe(subscribes);

    // One that names this topic: the error, and the client's own fresh join (once: collab adds none).
    await new Promise((r) => setTimeout(r, 0));
    ws.deliver({ byRef: { url: 'http://proxy.test/_/message/me?ref=c', bytes: 9000, contentType: 'application/json', topic: 'doc.9' }, '$gatecast': true });
    await until(() => fetches.length === 3, 'fetch c');
    fetches[2].answer(410);
    await until(() => errors.length === before + 1, 'error');
    expect((errors.at(-1) as Error & { topic?: string }).topic).toBe('doc.9');
    await flush();
    expect(ws.all('subscribe').length).toBe(subscribes + 1);
    expect(ws.lastSent('subscribe').since).toBeUndefined();
  });

  it('online and status mirror the connection; changes made offline go once it is back (after the resubscribe), and flush rejects offline', async () => {
    const client = new MessageClient({ baseUrl: 'http://proxy.test', reconnect: true, reconnectDelay: 10 });
    client.connect();
    await flush();
    let ws = FakeWebSocket.last!;
    ws.deliver({ connectionId: 'me', callbackUrl: 'x', messageUrl: 'http://proxy.test/_/message/me' });
    ackAll(ws);
    const doc = new Y.Doc();
    const { collab } = await joined(client, ws, 'doc.10', doc, me(1), [stateFrame('doc.10', null)], { batchMs: 5 });
    const status: boolean[] = [];
    collab.on('status', (o) => status.push(o));
    expect(collab.online).toBe(true);
    ws.deliver({ topic: 'doc.10', contentType: 'text/plain', data: 'm', id: 'r-7' });
    ws.close();
    expect(collab.online).toBe(false);
    doc.getText('t').insert(0, 'offline');
    await expect(collab.flush()).rejects.toThrow('offline');
    await until(() => FakeWebSocket.last !== ws, 'reconnecting');
    ws = FakeWebSocket.last!;
    ackAll(ws);
    await flush();
    ws.deliver({ connectionId: 'me2', callbackUrl: 'x', messageUrl: 'http://proxy.test/_/message/me2' });
    await until(() => ws.all('subscribe').length === 1, 'resubscribed');
    // It resumes from the last id it received.
    expect(ws.lastSent('subscribe').since).toBe('r-7');
    expect(ws.publishes).toHaveLength(0);
    ws.reply(ws.lastSent('subscribe'), { action: 'subscribed', leader: me(2), data: { replayed: 0 } });
    await until(() => collab.pending === 0, 'sent after the resubscribe');
    expect(status).toEqual([false, true]);
    client.disconnect();
  });

  it('one collab per topic: a second throws until the first is closed', async () => {
    const { client, ws } = await connected();
    ws.onSend = (f) => { if (f.action === 'unsubscribe' || f.action === 'state') queueMicrotask(() => ws.reply(f, { action: f.action === 'state' ? 'state' : 'unsubscribed', ok: true })); };
    const doc = new Y.Doc();
    const { collab } = await joined(client, ws, 'doc.11', doc, me(1), [stateFrame('doc.11', null)]);
    expect(() => client.collab('doc.11', yjsAdapter(Y, new Y.Doc()))).toThrow(/already open/);
    const started = Date.now();
    await collab.close();
    expect(Date.now() - started).toBeLessThan(1000);
    expect(() => client.collab('doc.11', yjsAdapter(Y, new Y.Doc())).destroy()).not.toThrow();
    expect(() => client.collab('doc.x.*', yjsAdapter(Y, new Y.Doc()))).toThrow(/exact topic/);
  });
});

describe('the state\'s covers', () => {
  /**
   * The race: the leader's own change X is recorded after another instance's
   * change R (replay order R, X), but the ack for X reaches the leader BEFORE
   * R does. A state set in between, naming X, lacks R — and a joiner, given
   * the state and the replay after X, never gets R. The state may name X only
   * once R had time to arrive (`coversLagMs`).
   */
  it('⚠ never names an id younger than coversLagMs: a message recorded before it but still on its way is never lost to a joiner', async () => {
    const { client, ws } = await connected();
    const doc = new Y.Doc();
    const lag = 200;
    const { collab } = await joined(client, ws, 'doc.c', doc, me(1), [stateFrame('doc.c', null)], { batchMs: 1, coversLagMs: lag });
    await until(() => ws.all('state').length === 1, 'the sync-time state');
    ws.reply(ws.lastSent('state'), { action: 'state', ok: true });
    await flush();

    // The replay log as the gateway records it: R (another instance), then X (ours).
    const replay: { id: string; update: Uint8Array }[] = [];
    const remote = new Y.Doc();
    remote.getText('t').insert(0, 'R');
    replay.push({ id: 'r-1', update: Y.encodeStateAsUpdate(remote) });
    doc.getText('t').insert(0, 'X');
    await until(() => ws.publishes.length === 1, 'X published');
    replay.push({ id: 'x-2', update: bytesOf(ws.publishes[0]) });
    ws.reply(ws.publishes[0], { action: 'published', data: { recipients: 1, id: 'x-2' } });
    await until(() => collab.pending === 0, 'X acknowledged');

    // A joiner waits; the leader is asked before R arrives.
    ws.deliver({ topic: 'doc.c', action: 'stateWanted', stateWanted: true, '$gatecast': true });
    await sleep(20);
    // R arrives late (it was recorded first).
    ws.deliver({ topic: 'doc.c', contentType: COLLAB_CONTENT_TYPE, dataBase64: b64(replay[0].update), id: 'r-1' });
    await until(() => ws.all('state').length === 2, 'the wanted state', 3 * lag);
    const set = ws.lastSent('state');

    // The joiner: the state, then the replay after covers.
    const joiner = new Y.Doc();
    Y.applyUpdate(joiner, bytesOf(set));
    const at = replay.findIndex((m) => m.id === set.covers);
    for (const m of replay.slice(at + 1)) Y.applyUpdate(joiner, m.update);
    expect(text(joiner).split('').sort().join('')).toBe('RX');
    expect(text(joiner)).toBe(text(doc));
  });

  it('a state applied names its covers at once; an id old enough is named, and later ids only once they are', async () => {
    const { client, ws } = await connected();
    vi.useFakeTimers({ toFake: ['Date'] });
    const t0 = Date.now();
    const doc = new Y.Doc();
    const theirs = new Y.Doc();
    theirs.getText('t').insert(0, 's');
    const { collab } = await joined(client, ws, 'doc.d', doc, me(1), [stateFrame('doc.d', theirs, 'c-0')], { coversLagMs: 1000 });
    expect(collab.synced).toBe(true);
    const wanted = async (at: number): Promise<unknown> => {
      vi.setSystemTime(t0 + at);
      const n = ws.all('state').length;
      ws.deliver({ topic: 'doc.d', action: 'stateWanted', stateWanted: true, '$gatecast': true });
      await until(() => ws.all('state').length === n + 1, 'a state');
      ws.reply(ws.lastSent('state'), { action: 'state', ok: true });
      await flush();
      return ws.lastSent('state').covers;
    };
    expect(ws.lastSent('state').covers).toBe('c-0');
    ws.reply(ws.lastSent('state'), { action: 'state', ok: true });
    await flush();
    ws.deliver({ topic: 'doc.d', data: 'a', id: 'm-1' });
    vi.setSystemTime(t0 + 500);
    ws.deliver({ topic: 'doc.d', data: 'b', id: 'm-2' });
    expect(await wanted(500)).toBe('c-0');
    expect(await wanted(1100)).toBe('m-1');
    expect(await wanted(2100)).toBe('m-2');
  });

  it('with ids but none old enough and nothing settled, the state waits for the first to settle (at most coversLagMs) rather than name none', async () => {
    const { client, ws } = await connected();
    const doc = new Y.Doc();
    const lag = 300;
    const { collab } = await joined(client, ws, 'doc.e', doc, other(1), [stateFrame('doc.e', null)], { coversLagMs: lag, stateWaitMs: 10 });
    await until(() => collab.synced, 'synced');
    ws.deliver({ topic: 'doc.e', data: 'a', id: 'm-1' });
    const arrived = Date.now();
    await sleep(100);
    ws.deliver({ topic: 'doc.e', action: 'leader', leader: me(2), '$gatecast': true });
    await sleep(50);
    expect(ws.all('state')).toHaveLength(0);
    await until(() => ws.all('state').length === 1, 'the state once m-1 settled', 2 * lag);
    expect(Date.now() - arrived).toBeGreaterThanOrEqual(lag - 5);
    expect(ws.lastSent('state').covers).toBe('m-1');
  });
});

describe('yjsAdapter', () => {
  it('⚠ publishes every local change whatever its origin (undo, the app\'s own), never what it applied (COLLAB_ORIGIN, or remoteOrigin)', () => {
    const doc = new Y.Doc();
    const seen: Uint8Array[] = [];
    const adapter = yjsAdapter(Y, doc);
    const stop = adapter.onUpdate((u) => seen.push(u));
    const undo = new Y.UndoManager(doc.getText('t'), { trackedOrigins: new Set(['mine']) });
    doc.transact(() => doc.getText('t').insert(0, 'a'), 'mine');
    undo.undo();
    doc.getText('t').insert(0, 'b');
    expect(seen).toHaveLength(3);
    const other = new Y.Doc();
    other.getText('t').insert(0, 'z');
    adapter.applyUpdate(Y.encodeStateAsUpdate(other));
    adapter.applyState(Y.encodeStateAsUpdate(other));
    Y.applyUpdate(doc, Y.encodeStateAsUpdate(other), COLLAB_ORIGIN);
    expect(seen).toHaveLength(3);
    expect(doc.getText('t').toString()).toContain('z');
    stop();
    doc.getText('t').insert(0, 'c');
    expect(seen).toHaveLength(3);

    const mine = Symbol('mine');
    const custom = yjsAdapter(Y, doc, { remoteOrigin: mine });
    const got: Uint8Array[] = [];
    custom.onUpdate((u) => got.push(u));
    custom.applyUpdate(Y.encodeStateAsUpdate(new Y.Doc()));
    const third = new Y.Doc();
    third.getText('t').insert(0, 'w');
    custom.applyUpdate(Y.encodeStateAsUpdate(third));
    expect(got).toHaveLength(0);
    Y.applyUpdate(doc, Y.encodeStateAsUpdate(third), COLLAB_ORIGIN);
    doc.getText('t').insert(0, 'd');
    expect(got).toHaveLength(1);
    expect(custom.mergeUpdates!([Y.encodeStateAsUpdate(third)])).toBeInstanceOf(Uint8Array);
  });
});

describe('joining, refusals and recovery', () => {
  it('⚠ the first join is fresh: no since, even when the connection knows an id of the topic from an earlier subscription', async () => {
    const { client, ws } = await connected();
    const sub = client.subscribe('doc.20');
    await tick();
    ws.reply(ws.lastSent('subscribe'), { action: 'subscribed' });
    await sub;
    ws.deliver({ topic: 'doc.20', data: 'x', id: 'r-5' });
    const collab = client.collab('doc.20', yjsAdapter(Y, new Y.Doc()));
    await until(() => ws.all('subscribe').length === 2, 'the collab\'s subscribe');
    expect(ws.lastSent('subscribe').since).toBeUndefined();
    collab.destroy();
  });

  it('flush() and whenSynced() reject with codes (isPubSubError); a failed call says which (operation) and on which topic', async () => {
    const { client, ws } = await connected();
    const doc = new Y.Doc();
    const collab = client.collab('doc.21', yjsAdapter(Y, doc), { batchMs: 5 });
    doc.getText('t').insert(0, 'early');
    await expect(collab.flush()).rejects.toMatchObject({ code: 'not_synced' });
    await until(() => ws.all('subscribe').length === 1, 'the subscribe');
    const errors: (Error & { operation?: string; topic?: string; code?: string })[] = [];
    collab.on('error', (e) => errors.push(e));
    ws.reply(ws.lastSent('subscribe'), { action: 'error', data: 'Forbidden' });
    await until(() => errors.length === 1, 'the error');
    expect(errors[0]).toMatchObject({ message: 'Forbidden', code: 'forbidden', operation: 'subscribe', topic: 'doc.21' });
    collab.destroy();
    await expect(collab.whenSynced()).rejects.toMatchObject({ code: 'closed' });

    const doc2 = new Y.Doc();
    const { collab: c2 } = await joined(client, ws, 'doc.22', doc2, me(1), [stateFrame('doc.22', null)], { batchMs: 5 });
    const errors2: (Error & { operation?: string; code?: string })[] = [];
    c2.on('error', (e) => errors2.push(e));
    doc2.getText('t').insert(0, 'x');
    await until(() => ws.publishes.length === 1, 'the publish');
    ws.reply(ws.publishes[0], { action: 'error', data: 'Forbidden' });
    await until(() => errors2.length === 1, 'the error');
    expect(errors2[0]).toMatchObject({ message: 'Forbidden', code: 'forbidden', operation: 'publish' });
    c2.destroy();
  });

  it('⚠ a revoked subscription is an error (code revoked) the collab reports', async () => {
    const { client, ws } = await connected();
    const { collab } = await joined(client, ws, 'doc.23', new Y.Doc(), other(1), [stateFrame('doc.23', null)]);
    const errors: (Error & { code?: string; topic?: string })[] = [];
    collab.on('error', (e) => errors.push(e));
    ws.deliver({ topic: 'doc.other', action: 'revoked', '$gatecast': true });
    ws.deliver({ topic: 'doc.23', action: 'revoked', '$gatecast': true });
    await flush();
    expect(errors).toHaveLength(1);
    expect(errors[0]).toMatchObject({ code: 'revoked', topic: 'doc.23' });
    collab.destroy();
  });

  it('⚠ after the gateway lost the topic (a resume that is a gap), a member that does not lead publishes what the new leader\'s state lacks', async () => {
    const client = new MessageClient({ baseUrl: 'http://proxy.test', reconnect: true, reconnectDelay: 10 });
    client.connect();
    await flush();
    let ws = FakeWebSocket.last!;
    ws.deliver({ connectionId: 'me', callbackUrl: 'x', messageUrl: 'http://proxy.test/_/message/me' });
    ackAll(ws);
    const leaderDoc = new Y.Doc();
    leaderDoc.getText('t').insert(0, 'hello');
    const doc = new Y.Doc();
    const { collab } = await joined(client, ws, 'doc.24', doc, other(1), [stateFrame('doc.24', leaderDoc, 'r-1'), { topic: 'doc.24', data: 'x', id: 'r-2' }], { batchMs: 5 });
    expect(collab.synced).toBe(true);
    // An update of another member that reached this one and never the leader, before the gateway went.
    const lost = new Y.Doc();
    Y.applyUpdate(lost, Y.encodeStateAsUpdate(leaderDoc));
    const sv = Y.encodeStateVector(lost);
    lost.getText('t').insert(5, ' world');
    ws.deliver({ topic: 'doc.24', contentType: COLLAB_CONTENT_TYPE, dataBase64: b64(Y.encodeStateAsUpdate(lost, sv)), id: 'r-3' });
    await until(() => text(doc) === 'hello world', 'applied');

    ws.close();
    await until(() => FakeWebSocket.last !== ws, 'reconnecting');
    ws = FakeWebSocket.last!;
    ackAll(ws);
    await flush();
    ws.deliver({ connectionId: 'me2', callbackUrl: 'x', messageUrl: 'http://proxy.test/_/message/me2' });
    await until(() => ws.all('subscribe').length === 1, 'resubscribed');
    // The history is gone: a gap; then the new leader's state, without " world".
    ws.reply(ws.lastSent('subscribe'), { action: 'subscribed', leader: other(2), data: { replayed: 0, gap: true } });
    await flush();
    ws.deliver(stateFrame('doc.24', leaderDoc, '', 2));
    await until(() => ws.publishes.length === 1, 'what the leader lacks, published');
    Y.applyUpdate(leaderDoc, bytesOf(ws.publishes[0]));
    expect(text(leaderDoc)).toBe('hello world');
    client.disconnect();
  });
});
