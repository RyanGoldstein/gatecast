/**
 * The fastest route (docs/PEER-MESH.md "Direct publishes",
 * docs/SHARED-CONNECTION.md "Tabs without a shared connection"): every
 * publish's message id (`mid`), the per-client filter that delivers a
 * message once whichever copy comes first (`createDeduper`), `direct: true`
 * to the topic's mesh, the tab channel, and `client.collab(topic)` with the
 * embedded Yjs — against a mock socket. `client-fastest-route-live.test.ts`
 * runs them against a real gateway.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import * as Y from 'yjs';
import { MessageClient, COLLAB_CONTENT_TYPE, createDeduper, createTopicDeduper, formatMid, parseMid, setYjsLoader, loadYjs, type Message } from '../src/browser/client';
import { createTabChannel, tabChannelName } from '../src/browser/tab-channel';
import type { MeshPeer, PeerMesh } from '../src/browser/peer-mesh';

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
  get publishes(): Frame[] { return this.sent.filter((f) => f.action === undefined && typeof f.topic === 'string' && ('dataBase64' in f || 'data' in f)); }
  reply(to: Frame, frame: Frame) { this.deliver({ topic: to.topic, _ref: to._ref, ...frame }); }
}

const clients: MessageClient[] = [];
beforeEach(() => {
  vi.stubGlobal('WebSocket', FakeWebSocket);
  vi.stubGlobal('location', { origin: 'http://proxy.test', href: 'http://proxy.test/' });
});
afterEach(() => {
  for (const c of clients.splice(0)) c.disconnect();
  vi.unstubAllGlobals();
  setYjsLoader(undefined);
});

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

async function connected(connectionId = 'me', options: Partial<ConstructorParameters<typeof MessageClient>[0]> = {}): Promise<{ client: MessageClient; ws: FakeWebSocket }> {
  const client = new MessageClient({ baseUrl: 'http://proxy.test', reconnect: false, ...options });
  clients.push(client);
  client.connect();
  await flush();
  const ws = FakeWebSocket.last!;
  ws.deliver({ connectionId, callbackUrl: `http://proxy.test/_/callback/${connectionId}`, messageUrl: `http://proxy.test/_/message/${connectionId}` });
  return { client, ws };
}

/** Answer every subscribe, and every publish with the replay id `r<n>`. */
function gateway(ws: FakeWebSocket, refuse: (f: Frame) => boolean = () => false): void {
  let n = 0;
  ws.onSend = (f) => {
    if (f.action === 'subscribe') queueMicrotask(() => ws.reply(f, { action: 'subscribed' }));
    else if (f.action === 'signal') queueMicrotask(() => ws.reply(f, { action: 'signaled', data: { connectionId: 'me', writer: true, iceServers: [], candidates: 'lan' } }));
    else if (f.action === undefined && ('data' in f || 'dataBase64' in f)) {
      queueMicrotask(() => ws.reply(f, refuse(f) ? { action: 'error', error: 'Forbidden' } : { action: 'published', data: { recipients: 1, id: `r${++n}` } }));
    }
  };
}

type Seen = { data: unknown; mid?: string; id?: string; via?: string; sender?: string };
const seen = (m: Message): Seen => {
  const out: Seen = { data: m.data };
  if (m.mid !== undefined) out.mid = m.mid;
  if (m.id !== undefined) out.id = m.id;
  if (m.via !== undefined) out.via = m.via;
  if (m.sender !== undefined) out.sender = m.sender;
  return out;
};
function listen(client: MessageClient): { topic: Seen[]; duplicate: Seen[] } {
  const got = { topic: [] as Seen[], duplicate: [] as Seen[] };
  client.on('topic', (m) => got.topic.push(seen(m)));
  client.on('duplicate', (m) => got.duplicate.push(seen(m)));
  return got;
}

describe('message ids', () => {
  it('formatMid and parseMid: `<connectionId>.<seq>`, split at the last dot', () => {
    expect(formatMid('c-1', 7)).toBe('c-1.7');
    expect(parseMid('cluster:a.b.7')).toEqual({ sender: 'cluster:a.b', seq: 7 });
    expect(parseMid('c-1.0')).toBeUndefined();
    expect(parseMid('.7')).toBeUndefined();
    expect(parseMid(7)).toBeUndefined();
  });

  it('⚠ every publish carries a message id of this connection, counting up', async () => {
    const { client, ws } = await connected('me');
    gateway(ws);
    await client.publish('doc.1', 'a');
    await client.publish('doc.2', 'b', { ephemeral: true });
    expect(ws.publishes.map((f) => f.mid)).toEqual(['me.1', 'me.2']);
  });
});

describe('createTopicDeduper()', () => {
  it('⚠ once per topic: one sender\'s ids on two topics are apart; forgetting a topic (or the topics a pattern matched) forgets only those', () => {
    const d = createTopicDeduper({ windowSize: 32 });
    expect(d.accept('doc.a', 'p.1')).toBe(true);
    expect(d.accept('doc.b', 'p.2')).toBe(true);
    expect(d.accept('doc.a', 'p.1')).toBe(false);
    expect(d.accept('doc.b', 'p.2')).toBe(false);
    expect(d.seen('doc.a', 'p.1')).toBe(true);
    d.forget('doc.a');
    expect(d.accept('doc.a', 'p.1')).toBe(true);
    expect(d.accept('doc.b', 'p.2')).toBe(false);
    d.forgetWhere((t) => t.startsWith('doc.'));
    expect(d.size).toBe(0);
    expect(d.accept('doc.b', 'p.2')).toBe(true);
    expect(d.accept('doc.b', 'no-id')).toBe(true);
    expect(d.accept('doc.b', 'no-id')).toBe(true);
  });

  it('remembers at most maxTopics, least recently heard forgotten first', () => {
    const d = createTopicDeduper({ maxTopics: 2 });
    d.accept('t.1', 'p.1');
    d.accept('t.2', 'p.2');
    d.accept('t.1', 'p.3');
    d.accept('t.3', 'p.4');
    expect(d.size).toBe(2);
    expect(d.seen('t.2', 'p.2')).toBe(false);
    expect(d.seen('t.1', 'p.1')).toBe(true);
  });
});

describe('createDeduper()', () => {
  it('⚠ a message id is accepted once; ids out of order within the window each once; no id, always', () => {
    const d = createDeduper({ windowSize: 64 });
    expect(d.accept('a.1')).toBe(true);
    expect(d.accept('a.1')).toBe(false);
    expect(d.accept('a.5')).toBe(true);
    expect(d.accept('a.3')).toBe(true);
    expect(d.accept('a.3')).toBe(false);
    expect(d.accept('a.5')).toBe(false);
    expect(d.accept('b.1')).toBe(true);
    expect(d.seen('a.3')).toBe(true);
    expect(d.seen('a.4')).toBe(false);
    expect(d.accept(undefined)).toBe(true);
    expect(d.accept(undefined)).toBe(true);
    expect(d.accept('not-a-mid')).toBe(true);
    expect(d.accept('not-a-mid')).toBe(true);
  });

  it('a copy older than the window is delivered (twice rather than lost); the window slides', () => {
    const d = createDeduper({ windowSize: 32 });
    expect(d.accept('a.1')).toBe(true);
    expect(d.accept('a.100')).toBe(true);
    // 1 is far behind 100: no longer known.
    expect(d.accept('a.1')).toBe(true);
    expect(d.accept('a.69')).toBe(true);
    expect(d.accept('a.69')).toBe(false);
    expect(d.accept('a.100')).toBe(false);
  });

  it('keeps at most maxSenders, forgetting the least recently heard; forget() drops one or all', () => {
    const d = createDeduper({ maxSenders: 2 });
    d.accept('a.1');
    d.accept('b.1');
    d.accept('a.2');
    d.accept('c.1');
    expect(d.size).toBe(2);
    expect(d.accept('a.1')).toBe(false);
    expect(d.accept('b.1')).toBe(true);
    d.forget('a');
    expect(d.accept('a.1')).toBe(true);
    d.forget();
    expect(d.size).toBe(0);
  });
});

describe('delivered once, whichever copy comes first', () => {
  it('⚠ a topic message with a mid is delivered once; a later copy goes to on(\'duplicate\'), with its id', async () => {
    const { client, ws } = await connected('me');
    gateway(ws);
    await client.subscribe('doc.1');
    const got = listen(client);
    // (A topic without replay: no ids, so only the mid tells the copies apart.)
    ws.deliver({ topic: 'doc.1', data: 'a', mid: 'them.1', sender: 'them' });
    ws.deliver({ topic: 'doc.1', data: 'a', mid: 'them.1', sender: 'them' });
    // Without a mid: every copy (as before).
    ws.deliver({ topic: 'doc.1', data: 'b' });
    ws.deliver({ topic: 'doc.1', data: 'b' });
    await flush();
    expect(got.topic).toEqual([
      { data: 'a', mid: 'them.1', via: 'server', sender: 'them' },
      { data: 'b', via: 'server' },
      { data: 'b', via: 'server' },
    ]);
    expect(got.duplicate).toEqual([{ data: 'a', mid: 'them.1', via: 'server', sender: 'them' }]);
  });

  it('⚠ direct: true also goes to the topic\'s mesh (with the same mid); without it, only to the gateway', async () => {
    const { client, ws } = await connected('me');
    gateway(ws);
    await client.subscribe('doc.1');
    const mesh = client.mesh('doc.1');
    await mesh.join();
    const direct = vi.spyOn(mesh, 'publish');
    await client.publish('doc.1', 'fast', { direct: true });
    await client.publish('doc.1', 'plain');
    expect(direct).toHaveBeenCalledTimes(1);
    expect(direct.mock.calls[0][0]).toMatchObject({ topic: 'doc.1', data: 'fast', mid: 'me.1' });
    // The gateway gets both, with their mids; `direct` is not on the wire.
    expect(ws.publishes.map((f) => [f.data, f.mid, 'direct' in f])).toEqual([['fast', 'me.1', false], ['plain', 'me.2', false]]);
  });

  it('⚠ a mesh member\'s direct copy is delivered at once (via: \'direct\'); the gateway\'s copy, with its replay id, goes to on(\'duplicate\')', async () => {
    const { client, ws } = await connected('me');
    gateway(ws);
    await client.subscribe('doc.1');
    const mesh = client.mesh('doc.1');
    const got = listen(client);
    const peer: MeshPeer = { key: 'k', connectionId: 'them', sender: 'alice', writer: true, direct: true };
    (mesh as unknown as { transport: { deliver(m: Frame, p: MeshPeer): void } }).transport.deliver({ topic: 'doc.1', data: 'x', mid: 'them.4', sender: 'alice' }, peer);
    ws.deliver({ topic: 'doc.1', data: 'x', mid: 'them.4', id: 'r-9', sender: 'alice' });
    await flush();
    expect(got.topic).toEqual([{ data: 'x', mid: 'them.4', via: 'direct', sender: 'alice' }]);
    expect(got.duplicate).toEqual([{ data: 'x', mid: 'them.4', id: 'r-9', via: 'server', sender: 'alice' }]);
  });
});

describe('the tab channel (tabs that do not share a connection)', () => {
  /** Two tabs of one page's origin, each with its own connection, on the same gateway. */
  async function tabs() {
    const a = await connected('conn-a', { tabChannel: true });
    gateway(a.ws, (f) => String(f.topic).startsWith('ro.'));
    const b = await connected('conn-b', { tabChannel: true });
    gateway(b.ws);
    return { a, b };
  }
  const crossed = () => sleep(30);

  it('⚠ a tab\'s publish reaches a sibling subscribed at once (via: \'tab\', no sender or id), once — after its connection\'s first publish on the topic was accepted', async () => {
    const { a, b } = await tabs();
    await b.client.subscribe('doc.1');
    const got = listen(b.client);
    // The first: no copy (it is not yet known the gateway takes this connection's publishes on the topic).
    await a.client.publish('doc.1', 'one');
    await crossed();
    expect(got.topic).toEqual([]);
    await a.client.publish('doc.1', 'two');
    await crossed();
    expect(got.topic).toEqual([{ data: 'two', mid: 'conn-a.2', via: 'tab' }]);
    // The gateway's copy: a duplicate, with the sender and replay id it vouches for.
    b.ws.deliver({ topic: 'doc.1', data: 'two', mid: 'conn-a.2', id: 'r2', sender: 'alice' });
    await flush();
    expect(got.topic).toHaveLength(1);
    expect(got.duplicate).toEqual([{ data: 'two', mid: 'conn-a.2', id: 'r2', via: 'server', sender: 'alice' }]);
  });

  it('⚠ nothing on a topic the sibling is not subscribed to, nor on one where the publish is refused', async () => {
    const { a, b } = await tabs();
    await b.client.subscribe('ro.1');
    const got = listen(b.client);
    await a.client.publish('doc.2', 'one');
    await a.client.publish('doc.2', 'two');
    for (const data of ['one', 'two']) await expect(a.client.publish('ro.1', data)).rejects.toMatchObject({ code: 'forbidden' });
    await crossed();
    expect(got.topic).toEqual([]);
  });

  it('createTabChannel: a copy reaches the other tabs on the name, never its own; malformed ones are ignored', async () => {
    const name = tabChannelName('http://proxy.test|/_|/test');
    const [one, two] = [createTabChannel(name)!, createTabChannel(name)!];
    const other = createTabChannel(tabChannelName('elsewhere'))!;
    const got: [string, unknown][] = [];
    one.on((c) => got.push(['one', c.message.data]));
    two.on((c) => got.push(['two', c.message.data]));
    other.on((c) => got.push(['other', c.message.data]));
    one.post('doc.1', { topic: 'doc.1', data: 'hi', mid: 'x.1' });
    const raw = new BroadcastChannel(name);
    for (const bad of [null, { v: 2, tab: 't', topic: 'doc.1', message: {} }, { v: 1, tab: 't', topic: 'doc.1', message: [1] }, 'text']) raw.postMessage(bad);
    await crossed();
    expect(got).toEqual([['two', 'hi']]);
    for (const c of [one, two, other]) c.close();
    raw.close();
    expect(createTabChannel(name, { BroadcastChannel: undefined as never })).toBeDefined();
  });

  it('off by default outside a page (no document); tabChannel: false keeps it off in one', async () => {
    const a = await connected('conn-a');
    gateway(a.ws);
    const b = await connected('conn-b', { tabChannel: true });
    gateway(b.ws);
    await b.client.subscribe('doc.1');
    const got = listen(b.client);
    await a.client.publish('doc.1', 'one');
    await a.client.publish('doc.1', 'two');
    await crossed();
    expect(got.topic).toEqual([]);
  });
});

describe('client.collab(topic) with no adapter: the embedded Yjs', () => {
  it('⚠ loads Yjs once, on demand; collab.doc and collab.Y once ready; nothing subscribed before', async () => {
    let loads = 0;
    let release!: () => void;
    const gate = new Promise<void>((r) => { release = r; });
    setYjsLoader(async () => { loads += 1; await gate; return Y; });
    const { client, ws } = await connected('me');
    gateway(ws);
    const collab = client.collab('doc.y');
    expect(collab.doc).toBeUndefined();
    await flush();
    expect(ws.all('subscribe')).toHaveLength(0);
    release();
    await collab.ready;
    expect(collab.doc).toBeInstanceOf(Y.Doc);
    expect(collab.Y).toBe(Y);
    await until(() => ws.all('subscribe').some((f) => f.topic === 'doc.y'), 'the subscribe');
    // A second one shares the loaded module, with its own document.
    const second = client.collab('doc.z', { batchMs: 5 });
    await second.ready;
    expect(second.Y).toBe(Y);
    expect(second.doc).not.toBe(collab.doc);
    expect(loads).toBe(1);
    // A local change is published, like an adapter's.
    ws.reply(ws.all('subscribe').find((f) => f.topic === 'doc.z')!, { action: 'subscribed', leader: null });
    await until(() => second.synced, 'synced');
    second.doc!.getText('t').insert(0, 'hi');
    await until(() => ws.publishes.some((f) => f.topic === 'doc.z'), 'the update');
    expect(await loadYjs()).toBe(Y);
  });

  it('a Yjs that cannot be loaded: ready and whenSynced reject, with an error event; a later collab tries again', async () => {
    let fail = true;
    setYjsLoader(async () => { if (fail) throw new Error('offline'); return Y; });
    const { client, ws } = await connected('me');
    gateway(ws);
    const collab = client.collab('doc.f');
    const errors: unknown[] = [];
    collab.on('error', (e) => errors.push(e));
    await expect(collab.ready).rejects.toThrow('offline');
    await expect(collab.whenSynced(100)).rejects.toThrow('offline');
    expect(errors).toHaveLength(1);
    expect(ws.all('subscribe')).toHaveLength(0);
    collab.close();
    fail = false;
    const again = client.collab('doc.f');
    await again.ready;
    expect(again.doc).toBeInstanceOf(Y.Doc);
  });

  it('with no loader (no gatecast/client, no served script) the error says what to pass', async () => {
    const { client } = await connected('me');
    const collab = client.collab('doc.n');
    await expect(collab.ready).rejects.toThrow(/yjsAdapter\(Y, doc\)/);
  });
});

describe('collab over copies: covers still count the gateway\'s copy', () => {
  it('⚠ an update applied from a direct copy is not applied again; the gateway\'s copy\'s replay id is named as covers', async () => {
    setYjsLoader(async () => Y);
    const { client, ws } = await connected('me');
    gateway(ws);
    ws.onSend = ((inner) => (f: Frame) => {
      inner?.(f);
      if (f.action === 'state') queueMicrotask(() => ws.reply(f, { action: 'state', ok: true }));
    })(ws.onSend);
    const collab = client.collab('doc.c', { coversLagMs: 0 });
    await collab.ready;
    await until(() => ws.all('subscribe').some((f) => f.topic === 'doc.c'), 'the subscribe');
    // (The gateway answered the subscribe: no leader, no state yet.)
    ws.deliver({ topic: 'doc.c', action: 'state', state: null, '$gatecast': true });
    await until(() => collab.synced, 'synced');
    // Another member's update: first its direct copy, then the gateway's with the replay id.
    const theirs = new Y.Doc();
    theirs.getText('t').insert(0, 'hello');
    const update = Y.encodeStateAsUpdate(theirs);
    const applied: number[] = [];
    collab.doc!.on('update', () => applied.push(1));
    const mesh = client.mesh('doc.c');
    const peer: MeshPeer = { key: 'k', connectionId: 'them', writer: true, direct: true };
    const payload = { topic: 'doc.c', contentType: COLLAB_CONTENT_TYPE, dataBase64: Buffer.from(update).toString('base64'), mid: 'them.1' };
    (mesh as unknown as { transport: { deliver(m: Frame, p: MeshPeer): void } }).transport.deliver(payload, peer);
    await flush();
    expect(collab.doc!.getText('t').toString()).toBe('hello');
    ws.deliver({ ...payload, id: 'r-7' });
    await flush();
    expect(applied).toHaveLength(1);
    // Taking the lead: a state at once, naming the replay id of the gateway's copy.
    ws.deliver({ topic: 'doc.c', action: 'leader', leader: { connectionId: 'me', term: 1, you: true }, '$gatecast': true });
    await until(() => ws.all('state').length === 1, 'a state');
    expect(ws.lastSent('state').covers).toBe('r-7');
  });

  it('⚠ collab publishes its updates with direct: true, and joins the topic\'s mesh once subscribed', async () => {
    setYjsLoader(async () => Y);
    const { client, ws } = await connected('me');
    gateway(ws);
    const collab = client.collab('doc.m', { batchMs: 1 });
    await collab.ready;
    await until(() => ws.all('subscribe').some((f) => f.topic === 'doc.m'), 'the subscribe');
    ws.reply(ws.all('subscribe').filter((f) => f.topic === 'doc.m').at(-1)!, { action: 'subscribed', leader: null });
    await until(() => ws.all('signal').some((f) => f.topic === 'doc.m' && (f.data as Frame).type === 'hello'), 'the mesh hello');
    const mesh = (client as unknown as { _meshes: Map<string, PeerMesh> })._meshes.get('doc.m')!;
    await until(() => mesh.state === 'joined', 'joined');
    const direct = vi.spyOn(mesh, 'publish');
    collab.doc!.getText('t').insert(0, 'x');
    await until(() => direct.mock.calls.length === 1, 'the direct copy');
    expect(direct.mock.calls[0][0]).toMatchObject({ topic: 'doc.m', mid: ws.publishes.at(-1)!.mid });
    collab.close();
    await flush();
    expect(mesh.state).not.toBe('joined');
  });
});
