/**
 * The browser client's topic leadership (`client.leadership(topic)`,
 * docs/LEADERSHIP.md "In the browser") and its `byRef` resolution
 * (docs/BY-REFERENCE.md, "The client"), against a mock socket: the client's
 * own source with `WebSocket`, `EventSource` and `fetch` replaced.
 * `client-leadership-live.test.ts` runs the same against a real gateway.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { MessageClient, coversTracker, isPubSubError, toBase64, fromBase64 } from '../src/browser/client';
import { TopicLeadership } from '../src/browser/leadership';
import type { TopicLeader, TopicState } from '../src/browser/leadership';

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
  constructor(readonly url: string, readonly protocols?: string[]) {
    FakeWebSocket.last = this;
    queueMicrotask(() => { this.readyState = 1; this.onopen?.(); });
  }
  send(data: string) { this.sent.push(JSON.parse(data) as Frame); }
  close() { this.readyState = 3; this.onclose?.(); }
  deliver(frame: Frame) { this.onmessage?.({ data: JSON.stringify(frame) }); }
  /** The last frame the client sent with `action`. */
  lastSent(action: string): Frame { return this.sent.filter((f) => f.action === action).at(-1)!; }
  reply(to: Frame, frame: Frame) { this.deliver({ topic: to.topic, _ref: to._ref, ...frame }); }
}

class FakeEventSource {
  static CLOSED = 2;
  static last: FakeEventSource | undefined;
  readyState = 0;
  onopen: (() => void) | null = null;
  onmessage: ((e: { data: string }) => void) | null = null;
  onerror: (() => void) | null = null;
  constructor(readonly url: string) { FakeEventSource.last = this; }
  close() { this.readyState = FakeEventSource.CLOSED; }
  deliver(frame: Frame) { this.onmessage?.({ data: JSON.stringify(frame) }); }
}

interface FetchCall { url: string; init: RequestInit; answer: (status: number, body?: string | Uint8Array) => void }
let fetches: FetchCall[] = [];

beforeEach(() => {
  fetches = [];
  vi.stubGlobal('WebSocket', FakeWebSocket);
  vi.stubGlobal('EventSource', FakeEventSource);
  vi.stubGlobal('location', { origin: 'http://proxy.test', href: 'http://proxy.test/' });
  vi.stubGlobal('fetch', (url: string, init: RequestInit) => new Promise<Response>((resolve) => {
    fetches.push({ url, init, answer: (status, body) => resolve(new Response(body ?? null, { status })) });
  }));
});
afterEach(() => { vi.unstubAllGlobals(); });

const tick = () => new Promise((r) => setTimeout(r, 0));
const flush = async () => { for (let i = 0; i < 5; i++) await tick(); };

async function connected(options: ConstructorParameters<typeof MessageClient>[0] = {}): Promise<{ client: MessageClient; ws: FakeWebSocket }> {
  const client = new MessageClient({ baseUrl: 'http://proxy.test', reconnect: false, ...options });
  client.connect();
  await flush();
  const ws = FakeWebSocket.last!;
  ws.deliver({ connectionId: 'me', callbackUrl: 'http://proxy.test/_/callback/me', messageUrl: 'http://proxy.test/_/message/me' });
  return { client, ws };
}

/** Subscribe to `topic`, the gateway naming `leader` (and sending `before` first, as it sends a joiner's state). */
async function subscribed(client: MessageClient, ws: FakeWebSocket, topic: string, leader: TopicLeader | null, before: Frame[] = []): Promise<void> {
  const sub = client.subscribe(topic);
  await tick();
  for (const f of before) ws.deliver(f);
  ws.reply(ws.lastSent('subscribe'), { action: 'subscribed', leader });
  await sub;
}

const me = (term: number): TopicLeader => ({ connectionId: 'me', term, you: true });
const other = (term: number): TopicLeader => ({ connectionId: 'c-other', principal: 'user-2', term, you: false });

describe('client.leadership(topic)', () => {
  it('⚠ the leader and state frames reach the leadership, never the topic listeners', async () => {
    const { client, ws } = await connected();
    const topics: string[] = [];
    const messages: unknown[] = [];
    client.on('topic', (m) => topics.push(m.topic));
    client.onMessage((d) => messages.push(d));
    const lead = client.leadership('doc.1');
    // Each call is a handle of its own.
    expect(client.leadership('doc.1')).not.toBe(lead);
    const changes: (TopicLeader | null)[] = [];
    const states: (TopicState | null)[] = [];
    let wanted = 0;
    lead.on('change', (l) => changes.push(l));
    lead.on('state', (s) => states.push(s));
    lead.on('stateWanted', () => { wanted++; });

    await subscribed(client, ws, 'doc.1', me(1), [{ topic: 'doc.1', action: 'state', state: { dataBase64: 'AQID', covers: 'r-1', term: 1 }, '$gatecast': true }]);
    expect(lead.leader).toEqual(me(1));
    expect(lead.isLeader).toBe(true);
    expect(states).toEqual([{ data: new Uint8Array([1, 2, 3]), covers: 'r-1', term: 1 }]);

    ws.deliver({ topic: 'doc.1', action: 'leader', leader: other(2), '$gatecast': true });
    ws.deliver({ topic: 'doc.1', action: 'state', state: null, '$gatecast': true });
    ws.deliver({ topic: 'doc.1', action: 'stateWanted', stateWanted: true, '$gatecast': true });
    expect(changes).toEqual([me(1), other(2)]);
    expect(lead.isLeader).toBe(false);
    expect(states.at(-1)).toBeNull();
    expect(wanted).toBe(1);
    expect(topics).toEqual([]);
    expect(messages).toEqual([]);

    // On a topic without state, `action: 'state'` is an ordinary publish: it carries `dataBase64`.
    ws.deliver({ topic: 'chat.1', action: 'state', dataBase64: 'AQ==' });
    expect(topics).toEqual(['chat.1']);
  });

  it('an app without leadership sees no change: its topic messages arrive as before', async () => {
    const { client, ws } = await connected();
    const got: unknown[] = [];
    client.on('topic', (m) => got.push(m.data));
    await subscribed(client, ws, 'room.1', null);
    ws.deliver({ topic: 'room.1', data: { n: 1 } });
    // A reader is told the leader all the same; it is not a message.
    ws.deliver({ topic: 'room.1', action: 'leader', leader: other(1), '$gatecast': true });
    ws.deliver({ topic: 'room.1', data: { n: 2 } });
    expect(got).toEqual([{ n: 1 }, { n: 2 }]);
  });

  it('a leadership opened later starts from what the connection was told; the last state is given to a late handler', async () => {
    const { client, ws } = await connected();
    await subscribed(client, ws, 'doc.2', other(4), [{ topic: 'doc.2', action: 'state', state: { dataBase64: 'BAU=', covers: 'r-9', term: 4 }, '$gatecast': true }]);
    const lead = client.leadership('doc.2');
    expect(lead.leader).toEqual(other(4));
    const states: (TopicState | null)[] = [];
    lead.on('state', (s) => states.push(s));
    await tick();
    expect(states).toEqual([{ data: new Uint8Array([4, 5]), covers: 'r-9', term: 4 }]);
  });

  it('⚠ setState over the socket: base64 under the current term; ok resolves, the refusals reject with their code', async () => {
    const { client, ws } = await connected();
    const lead = client.leadership('doc.3');
    await subscribed(client, ws, 'doc.3', me(7));

    const ok = lead.setState(new Uint8Array([1, 2, 3]), 'r-5');
    await flush();
    const frame = ws.lastSent('state');
    expect(frame).toMatchObject({ topic: 'doc.3', action: 'state', dataBase64: 'AQID', covers: 'r-5', term: 7 });
    ws.reply(frame, { action: 'state', ok: true });
    await expect(ok).resolves.toBeUndefined();

    const tooLarge = lead.setState(new Uint8Array(4), 'r-6');
    await flush();
    ws.reply(ws.lastSent('state'), { action: 'error', error: 'too_large' });
    await expect(tooLarge).rejects.toMatchObject({ message: 'too_large', code: 'too_large' });

    const lost = lead.setState(new Uint8Array(1), 'r-7');
    await flush();
    ws.reply(ws.lastSent('state'), { action: 'error', error: 'not_leader', leader: other(8) });
    await expect(lost).rejects.toMatchObject({ code: 'not_leader', leader: other(8) });

    // Refused without asking: not bytes, or this connection was told it does not lead.
    await expect(lead.setState('text' as never, 'r')).rejects.toMatchObject({ code: 'invalid' });
    ws.deliver({ topic: 'doc.3', action: 'leader', leader: other(8), '$gatecast': true });
    const sent = ws.sent.length;
    await expect(lead.setState(new Uint8Array(1), 'r-8')).rejects.toMatchObject({ code: 'not_leader', leader: other(8) });
    expect(ws.sent.length).toBe(sent);
  });

  it('⚠ a state larger than the socket limit is POSTed as bytes, credentials as for message POSTs; 409/413/400 map to the codes', async () => {
    const { client, ws } = await connected({ token: 'tok', withCredentials: true, headers: { 'x-app': 'a' } });
    const lead = client.leadership('doc.4', { socketMaxBytes: 64 });
    await subscribed(client, ws, 'doc.4', me(3));
    const data = new Uint8Array(100).fill(9);

    const ok = lead.setState(data, 'r-1');
    await flush();
    expect(ws.sent.some((f) => f.action === 'state')).toBe(false);
    const post = fetches.at(-1)!;
    expect(post.url).toBe('http://proxy.test/_/message/me');
    expect(post.init).toMatchObject({ method: 'POST', credentials: 'include', body: data });
    expect(post.init.headers).toEqual({
      'x-app': 'a', 'Content-Type': 'application/octet-stream', 'Gatecast-Topic': 'doc.4', 'Gatecast-Covers': 'r-1', 'Gatecast-Term': '3', Authorization: 'Bearer tok',
    });
    post.answer(200, JSON.stringify({ topic: 'doc.4', action: 'state', ok: true }));
    await expect(ok).resolves.toBeUndefined();

    for (const [status, body, code] of [
      [409, { topic: 'doc.4', action: 'error', error: 'not_leader', leader: other(4) }, 'not_leader'],
      [413, { topic: 'doc.4', action: 'error', error: 'too_large' }, 'too_large'],
      [400, { topic: 'doc.4', action: 'error', error: 'invalid' }, 'invalid'],
    ] as const) {
      const refused = lead.setState(data, 'r-2');
      await flush();
      fetches.at(-1)!.answer(status, JSON.stringify(body));
      await expect(refused).rejects.toMatchObject({ code, ...(code === 'not_leader' ? { leader: other(4) } : {}) });
    }
  });

  it('a disconnect ends the leadership (it is the connection\'s); close() stops the events', async () => {
    const { client, ws } = await connected();
    const lead = client.leadership('doc.5');
    const changes: (TopicLeader | null)[] = [];
    lead.on('change', (l) => changes.push(l));
    await subscribed(client, ws, 'doc.5', me(1));
    ws.close();
    expect(changes).toEqual([me(1), null]);
    expect(lead.isLeader).toBe(false);

    lead.close();
    expect(lead.closed).toBe(true);
    await expect(lead.setState(new Uint8Array(1), 'r')).rejects.toThrow('closed');
    expect(client.leadership('doc.5')).not.toBe(lead);
  });
});

describe('byRef frames, resolved in order', () => {
  const byRef = (n: number, bytes = 1000) => ({ byRef: { url: `http://proxy.test/_/message/me?ref=ref${n}`, bytes, contentType: 'application/json' }, '$gatecast': true });

  it('⚠ over WebSocket: each is fetched and handled in its place; the frames behind it wait', async () => {
    const { client, ws } = await connected({ token: 'tok', withCredentials: true, headers: { 'Content-Type': 'text/plain', 'x-app': 'a' } });
    const got: string[] = [];
    client.on('topic', (m) => got.push(String((m.data as { n: string }).n)));
    ws.deliver(byRef(1));
    ws.deliver({ topic: 'room', data: { n: 'b' } });
    ws.deliver(byRef(2));
    ws.deliver({ topic: 'room', data: { n: 'd' } });
    await flush();
    expect(fetches.map((f) => f.url)).toEqual([byRef(1).byRef.url, byRef(2).byRef.url]);
    expect(fetches[0].init).toMatchObject({ method: 'GET', credentials: 'include', headers: { 'x-app': 'a', Authorization: 'Bearer tok' } });
    expect((fetches[0].init.headers as Record<string, string>)['Content-Type']).toBeUndefined();

    fetches[1].answer(200, JSON.stringify({ topic: 'room', data: { n: 'c' } }));
    await flush();
    expect(got).toEqual([]);
    fetches[0].answer(200, JSON.stringify({ topic: 'room', data: { n: 'a' } }));
    await flush();
    expect(got).toEqual(['a', 'b', 'c', 'd']);

    // With nothing held, a frame is handled at once.
    ws.deliver({ topic: 'room', data: { n: 'e' } });
    expect(got.at(-1)).toBe('e');
  });

  it('⚠ a failed fetch fires error naming the dropped message, and releases the frames behind it', async () => {
    const { client, ws } = await connected();
    const got: string[] = [];
    const errors: (Error & { byRef?: unknown; status?: number })[] = [];
    client.on('topic', (m) => got.push(String((m.data as { n: string }).n)));
    client.on('error', (e) => errors.push(e as Error));
    ws.deliver(byRef(3, 2048));
    ws.deliver({ topic: 'room', data: { n: 'after' } });
    await flush();
    fetches[0].answer(404, JSON.stringify({ error: 'Not found' }));
    await flush();
    expect(got).toEqual(['after']);
    expect(errors).toHaveLength(1);
    expect(errors[0].message).toContain('2048-byte');
    expect(errors[0]).toMatchObject({ status: 404, byRef: byRef(3, 2048).byRef });
  });

  it('a reply sent by reference settles its call; a leadership frame by reference reaches the leadership', async () => {
    const { client, ws } = await connected();
    const lead = client.leadership('doc.6');
    const sub = client.subscribe('doc.6');
    await tick();
    const frame = ws.lastSent('subscribe');
    ws.deliver(byRef(4));
    ws.deliver(byRef(5));
    await flush();
    fetches[0].answer(200, JSON.stringify({ topic: 'doc.6', action: 'state', state: { dataBase64: 'AQ==', covers: 'r', term: 1 }, '$gatecast': true }));
    fetches[1].answer(200, JSON.stringify({ topic: 'doc.6', action: 'subscribed', _ref: frame._ref, leader: me(1) }));
    await sub;
    expect(lead.isLeader).toBe(true);
    const states: (TopicState | null)[] = [];
    lead.on('state', (s) => states.push(s));
    await tick();
    expect(states).toEqual([{ data: new Uint8Array([1]), covers: 'r', term: 1 }]);
  });

  it('closing drops the frames held behind a fetch (the gateway dropped its kept frames too)', async () => {
    const { client, ws } = await connected();
    const got: string[] = [];
    client.on('topic', (m) => got.push(String((m.data as { n: string }).n)));
    ws.deliver(byRef(6));
    ws.deliver({ topic: 'room', data: { n: 'held' } });
    await flush();
    ws.close();
    fetches[0].answer(200, JSON.stringify({ topic: 'room', data: { n: 'late' } }));
    await flush();
    expect(got).toEqual([]);
  });

  it('⚠ over SSE the same', async () => {
    const client = new MessageClient({ baseUrl: 'http://proxy.test', transport: 'sse', reconnect: false });
    client.connect();
    await flush();
    const es = FakeEventSource.last!;
    es.deliver({ connectionId: 'me', messageUrl: 'http://proxy.test/_/message/me' });
    const got: string[] = [];
    const errors: unknown[] = [];
    client.on('topic', (m) => got.push(String((m.data as { n: string }).n)));
    client.on('error', (e) => errors.push(e));
    es.deliver(byRef(7));
    es.deliver(byRef(8));
    es.deliver({ topic: 'room', data: { n: 'c' } });
    await flush();
    fetches[1].answer(410);
    fetches[0].answer(200, JSON.stringify({ topic: 'room', data: { n: 'a' } }));
    await flush();
    expect(got).toEqual(['a', 'c']);
    expect(errors).toMatchObject([{ status: 410, byRef: byRef(8).byRef }]);
  });
});

describe('a dropped byRef frame names its topic, and the client joins that topic again', () => {
  const byRefOn = (topic: string, n: number) => ({ byRef: { url: `http://proxy.test/_/message/me?ref=t${n}`, bytes: 5000, contentType: 'application/json', topic }, '$gatecast': true });

  it('⚠ a topic without state resumes from before the hole: the error names the topic, and the subscribe asks from the last id before it', async () => {
    const { client, ws } = await connected();
    const got: string[] = [];
    const errors: (Error & { topic?: string })[] = [];
    client.on('topic', (m) => got.push(String((m.data as { n: string }).n)));
    client.on('error', (e) => errors.push(e as Error));
    await subscribed(client, ws, 'room.9', null);
    ws.deliver({ topic: 'room.9', id: 'r-1', data: { n: 'a' } });
    ws.deliver(byRefOn('room.9', 1));
    ws.deliver({ topic: 'room.9', id: 'r-3', data: { n: 'c' } });
    await flush();
    const before = ws.sent.filter((f) => f.action === 'subscribe').length;
    fetches[0].answer(403);
    await flush();
    expect(got).toEqual(['a', 'c']);
    expect(errors).toHaveLength(1);
    expect(errors[0].topic).toBe('room.9');
    expect(errors[0].message).toContain('on room.9');
    const rejoin = ws.sent.filter((f) => f.action === 'subscribe');
    expect(rejoin).toHaveLength(before + 1);
    // From r-1, the last id before the hole, not r-3 (delivered behind it): the replay re-sends the dropped message.
    expect(rejoin.at(-1)).toMatchObject({ topic: 'room.9', since: 'r-1' });
    ws.reply(rejoin.at(-1)!, { action: 'subscribed', leader: null });
    // The replay: the dropped message, and r-3 again (seen once).
    ws.deliver({ topic: 'room.9', id: 'r-2', data: { n: 'b' } });
    ws.deliver({ topic: 'room.9', id: 'r-3', data: { n: 'c' } });
    expect(got).toEqual(['a', 'c', 'b']);
    // Released: later messages move the position on.
    ws.deliver({ topic: 'room.9', id: 'r-4', data: { n: 'd' } });
    ws.close();
  });

  it('⚠ a topic with state joins afresh: no since, the state and the replay after it', async () => {
    const { client, ws } = await connected();
    const lead = client.leadership('doc.9');
    await subscribed(client, ws, 'doc.9', other(1), [{ topic: 'doc.9', action: 'state', state: { dataBase64: 'AQ==', covers: 'r-1', term: 1 }, '$gatecast': true }]);
    ws.deliver({ topic: 'doc.9', id: 'r-2', data: { n: 'x' } });
    ws.deliver(byRefOn('doc.9', 2));
    await flush();
    fetches[0].answer(500);
    await flush();
    const rejoin = ws.sent.filter((f) => f.action === 'subscribe').at(-1)!;
    expect(rejoin.topic).toBe('doc.9');
    expect(rejoin.since).toBeUndefined();
    // The kept state was the earlier join's: a handler added now waits for the new one.
    const states: (TopicState | null)[] = [];
    lead.on('state', (s) => states.push(s));
    await tick();
    expect(states).toEqual([]);
  });

  it('a frame on a topic this client does not subscribe to (or without a topic, an older gateway) is only reported', async () => {
    const { client, ws } = await connected();
    const errors: unknown[] = [];
    client.on('error', (e) => errors.push(e));
    await subscribed(client, ws, 'room.10', null);
    const before = ws.sent.length;
    ws.deliver(byRefOn('room.other', 3));
    ws.deliver({ byRef: { url: 'http://proxy.test/_/message/me?ref=x', bytes: 5000, contentType: 'application/json' }, '$gatecast': true });
    await flush();
    fetches[0].answer(404);
    fetches[1].answer(404);
    await flush();
    expect(errors).toHaveLength(2);
    expect(ws.sent.length).toBe(before);
  });

  it('with no id received yet: a topic without leadership has nowhere to resume from (gap, no subscribe); one with leadership joins afresh', async () => {
    const { client, ws } = await connected();
    const gaps: string[] = [];
    client.on('gap', (t: string) => gaps.push(t));
    // A topic without leadership: the reply names no leader.
    const sub = client.subscribe('room.18');
    await tick();
    ws.reply(ws.lastSent('subscribe'), { action: 'subscribed' });
    await sub;
    const before = ws.sent.length;
    ws.deliver(byRefOn('room.18', 6));
    await flush();
    fetches[0].answer(404);
    await flush();
    expect(gaps).toEqual(['room.18']);
    expect(ws.sent.length).toBe(before);
    // A topic with leadership (the reply named its leader) and no state yet joins afresh: a joiner is sent the next state.
    await subscribed(client, ws, 'doc.18', other(1));
    ws.deliver(byRefOn('doc.18', 7));
    await flush();
    fetches[1].answer(404);
    await flush();
    expect(gaps).toEqual(['room.18']);
    expect(ws.lastSent('subscribe')).toMatchObject({ topic: 'doc.18' });
    expect(ws.lastSent('subscribe').since).toBeUndefined();
    expect(ws.sent.length).toBe(before + 2);
  });

  it('a topic whose message fails again within the window is not joined again (the hole is left: error, then gap if any)', async () => {
    const { client, ws } = await connected();
    await subscribed(client, ws, 'room.11', null);
    ws.deliver({ topic: 'room.11', id: 'r-1', data: {} });
    ws.deliver(byRefOn('room.11', 4));
    await flush();
    fetches[0].answer(404);
    await flush();
    const after1 = ws.sent.filter((f) => f.action === 'subscribe').length;
    ws.deliver(byRefOn('room.11', 5));
    await flush();
    fetches[1].answer(404);
    await flush();
    expect(ws.sent.filter((f) => f.action === 'subscribe').length).toBe(after1);
  });
});

describe('unsubscribe forgets the topic; subscribe({ fresh }) too', () => {
  it('⚠ subscribing again after an unsubscribe asks for no since, replays nothing as a repeat, and keeps no earlier state', async () => {
    const { client, ws } = await connected();
    const got: string[] = [];
    client.on('topic', (m) => got.push(String(m.id)));
    await subscribed(client, ws, 'doc.10', other(1), [{ topic: 'doc.10', action: 'state', state: { dataBase64: 'AQ==', covers: 'r-0', term: 1 }, '$gatecast': true }]);
    ws.deliver({ topic: 'doc.10', id: 'r-1', data: {} });
    const unsub = client.unsubscribe('doc.10');
    await tick();
    ws.reply(ws.lastSent('unsubscribe'), { action: 'unsubscribed' });
    await unsub;
    // A leadership opened now starts from nothing kept.
    const lead = client.leadership('doc.10');
    const states: (TopicState | null)[] = [];
    lead.on('state', (s) => states.push(s));
    await tick();
    expect(states).toEqual([]);
    expect(lead.leader).toBeNull();

    const sub = client.subscribe('doc.10');
    await tick();
    expect(ws.lastSent('subscribe').since).toBeUndefined();
    ws.deliver({ topic: 'doc.10', action: 'state', state: { dataBase64: 'Ag==', covers: 'r-0', term: 1 }, '$gatecast': true });
    ws.deliver({ topic: 'doc.10', id: 'r-1', data: {} });
    ws.reply(ws.lastSent('subscribe'), { action: 'subscribed', leader: other(1) });
    await sub;
    expect(got).toEqual(['r-1', 'r-1']);
    expect(states).toEqual([{ data: new Uint8Array([2]), covers: 'r-0', term: 1 }]);
  });

  it('⚠ a message on its way when the topic was left is neither delivered nor counted: subscribing again is a fresh join', async () => {
    const { client, ws } = await connected();
    const got: string[] = [];
    client.on('topic', (m) => got.push(String(m.id)));
    await subscribed(client, ws, 'doc.14', null);
    ws.deliver({ topic: 'doc.14', id: 'r-1', data: {} });
    const unsub = client.unsubscribe('doc.14');
    await tick();
    // Sent before the gateway had the unsubscribe.
    ws.deliver({ topic: 'doc.14', id: 'r-2', data: {} });
    ws.reply(ws.lastSent('unsubscribe'), { action: 'unsubscribed' });
    await unsub;
    ws.deliver({ topic: 'doc.14', id: 'r-3', data: {} });
    expect(got).toEqual(['r-1']);
    const sub = client.subscribe('doc.14');
    await tick();
    expect(ws.lastSent('subscribe').since).toBeUndefined();
    ws.reply(ws.lastSent('subscribe'), { action: 'subscribed' });
    await sub;
    // A topic never subscribed here (a backend's push) is delivered as always.
    ws.deliver({ topic: 'pushed.1', data: {} });
    expect(got).toEqual(['r-1', 'undefined']);
  });

  it('⚠ each message once, per topic: leaving a topic forgets its ids (its replay is delivered again), not another topic\'s of the same sender', async () => {
    const { client, ws } = await connected();
    const got: string[] = [];
    const dup: string[] = [];
    client.on('topic', (m) => got.push(`${m.topic}:${m.mid}`));
    client.on('duplicate', (m) => dup.push(`${m.topic}:${m.mid}`));
    await subscribed(client, ws, 'doc.15', null);
    await subscribed(client, ws, 'doc.16', null);
    // One sender, its sequence across both topics.
    ws.deliver({ topic: 'doc.15', id: 'r-1', mid: 'peer.1', data: {} });
    ws.deliver({ topic: 'doc.16', id: 's-1', mid: 'peer.2', data: {} });
    const unsub = client.unsubscribe('doc.15');
    await tick();
    ws.reply(ws.lastSent('unsubscribe'), { action: 'unsubscribed' });
    await unsub;
    const sub = client.subscribe('doc.15');
    await tick();
    // The join's replay: delivered again, not a duplicate.
    ws.deliver({ topic: 'doc.15', id: 'r-1', mid: 'peer.1', data: {} });
    ws.reply(ws.lastSent('subscribe'), { action: 'subscribed' });
    await sub;
    // A copy of doc.16's message (another id: the gateway's copy after a peer's, say): still a duplicate.
    ws.deliver({ topic: 'doc.16', id: 's-2', mid: 'peer.2', data: {} });
    expect(got).toEqual(['doc.15:peer.1', 'doc.16:peer.2', 'doc.15:peer.1']);
    expect(dup).toEqual(['doc.16:peer.2']);
  });

  it('a peer\'s direct copy, as a tab\'s, is delivered only on a topic subscribed', async () => {
    const { client, ws } = await connected();
    const got: string[] = [];
    client.on('topic', (m) => got.push(`${m.topic}:${m.via}`));
    const direct = (topic: string, mid: string) => (client as unknown as { _directCopy(m: Record<string, unknown>, from: unknown): void })._directCopy({ topic, mid, data: 1 }, {});
    direct('doc.17', 'peer.1');
    await subscribed(client, ws, 'doc.17', null);
    direct('doc.17', 'peer.2');
    const unsub = client.unsubscribe('doc.17');
    direct('doc.17', 'peer.3');
    await tick();
    ws.reply(ws.lastSent('unsubscribe'), { action: 'unsubscribed' });
    await unsub;
    expect(got).toEqual(['doc.17:direct']);
  });

  it('⚠ a transport reconnect still resumes exactly (since the last id)', async () => {
    const { client, ws } = await connected();
    await subscribed(client, ws, 'room.12', null);
    ws.deliver({ topic: 'room.12', id: 'r-5', data: {} });
    client.disconnect();
    client.connect();
    await flush();
    const ws2 = FakeWebSocket.last!;
    expect(ws2).not.toBe(ws);
    ws2.deliver({ connectionId: 'me2', messageUrl: 'http://proxy.test/_/message/me2' });
    const sub = client.subscribe('room.12');
    await tick();
    expect(ws2.lastSent('subscribe')).toMatchObject({ topic: 'room.12', since: 'r-5' });
    ws2.reply(ws2.lastSent('subscribe'), { action: 'subscribed' });
    await sub;
    client.disconnect();
  });

  it('subscribe(topic, { fresh: true }) while subscribed: no since, and the window is forgotten', async () => {
    const { client, ws } = await connected();
    const got: string[] = [];
    client.on('topic', (m) => got.push(String(m.id)));
    await subscribed(client, ws, 'room.13', null);
    ws.deliver({ topic: 'room.13', id: 'r-1', data: {} });
    const sub = client.subscribe('room.13', { fresh: true });
    await tick();
    expect(ws.lastSent('subscribe').since).toBeUndefined();
    ws.deliver({ topic: 'room.13', id: 'r-1', data: {} });
    ws.reply(ws.lastSent('subscribe'), { action: 'subscribed', leader: null });
    await sub;
    expect(got).toEqual(['r-1', 'r-1']);
  });
});

describe('leadership(): a handle per call', () => {
  it('⚠ closing one handle removes only its handlers; the others keep theirs', async () => {
    const { client, ws } = await connected();
    const a = client.leadership('doc.11');
    const b = client.leadership('doc.11');
    const seen: string[] = [];
    a.on('change', () => seen.push('a'));
    b.on('change', () => seen.push('b'));
    a.on('stateWanted', () => seen.push('a-wanted'));
    b.on('stateWanted', () => seen.push('b-wanted'));
    await subscribed(client, ws, 'doc.11', me(1));
    expect(seen).toEqual(['a', 'b']);
    a.close();
    ws.deliver({ topic: 'doc.11', action: 'stateWanted', stateWanted: true, '$gatecast': true });
    ws.deliver({ topic: 'doc.11', action: 'leader', leader: other(2), '$gatecast': true });
    expect(seen).toEqual(['a', 'b', 'b-wanted', 'b']);
    expect(b.leader).toEqual(other(2));
    // A handle opened after starts from what the connection was told.
    const c = client.leadership('doc.11');
    expect(c.leader).toEqual(other(2));
    b.close();
    c.close();
  });

  it('⚠ change fires only when the leader changed: a reply naming the same leader fires nothing; null and back fire', async () => {
    const { client, ws } = await connected();
    const lead = client.leadership('doc.12');
    const changes: (TopicLeader | null)[] = [];
    lead.on('change', (l) => changes.push(l));
    await subscribed(client, ws, 'doc.12', other(1));
    await subscribed(client, ws, 'doc.12', other(1));
    ws.deliver({ topic: 'doc.12', action: 'leader', leader: other(1), '$gatecast': true });
    expect(changes).toEqual([other(1)]);
    ws.deliver({ topic: 'doc.12', action: 'leader', leader: null, '$gatecast': true });
    ws.deliver({ topic: 'doc.12', action: 'leader', leader: other(1), '$gatecast': true });
    ws.deliver({ topic: 'doc.12', action: 'leader', leader: other(2), '$gatecast': true });
    ws.deliver({ topic: 'doc.12', action: 'leader', leader: { ...other(2), you: true }, '$gatecast': true });
    expect(changes).toEqual([other(1), null, other(1), other(2), { ...other(2), you: true }]);
  });
});

describe('pub-sub errors carry a stable code', () => {
  /** The last frame the client sent on `topic`. */
  const sentOn = (ws: FakeWebSocket, topic: string) => ws.sent.filter((f) => f.topic === topic).at(-1)!;

  it('⚠ over the socket: the reason as before, its code snake-cased; retryAfterMs kept', async () => {
    const { client, ws } = await connected();
    const pub = client.publish('room.14', { n: 1 });
    await tick();
    ws.reply(sentOn(ws, 'room.14'), { action: 'error', error: 'Forbidden' });
    await expect(pub).rejects.toMatchObject({ message: 'Forbidden', code: 'forbidden' });
    const sub = client.subscribe('room.15');
    await tick();
    ws.reply(ws.lastSent('subscribe'), { action: 'error', error: 'TooManySubscriptions' });
    await expect(sub).rejects.toMatchObject({ code: 'too_many_subscriptions' });
    const pub2 = client.publish('room.14', { n: 2 });
    await tick();
    ws.reply(sentOn(ws, 'room.14'), { action: 'error', error: 'Connection not found' });
    await expect(pub2).rejects.toMatchObject({ code: 'connection_not_found' });
    const pub3 = client.publish('room.14', { n: 3 });
    await tick();
    ws.reply(sentOn(ws, 'room.14'), { action: 'error', error: 'RateLimited', retryAfterMs: 750 });
    await expect(pub3).rejects.toMatchObject({ message: 'RateLimited', code: 'rate_limited', retryAfterMs: 750 });
  });

  it('⚠ over POST (SSE): an HTTP failure rejects the call with its status and a code for it', async () => {
    const client = new MessageClient({ baseUrl: 'http://proxy.test', transport: 'sse', reconnect: false });
    client.connect();
    await flush();
    FakeEventSource.last!.deliver({ connectionId: 'me', messageUrl: 'http://proxy.test/_/message/me' });
    for (const [status, code] of [[403, 'forbidden'], [413, 'too_large'], [429, 'rate_limited'], [418, 'http_error']] as const) {
      const pub = client.publish('room.16', { n: status });
      await flush();
      fetches.at(-1)!.answer(status);
      await expect(pub).rejects.toMatchObject({ code, status });
    }
    client.disconnect();
  });

  it('a call on a closed connection rejects with code not_connected; a pending one with disconnected', async () => {
    const { client, ws } = await connected();
    void ws;
    const pub = client.publish('room.17', {});
    await tick();
    client.disconnect();
    await expect(pub).rejects.toMatchObject({ code: 'disconnected' });
    const client2 = new MessageClient({ baseUrl: 'http://proxy.test', transport: 'sse', reconnect: false });
    await expect(client2.publish('room.17', {})).rejects.toMatchObject({ code: 'not_connected' });
  });
});

describe('whileLeader and whenLeader', () => {
  it('⚠ start runs while this connection leads: stopped when it loses, started again when it leads again, stopped on close; the unsubscribe stops it', async () => {
    const { client, ws } = await connected();
    const lead = client.leadership('doc.20');
    const log: string[] = [];
    let n = 0;
    const off = lead.whileLeader(() => { const k = ++n; log.push(`start ${k}`); return () => { log.push(`stop ${k}`); }; });
    const whenLeader = lead.whenLeader();
    await subscribed(client, ws, 'doc.20', other(1));
    expect(log).toEqual([]);
    ws.deliver({ topic: 'doc.20', action: 'leader', leader: me(2), '$gatecast': true });
    await whenLeader;
    await flush();
    expect(log).toEqual(['start 1']);
    // A new term, still this connection: it keeps running.
    ws.deliver({ topic: 'doc.20', action: 'leader', leader: me(3), '$gatecast': true });
    ws.deliver({ topic: 'doc.20', action: 'leader', leader: other(4), '$gatecast': true });
    await flush();
    expect(log).toEqual(['start 1', 'stop 1']);
    ws.deliver({ topic: 'doc.20', action: 'leader', leader: me(5), '$gatecast': true });
    await flush();
    expect(log).toEqual(['start 1', 'stop 1', 'start 2']);
    off();
    await flush();
    expect(log).toEqual(['start 1', 'stop 1', 'start 2', 'stop 2']);
    // Another, added while leading: at once; close stops it.
    lead.whileLeader(async () => { log.push('start 3'); return async () => { log.push('stop 3'); }; });
    await flush();
    lead.close();
    await flush();
    expect(log.slice(4)).toEqual(['start 3', 'stop 3']);
    await expect(lead.whenLeader()).rejects.toThrow('closed');
  });

  it('a disconnect stops it; whenLeader rejects when the handle closes first', async () => {
    const { client, ws } = await connected();
    const lead = client.leadership('doc.21');
    const log: string[] = [];
    lead.whileLeader(() => { log.push('start'); return () => { log.push('stop'); }; });
    await subscribed(client, ws, 'doc.21', me(1));
    expect(log).toEqual(['start']);
    ws.close();
    await flush();
    expect(log).toEqual(['start', 'stop']);
    const lead2 = client.leadership('doc.21');
    const waiting = lead2.whenLeader();
    lead2.close();
    await expect(waiting).rejects.toThrow('closed');
  });

  it('on a shared connection the work runs in one tab: the one the hub names, the next when it stops asking', async () => {
    let answer: ((a: boolean) => void) | undefined;
    let released = 0;
    const port = {
      setState: () => Promise.resolve(),
      release: () => {},
      answer: (_t: string, on: (a: boolean) => void) => { answer = on; return () => { released++; }; },
    };
    const lead = new TopicLeadership('doc.22', port, { leader: me(1) });
    const log: string[] = [];
    const off = lead.whileLeader(() => { log.push('start'); return () => { log.push('stop'); }; });
    // Leading (the browser's connection), but the hub has not named this tab.
    expect(log).toEqual([]);
    answer!(true);
    expect(log).toEqual(['start']);
    answer!(false);
    await flush();
    expect(log).toEqual(['start', 'stop']);
    off();
    expect(released).toBe(1);
  });
});

describe('small helpers', () => {
  it('isPubSubError, toBase64 and fromBase64', () => {
    const err = Object.assign(new Error('Forbidden'), { code: 'forbidden' });
    expect(isPubSubError(err)).toBe(true);
    expect(isPubSubError(err, 'forbidden')).toBe(true);
    expect(isPubSubError(err, ['timeout', 'forbidden'])).toBe(true);
    expect(isPubSubError(err, 'timeout')).toBe(false);
    expect(isPubSubError(new Error('x'))).toBe(false);
    expect(isPubSubError({ code: 'forbidden' })).toBe(false);
    expect(toBase64(new Uint8Array([1, 2, 3]))).toBe('AQID');
    expect(toBase64(new Uint16Array([0x0201]))).toBe('AQI=');
    expect(toBase64(new Uint8Array([255]).buffer)).toBe('/w==');
    expect(fromBase64('AQID')).toEqual(new Uint8Array([1, 2, 3]));
    expect(() => fromBase64('not base64!')).toThrow('not base64');
  });

  it('whenConnected resolves once connected (at once when it is); with a timeout, rejects with code timeout', async () => {
    const client = new MessageClient({ baseUrl: 'http://proxy.test', reconnect: false });
    await expect(client.whenConnected(10)).rejects.toMatchObject({ code: 'timeout' });
    const waiting = client.whenConnected();
    client.connect();
    await flush();
    FakeWebSocket.last!.deliver({ connectionId: 'me', messageUrl: 'http://proxy.test/_/message/me' });
    await waiting;
    await client.whenConnected();
    client.disconnect();
  });

  it('⚠ coversTracker: the last id at least lagMs old; an applied covers at once; waitMs until the first settles', () => {
    let now = 1000;
    const covers = coversTracker({ lagMs: 100, now: () => now });
    expect(covers.covers()).toBe('');
    expect(covers.waitMs()).toBe(0);
    covers.seen('a');
    now = 1050;
    covers.seen('b');
    expect(covers.covers()).toBe('');
    expect(covers.waitMs()).toBe(50);
    now = 1100;
    expect(covers.covers()).toBe('a');
    expect(covers.waitMs()).toBe(0);
    now = 1149;
    expect(covers.covers()).toBe('a');
    now = 1150;
    expect(covers.covers()).toBe('b');
    covers.seen('c');
    covers.applied('s');
    // The applied state's covers counts at once (it arrived after `c`).
    expect(covers.covers()).toBe('s');
    covers.reset();
    expect(covers.covers()).toBe('');
  });
});
