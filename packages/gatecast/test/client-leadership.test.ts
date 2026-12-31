/**
 * The browser client's topic leadership (`client.leadership(topic)`,
 * docs/LEADERSHIP.md "In the browser") and its `byRef` resolution
 * (docs/BY-REFERENCE.md, "The client"), against a mock socket: the client's
 * own source with `WebSocket`, `EventSource` and `fetch` replaced.
 * `client-leadership-live.test.ts` runs the same against a real gateway.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { MessageClient } from '../src/browser/client';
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
    expect(client.leadership('doc.1')).toBe(lead);
    const changes: (TopicLeader | null)[] = [];
    const states: (TopicState | null)[] = [];
    let wanted = 0;
    lead.on('change', (l) => changes.push(l));
    lead.on('state', (s) => states.push(s));
    lead.on('stateWanted', () => { wanted++; });

    await subscribed(client, ws, 'doc.1', me(1), [{ topic: 'doc.1', action: 'state', state: { dataBase64: 'AQID', covers: 'r-1', term: 1 } }]);
    expect(lead.leader).toEqual(me(1));
    expect(lead.isLeader).toBe(true);
    expect(states).toEqual([{ data: new Uint8Array([1, 2, 3]), covers: 'r-1', term: 1 }]);

    ws.deliver({ topic: 'doc.1', action: 'leader', leader: other(2) });
    ws.deliver({ topic: 'doc.1', action: 'state', state: null });
    ws.deliver({ topic: 'doc.1', action: 'stateWanted', stateWanted: true });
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
    ws.deliver({ topic: 'room.1', action: 'leader', leader: other(1) });
    ws.deliver({ topic: 'room.1', data: { n: 2 } });
    expect(got).toEqual([{ n: 1 }, { n: 2 }]);
  });

  it('a leadership opened later starts from what the connection was told; the last state is given to a late handler', async () => {
    const { client, ws } = await connected();
    await subscribed(client, ws, 'doc.2', other(4), [{ topic: 'doc.2', action: 'state', state: { dataBase64: 'BAU=', covers: 'r-9', term: 4 } }]);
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
    ws.deliver({ topic: 'doc.3', action: 'leader', leader: other(8) });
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
  const byRef = (n: number, bytes = 1000) => ({ byRef: { url: `http://proxy.test/_/message/me?ref=ref${n}`, bytes, contentType: 'application/json' } });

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
    fetches[0].answer(200, JSON.stringify({ topic: 'doc.6', action: 'state', state: { dataBase64: 'AQ==', covers: 'r', term: 1 } }));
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
