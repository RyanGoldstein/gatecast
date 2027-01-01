/**
 * The browser client's presence (`client.presence(topic)`, docs/PRESENCE.md)
 * against a mock socket: the client's own source with `WebSocket` replaced.
 * `client-presence-live.test.ts` runs it against a real gateway, the shared
 * connection's hub included.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { MessageClient } from '../src/browser/client';
import { applyPresenceFrame, presenceFrame, type PresenceMember } from '../src/browser/presence';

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
  lastSent(action: string): Frame { return this.sent.filter((f) => f.action === action).at(-1)!; }
  reply(to: Frame, frame: Frame) { this.deliver({ topic: to.topic, _ref: to._ref, ...frame }); }
}

beforeEach(() => {
  vi.stubGlobal('WebSocket', FakeWebSocket);
  vi.stubGlobal('location', { origin: 'http://proxy.test', href: 'http://proxy.test/' });
});
afterEach(() => { vi.unstubAllGlobals(); });

const tick = () => new Promise((r) => setTimeout(r, 0));
const flush = async () => { for (let i = 0; i < 5; i++) await tick(); };

async function connected(): Promise<{ client: MessageClient; ws: FakeWebSocket }> {
  const client = new MessageClient({ baseUrl: 'http://proxy.test', reconnect: false });
  client.connect();
  await flush();
  const ws = FakeWebSocket.last!;
  ws.deliver({ connectionId: 'me', callbackUrl: 'http://proxy.test/_/callback/me', messageUrl: 'http://proxy.test/_/message/me' });
  return { client, ws };
}

const A = { connectionId: 'a', since: 1 };
const ME = { connectionId: 'me', since: 2 };
const B = { connectionId: 'b', since: 3, principal: 'user:b' };

/** Subscribe to `topic`; the gateway sends `members` first, as it does. */
async function subscribed(client: MessageClient, ws: FakeWebSocket, topic: string, members: Frame[]): Promise<void> {
  const sub = client.subscribe(topic);
  await tick();
  ws.deliver({ topic, action: 'presence', members, '$gatecast': true });
  ws.reply(ws.lastSent('subscribe'), { action: 'subscribed' });
  await sub;
}

/** A handle's events, recorded. */
function watch(p: { on(e: 'join' | 'leave', h: (m: PresenceMember) => void): () => void; on(e: 'update', h: (m: PresenceMember, prev: PresenceMember) => void): () => void; on(e: 'change', h: (ms: PresenceMember[]) => void): () => void }) {
  const seen: unknown[] = [];
  p.on('join', (m) => seen.push(['join', m.connectionId]));
  p.on('leave', (m) => seen.push(['leave', m.connectionId]));
  p.on('update', (m, prev) => seen.push(['update', m.connectionId, prev.data, m.data]));
  p.on('change', (ms) => seen.push(['change', ms.map((m) => m.connectionId)]));
  return seen;
}

describe('presence frames', () => {
  it('⚠ only the gateway\'s own frames are presence: a reply, a replayed message or one carrying data stays a message', () => {
    expect(presenceFrame({ topic: 't', action: 'presence', members: [A], '$gatecast': true })).toEqual({ topic: 't', members: [A] });
    expect(presenceFrame({ topic: 't', action: 'presence', join: [B], leave: ['a'], '$gatecast': true })).toEqual({ topic: 't', join: [B], leave: ['a'] });
    expect(presenceFrame({ topic: 't', action: 'presence', _ref: 'r', ok: true, '$gatecast': true })).toBeUndefined();
    expect(presenceFrame({ topic: 't', action: 'presence', id: 'x-1-y', members: [A], '$gatecast': true })).toBeUndefined();
    expect(presenceFrame({ topic: 't', action: 'presence', data: { members: [A] } })).toBeUndefined();
    expect(presenceFrame({ topic: 't', action: 'presence', data: 1, members: [A] })).toBeUndefined();
    expect(presenceFrame({ topic: 't', action: 'presence', '$gatecast': true })).toBeUndefined();
    expect(presenceFrame({ topic: 't', action: 'leader', members: [A] })).toBeUndefined();
    // A malformed member is dropped; null data is no data.
    expect(presenceFrame({ topic: 't', action: 'presence', members: [A, { connectionId: 1 }, { connectionId: 'c', since: 4, data: null }], '$gatecast': true }))
      .toEqual({ topic: 't', members: [A, { connectionId: 'c', since: 4 }] });
  });

  it('a full list replaces; changes apply, in the gateway\'s order (since, then id)', () => {
    const list = applyPresenceFrame(undefined, { topic: 't', members: [B, A] });
    expect(list.map((m) => m.connectionId)).toEqual(['a', 'b']);
    const next = applyPresenceFrame(list, { topic: 't', join: [{ connectionId: '0', since: 3 }], update: [{ ...A, data: 1 }], leave: ['b'] });
    expect(next).toEqual([{ ...A, data: 1 }, { connectionId: '0', since: 3 }]);
  });
});

describe('client.presence()', () => {
  it('⚠ the list on subscribe (change only, then whenReady), joins, updates and leaves; never a topic message', async () => {
    const { client, ws } = await connected();
    const messages: unknown[] = [];
    client.on('topic', (m) => messages.push(m));
    const p = client.presence<{ name: string }>('doc.1');
    const seen = watch(p);
    const ready = p.whenReady();
    expect(p.ready).toBe(false);
    expect(p.members).toEqual([]);
    await subscribed(client, ws, 'doc.1', [A, ME]);
    expect((await ready).map((m) => [m.connectionId, m.you])).toEqual([['a', false], ['me', true]]);
    expect(seen).toEqual([['change', ['a', 'me']]]);

    ws.deliver({ topic: 'doc.1', action: 'presence', join: [B], '$gatecast': true });
    ws.deliver({ topic: 'doc.1', action: 'presence', update: [{ ...A, data: { name: 'A' } }], '$gatecast': true });
    // The same data again (key order aside) is no update.
    ws.deliver({ topic: 'doc.1', action: 'presence', update: [{ ...A, data: { name: 'A' } }], '$gatecast': true });
    ws.deliver({ topic: 'doc.1', action: 'presence', leave: ['b'], '$gatecast': true });
    expect(seen.slice(1)).toEqual([
      ['join', 'b'], ['change', ['a', 'me', 'b']],
      ['update', 'a', undefined, { name: 'A' }], ['change', ['a', 'me', 'b']],
      ['leave', 'b'], ['change', ['a', 'me']],
    ]);
    expect(p.members[0]).toEqual({ connectionId: 'a', since: 1, data: { name: 'A' }, you: false });
    expect(messages).toEqual([]);
  });

  it('a handle opened later starts from what the connection was told; each handle is its own', async () => {
    const { client, ws } = await connected();
    await subscribed(client, ws, 'doc.1', [A, ME]);
    const late = client.presence('doc.1');
    expect(late.ready).toBe(true);
    expect(late.members.map((m) => m.connectionId)).toEqual(['a', 'me']);
    const other = client.presence('doc.1');
    const seenLate = watch(late);
    const seenOther = watch(other);
    other.close();
    ws.deliver({ topic: 'doc.1', action: 'presence', join: [B], '$gatecast': true });
    expect(seenLate).toEqual([['join', 'b'], ['change', ['a', 'me', 'b']]]);
    expect(seenOther).toEqual([]);
    await expect(other.whenReady()).rejects.toThrow('closed');
    await expect(other.set(1)).rejects.toThrow('closed');
  });

  it('⚠ set sends the presence action and settles on the reply; a refusal rejects with its code', async () => {
    const { client, ws } = await connected();
    await subscribed(client, ws, 'doc.1', [ME]);
    const p = client.presence('doc.1');
    const ok = p.set({ cursor: 3 });
    await tick();
    const sent = ws.lastSent('presence');
    expect(sent).toMatchObject({ topic: 'doc.1', action: 'presence', data: { cursor: 3 } });
    ws.reply(sent, { action: 'presence', ok: true });
    await expect(ok).resolves.toBeUndefined();

    for (const [reply, code] of [[{ action: 'error', error: 'too_large' }, 'too_large'], [{ action: 'error', error: 'not_member' }, 'not_member'], [{ action: 'error', data: 'Forbidden' }, 'forbidden']] as const) {
      const refused = p.set({ big: true });
      await tick();
      ws.reply(ws.lastSent('presence'), reply);
      await expect(refused).rejects.toMatchObject({ code });
    }
    // undefined clears, as null does.
    void p.set(undefined as never).catch(() => {});
    await tick();
    expect(ws.lastSent('presence')).toMatchObject({ data: null });
  });

  it('⚠ unsubscribing, a revoked subscription and a dropped connection clear the list; a change before the next list is dropped', async () => {
    const { client, ws } = await connected();
    await subscribed(client, ws, 'doc.1', [A, ME]);
    const p = client.presence('doc.1');
    const seen = watch(p);
    void client.unsubscribe('doc.1');
    expect(p.ready).toBe(false);
    expect(seen).toEqual([['change', []]]);
    // In flight past the unsubscribe: not a list.
    ws.deliver({ topic: 'doc.1', action: 'presence', join: [B], '$gatecast': true });
    expect(p.ready).toBe(false);

    await subscribed(client, ws, 'doc.1', [A, ME]);
    expect(seen.at(-1)).toEqual(['change', ['a', 'me']]);
    ws.deliver({ topic: 'doc.1', action: 'revoked' });
    expect(p.ready).toBe(false);

    await subscribed(client, ws, 'doc.1', [ME]);
    const again = p.whenReady();
    await expect(again).resolves.toHaveLength(1);
    ws.close();
    expect(p.ready).toBe(false);
    expect(seen.at(-1)).toEqual(['change', []]);
  });

  it('a message published with action presence on a topic without presence is a topic message', async () => {
    const { client, ws } = await connected();
    const messages: Frame[] = [];
    client.on('topic', (m) => messages.push(m as unknown as Frame));
    const p = client.presence('chat.1');
    await subscribed(client, ws, 'chat.1', []);
    ws.deliver({ topic: 'chat.1', action: 'presence', data: { x: 1 } });
    expect(messages).toHaveLength(1);
    expect(p.members).toEqual([]);
  });
});
