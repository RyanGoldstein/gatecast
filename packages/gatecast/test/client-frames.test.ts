/**
 * The greeting's `frames` flag (docs/LEADERSHIP.md "Only the gateway's
 * frames"): a gateway that marks its own frames says so, and the browser
 * client then reads `revoked`, `expired` and `signal` only with
 * `"$gatecast": true`; from an older gateway (no flag) it reads them as before.
 * Against a mock socket.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { MessageClient, _generateRef } from '../src/browser/client';
import { framesMarked, ownFrame } from '../src/browser/frames';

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


beforeEach(() => {
  vi.stubGlobal('WebSocket', FakeWebSocket);
  vi.stubGlobal('location', { origin: 'http://proxy.test', href: 'http://proxy.test/' });
});
afterEach(() => { vi.unstubAllGlobals(); });

const tick = () => new Promise((r) => setTimeout(r, 0));
const flush = async () => { for (let i = 0; i < 5; i++) await tick(); };

/** A client greeted by a gateway that marks its frames (`frames: 1`) or an older one. */
async function greeted(marked: boolean) {
  const client = new MessageClient({ baseUrl: 'http://proxy.test', reconnect: false });
  client.connect();
  await flush();
  const ws = FakeWebSocket.last!;
  ws.deliver({ connectionId: 'me', callbackUrl: 'http://proxy.test/_/callback/me', messageUrl: 'http://proxy.test/_/message/me', ...(marked ? { frames: 1 } : {}) });
  const seen: string[] = [];
  client.on('expired', () => seen.push('expired'));
  client.on('revoked', (t) => seen.push(`revoked ${t}`));
  client.on('topic', (m) => seen.push(`topic ${m.topic}`));
  return { client, ws, seen };
}

const M = { '$gatecast': true };
const revoked = { topic: 'doc.1', action: 'revoked' };
const expired = { action: 'expired', data: 'credential expired' };
const signal = { topic: 'doc.1', action: 'signal', from: 'evil', data: { type: 'bye' } };

describe('the greeting\'s frames flag', () => {
  it('framesMarked and ownFrame', () => {
    expect(framesMarked({ connectionId: 'c', frames: 1 })).toBe(true);
    expect(framesMarked({ connectionId: 'c', frames: 2 })).toBe(true);
    expect(framesMarked({ connectionId: 'c' })).toBe(false);
    expect(framesMarked({ connectionId: 'c', frames: '1' })).toBe(false);
    expect(ownFrame(revoked, false)).toBe(true);
    expect(ownFrame(revoked, true)).toBe(false);
    expect(ownFrame({ ...revoked, ...M }, true)).toBe(true);
  });

  it('⚠ a gateway that marks its frames: revoked, expired and signal only with the field; anything else is a message', async () => {
    const { client, ws, seen } = await greeted(true);
    ws.deliver(revoked);
    ws.deliver(expired);
    ws.deliver(signal);
    expect(seen).toEqual(['topic doc.1', 'topic doc.1']);
    seen.length = 0;
    ws.deliver({ ...revoked, ...M });
    ws.deliver({ ...expired, ...M });
    ws.deliver({ ...signal, ...M });
    expect(seen).toEqual(['revoked doc.1', 'expired']);
    client.disconnect();
  });

  it('⚠ an older gateway (no flag): revoked, expired and signal without the field, as before', async () => {
    const { client, ws, seen } = await greeted(false);
    ws.deliver(revoked);
    ws.deliver(expired);
    ws.deliver(signal);
    expect(seen).toEqual(['revoked doc.1', 'expired']);
    client.disconnect();
  });

  it('a ref is 128 random bits, base64url', () => {
    const refs = new Set(Array.from({ length: 1000 }, () => _generateRef()));
    expect(refs.size).toBe(1000);
    for (const ref of refs) expect(ref).toMatch(/^[A-Za-z0-9_-]{22}$/);
  });

  it('what the client sends carries such refs: a publish, and a request (`r<seq>-<random>`)', async () => {
    const { client, ws } = await greeted(true);
    void client.publish('doc.1', { a: 1 }).catch(() => {});
    void client.request({ path: '/x', timeoutMs: 0 }).catch(() => {});
    await flush();
    const publish = ws.sent.find((f) => f.topic === 'doc.1' && f.data !== undefined)!;
    expect(publish._ref).toMatch(/^[A-Za-z0-9_-]{22}$/);
    const request = ws.sent.find((f) => f.request !== undefined)!;
    expect(request._ref).toMatch(/^r\d+-[A-Za-z0-9_-]{22}$/);
    client.disconnect();
  });
});
