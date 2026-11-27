// @vitest-environment jsdom
/**
 * The shared (SharedWorker) connection serves every tab on one socket, so it
 * also sees the replies to OTHER tabs' requests. Those are not topic messages;
 * nor are `expired` and `revoked`, which are events of their own — as on the
 * per-tab MessageClient. (A second tab once received another tab's
 * `subscribed` reply as a message with no data.)
 */
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { SharedConnection } from '../src/browser/index';

class FakeWorker {
  static last: FakeWorker | undefined;
  sent: { type: string; data?: string }[] = [];
  port = { onmessage: null as ((e: { data: unknown }) => void) | null, postMessage: (m: { type: string; data?: string }) => { this.sent.push(m); }, start: () => {} };
  constructor(readonly url: string) { FakeWorker.last = this; }
  deliver(data: unknown) { this.port.onmessage?.({ data }); }
}

beforeEach(() => { (globalThis as Record<string, unknown>).SharedWorker = FakeWorker; });
afterEach(() => { delete (globalThis as Record<string, unknown>).SharedWorker; });

function open() {
  const connection = new SharedConnection({ baseUrl: 'http://gw.example', controlPrefix: '_gw' });
  const topic: unknown[] = [];
  const revoked: string[] = [];
  let expired = 0;
  connection.on('topic', 'room', (m: { data: unknown }) => topic.push(m.data));
  connection.on('revoked', (t: string) => revoked.push(t));
  connection.on('expired', () => { expired += 1; });
  connection.connect();
  const worker = FakeWorker.last!;
  worker.deliver({ type: 'connected', connectionId: 'c1' });
  return { connection, worker, topic, revoked, expired: () => expired };
}

describe('SharedConnection: what reaches topic handlers', () => {
  it('loads the worker from the configured control prefix', () => {
    open();
    expect(FakeWorker.last!.url).toBe('http://gw.example/_gw/worker.js');
  });

  it.each(['subscribed', 'unsubscribed', 'published', 'error'])('another tab\'s "%s" reply is not a topic message', (action) => {
    const { worker, topic } = open();
    worker.deliver({ type: 'message', data: { topic: 'room', action, _ref: 'other-tab' } });
    expect(topic).toEqual([]);
  });

  it('a published message is — even one carrying its publisher\'s _ref and action', () => {
    const { worker, topic } = open();
    worker.deliver({ type: 'message', data: { topic: 'room', data: { n: 1 } } });
    worker.deliver({ type: 'message', data: { topic: 'room', action: 'publish', _ref: 'p1', data: { n: 2 } } });
    expect(topic).toEqual([{ n: 1 }, { n: 2 }]);
  });

  it('revoked and expired are events, not topic messages', () => {
    const { worker, topic, revoked, expired } = open();
    worker.deliver({ type: 'message', data: { topic: 'room', action: 'revoked' } });
    worker.deliver({ type: 'message', data: { action: 'expired' } });
    expect(revoked).toEqual(['room']);
    expect(expired()).toBe(1);
    expect(topic).toEqual([]);
  });
});

describe('SharedConnection: a publish reaches the sibling tabs', () => {
  it('asks the gateway to echo it, drops its own copy, and still settles on the reply', async () => {
    const { connection, worker, topic } = open();
    const done = connection.publish('room', { n: 1 });
    const frame = JSON.parse(worker.sent.filter((m) => m.type === 'send').at(-1)!.data!) as { topic: string; data: unknown; echo: boolean; _ref: string };
    expect(frame).toMatchObject({ topic: 'room', data: { n: 1 }, echo: true });
    // The echo — same _ref, no reply action — arrives first: not this tab's message, not the reply.
    worker.deliver({ type: 'message', data: { topic: 'room', data: { n: 1 }, _ref: frame._ref } });
    expect(topic).toEqual([]);
    worker.deliver({ type: 'message', data: { topic: 'room', action: 'published', _ref: frame._ref, data: { recipients: 2 } } });
    await expect(done).resolves.toMatchObject({ action: 'published' });
  });
});
