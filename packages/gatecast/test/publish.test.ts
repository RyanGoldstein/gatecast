import { describe, it, expect, vi, afterEach } from 'vitest';
import { lazyBody } from '../src/hooks.js';
import { publishToSubscribers } from '../src/publish.js';
import { createConnection, removeConnection } from '../src/connections.js';
import type { ConnectionEntry } from '../src/connections.js';
import { addSubscription, clearSubscriptions } from '../src/topics.js';
import { defaultHooks } from '../src/hooks.js';
import type { Context } from '../src/hooks.js';
import type { ResolvedRoute } from '../src/proxy.js';

// ── Helpers ──────────────────────────────────────────────────────────

const dummyReqCtx: Context = {
  method: 'GET',
  path: '/',
  headers: {} as Context['headers'],
  backend: 'default',
  ...lazyBody(async () => Buffer.alloc(0)),
};

function makeRoute(): ResolvedRoute {
  return { ...defaultHooks, backend: 'default' };
}

function makeEntry(): ConnectionEntry {
  const push = vi.fn();
  const entry = createConnection(makeRoute(), dummyReqCtx, push, 'ws');
  entry.callbackUrl = `http://localhost/_proxy/callback/${entry.connectionId}/sig`;
  return entry;
}

// ── Tests ────────────────────────────────────────────────────────────

describe('publishToSubscribers', () => {
  const entries: string[] = [];

  afterEach(() => {
    for (const id of entries) {
      clearSubscriptions(id);
      removeConnection(id);
    }
    entries.length = 0;
  });

  function tracked(entry: ConnectionEntry): ConnectionEntry {
    entries.push(entry.connectionId);
    return entry;
  }

  it('fans out to matching subscribers and returns count', () => {
    const r1 = tracked(makeEntry());
    const r2 = tracked(makeEntry());
    addSubscription(r1.connectionId, 'chat.room1');
    addSubscription(r2.connectionId, 'chat.room1');

    const count = publishToSubscribers('chat.room1', { data: 'hello' });

    expect(count).toBe(2);
    expect(r1.push).toHaveBeenCalledOnce();
    expect(r2.push).toHaveBeenCalledOnce();
  });

  it('returns 0 when no subscribers match', () => {
    const r1 = tracked(makeEntry());
    addSubscription(r1.connectionId, 'other.topic');

    const count = publishToSubscribers('chat.room1', { data: 'hello' });

    expect(count).toBe(0);
    expect(r1.push).not.toHaveBeenCalled();
  });

  it('includes topic field in pushed message', () => {
    const r1 = tracked(makeEntry());
    addSubscription(r1.connectionId, 'user.42');

    publishToSubscribers('user.42', { data: 'test' });

    const pushed = JSON.parse((r1.push as ReturnType<typeof vi.fn>).mock.calls[0][0]);
    expect(pushed.topic).toBe('user.42');
    expect(pushed.data).toBe('test');
  });

  it('does not exclude any connection (no sender filtering)', () => {
    const r1 = tracked(makeEntry());
    addSubscription(r1.connectionId, 'broadcast');

    const count = publishToSubscribers('broadcast', { msg: 'all' });

    expect(count).toBe(1);
    expect(r1.push).toHaveBeenCalledOnce();
  });

  it('supports glob-pattern subscriptions', () => {
    const r1 = tracked(makeEntry());
    addSubscription(r1.connectionId, 'user.*');

    const count = publishToSubscribers('user.42', { event: 'update' });

    expect(count).toBe(1);
    expect(r1.push).toHaveBeenCalledOnce();
  });
});
