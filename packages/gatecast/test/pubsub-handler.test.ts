import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { lazyBody } from '../src/hooks.js';
import { tryHandlePubSub } from '../src/pubsub-handler.js';
import type { PubSubServerHooks } from '../src/pubsub-handler.js';
import { createConnection, removeConnection } from '../src/connections.js';
import type { ConnectionEntry } from '../src/connections.js';
import { addSubscription, getSubscriptions, clearSubscriptions } from '../src/topics.js';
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

function makeRoute(overrides?: Partial<ResolvedRoute>): ResolvedRoute {
  return { ...defaultHooks, backend: 'default', ...overrides };
}

function makeEntry(routeOverrides?: Partial<ResolvedRoute>): ConnectionEntry {
  const push = vi.fn();
  const route = makeRoute(routeOverrides);
  const entry = createConnection(route, dummyReqCtx, push, 'ws');
  entry.callbackUrl = `http://localhost/_proxy/callback/${entry.connectionId}/sig`;
  return entry;
}

function buf(obj: Record<string, unknown>): Buffer {
  return Buffer.from(JSON.stringify(obj));
}

const emptyHooks: PubSubServerHooks = {};

// ── Tests ────────────────────────────────────────────────────────────

describe('tryHandlePubSub', () => {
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

  describe('returns null for non-pub-sub messages', () => {
    it('returns null for non-JSON body', async () => {
      const entry = tracked(makeEntry());
      const result = await tryHandlePubSub(entry.route, entry.connectionId, Buffer.from('not json'), emptyHooks);
      expect(result).toBeNull();
    });

    it('returns null for JSON without topic field', async () => {
      const entry = tracked(makeEntry());
      const result = await tryHandlePubSub(entry.route, entry.connectionId, buf({ action: 'test' }), emptyHooks);
      expect(result).toBeNull();
    });

    it('returns null for JSON with non-string topic', async () => {
      const entry = tracked(makeEntry());
      const result = await tryHandlePubSub(entry.route, entry.connectionId, buf({ topic: 123 }), emptyHooks);
      expect(result).toBeNull();
    });
  });

  describe('subscribe', () => {
    it('adds subscription and returns subscribed', async () => {
      const entry = tracked(makeEntry());
      const result = await tryHandlePubSub(
        entry.route, entry.connectionId,
        buf({ topic: 'user.42', action: 'subscribe' }),
        emptyHooks,
      );

      expect(result).toEqual({ topic: 'user.42', action: 'subscribed', _ref: undefined });

      const subs = getSubscriptions(entry.connectionId);
      expect(subs).toHaveLength(1);
      expect(subs[0].pattern).toBe('user.42');
    });

    it('preserves _ref in response', async () => {
      const entry = tracked(makeEntry());
      const result = await tryHandlePubSub(
        entry.route, entry.connectionId,
        buf({ topic: 'user.42', action: 'subscribe', _ref: 'ref-123' }),
        emptyHooks,
      );

      expect(result).toEqual({ topic: 'user.42', action: 'subscribed', _ref: 'ref-123' });
    });

    it('calls onClientSubscribe server hook', async () => {
      const onClientSubscribe = vi.fn();
      const entry = tracked(makeEntry());

      await tryHandlePubSub(
        entry.route, entry.connectionId,
        buf({ topic: 'doc.1', action: 'subscribe' }),
        { onClientSubscribe },
      );

      // Fire-and-forget — wait a tick
      await new Promise((r) => setTimeout(r, 10));
      expect(onClientSubscribe).toHaveBeenCalledOnce();
      expect(onClientSubscribe).toHaveBeenCalledWith('doc.1', expect.objectContaining({
        connectionId: entry.connectionId,
      }));
    });

    it('returns error when onTopicAuth denies', async () => {
      const entry = tracked(makeEntry({
        onTopicAuth: () => false,
      }));

      const result = await tryHandlePubSub(
        entry.route, entry.connectionId,
        buf({ topic: 'private.topic', action: 'subscribe', _ref: 'ref-x' }),
        emptyHooks,
      );

      expect(result).toEqual({
        topic: 'private.topic',
        action: 'error',
        _ref: 'ref-x',
        data: 'Forbidden',
      });

      // Subscription should NOT be added
      expect(getSubscriptions(entry.connectionId)).toHaveLength(0);
    });

    it('allows when onTopicAuth returns true', async () => {
      const onTopicAuth = vi.fn().mockResolvedValue(true);
      const entry = tracked(makeEntry({ onTopicAuth }));

      const result = await tryHandlePubSub(
        entry.route, entry.connectionId,
        buf({ topic: 'user.42', action: 'subscribe' }),
        emptyHooks,
      );

      expect(result?.action).toBe('subscribed');
      expect(onTopicAuth).toHaveBeenCalledWith(expect.objectContaining({
        action: 'subscribe',
        topic: 'user.42',
        connection: expect.objectContaining({ connectionId: entry.connectionId }),
      }));
    });
  });

  describe('unsubscribe', () => {
    it('removes subscription and returns unsubscribed', async () => {
      const entry = tracked(makeEntry());
      addSubscription(entry.connectionId, 'user.42');
      expect(getSubscriptions(entry.connectionId)).toHaveLength(1);

      const result = await tryHandlePubSub(
        entry.route, entry.connectionId,
        buf({ topic: 'user.42', action: 'unsubscribe' }),
        emptyHooks,
      );

      expect(result).toEqual({ topic: 'user.42', action: 'unsubscribed', _ref: undefined });
      expect(getSubscriptions(entry.connectionId)).toHaveLength(0);
    });

    it('preserves _ref in response', async () => {
      const entry = tracked(makeEntry());
      const result = await tryHandlePubSub(
        entry.route, entry.connectionId,
        buf({ topic: 'x', action: 'unsubscribe', _ref: 'ref-u' }),
        emptyHooks,
      );
      expect(result?._ref).toBe('ref-u');
    });

    it('calls onClientUnsubscribe server hook', async () => {
      const onClientUnsubscribe = vi.fn();
      const entry = tracked(makeEntry());

      await tryHandlePubSub(
        entry.route, entry.connectionId,
        buf({ topic: 'doc.1', action: 'unsubscribe' }),
        { onClientUnsubscribe },
      );

      await new Promise((r) => setTimeout(r, 10));
      expect(onClientUnsubscribe).toHaveBeenCalledOnce();
      expect(onClientUnsubscribe).toHaveBeenCalledWith('doc.1', expect.objectContaining({
        connectionId: entry.connectionId,
      }));
    });

    it('returns error when onTopicAuth denies', async () => {
      const entry = tracked(makeEntry({ onTopicAuth: () => false }));
      addSubscription(entry.connectionId, 'user.42');

      const result = await tryHandlePubSub(
        entry.route, entry.connectionId,
        buf({ topic: 'user.42', action: 'unsubscribe' }),
        emptyHooks,
      );

      expect(result?.action).toBe('error');
      // Subscription should NOT be removed
      expect(getSubscriptions(entry.connectionId)).toHaveLength(1);
    });
  });

  describe('publish', () => {
    it('fans out to subscribers excluding sender and returns published', async () => {
      const sender = tracked(makeEntry());
      const receiver = tracked(makeEntry());

      addSubscription(receiver.connectionId, 'chat.room1');

      const result = await tryHandlePubSub(
        sender.route, sender.connectionId,
        buf({ topic: 'chat.room1', data: { text: 'hello' } }),
        emptyHooks,
      );

      expect(result).toEqual({
        topic: 'chat.room1',
        action: 'published',
        _ref: undefined,
        data: { recipients: 1 },
      });

      // Receiver should have been pushed the message
      expect(receiver.push).toHaveBeenCalledOnce();
      const pushed = JSON.parse((receiver.push as ReturnType<typeof vi.fn>).mock.calls[0][0]);
      expect(pushed.topic).toBe('chat.room1');
      expect(pushed.data).toEqual({ text: 'hello' });

      // Sender should NOT receive their own message
      expect(sender.push).not.toHaveBeenCalled();
    });

    it('returns recipients: 0 when no subscribers', async () => {
      const entry = tracked(makeEntry());
      const result = await tryHandlePubSub(
        entry.route, entry.connectionId,
        buf({ topic: 'empty.topic', data: 'x' }),
        emptyHooks,
      );

      expect(result).toEqual({
        topic: 'empty.topic',
        action: 'published',
        _ref: undefined,
        data: { recipients: 0 },
      });
    });

    it('excludes sender even if they are subscribed', async () => {
      const sender = tracked(makeEntry());
      addSubscription(sender.connectionId, 'echo.topic');

      const result = await tryHandlePubSub(
        sender.route, sender.connectionId,
        buf({ topic: 'echo.topic', data: 'test' }),
        emptyHooks,
      );

      expect(result?.data).toEqual({ recipients: 0 });
      expect(sender.push).not.toHaveBeenCalled();
    });

    it('preserves _ref in response', async () => {
      const entry = tracked(makeEntry());
      const result = await tryHandlePubSub(
        entry.route, entry.connectionId,
        buf({ topic: 'x', data: 1, _ref: 'ref-p' }),
        emptyHooks,
      );
      expect(result?._ref).toBe('ref-p');
    });

    it('calls onClientPublish server hook', async () => {
      const onClientPublish = vi.fn();
      const entry = tracked(makeEntry());

      await tryHandlePubSub(
        entry.route, entry.connectionId,
        buf({ topic: 'doc.1', data: { event: 'saved' } }),
        { onClientPublish },
      );

      await new Promise((r) => setTimeout(r, 10));
      expect(onClientPublish).toHaveBeenCalledOnce();
      const [msg, info] = onClientPublish.mock.calls[0];
      expect(msg.topic).toBe('doc.1');
      expect(msg.data).toEqual({ event: 'saved' });
      expect(info.connectionId).toBe(entry.connectionId);
    });

    it('returns error when onTopicAuth denies', async () => {
      const receiver = tracked(makeEntry());
      addSubscription(receiver.connectionId, 'private.*');

      const sender = tracked(makeEntry({ onTopicAuth: () => false }));

      const result = await tryHandlePubSub(
        sender.route, sender.connectionId,
        buf({ topic: 'private.data', data: 'x', _ref: 'ref-d' }),
        emptyHooks,
      );

      expect(result).toEqual({
        topic: 'private.data',
        action: 'error',
        _ref: 'ref-d',
        data: 'Forbidden',
      });

      // Receiver should NOT have been pushed
      expect(receiver.push).not.toHaveBeenCalled();
    });

    it('treats messages with unknown action as publish', async () => {
      const entry = tracked(makeEntry());
      const result = await tryHandlePubSub(
        entry.route, entry.connectionId,
        buf({ topic: 'x', action: 'custom', data: 1 }),
        emptyHooks,
      );
      expect(result?.action).toBe('published');
    });

    it('calls onPublish server hook with topic and message', async () => {
      const onPublish = vi.fn();
      const entry = tracked(makeEntry());

      await tryHandlePubSub(
        entry.route, entry.connectionId,
        buf({ topic: 'doc.1', data: { event: 'saved' } }),
        { onPublish },
      );

      await new Promise((r) => setTimeout(r, 10));
      expect(onPublish).toHaveBeenCalledOnce();
      expect(onPublish).toHaveBeenCalledWith('doc.1', { topic: 'doc.1', data: { event: 'saved' } });
    });

    it('does not call onPublish when authorization denied', async () => {
      const onPublish = vi.fn();
      const entry = tracked(makeEntry({ onTopicAuth: () => false }));

      await tryHandlePubSub(
        entry.route, entry.connectionId,
        buf({ topic: 'private.topic', data: 'x' }),
        { onPublish },
      );

      await new Promise((r) => setTimeout(r, 10));
      expect(onPublish).not.toHaveBeenCalled();
    });

    it('fans out to multiple subscribers', async () => {
      const sender = tracked(makeEntry());
      const r1 = tracked(makeEntry());
      const r2 = tracked(makeEntry());

      addSubscription(r1.connectionId, 'broadcast');
      addSubscription(r2.connectionId, 'broadcast');

      const result = await tryHandlePubSub(
        sender.route, sender.connectionId,
        buf({ topic: 'broadcast', data: 'hi' }),
        emptyHooks,
      );

      expect(result?.data).toEqual({ recipients: 2 });
      expect(r1.push).toHaveBeenCalledOnce();
      expect(r2.push).toHaveBeenCalledOnce();
    });
  });
});
