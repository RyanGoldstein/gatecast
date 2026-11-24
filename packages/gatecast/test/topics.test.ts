import { describe, it, expect, afterEach } from 'vitest';
import { lazyBody } from '../src/hooks.js';
import {
  createMatcher,
  addSubscription,
  removeSubscription,
  clearSubscriptions,
  getSubscriptions,
  findSubscribers,
} from '../src/topics.js';
import { createConnection, getConnection, removeConnection } from '../src/connections.js';
import { defaultHooks } from '../src/hooks.js';
import type { ResolvedRoute } from '../src/proxy.js';
import type { Context } from '../src/hooks.js';

const mockRoute: ResolvedRoute = {
  ...defaultHooks,
  backend: 'default',
};

const mockReqCtx: Context = {
  method: 'GET',
  path: '/test',
  headers: {},
  backend: 'default',
  ...lazyBody(async () => Buffer.alloc(0)),
};

describe('createMatcher', () => {
  it('exact string — matches equal strings', () => {
    const match = createMatcher('script.12345');
    expect(match('script.12345')).toBe(true);
    expect(match('script.99999')).toBe(false);
    expect(match('script.12345.extra')).toBe(false);
  });

  it('glob with * — matches non-/ characters', () => {
    const match = createMatcher('script.*');
    expect(match('script.12345')).toBe(true);
    expect(match('script.abc')).toBe(true);
    expect(match('script.')).toBe(true);
    expect(match('user.12345')).toBe(false);
  });

  it('glob with ** — matches anything', () => {
    const match = createMatcher('user.**');
    expect(match('user.profile')).toBe(true);
    expect(match('user.profile.name')).toBe(true);
    expect(match('user.')).toBe(true);
    expect(match('script.123')).toBe(false);
  });

  it('glob with * in middle — matches segment', () => {
    const match = createMatcher('*.update');
    expect(match('script.update')).toBe(true);
    expect(match('user.update')).toBe(true);
    expect(match('update')).toBe(false);
  });

  it('RegExp — uses pattern.test()', () => {
    const match = createMatcher(/^script\.\d+$/);
    expect(match('script.12345')).toBe(true);
    expect(match('script.abc')).toBe(false);
    expect(match('user.12345')).toBe(false);
  });
});

describe('subscription management', () => {
  const ids: string[] = [];

  afterEach(() => {
    for (const id of ids) {
      removeConnection(id);
    }
    ids.length = 0;
  });

  it('addSubscription adds a subscription to a connection', () => {
    const entry = createConnection(mockRoute, mockReqCtx, () => {}, 'sse');
    ids.push(entry.connectionId);

    addSubscription(entry.connectionId, 'script.123');
    const subs = getSubscriptions(entry.connectionId);

    expect(subs).toHaveLength(1);
    expect(subs[0].pattern).toBe('script.123');
    expect(subs[0].match('script.123')).toBe(true);
    expect(subs[0].match('script.456')).toBe(false);
  });

  it('addSubscription is a no-op for unknown connections', () => {
    addSubscription('nonexistent', 'topic');
    // No error thrown
  });

  it('multiple subscriptions on one connection', () => {
    const entry = createConnection(mockRoute, mockReqCtx, () => {}, 'sse');
    ids.push(entry.connectionId);

    addSubscription(entry.connectionId, 'script.*');
    addSubscription(entry.connectionId, /^user\./);
    addSubscription(entry.connectionId, 'exact.topic');

    expect(getSubscriptions(entry.connectionId)).toHaveLength(3);
  });

  it('removeSubscription removes by pattern string match', () => {
    const entry = createConnection(mockRoute, mockReqCtx, () => {}, 'sse');
    ids.push(entry.connectionId);

    addSubscription(entry.connectionId, 'script.*');
    addSubscription(entry.connectionId, 'user.*');

    removeSubscription(entry.connectionId, 'script.*');
    const subs = getSubscriptions(entry.connectionId);

    expect(subs).toHaveLength(1);
    expect(subs[0].pattern).toBe('user.*');
  });

  it('removeSubscription removes RegExp by toString match', () => {
    const pattern = /^script\.\d+$/;
    const entry = createConnection(mockRoute, mockReqCtx, () => {}, 'sse');
    ids.push(entry.connectionId);

    addSubscription(entry.connectionId, pattern);
    expect(getSubscriptions(entry.connectionId)).toHaveLength(1);

    removeSubscription(entry.connectionId, /^script\.\d+$/);
    expect(getSubscriptions(entry.connectionId)).toHaveLength(0);
  });

  it('removeSubscription is a no-op for unknown connections', () => {
    removeSubscription('nonexistent', 'topic');
    // No error thrown
  });

  it('clearSubscriptions removes all subscriptions', () => {
    const entry = createConnection(mockRoute, mockReqCtx, () => {}, 'sse');
    ids.push(entry.connectionId);

    addSubscription(entry.connectionId, 'a');
    addSubscription(entry.connectionId, 'b');
    addSubscription(entry.connectionId, 'c');

    clearSubscriptions(entry.connectionId);
    expect(getSubscriptions(entry.connectionId)).toHaveLength(0);
  });

  it('clearSubscriptions is a no-op for unknown connections', () => {
    clearSubscriptions('nonexistent');
    // No error thrown
  });

  it('getSubscriptions returns empty array for unknown connections', () => {
    expect(getSubscriptions('nonexistent')).toEqual([]);
  });
});

describe('findSubscribers', () => {
  const ids: string[] = [];

  afterEach(() => {
    for (const id of ids) {
      removeConnection(id);
    }
    ids.length = 0;
  });

  it('returns matching connections', () => {
    const entry1 = createConnection(mockRoute, mockReqCtx, () => {}, 'sse');
    const entry2 = createConnection(mockRoute, mockReqCtx, () => {}, 'ws');
    ids.push(entry1.connectionId, entry2.connectionId);

    addSubscription(entry1.connectionId, 'script.*');
    addSubscription(entry2.connectionId, 'user.*');

    const subscribers = findSubscribers('script.123');
    expect(subscribers).toHaveLength(1);
    expect(subscribers[0].connectionId).toBe(entry1.connectionId);
  });

  it('returns multiple matching connections', () => {
    const entry1 = createConnection(mockRoute, mockReqCtx, () => {}, 'sse');
    const entry2 = createConnection(mockRoute, mockReqCtx, () => {}, 'ws');
    ids.push(entry1.connectionId, entry2.connectionId);

    addSubscription(entry1.connectionId, 'script.*');
    addSubscription(entry2.connectionId, 'script.*');

    const subscribers = findSubscribers('script.123');
    expect(subscribers).toHaveLength(2);
  });

  it('returns empty array when no subscribers match', () => {
    const entry = createConnection(mockRoute, mockReqCtx, () => {}, 'sse');
    ids.push(entry.connectionId);

    addSubscription(entry.connectionId, 'user.*');

    expect(findSubscribers('script.123')).toHaveLength(0);
  });

  it('matches via any subscription on a connection', () => {
    const entry = createConnection(mockRoute, mockReqCtx, () => {}, 'sse');
    ids.push(entry.connectionId);

    addSubscription(entry.connectionId, 'script.*');
    addSubscription(entry.connectionId, 'user.*');

    expect(findSubscribers('user.456')).toHaveLength(1);
    expect(findSubscribers('script.789')).toHaveLength(1);
    expect(findSubscribers('other.thing')).toHaveLength(0);
  });

  it('returns empty array when no connections exist', () => {
    expect(findSubscribers('anything')).toHaveLength(0);
  });

  it('subscriptions are cleaned up when connection is removed', () => {
    const entry = createConnection(mockRoute, mockReqCtx, () => {}, 'sse');
    addSubscription(entry.connectionId, 'script.*');

    expect(findSubscribers('script.123')).toHaveLength(1);

    removeConnection(entry.connectionId);

    expect(findSubscribers('script.123')).toHaveLength(0);
    expect(getSubscriptions(entry.connectionId)).toEqual([]);
  });
});
