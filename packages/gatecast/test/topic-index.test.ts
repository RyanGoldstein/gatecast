import { describe, it, expect, afterEach, vi } from 'vitest';
import { lazyBody } from '../src/hooks.js';
import { createConnection, removeConnection, getAllConnections } from '../src/connections.js';
import {
  addSubscription,
  removeSubscription,
  clearSubscriptions,
  findSubscribers,
} from '../src/topics.js';
import { defaultHooks } from '../src/hooks.js';
import { nativeBindings } from '../src/native.js';
import type { ResolvedRoute } from '../src/proxy.js';
import type { Context } from '../src/hooks.js';

/**
 * The subscription index turned `findSubscribers` from a scan of every
 * connection into a hash lookup (144x at 10k connections). These tests exist for
 * the ways an index can silently diverge from the list it mirrors — every one of
 * which shows up as a message delivered to the wrong person, or to nobody.
 */

const ctx: Context = {
  method: 'GET', path: '/', headers: {}, backend: 'default',
  ...lazyBody(async () => Buffer.alloc(0)),
};
const ids = (topic: string) => findSubscribers(topic).map((e) => e.connectionId).sort();

afterEach(() => {
  for (const entry of getAllConnections()) removeConnection(entry.connectionId);
});

/**
 * Every case below runs with the route's `topics` stage in each engine: the
 * JavaScript index, and — with the addon — the Rust one
 * (`NativeSubscriptionIndex`). The same expectations hold for both.
 */
const ENGINES = nativeBindings()?.NativeSubscriptionIndex ? (['js', 'native'] as const) : (['js'] as const);

describe.each(ENGINES)('the subscription index, topics engine %s', (engine) => {
const route: ResolvedRoute = { ...defaultHooks, backend: 'default', engine: { topics: engine } };
const connect = () => createConnection(route, ctx, () => {}, 'sse');


describe('exact subscriptions resolve by lookup', () => {
  it('finds only the subscriber to that topic', () => {
    const a = connect(); const b = connect();
    addSubscription(a.connectionId, 'user.1');
    addSubscription(b.connectionId, 'user.2');
    expect(ids('user.1')).toEqual([a.connectionId]);
    expect(ids('user.3')).toEqual([]);
  });

  it('returns every connection subscribed to the same topic', () => {
    const a = connect(); const b = connect();
    addSubscription(a.connectionId, 'shared');
    addSubscription(b.connectionId, 'shared');
    expect(ids('shared')).toEqual([a.connectionId, b.connectionId].sort());
  });

  it('does not treat a dot as a wildcard', () => {
    const a = connect();
    addSubscription(a.connectionId, 'user.42');
    expect(ids('userX42')).toEqual([]);
  });
});

describe('wildcard and RegExp subscriptions still match', () => {
  it('matches a glob', () => {
    const a = connect();
    addSubscription(a.connectionId, 'room.*');
    expect(ids('room.5')).toEqual([a.connectionId]);
    expect(ids('lobby.5')).toEqual([]);
  });

  it('stops `*` at BOTH `.` and `/`, and lets `**` cross them', () => {
    // Topics are dot-delimited, so `*` stopping only at `/` made `room.*` match
    // `room.5.deep` — over-delivery, and silent. Both separators are honoured
    // because both conventions are in use here (`user.42`, `chat/room1`).
    const a = connect();
    addSubscription(a.connectionId, 'room.*');
    expect(ids('room.5')).toEqual([a.connectionId]);
    expect(ids('room.5.deep')).toEqual([]);

    const b = connect();
    addSubscription(b.connectionId, 'path/*');
    expect(ids('path/one')).toEqual([b.connectionId]);
    expect(ids('path/one/two')).toEqual([]);

    const c = connect();
    addSubscription(c.connectionId, 'deep.**');
    expect(ids('deep.a.b.c')).toEqual([c.connectionId]);
  });

  it('matches a RegExp', () => {
    const a = connect();
    addSubscription(a.connectionId, /^doc\.\d+$/);
    expect(ids('doc.7')).toEqual([a.connectionId]);
    expect(ids('doc.x')).toEqual([]);
  });

  it('returns a connection once even when several of its patterns match', () => {
    // The index unions exact and wildcard sources; a connection holding both
    // must not be delivered to twice.
    const a = connect();
    addSubscription(a.connectionId, 'user.1');
    addSubscription(a.connectionId, 'user.*');
    expect(ids('user.1')).toEqual([a.connectionId]);
  });
});

describe('removal keeps the index in step with the list', () => {
  it('stops matching after unsubscribe', () => {
    const a = connect();
    addSubscription(a.connectionId, 'user.1');
    removeSubscription(a.connectionId, 'user.1');
    expect(ids('user.1')).toEqual([]);
  });

  it('keeps the subscription when a DUPLICATE is removed', () => {
    // The subscription list allows the same pattern twice. Removing one
    // occurrence must not drop the index entry the other still needs — the bug
    // an incrementally-patched index would have.
    const a = connect();
    addSubscription(a.connectionId, 'user.1');
    addSubscription(a.connectionId, 'user.1');
    removeSubscription(a.connectionId, 'user.1');
    expect(ids('user.1')).toEqual([a.connectionId]);

    removeSubscription(a.connectionId, 'user.1');
    expect(ids('user.1')).toEqual([]);
  });

  it('leaves other patterns alone when one is removed', () => {
    const a = connect();
    addSubscription(a.connectionId, 'user.1');
    addSubscription(a.connectionId, 'room.*');
    removeSubscription(a.connectionId, 'user.1');
    expect(ids('user.1')).toEqual([]);
    expect(ids('room.9')).toEqual([a.connectionId]);
  });

  it('clearSubscriptions empties both sources', () => {
    const a = connect();
    addSubscription(a.connectionId, 'user.1');
    addSubscription(a.connectionId, 'room.*');
    clearSubscriptions(a.connectionId);
    expect(ids('user.1')).toEqual([]);
    expect(ids('room.9')).toEqual([]);
  });
});

describe('a closed connection leaves the index', () => {
  it('is not returned after removeConnection', () => {
    // Otherwise a publish keeps finding an entry that no longer exists — and,
    // once the id is reused, delivers to whoever holds it next.
    const a = connect();
    addSubscription(a.connectionId, 'user.1');
    removeConnection(a.connectionId);
    expect(ids('user.1')).toEqual([]);
  });

  it('cleans a wildcard subscriber too', () => {
    const a = connect();
    addSubscription(a.connectionId, 'room.*');
    removeConnection(a.connectionId);
    expect(ids('room.1')).toEqual([]);
  });

  it('leaves other connections on the same topic intact', () => {
    const a = connect(); const b = connect();
    addSubscription(a.connectionId, 'shared');
    addSubscription(b.connectionId, 'shared');
    removeConnection(a.connectionId);
    expect(ids('shared')).toEqual([b.connectionId]);
  });
});

describe('the index agrees with an exhaustive scan', () => {
  it('matches a brute-force filter across a mixed population', () => {
    // The property that actually matters: whatever the index says must equal
    // what re-running every matcher over every connection would have said.
    const made = [];
    for (let i = 0; i < 60; i++) {
      const entry = connect();
      if (i % 3 === 0) addSubscription(entry.connectionId, `user.${i}`);
      else if (i % 3 === 1) addSubscription(entry.connectionId, `user.${i}.*`);
      else addSubscription(entry.connectionId, new RegExp(`^user\\.${i}$`));
      made.push(entry);
    }

    for (const topic of ['user.0', 'user.1.sub', 'user.2', 'user.59', 'nope', 'user.1']) {
      const viaIndex = findSubscribers(topic).map((e) => e.connectionId).sort();
      const viaScan = made
        .filter((e) => e.subscriptions.some((sub) => sub.match(topic)))
        .map((e) => e.connectionId)
        .sort();
      expect({ topic, viaIndex }).toEqual({ topic, viaIndex: viaScan });
    }
  });
});
});

describe.skipIf(!nativeBindings()?.NativeSubscriptionIndex)('routes in different topics engines, one fan-out', () => {
  const on = (engine: 'js' | 'native') =>
    createConnection({ ...defaultHooks, backend: 'default', engine: { topics: engine } }, ctx, () => {}, 'sse');

  it('a native route\'s subscriptions are answered by the Rust index', () => {
    const proto = nativeBindings()!.NativeSubscriptionIndex!.prototype as { add: (...a: unknown[]) => unknown; subscribers: (...a: unknown[]) => unknown };
    const added = vi.spyOn(proto, 'add');
    const asked = vi.spyOn(proto, 'subscribers');
    try {
      const n = on('native');
      addSubscription(n.connectionId, 'room.*');
      expect(added).toHaveBeenCalledWith(n.connectionId, 'room.*');
      expect(ids('room.1')).toEqual([n.connectionId]);
      expect(asked).toHaveBeenCalledWith('room.1');
    } finally {
      added.mockRestore();
      asked.mockRestore();
    }
  });

  it('a JavaScript route and a native route on the same topics are both found, once each', () => {
    const j = on('js'); const n = on('native');
    for (const c of [j, n]) {
      addSubscription(c.connectionId, 'doc.*');
      addSubscription(c.connectionId, 'doc.1');
    }
    expect(ids('doc.1')).toEqual([j.connectionId, n.connectionId].sort());
    removeSubscription(n.connectionId, 'doc.1');
    expect(ids('doc.1')).toEqual([j.connectionId, n.connectionId].sort());
    removeSubscription(n.connectionId, 'doc.*');
    expect(ids('doc.1')).toEqual([j.connectionId]);
  });

  it('a RegExp on a native route stays a JavaScript subscription, and still matches', () => {
    const n = on('native');
    addSubscription(n.connectionId, /^metrics\.[0-9]+$/);
    expect(ids('metrics.7')).toEqual([n.connectionId]);
    expect(ids('metrics.x')).toEqual([]);
  });

  it('closing a native-route connection leaves the Rust index', () => {
    const n = on('native');
    addSubscription(n.connectionId, 'gone.*');
    removeConnection(n.connectionId);
    expect(ids('gone.1')).toEqual([]);
  });
});
