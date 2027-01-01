/**
 * What this instance wants from the others (interest.ts, docs/PEER-TRANSPORT.md):
 * every way a pattern comes to be held or let go is reported once, and
 * gatecast's own topics never. ⇄ Rust
 * `INTEREST_every_way_a_pattern_is_held_or_let_go_is_reported_once_and_gatecasts_own_never`
 * (crates/gatecast-proxy/tests/peer.rs).
 */
import { afterEach, describe, expect, it } from 'vitest';

import { createConnection, removeConnection } from '../src/connections.js';
import { defaultHooks, lazyBody, type Context } from '../src/hooks.js';
import { clearInterest, interestPatterns, onInterestChange } from '../src/interest.js';
import type { ResolvedRoute } from '../src/proxy.js';
import { addTopicHandler, clearTopicHandlers, removeTopicHandler } from '../src/topic-handlers.js';
import { addSubscription, clearSubscriptions, removeSubscription, revokeSubscriptions } from '../src/topics.js';

const route: ResolvedRoute = { ...defaultHooks, backend: 'default' };
const ctx: Context = { method: 'GET', path: '/', headers: {}, backend: 'default', ...lazyBody(async () => Buffer.alloc(0)) };

afterEach(() => {
  clearTopicHandlers();
  clearInterest();
});

describe('interest', () => {
  it('⚠ every way a pattern is held or let go is reported once, and gatecast\'s own never', () => {
    const x = createConnection(route, ctx, () => {}, 'ws');
    const y = createConnection(route, ctx, () => {}, 'ws');
    addSubscription(x.connectionId, 'held.before');
    expect(interestPatterns()).toEqual(['held.before']);
    const heard: [string, boolean][] = [];
    onInterestChange((pattern, wanted) => heard.push([pattern, wanted]));
    const next = (): [string, boolean] | undefined => heard.shift();

    addSubscription(x.connectionId, 'room.*');
    expect(next()).toEqual(['room.*', true]);
    addSubscription(y.connectionId, 'room.*'); // the same pattern: no change
    expect(next()).toBeUndefined();
    addSubscription(y.connectionId, '$gatecast.cluster'); // never asked for
    expect(next()).toBeUndefined();
    removeSubscription(x.connectionId, 'room.*');
    expect(next(), 'y still holds it').toBeUndefined();
    revokeSubscriptions({ pattern: 'room.*', connectionId: y.connectionId });
    expect(next()).toEqual(['room.*', false]);
    removeConnection(x.connectionId);
    expect(next()).toEqual(['held.before', false]);

    const handler = (): void => {};
    addTopicHandler(handler);
    expect(next()).toEqual(['**', true]);
    removeTopicHandler(handler);
    expect(next()).toEqual(['**', false]);
    const off = addTopicHandler(() => {}, 'alerts.*');
    expect(next()).toEqual(['alerts.*', true]);
    off();
    off(); // twice: once
    expect(next()).toEqual(['alerts.*', false]);
    expect(next()).toBeUndefined();

    // A RegExp cannot be sent: it wants every topic. Cleared all at once: each reported.
    addSubscription(y.connectionId, /^a\./);
    addSubscription(y.connectionId, 'b');
    expect(heard.splice(0)).toEqual([['**', true], ['b', true]]);
    clearSubscriptions(y.connectionId);
    expect(heard.splice(0).sort()).toEqual([['**', false], ['b', false]]);
    removeConnection(y.connectionId);
    expect(next()).toBeUndefined();
    expect(interestPatterns()).toEqual([]);
  });

  it('the same pattern twice on one connection is held until both go', () => {
    const x = createConnection(route, ctx, () => {}, 'ws');
    const heard: [string, boolean][] = [];
    onInterestChange((pattern, wanted) => heard.push([pattern, wanted]));
    addSubscription(x.connectionId, 'doc.1');
    addSubscription(x.connectionId, 'doc.1');
    removeSubscription(x.connectionId, 'doc.1');
    expect(heard).toEqual([['doc.1', true]]);
    removeConnection(x.connectionId);
    expect(heard).toEqual([['doc.1', true], ['doc.1', false]]);
  });
});
