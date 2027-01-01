/**
 * Peer mesh, server side: who may join, who sees which signal, and that a
 * member who stops being allowed is cut off from its peers too.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { lazyBody, defaultHooks, type Context } from '../src/hooks.js';
import { tryHandlePubSub, forgetTopicDecisions, type PubSubServerHooks } from '../src/pubsub-handler.js';
import { createConnection, removeConnection, type ConnectionEntry } from '../src/connections.js';
import { addSubscription, clearSubscriptions, revokeSubscriptions } from '../src/topics.js';
import { configurePeerMesh, signalEligible, type SignalMessage } from '../src/peer-mesh.js';
import { publishToSubscribers } from '../src/publish.js';
import type { ResolvedRoute } from '../src/proxy.js';
import type { Principal } from '../src/auth/types.js';

const reqCtx = (principal?: Principal): Context => ({
  method: 'GET', path: '/', headers: {}, backend: 'default', principal, ...lazyBody(async () => Buffer.alloc(0)),
});
const ids: string[] = [];
function member(name: string, route: Partial<ResolvedRoute> = {}): ConnectionEntry & { pushed: () => Record<string, unknown>[] } {
  const push = vi.fn();
  const entry = createConnection({ ...defaultHooks, backend: 'default', ...route }, reqCtx({ id: name, claims: { sub: name } }), push, 'ws');
  ids.push(entry.connectionId);
  return Object.assign(entry, { pushed: () => push.mock.calls.map((c) => JSON.parse(c[0] as string) as Record<string, unknown>) });
}
const buf = (obj: Record<string, unknown>) => Buffer.from(JSON.stringify(obj));
const none: PubSubServerHooks = {};
const signal = (c: ConnectionEntry, body: Record<string, unknown>) =>
  tryHandlePubSub(c.route, c.connectionId, buf({ topic: 'doc.1', action: 'signal', ...body }), none);
const signalsTo = (c: { pushed: () => Record<string, unknown>[] }) => c.pushed().filter((m) => m.action === 'signal');

let forwarded: Array<{ topic: string; message: SignalMessage }>;
beforeEach(() => {
  forwarded = [];
  configurePeerMesh({ iceServers: [{ urls: 'stun:stun.example.com:3478' }], candidates: 'lan' }, (topic, message) => forwarded.push({ topic, message }));
});
afterEach(() => {
  for (const id of ids) { clearSubscriptions(id); removeConnection(id); }
  ids.length = 0;
  forgetTopicDecisions();
  configurePeerMesh(undefined);
});

describe('joining a mesh', () => {
  it('needs the mesh enabled', async () => {
    configurePeerMesh(undefined);
    const a = member('alice');
    addSubscription(a.connectionId, 'doc.1');
    expect(await signal(a, { data: { type: 'hello' } })).toMatchObject({ action: 'error', data: 'Unsupported' });
  });

  it('⚠ needs a subscription to the topic — the read was authorized there', async () => {
    const a = member('alice');
    expect(await signal(a, { data: { type: 'hello' } })).toMatchObject({ action: 'error', data: 'Forbidden' });
  });

  it('⚠ the publish decision makes a WRITER or a read-only member — a reader joins to receive', async () => {
    const hook = vi.fn(({ action }: { action: string }) => action !== 'publish');
    const reader = member('reader', { onTopicAuth: hook });
    addSubscription(reader.connectionId, 'doc.1');
    expect(await signal(reader, { data: { type: 'hello' } })).toMatchObject({ action: 'signaled', data: { writer: false } });
    expect(hook).toHaveBeenCalledWith(expect.objectContaining({ action: 'publish', topic: 'doc.1' }));
    expect(reader.peerTopics?.get('doc.1')).toEqual({ writer: false });
  });

  it('⚠ a reader may not relay through the proxy', async () => {
    const reader = member('reader', { onTopicAuth: ({ action }) => action !== 'publish' });
    addSubscription(reader.connectionId, 'doc.1');
    await signal(reader, { data: { type: 'hello' } });
    expect(await signal(reader, { data: { type: 'relay', payload: 'x' } })).toMatchObject({ action: 'error', data: 'Forbidden' });
    // ...but may set up channels, which it needs in order to receive.
    expect(await signal(reader, { to: 'someone', data: { type: 'offer', sdp: 'v=0' } })).toMatchObject({ action: 'signaled' });
  });

  it('an unavailable authorizer refuses the join — the client retries rather than settling for read-only', async () => {
    const c = member('c', { onTopicAuth: ({ action }) => (action === 'publish' ? { allowed: false, reason: 'unavailable', retryAfterMs: 500 } : true) });
    addSubscription(c.connectionId, 'doc.1');
    expect(await signal(c, { data: { type: 'hello' } })).toMatchObject({ action: 'error', data: 'Unavailable', retryAfterMs: 500 });
    expect(c.peerTopics?.has('doc.1')).toBeFalsy();
  });

  it('answers with the connection id, ICE servers and candidate policy', async () => {
    const a = member('alice');
    addSubscription(a.connectionId, 'doc.1');
    expect(await signal(a, { data: { type: 'hello' }, _ref: 'r' })).toEqual({
      topic: 'doc.1', action: 'signaled', _ref: 'r',
      data: { connectionId: a.connectionId, writer: true, iceServers: [{ urls: 'stun:stun.example.com:3478' }], candidates: 'lan', recipients: 0 },
    });
  });

  it('refuses wildcard topics, unknown types and oversize signals', async () => {
    const a = member('alice');
    addSubscription(a.connectionId, 'doc.*');
    const r = (body: Record<string, unknown>, topic = 'doc.1') =>
      tryHandlePubSub(a.route, a.connectionId, buf({ topic, action: 'signal', ...body }), none);
    expect(await r({ data: { type: 'hello' } }, 'doc.*')).toMatchObject({ data: 'Invalid signal' });
    expect(await r({ data: { type: 'sabotage' } })).toMatchObject({ data: 'Invalid signal' });
    expect(await r({ data: { type: 'relay', payload: 'x'.repeat(70_000) } })).toMatchObject({ data: 'Invalid signal' });
  });

  it('⚠ the candidate policy is enforced here too: what it keeps back is refused, the rest is sent', async () => {
    const a = member('alice');
    addSubscription(a.connectionId, 'doc.1');
    await signal(a, { data: { type: 'hello' } });
    const cand = (address: string, typ = 'srflx') => ({ to: 'x', data: { type: 'candidate', candidate: { candidate: `candidate:1 1 udp 1 ${address} 9 typ ${typ}` } } });
    // lan (this suite's policy): host only.
    expect(await signal(a, cand('10.0.0.1', 'host'))).toMatchObject({ action: 'signaled' });
    expect(await signal(a, cand('10.0.0.1'))).toMatchObject({ action: 'error', data: 'Forbidden' });
    expect(await signal(a, { to: 'x', data: { type: 'offer', sdp: 'v=0\r\na=candidate:1 1 udp 1 203.0.113.1 9 typ srflx\r\n' } })).toMatchObject({ data: 'Forbidden' });
    configurePeerMesh({ candidates: 'private' });
    addSubscription(a.connectionId, 'doc.1');
    await signal(a, { data: { type: 'hello' } });
    expect(await signal(a, cand('10.0.0.1'))).toMatchObject({ action: 'signaled' });
    expect(await signal(a, cand('203.0.113.1'))).toMatchObject({ action: 'error', data: 'Forbidden' });
    configurePeerMesh({ candidates: 'none' });
    await signal(a, { data: { type: 'hello' } });
    expect(await signal(a, { to: 'x', data: { type: 'offer', sdp: 'v=0' } })).toMatchObject({ action: 'error', data: 'Forbidden' });
    expect(await signal(a, { data: { type: 'relay', payload: 'x' } })).toMatchObject({ action: 'signaled' });
  });

  it('refuses a candidate policy it does not know', () => {
    expect(() => configurePeerMesh({ candidates: 'LAN' as never })).toThrow(/"all", "lan", "private" or "none"/);
  });

  it('only members may send anything but hello', async () => {
    const a = member('alice');
    addSubscription(a.connectionId, 'doc.1');
    expect(await signal(a, { to: 'x', data: { type: 'offer', sdp: 'v=0' } })).toMatchObject({ data: 'Forbidden' });
  });
});

describe('who sees a signal', () => {
  async function trio() {
    const [a, b, c] = [member('alice'), member('bob'), member('carol')];
    for (const m of [a, b, c]) addSubscription(m.connectionId, 'doc.1');
    await signal(a, { data: { type: 'hello' } });
    await signal(b, { data: { type: 'hello' } });
    return { a, b, c };
  }

  it('a hello reaches members only — a subscriber that never joined sees nothing', async () => {
    const { a, b, c } = await trio();
    expect(signalsTo(a)).toHaveLength(1); // bob's hello
    expect(signalsTo(b)).toHaveLength(0); // alice's hello came before bob joined
    expect(signalsTo(c)).toHaveLength(0);
  });

  it('⚠ an addressed signal reaches the addressee only, stamped with the VERIFIED sender', async () => {
    const { a, b, c } = await trio();
    const d = member('dave');
    addSubscription(d.connectionId, 'doc.1');
    await signal(d, { data: { type: 'hello' } });
    await signal(a, { to: b.connectionId, from: 'forged', sender: 'mallory', writer: false, data: { type: 'offer', sdp: 'v=0' } });
    const offer = signalsTo(b).find((m) => (m.data as { type: string }).type === 'offer');
    expect(offer).toMatchObject({ topic: 'doc.1', from: a.connectionId, sender: 'alice', writer: true, to: b.connectionId });
    // Pushed as gatecast's own frame (the client reads a signal only with the field).
    expect(offer).toHaveProperty('$gatecast', true);
    expect(signalsTo(d).some((m) => (m.data as { type: string }).type === 'offer')).toBe(false);
    expect(signalsTo(c)).toHaveLength(0);
  });

  it('crosses pods through the transport, and arriving from it obeys the same filter', async () => {
    const { a, b, c } = await trio();
    await signal(a, { to: b.connectionId, data: { type: 'candidate', candidate: 'candidate:1 1 udp 1 10.0.0.1 9 typ host' } });
    const sent = forwarded.at(-1)!;
    expect(sent.message).toMatchObject({ from: a.connectionId, to: b.connectionId });
    // What crosses the transport is not marked; where it is pushed, it is.
    expect(sent.message).not.toHaveProperty('$gatecast');
    // As the transport would deliver it on another pod (here: the same registry).
    const before = signalsTo(c).length;
    const toB = signalsTo(b).length;
    expect(publishToSubscribers(sent.topic, { ...sent.message })).toBe(1);
    expect(signalsTo(c)).toHaveLength(before);
    expect(signalsTo(b)).toHaveLength(toB + 1);
    expect(signalsTo(b).at(-1)).toHaveProperty('$gatecast', true);
  });

  it('signalEligible: member, not the author, the addressee when addressed', () => {
    const e = { connectionId: 'b', peerTopics: new Map([['doc.1', { writer: true }]]) } as unknown as ConnectionEntry;
    const msg = (extra: Partial<SignalMessage>): SignalMessage => ({ topic: 'doc.1', action: 'signal', from: 'a', data: { type: 'relay' }, ...extra });
    expect(signalEligible(e, msg({}))).toBe(true);
    expect(signalEligible(e, msg({ to: 'b' }))).toBe(true);
    expect(signalEligible(e, msg({ to: 'c' }))).toBe(false);
    expect(signalEligible(e, msg({ from: 'b' }))).toBe(false);
    expect(signalEligible(e, msg({ topic: 'doc.2' }))).toBe(false);
  });
});

describe('leaving — peers are told, so they close the channel', () => {
  async function pair() {
    const [a, b] = [member('alice'), member('bob')];
    for (const m of [a, b]) addSubscription(m.connectionId, 'doc.1');
    await signal(a, { data: { type: 'hello' } });
    await signal(b, { data: { type: 'hello' } });
    return { a, b };
  }
  const byes = (c: { pushed: () => Record<string, unknown>[] }) =>
    signalsTo(c).filter((m) => (m.data as { type: string }).type === 'bye').map((m) => (m.data as { reason: string }).reason);

  it('on unsubscribe', async () => {
    const { a, b } = await pair();
    await tryHandlePubSub(b.route, b.connectionId, buf({ topic: 'doc.1', action: 'unsubscribe' }), none);
    expect(byes(a)).toEqual(['unsubscribed']);
    expect(b.peerTopics?.has('doc.1')).toBe(false);
  });

  it('⚠ on revocation — a revoked collaborator is cut off from peers, not only from the proxy', async () => {
    const { a, b } = await pair();
    revokeSubscriptions({ principalId: 'bob', pattern: ['doc.1', 'doc.1.**'] });
    expect(byes(a)).toEqual(['revoked']);
  });

  it('on disconnect', async () => {
    const { a, b } = await pair();
    clearSubscriptions(b.connectionId);
    removeConnection(b.connectionId);
    expect(byes(a)).toEqual(['disconnected']);
  });

  it('by saying bye', async () => {
    const { a, b } = await pair();
    expect(await signal(b, { data: { type: 'bye' } })).toMatchObject({ action: 'signaled' });
    expect(byes(a)).toEqual(['left']);
  });
});
