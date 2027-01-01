/**
 * Presence (docs/PRESENCE.md): the runtime in memory and on several instances
 * sharing a transport (a fake one: every send reaches every other instance),
 * and the wire against a real gateway.
 */
import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { WebSocket } from 'ws';
import { Presence } from '../src/presence.js';
import { presenceRules } from '../src/presence-rules.js';
import type { ClusterMessage } from '../src/cluster-route.js';
import type { Cluster } from '../src/cluster.js';
import { createConnection, removeConnection, type ConnectionEntry } from '../src/connections.js';
import { addSubscription } from '../src/topics.js';
import { defaultHooks, lazyBody, type Context } from '../src/hooks.js';
import type { ResolvedRoute } from '../src/proxy.js';
import { startServer, type StartServerResult } from '../src/server.js';

const route: ResolvedRoute = { ...defaultHooks, backend: 'default' };
const reqCtx: Context = { method: 'GET', path: '/', headers: {}, backend: 'default', ...lazyBody(async () => Buffer.alloc(0)) };
type Frame = Record<string, unknown>;
interface Conn { entry: ConnectionEntry; frames: Frame[] }
const opened: ConnectionEntry[] = [];
function conn(principal?: string): Conn {
  const frames: Frame[] = [];
  const entry = createConnection(route, reqCtx, (data) => frames.push(JSON.parse(data) as Frame), 'ws');
  if (principal) entry.principal = { id: principal };
  opened.push(entry);
  return { entry, frames };
}
afterEach(() => {
  for (const entry of opened.splice(0)) removeConnection(entry.connectionId);
});
/**
 * Subscribe as the gateway does, a millisecond after the last: members are
 * ordered by when they joined (`since`, then connection id). The clock is read
 * again AFTER the join: the join takes its own `since`, and a millisecond can
 * pass between the two reads, so a clock read before it let the next joiner
 * share its `since` and sort before it by a random id (a flake under load).
 */
let lastJoin = 0;
const enter = (p: Presence, c: Conn, topic: string) => {
  while (Date.now() <= lastJoin) { /* the next millisecond */ }
  addSubscription(c.entry.connectionId, topic);
  p.join(c.entry, topic);
  lastJoin = Date.now();
};
const presenceFrames = (c: Conn) => c.frames.filter((f) => f.action === 'presence');
const ids = (members: { connectionId: string }[]) => members.map((m) => m.connectionId);
const rules = presenceRules({ topics: { 'doc.*': { maxDataBytes: 64 } } });

describe('presence in memory (one instance)', () => {
  it('⚠ a joiner is sent the full list; the others are sent the change; data updates reach every member; leaving is told', () => {
    const p = new Presence({ rules, tag: 'one', intervalMs: 50, leaseMs: 150 });
    expect(p.mode).toBe('memory');
    const a = conn('alice'); const b = conn();
    enter(p, a, 'doc.1');
    expect(presenceFrames(a)).toEqual([{ topic: 'doc.1', action: 'presence', members: [expect.objectContaining({ connectionId: a.entry.connectionId, principal: 'alice' })], '$gatecast': true }]);
    enter(p, b, 'doc.1');
    expect(presenceFrames(b)).toHaveLength(1);
    expect(ids(presenceFrames(b)[0].members as { connectionId: string }[])).toEqual([a.entry.connectionId, b.entry.connectionId]);
    expect(presenceFrames(a)[1]).toEqual({ topic: 'doc.1', action: 'presence', join: [expect.objectContaining({ connectionId: b.entry.connectionId })], '$gatecast': true });
    expect(presenceFrames(a)[1].join).toEqual([{ connectionId: b.entry.connectionId, since: expect.any(Number) }]);

    expect(p.set(b.entry.connectionId, 'doc.1', { cursor: 3 })).toEqual({ ok: true });
    const update = { topic: 'doc.1', action: 'presence', update: [{ connectionId: b.entry.connectionId, since: expect.any(Number), data: { cursor: 3 } }], '$gatecast': true };
    expect(presenceFrames(a).at(-1)).toEqual(update);
    expect(presenceFrames(b).at(-1), 'the setter too').toEqual(update);
    expect(p.set(b.entry.connectionId, 'doc.1', { cursor: 3 }), 'the same again').toEqual({ ok: true });
    expect(presenceFrames(a)).toHaveLength(3);

    expect(p.set(b.entry.connectionId, 'doc.1', 'x'.repeat(70))).toEqual({ error: 'too_large' });
    expect(p.set(b.entry.connectionId, 'doc.1', undefined)).toEqual({ error: 'invalid' });
    expect(p.set(b.entry.connectionId, 'doc.2', 1)).toEqual({ error: 'not_member' });
    expect(p.set(b.entry.connectionId, 'chat.1', 1)).toEqual({ error: 'not_member' });

    p.leave(b.entry.connectionId, 'doc.1');
    expect(presenceFrames(a).at(-1)).toEqual({ topic: 'doc.1', action: 'presence', leave: [b.entry.connectionId], '$gatecast': true });
    expect(ids(p.members('doc.1'))).toEqual([a.entry.connectionId]);
    p.disconnected(a.entry);
    expect(p.members('doc.1')).toEqual([]);
  });

  it('null clears the data; a revoked subscription leaves', () => {
    const p = new Presence({ rules, tag: 'one', intervalMs: 50, leaseMs: 150 });
    const a = conn(); const b = conn();
    enter(p, a, 'doc.1'); enter(p, b, 'doc.1');
    p.set(a.entry.connectionId, 'doc.1', { n: 1 });
    p.set(a.entry.connectionId, 'doc.1', null);
    expect(presenceFrames(b).at(-1)).toEqual({ topic: 'doc.1', action: 'presence', update: [{ connectionId: a.entry.connectionId, since: expect.any(Number) }], '$gatecast': true });
    p.revoked(a.entry, ['doc.1']);
    expect(presenceFrames(b).at(-1)).toEqual({ topic: 'doc.1', action: 'presence', leave: [a.entry.connectionId], '$gatecast': true });
  });
});

/** Instances on one fake transport. */
function fakeFleet() {
  const listeners = new Map<string, (m: ClusterMessage) => void>();
  const silent = new Set<string>();
  const sent: ClusterMessage[] = [];
  const cluster = (tag: string): Cluster => ({
    tag,
    active: true,
    onMessage(listener: (m: ClusterMessage) => void) { listeners.set(tag, listener); return () => listeners.delete(tag); },
    async send(message: ClusterMessage) {
      if (silent.has(tag)) return;
      sent.push(message);
      for (const [other, l] of listeners) if (other !== tag) l(message);
    },
  }) as unknown as Cluster;
  return { cluster, sent, cut: (tag: string) => { listeners.delete(tag); silent.add(tag); } };
}

describe('presence on several instances (the transport)', () => {
  const started: Presence[] = [];
  afterEach(() => { for (const p of started.splice(0)) p.stop(); });
  const instance = (fleet: ReturnType<typeof fakeFleet>, tag: string, intervalMs = 40) => {
    const p = new Presence({ rules, tag, cluster: fleet.cluster(tag), intervalMs, leaseMs: 150 });
    p.start();
    started.push(p);
    return p;
  };

  it('⚠ members and data on one instance reach the members of another, and leaving does too', async () => {
    const fleet = fakeFleet();
    const one = instance(fleet, 'one'); const two = instance(fleet, 'two');
    expect(one.mode).toBe('transport');
    const a = conn(); const b = conn();
    enter(one, a, 'doc.1');
    enter(two, b, 'doc.1');
    expect(ids(presenceFrames(b)[0].members as { connectionId: string }[])).toEqual([a.entry.connectionId, b.entry.connectionId]);
    expect(presenceFrames(a).at(-1)).toEqual({ topic: 'doc.1', action: 'presence', join: [expect.objectContaining({ connectionId: b.entry.connectionId })], '$gatecast': true });
    one.set(a.entry.connectionId, 'doc.1', { name: 'Ann' });
    expect(presenceFrames(b).at(-1)).toMatchObject({ update: [{ connectionId: a.entry.connectionId, data: { name: 'Ann' } }] });
    expect(two.members('doc.1').find((m) => m.connectionId === a.entry.connectionId)?.data).toEqual({ name: 'Ann' });
    one.leave(a.entry.connectionId, 'doc.1');
    expect(presenceFrames(b).at(-1)).toEqual({ topic: 'doc.1', action: 'presence', leave: [a.entry.connectionId], '$gatecast': true });
  });

  it('⚠ an instance that goes silent is dropped after the lease, and its members leave', async () => {
    const fleet = fakeFleet();
    const one = instance(fleet, 'one'); const two = instance(fleet, 'two');
    const a = conn(); const b = conn();
    enter(one, a, 'doc.1');
    enter(two, b, 'doc.1');
    fleet.cut('one');
    await new Promise((r) => setTimeout(r, 60));
    expect(ids(two.members('doc.1')), 'still within the lease').toContain(a.entry.connectionId);
    await new Promise((r) => setTimeout(r, 250));
    expect(ids(two.members('doc.1'))).toEqual([b.entry.connectionId]);
    expect(presenceFrames(b).at(-1)).toEqual({ topic: 'doc.1', action: 'presence', leave: [a.entry.connectionId], '$gatecast': true });
  });

  it('⚠ a late instance learns the others from their full lists, sent in parts of at most 6000 bytes', async () => {
    const fleet = fakeFleet();
    const one = instance(fleet, 'one');
    const many: Conn[] = [];
    for (let i = 0; i < 80; i++) {
      const c = conn(`principal-${i}-${'x'.repeat(40)}`);
      many.push(c);
      enter(one, c, 'doc.big');
      one.set(c.entry.connectionId, 'doc.big', { n: i, pad: 'y'.repeat(30) });
    }
    const two = instance(fleet, 'two');
    await new Promise((r) => setTimeout(r, 120));
    const messages = fleet.sent.filter((m) => m.op === 'presence' && m.from === 'one' && m.full === true);
    expect(messages.some((m) => m.parts !== undefined), 'a full list went in parts').toBe(true);
    for (const m of fleet.sent) expect(Buffer.byteLength(JSON.stringify(m))).toBeLessThanOrEqual(6000);
    expect(two.members('doc.big')).toEqual(one.members('doc.big'));
    expect(two.members('doc.big')).toHaveLength(80);
  });
});

// ── The wire, against a real gateway ─────────────────────────────────────

async function socket(url: string): Promise<{ send(f: Frame): void; next(match?: (f: Frame) => boolean): Promise<Frame>; close(): void; id: string }> {
  const ws = new WebSocket(url, 'gatecast.json.v1');
  const queue: Frame[] = [];
  const waiters: { match: (f: Frame) => boolean; resolve: (f: Frame) => void }[] = [];
  ws.onmessage = (e) => {
    const frame = JSON.parse(String(e.data)) as Frame;
    const i = waiters.findIndex((w) => w.match(frame));
    if (i >= 0) waiters.splice(i, 1)[0].resolve(frame); else queue.push(frame);
  };
  await new Promise<void>((resolve, reject) => { ws.onopen = () => resolve(); ws.onerror = () => reject(new Error(`ws ${url}`)); });
  const next = (match: (f: Frame) => boolean = () => true) => {
    const i = queue.findIndex(match);
    if (i >= 0) return Promise.resolve(queue.splice(i, 1)[0]);
    return new Promise<Frame>((resolve, reject) => {
      const t = setTimeout(() => reject(new Error('no frame within 3s')), 3000);
      waiters.push({ match, resolve: (f) => { clearTimeout(t); resolve(f); } });
    });
  };
  const hello = await next();
  return { send: (f) => ws.send(JSON.stringify(f)), next, close: () => ws.close(), id: hello.connectionId as string };
}

describe('presence on the wire', () => {
  let server: StartServerResult;
  let dir: string;
  let ws: string;
  beforeAll(async () => {
    dir = mkdtempSync(join(tmpdir(), 'gatecast-presence-'));
    writeFileSync(join(dir, 'a.js'), `export default { name: 'docs', shouldHandle: '/docs', auth: false, messaging: true,
      onTopicAuth: (ctx) => !(ctx.action === 'publish' && ctx.connection.headers?.['x-reader'] === '1'),
      presence: { topics: { 'doc.*': { maxDataBytes: 32 }, 'room.*': { data: 'all' } } } };`);
    server = await startServer({ port: 0, logPrefix: 'presence', handlersDir: dir, builtinPlugins: false, backends: { default: 'http://127.0.0.1:9' }, connectionMetadata: { headers: ['x-reader'] } });
    ws = `ws://127.0.0.1:${(server.server.address() as AddressInfo).port}/docs`;
  });
  afterAll(async () => {
    await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    rmSync(dir, { recursive: true, force: true });
  });

  it('⚠ subscribe sends the list; others get the join; set updates everyone; unsubscribe and close are leaves', async () => {
    const a = await socket(ws);
    const b = await socket(ws);
    a.send({ topic: 'doc.1', action: 'subscribe', _ref: 's' });
    expect(await a.next((f) => f.action === 'presence')).toEqual({ topic: 'doc.1', action: 'presence', members: [{ connectionId: a.id, since: expect.any(Number) }], '$gatecast': true });
    expect(await a.next((f) => f._ref === 's')).toMatchObject({ action: 'subscribed' });
    await new Promise((r) => setTimeout(r, 5)); // a later millisecond: members are ordered by when they joined
    b.send({ topic: 'doc.1', action: 'subscribe', _ref: 's' });
    expect((await b.next((f) => f.action === 'presence')).members).toEqual([{ connectionId: a.id, since: expect.any(Number) }, { connectionId: b.id, since: expect.any(Number) }]);
    expect(await a.next((f) => f.action === 'presence')).toEqual({ topic: 'doc.1', action: 'presence', join: [{ connectionId: b.id, since: expect.any(Number) }], '$gatecast': true });

    b.send({ topic: 'doc.1', action: 'presence', data: { cursor: 7 }, _ref: 'p1' });
    expect(await b.next((f) => f._ref === 'p1')).toEqual({ topic: 'doc.1', action: 'presence', _ref: 'p1', ok: true });
    expect(await a.next((f) => f.action === 'presence')).toEqual({ topic: 'doc.1', action: 'presence', update: [{ connectionId: b.id, since: expect.any(Number), data: { cursor: 7 } }], '$gatecast': true });
    expect(await server.presence('doc.1')).toEqual([{ connectionId: a.id, since: expect.any(Number) }, { connectionId: b.id, since: expect.any(Number), data: { cursor: 7 } }]);

    b.send({ topic: 'doc.1', action: 'presence', data: 'x'.repeat(40), _ref: 'p2' });
    expect(await b.next((f) => f._ref === 'p2')).toEqual({ topic: 'doc.1', action: 'error', _ref: 'p2', error: 'too_large' });
    b.send({ topic: 'doc.2', action: 'presence', data: 1, _ref: 'p3' });
    expect(await b.next((f) => f._ref === 'p3')).toEqual({ topic: 'doc.2', action: 'error', _ref: 'p3', error: 'not_member' });

    b.send({ topic: 'doc.1', action: 'unsubscribe', _ref: 'u' });
    expect(await a.next((f) => f.action === 'presence')).toEqual({ topic: 'doc.1', action: 'presence', leave: [b.id], '$gatecast': true });
    b.close();
    const c = await socket(ws);
    c.send({ topic: 'doc.1', action: 'subscribe', _ref: 's' });
    await a.next((f) => f.action === 'presence');
    c.close();
    expect(await a.next((f) => f.action === 'presence')).toEqual({ topic: 'doc.1', action: 'presence', leave: [c.id], '$gatecast': true });
    a.close();
  });

  it('⚠ data: writers only by default (the publish decision); a rule with data: all lets readers set', async () => {
    // A reader: its publish is refused (the header is in the connection's metadata).
    const r = await (async () => {
      const raw = new WebSocket(ws, 'gatecast.json.v1', { headers: { 'x-reader': '1' } });
      const frames: Frame[] = [];
      raw.onmessage = (e) => frames.push(JSON.parse(String(e.data)) as Frame);
      await new Promise<void>((resolve) => { raw.onopen = () => resolve(); });
      const wait = async (match: (f: Frame) => boolean) => {
        for (let i = 0; i < 300; i++) { const f = frames.find(match); if (f) return f; await new Promise((x) => setTimeout(x, 10)); }
        throw new Error('no frame');
      };
      return { send: (f: Frame) => raw.send(JSON.stringify(f)), wait, close: () => raw.close() };
    })();
    r.send({ topic: 'doc.9', action: 'subscribe', _ref: 's' });
    await r.wait((f) => f._ref === 's');
    r.send({ topic: 'doc.9', action: 'presence', data: { here: true }, _ref: 'p' });
    expect(await r.wait((f) => f._ref === 'p')).toMatchObject({ action: 'error', data: 'Forbidden' });
    r.send({ topic: 'room.9', action: 'subscribe', _ref: 's2' });
    await r.wait((f) => f._ref === 's2');
    r.send({ topic: 'room.9', action: 'presence', data: { here: true }, _ref: 'p2' });
    expect(await r.wait((f) => f._ref === 'p2')).toEqual({ topic: 'room.9', action: 'presence', _ref: 'p2', ok: true });
    r.close();
  });

  it('a topic without presence: action presence is an ordinary publish; a pattern subscriber is no member', async () => {
    const a = await socket(ws);
    a.send({ topic: 'chat.1', action: 'subscribe', _ref: 's' });
    await a.next((f) => f._ref === 's');
    a.send({ topic: 'doc.*', action: 'subscribe', _ref: 's2' });
    expect(await a.next((f) => f._ref === 's2')).toMatchObject({ action: 'subscribed' });
    a.send({ topic: 'chat.1', action: 'presence', data: 1, _ref: 'p' });
    expect(await a.next((f) => f._ref === 'p')).toMatchObject({ action: 'published' });
    expect(await server.presence('doc.*')).toEqual([]);
    expect(await server.presence('chat.1')).toEqual([]);
    a.close();
  });
});
