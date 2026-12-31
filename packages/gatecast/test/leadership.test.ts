/**
 * Topic leadership (docs/LEADERSHIP.md): the rules held to
 * `fixtures/leadership.json` (the Rust twin and the Lua script's live tests
 * read the same file); the runtime in memory and transport-only modes (two
 * instances joined by a fake cluster); and a server answering subscribes with
 * the leader and pushing changes over the raw protocol.
 */
import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import { readFileSync } from 'node:fs';
import { createServer as createNetServer } from 'node:net';

import {
  boardJoin, boardLeave, boardReap, boardRead, emptyBoard, graceHold, leadershipKeys, leadershipRules, pickLeader, ruleFor, wireLeader,
  type Board, type Member, type Outcome,
} from '../src/leadership-rules.js';
import { Leadership, leadershipScript, type LeaderChange } from '../src/leadership.js';
import { clusterNeeded, type ClusterMessage } from '../src/cluster-route.js';
import type { Cluster } from '../src/cluster.js';
import { createConnection, removeConnection, type ConnectionEntry } from '../src/connections.js';
import { addSubscription } from '../src/topics.js';
import { defaultHooks, lazyBody, type Context } from '../src/hooks.js';
import type { ResolvedRoute } from '../src/proxy.js';
import { startServer, type StartServerResult } from '../src/server.js';

type Step =
  | { op: 'join'; member: { connectionId: string; principal?: string; eligible: boolean; instance: string }; now: number; join?: number; outcome: Outcome }
  | { op: 'leave'; connectionId: string; holdUntil?: number; now: number; outcome: Outcome }
  | { op: 'reap'; dead: string[]; now: number; outcome: Outcome }
  | { op: 'read'; outcome: Outcome };

const fixture = JSON.parse(readFileSync(new URL('./fixtures/leadership.json', import.meta.url), 'utf8')) as {
  rules: { option: unknown; rules?: unknown; error?: string }[];
  ruleFor: { option: string; rules: ReturnType<typeof leadershipRules>; cases: { topic: string; pattern: string | null }[] };
  pick: { members: Member[]; now: number; leader: string | null }[];
  grace: { isLeader: boolean; principal: string | null; graceMs: number; now: number; holdUntil: number | null }[];
  keys: { keyBase: string; topic: string; keys: string[] }[];
  boards: { name: string; redis: boolean; steps: Step[] }[];
  wire: { leader: { connectionId: string; principal?: string } | null; term: number; recipient: string; wire: unknown }[];
};

describe('the leadership rules (fixtures/leadership.json)', () => {
  it('the route option parses, or names what is wrong', () => {
    for (const c of fixture.rules) {
      if (c.error) expect(() => leadershipRules(c.option), JSON.stringify(c.option)).toThrow(c.error);
      else expect(leadershipRules(c.option)).toEqual(c.rules);
    }
    expect(leadershipRules(undefined)).toEqual([]);
  });

  it('the first matching glob leads an exact topic, never a pattern', () => {
    expect(leadershipRules(JSON.parse(fixture.ruleFor.option))).toEqual(fixture.ruleFor.rules);
    for (const c of fixture.ruleFor.cases) expect(ruleFor(fixture.ruleFor.rules, c.topic)?.pattern ?? null, c.topic).toBe(c.pattern);
  });

  it('who leads', () => {
    for (const c of fixture.pick) expect(pickLeader(c.members, c.now)?.connectionId ?? null, JSON.stringify(c.members)).toBe(c.leader);
  });

  it('grace holds only a leader with a principal', () => {
    for (const c of fixture.grace) expect(graceHold(c.isLeader, c.principal ?? undefined, c.graceMs, c.now) ?? null).toBe(c.holdUntil);
  });

  it('Redis keys share the topic\'s hash tag', () => {
    for (const c of fixture.keys) expect(leadershipKeys(c.keyBase, c.topic)).toEqual(c.keys);
  });

  it('the state machine, step by step', () => {
    for (const scenario of fixture.boards) {
      const board: Board = emptyBoard();
      scenario.steps.forEach((step, n) => {
        const got = step.op === 'join' ? boardJoin(board, step.member, step.now, step.join)
          : step.op === 'leave' ? boardLeave(board, step.connectionId, step.holdUntil, step.now)
          : step.op === 'reap' ? boardReap(board, step.dead, step.now)
          : boardRead(board);
        expect(got, `${scenario.name}, step ${n}`).toEqual(step.outcome);
      });
    }
  });

  it('what a client is told', () => {
    for (const c of fixture.wire) expect(wireLeader(c.leader ?? undefined, c.term, c.recipient)).toEqual(c.wire);
  });

  it('turns the cluster on, and the script is the Rust crate\'s file', () => {
    expect(clusterNeeded([{ leadership: { topics: { 'doc.*': {} } } }])).toBe(true);
    expect(clusterNeeded([{ messaging: true }])).toBe(false);
    expect(leadershipScript()).toBe(readFileSync(new URL('../../../crates/gatecast-core/src/leadership.lua', import.meta.url), 'utf8'));
  });
});

// ── The runtime ──────────────────────────────────────────────────────────

const route: ResolvedRoute = { ...defaultHooks, backend: 'default' };
const reqCtx: Context = { method: 'GET', path: '/', headers: {}, backend: 'default', ...lazyBody(async () => Buffer.alloc(0)) };

interface Conn { entry: ConnectionEntry; frames: Record<string, unknown>[] }
const opened: ConnectionEntry[] = [];
function conn(principal?: string): Conn {
  const frames: Record<string, unknown>[] = [];
  const entry = createConnection(route, reqCtx, (data) => frames.push(JSON.parse(data) as Record<string, unknown>), 'ws');
  if (principal) entry.principal = { id: principal };
  opened.push(entry);
  return { entry, frames };
}
afterEach(() => {
  for (const entry of opened.splice(0)) removeConnection(entry.connectionId);
});

/** Subscribe as the gateway does: the subscription, then the place. */
async function subscribe(lead: Leadership, c: Conn, topic: string, eligible = true) {
  addSubscription(c.entry.connectionId, topic);
  return lead.join(c.entry, topic, eligible);
}

const leaderFrames = (c: Conn) => c.frames.filter((f) => f.action === 'leader');
const rules = leadershipRules({ topics: { 'doc.*': { graceMs: 200 } } });

describe('leadership in memory (one instance)', () => {
  it('⚠ the first eligible subscriber leads; an orderly leave hands over at once, and subscribers are told', async () => {
    const lead = new Leadership({ rules, tag: 'one', intervalMs: 50, leaseMs: 150 });
    const changes: LeaderChange[] = [];
    lead.on((change) => changes.push(change));
    const a = conn(); const b = conn(); const reader = conn();
    expect(await subscribe(lead, reader, 'doc.1', false)).toBeNull();
    expect(await subscribe(lead, a, 'doc.1')).toEqual({ connectionId: a.entry.connectionId, term: 1, you: true });
    expect(leaderFrames(reader)).toEqual([{ topic: 'doc.1', action: 'leader', leader: { connectionId: a.entry.connectionId, term: 1, you: false } }]);
    expect(await subscribe(lead, b, 'doc.1')).toEqual({ connectionId: a.entry.connectionId, term: 1, you: false });
    await lead.leave(a.entry.connectionId, 'doc.1', false);
    expect(leaderFrames(b).at(-1)).toEqual({ topic: 'doc.1', action: 'leader', leader: { connectionId: b.entry.connectionId, term: 2, you: true } });
    expect(await lead.leader('doc.1')).toEqual({ connectionId: b.entry.connectionId, term: 2 });
    expect(changes.map((c) => [c.leader?.connectionId ?? null, c.previous?.connectionId ?? null])).toEqual([
      [a.entry.connectionId, null], [b.entry.connectionId, a.entry.connectionId],
    ]);
    await lead.leave(b.entry.connectionId, 'doc.1', false);
    expect(leaderFrames(reader).at(-1)).toEqual({ topic: 'doc.1', action: 'leader', leader: null });
  });

  it('⚠ grace: a leader that disconnects keeps its place; its principal reclaims it on a new connection', async () => {
    const lead = new Leadership({ rules, tag: 'one', intervalMs: 50, leaseMs: 150 });
    const a = conn('ann'); const b = conn('bob');
    await subscribe(lead, a, 'doc.1');
    await subscribe(lead, b, 'doc.1');
    lead.disconnected(a.entry);
    await new Promise((r) => setTimeout(r, 10));
    expect((await lead.leader('doc.1'))?.connectionId).toBe(a.entry.connectionId);
    const again = conn('ann');
    expect(await subscribe(lead, again, 'doc.1')).toEqual({ connectionId: again.entry.connectionId, principal: 'ann', term: 2, you: true });
    expect(leaderFrames(b).at(-1)?.leader).toMatchObject({ connectionId: again.entry.connectionId, you: false });
  });

  it('grace runs out: the next member leads', async () => {
    const lead = new Leadership({ rules, tag: 'one', intervalMs: 50, leaseMs: 150 });
    const a = conn('ann'); const b = conn('bob');
    await subscribe(lead, a, 'doc.1');
    await subscribe(lead, b, 'doc.1');
    lead.disconnected(a.entry);
    await new Promise((r) => setTimeout(r, 300));
    expect((await lead.leader('doc.1'))?.connectionId).toBe(b.entry.connectionId);
    expect(leaderFrames(b).at(-1)?.leader).toMatchObject({ connectionId: b.entry.connectionId, you: true, term: 2 });
  });

  it('revocation leaves at once, with no grace', async () => {
    const lead = new Leadership({ rules, tag: 'one', intervalMs: 50, leaseMs: 150 });
    const a = conn('ann'); const b = conn('bob');
    await subscribe(lead, a, 'doc.1');
    await subscribe(lead, b, 'doc.1');
    lead.revoked(a.entry, ['doc.1']);
    await new Promise((r) => setTimeout(r, 10));
    expect((await lead.leader('doc.1'))?.connectionId).toBe(b.entry.connectionId);
  });

  it('a pattern subscription is never led, nor told', async () => {
    const lead = new Leadership({ rules, tag: 'one', intervalMs: 50, leaseMs: 150 });
    expect(lead.ruleFor('doc.*')).toBeUndefined();
    const watcher = conn(); const a = conn();
    addSubscription(watcher.entry.connectionId, 'doc.*');
    await subscribe(lead, a, 'doc.1');
    expect(leaderFrames(watcher)).toEqual([]);
  });
});

/** Instances on one fake transport: every `send` reaches every other instance's listeners. */
function fakeFleet() {
  const listeners = new Map<string, (m: ClusterMessage) => void>();
  const silent = new Set<string>();
  const cluster = (tag: string): Cluster => ({
    tag,
    active: true,
    onMessage(listener: (m: ClusterMessage) => void) { listeners.set(tag, listener); return () => listeners.delete(tag); },
    async send(message: ClusterMessage) {
      if (silent.has(tag)) return;
      for (const [other, l] of listeners) if (other !== tag) l(message);
    },
    async goneByLease() { return undefined; },
  }) as unknown as Cluster;
  // Cut off: hears nothing and is heard no more, as a killed instance.
  return { cluster, cut: (tag: string) => { listeners.delete(tag); silent.add(tag); } };
}

describe('leadership without Redis on several instances (transport only, eventually agreed)', () => {
  const started: Leadership[] = [];
  afterEach(async () => { for (const l of started.splice(0)) await l.stop(); });
  const instance = (fleet: ReturnType<typeof fakeFleet>, tag: string) => {
    const lead = new Leadership({ rules, tag, cluster: fleet.cluster(tag), intervalMs: 40, leaseMs: 150 });
    lead.start();
    started.push(lead);
    return lead;
  };

  it('⚠ both instances agree on the member subscribed longest, and hand over on an orderly leave', async () => {
    const fleet = fakeFleet();
    const one = instance(fleet, 'one'); const two = instance(fleet, 'two');
    expect(one.mode).toBe('transport');
    const a = conn(); const b = conn();
    await subscribe(one, a, 'doc.1');
    await new Promise((r) => setTimeout(r, 5));
    expect(await subscribe(two, b, 'doc.1')).toMatchObject({ connectionId: a.entry.connectionId, you: false });
    expect((await one.leader('doc.1'))?.connectionId).toBe(a.entry.connectionId);
    await one.leave(a.entry.connectionId, 'doc.1', false);
    expect((await two.leader('doc.1'))?.connectionId).toBe(b.entry.connectionId);
    expect(leaderFrames(b).at(-1)?.leader).toMatchObject({ connectionId: b.entry.connectionId, you: true });
  });

  it('⚠ an instance that goes silent is dropped after the lease, and its leader with it', async () => {
    const fleet = fakeFleet();
    const one = instance(fleet, 'one'); const two = instance(fleet, 'two');
    const a = conn(); const b = conn();
    await subscribe(one, a, 'doc.1');
    await new Promise((r) => setTimeout(r, 5));
    await subscribe(two, b, 'doc.1');
    fleet.cut('one');
    await new Promise((r) => setTimeout(r, 60));
    expect((await two.leader('doc.1'))?.connectionId, 'still within the lease').toBe(a.entry.connectionId);
    await new Promise((r) => setTimeout(r, 250));
    expect((await two.leader('doc.1'))?.connectionId).toBe(b.entry.connectionId);
  });
});

// ── Over the raw protocol ────────────────────────────────────────────────

async function freePort(): Promise<number> {
  const s = createNetServer();
  await new Promise<void>((resolve) => s.listen(0, '127.0.0.1', () => resolve()));
  const port = (s.address() as { port: number }).port;
  await new Promise((r) => s.close(r));
  return port;
}

async function until(check: () => boolean, what = 'condition'): Promise<void> {
  for (let i = 0; i < 300 && !check(); i++) await new Promise((r) => setTimeout(r, 10));
  if (!check()) throw new Error(`timed out waiting for ${what}`);
}

type Frame = Record<string, unknown>;
async function socket(url: string) {
  const ws = new WebSocket(url, 'gatecast.json.v1');
  const frames: Frame[] = [];
  ws.onmessage = (e) => frames.push(JSON.parse(String(e.data)) as Frame);
  await new Promise<void>((resolve, reject) => { ws.onopen = () => resolve(); ws.onerror = () => reject(new Error(url)); });
  await until(() => frames.length > 0, 'greeting');
  const hello = frames.shift()!;
  const reply = async (frame: Frame): Promise<Frame> => {
    ws.send(JSON.stringify(frame));
    await until(() => frames.some((f) => f._ref === frame._ref), `reply ${String(frame._ref)}`);
    return frames.find((f) => f._ref === frame._ref)!;
  };
  return { id: hello.connectionId as string, frames, reply, close: () => ws.close() };
}

describe('a server with leadership (memory, the raw protocol)', () => {
  let server: StartServerResult;
  let port: number;
  const readers = new Set<string>();
  const changes: LeaderChange[] = [];

  beforeAll(async () => {
    port = await freePort();
    server = await startServer({
      port,
      logPrefix: 'leadership-test',
      handlersDir: false,
      builtinPlugins: false,
      backends: { default: 'http://127.0.0.1:9' },
      hooks: {
        messaging: true,
        leadership: { topics: { 'doc.*': {} } },
        onTopicAuth: (ctx) => ctx.action !== 'publish' || !readers.has(ctx.connection.connectionId),
      },
    });
    server.on('leader', (change) => { changes.push(change); });
  });
  afterAll(async () => { await server?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }); });

  it('⚠ the subscribe reply names the leader; a change is pushed to exact subscribers; a reader never leads', async () => {
    const reader = await socket(`ws://127.0.0.1:${port}/`);
    readers.add(reader.id);
    expect((await reader.reply({ topic: 'doc.9', action: 'subscribe', _ref: 'r' })).leader).toBeNull();
    const a = await socket(`ws://127.0.0.1:${port}/`);
    expect(await a.reply({ topic: 'doc.9', action: 'subscribe', _ref: 'a' })).toMatchObject({ action: 'subscribed', leader: { connectionId: a.id, term: 1, you: true } });
    await until(() => reader.frames.some((f) => f.action === 'leader'), 'leader push');
    expect(reader.frames.find((f) => f.action === 'leader')).toEqual({ topic: 'doc.9', action: 'leader', leader: { connectionId: a.id, term: 1, you: false } });
    // A topic no rule leads: no `leader` at all.
    expect('leader' in (await a.reply({ topic: 'chat.1', action: 'subscribe', _ref: 'c' }))).toBe(false);
    expect(await server.leader('doc.9')).toEqual({ connectionId: a.id, term: 1 });
    expect(await server.leader('chat.1')).toBeNull();

    // Disconnecting hands over (no grace configured): the reader stays without a leader.
    const b = await socket(`ws://127.0.0.1:${port}/`);
    await b.reply({ topic: 'doc.9', action: 'subscribe', _ref: 'b' });
    a.close();
    await until(() => b.frames.some((f) => f.action === 'leader'), 'handover');
    expect(b.frames.find((f) => f.action === 'leader')).toEqual({ topic: 'doc.9', action: 'leader', leader: { connectionId: b.id, term: 2, you: true } });
    await b.reply({ topic: 'doc.9', action: 'unsubscribe', _ref: 'u' });
    await until(() => reader.frames.filter((f) => f.action === 'leader').length >= 3, 'no leader');
    expect(reader.frames.filter((f) => f.action === 'leader').at(-1)).toEqual({ topic: 'doc.9', action: 'leader', leader: null });
    expect(changes.map((c) => c.leader?.term ?? null)).toEqual([1, 2, null]);
    reader.close(); b.close();
  });

  it('refuses a malformed option, and leadership with the cluster forced off', async () => {
    await expect(startServer({
      port: 0, logPrefix: 'leadership-bad', handlersDir: false, builtinPlugins: false, backends: { default: 'http://127.0.0.1:9' },
      hooks: { messaging: true, leadership: { topics: { 'doc.*': { eligible: 'readers' as never } } } },
    })).rejects.toThrow(/route "hooks": leadership.topics\["doc.\*"\].eligible must be/);
    await expect(startServer({
      port: 0, logPrefix: 'leadership-off', handlersDir: false, builtinPlugins: false, backends: { default: 'http://127.0.0.1:9' },
      hooks: { messaging: true, leadership: { topics: { 'doc.*': {} } } }, cluster: false,
    })).rejects.toThrow(/leadership needs the cluster/);
  });
});
