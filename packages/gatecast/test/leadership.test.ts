/**
 * Topic leadership (docs/LEADERSHIP.md): the rules held to
 * `fixtures/leadership.json` (the Rust twin and the Lua script's live tests
 * read the same file); the runtime in memory and transport-only modes (two
 * instances joined by a fake cluster); and a server answering subscribes with
 * the leader and pushing changes over the raw protocol.
 */
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { readFileSync } from 'node:fs';
import { createServer as createNetServer } from 'node:net';

import {
  boardGetState, boardJoin, frameIds, heldToRelease, boardLeave, boardReap, boardRead, boardSetState, emptyBoard, graceHold, joinWithState, joinWaits, leadershipKeys,
  leadershipRules, MEMBERS_MESSAGE_MAX_BYTES, membersMessages, mergeMemberParts, pickLeader, replyUrlAllowed, ruleFor, stateWantedFrame,
  TRANSFER_WAIT_MS, TransferBook, transferWanted, wireLeader,
  type Board, type Member, type Outcome, type ReplayRead, type StateAnswer, type TopicState, type WireMember,
} from '../src/leadership-rules.js';
import { Leadership, getLeadership, leadershipScript, type LeaderChange } from '../src/leadership.js';
import { replayAfterCovers, type HeldEntry } from '../src/replay.js';
import { clusterNeeded, type ClusterMessage } from '../src/cluster-route.js';
import type { Cluster } from '../src/cluster.js';
import { createConnection, removeConnection, type ConnectionEntry } from '../src/connections.js';
import { addSubscription } from '../src/topics.js';
import { defaultHooks, lazyBody, type Context } from '../src/hooks.js';
import type { ResolvedRoute } from '../src/proxy.js';
import { startServer, type StartServerResult } from '../src/server.js';
import { gapJoinersWait } from './helpers/gap-joiners.js';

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
  stateBoards: { name: string; steps: StateStep[] }[];
  joins: { topic: string; state: TopicState | null; resumeGiven: boolean; afterCovers?: ReplayRead; frames: string[]; resumed?: unknown }[];
  afterCovers: { name: string; entries: HeldEntry[]; covers: string; trimmed: boolean; now: number; maxAgeMs: number; result: ReplayRead }[];
  joinWaits: { name: string; stateConfigured: boolean; state?: TopicState | null; replyGap: boolean; waits: boolean }[];
  wanted: { topic: string; frame: string };
  members: { from: string; full: boolean; topics: [string, { members: WireMember[]; term: number }][]; round: number; maxBytes?: number; messages: string[] }[];
  held: { queued: (string | null)[]; covered: string[]; release: number[] }[];
  transfer: {
    waitMs: number;
    books: { name: string; steps: ({ op: string; topic?: string; id?: string; now?: number; fresh?: boolean; result: unknown; pending: number })[] }[];
    wanted: { otherMembers: number; keepMs: number; wanted: boolean }[];
    replyUrls: { replyUrl: string; base: string | null; allowed: boolean }[];
  };
};

type StateStep =
  | Step
  | { op: 'setState'; connectionId: string; term: number; covers: string; data: string; keepMs: number; now: number; answer: StateAnswer }
  | { op: 'getState'; now: number; state: TopicState | null };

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

  it('⚠ the topic state, step by step: fencing by term, dropped or kept after the last member', () => {
    for (const scenario of fixture.stateBoards) {
      const board: Board = emptyBoard();
      scenario.steps.forEach((step, n) => {
        const at = `${scenario.name}, step ${n}`;
        if (step.op === 'setState') expect(boardSetState(board, step.connectionId, step.term, step.covers, step.data, step.keepMs, step.now), at).toEqual(step.answer);
        else if (step.op === 'getState') expect(boardGetState(board, step.now), at).toEqual(step.state);
        else if (step.op === 'join') expect(boardJoin(board, step.member, step.now, step.join), at).toEqual(step.outcome);
        else if (step.op === 'leave') expect(boardLeave(board, step.connectionId, step.holdUntil, step.now), at).toEqual(step.outcome);
        else if (step.op === 'reap') expect(boardReap(board, step.dead, step.now), at).toEqual(step.outcome);
        else expect(boardRead(board), at).toEqual(step.outcome);
      });
    }
  });

  it('⚠ a joiner is sent the state, then the replay after it (or a gap), or state: null', () => {
    for (const c of fixture.joins) {
      expect(joinWithState(c.topic, c.state, c.resumeGiven, c.afterCovers), JSON.stringify(c)).toEqual({ frames: c.frames, ...(c.resumed ? { resumed: c.resumed } : {}) });
    }
    expect(stateWantedFrame(fixture.wanted.topic)).toBe(fixture.wanted.frame);
  });

  it('⚠ after the state, the replay after its covers — an EMPTY covers replays everything still held, a gap only once something was trimmed', () => {
    expect(fixture.afterCovers.length).toBeGreaterThanOrEqual(9);
    for (const c of fixture.afterCovers) {
      const frames = replayAfterCovers(c.entries, c.covers, c.trimmed, c.now, c.maxAgeMs);
      expect(frames === undefined ? { gap: true } : { frames }, c.name).toEqual(c.result);
    }
  });

  it('⚠ on a topic with state, a subscriber sent state: null, or whose reply says gap: true, waits for the next state', () => {
    for (const c of fixture.joinWaits) expect(joinWaits(c.stateConfigured, c.state, c.replyGap), c.name).toBe(c.waits);
    expect(fixture.joinWaits.filter((c) => c.waits).map((c) => c.name)).toEqual([
      'sent state: null', 'sent state: null, a resume that was a gap',
      'sent a state whose covers was trimmed from replay', 'sent a state, then more live messages than the hold keeps',
      'an exact resume whose hold overflowed: no state sent',
    ]);
  });

  it('⚠ transport-only member lists go in parts under the transport cap, and put back together whole', () => {
    for (const c of fixture.members) {
      const messages = membersMessages(c.from, c.full, c.topics, c.round, c.maxBytes);
      expect(messages.map((m) => JSON.stringify(m)), `${c.from} round ${c.round}`).toEqual(c.messages);
      const cap = c.maxBytes ?? MEMBERS_MESSAGE_MAX_BYTES;
      const oversized = (m: Record<string, unknown>) => Object.values(m.topics as Record<string, { members: unknown[] }>).some((t) => t.members.some((x) => Buffer.byteLength(JSON.stringify(x)) > cap / 2));
      for (const m of messages) if (!oversized(m)) expect(Buffer.byteLength(JSON.stringify(m))).toBeLessThanOrEqual(cap);
      const merged = mergeMemberParts(messages.map((m) => m.topics as Record<string, unknown>));
      expect(Object.entries(merged)).toEqual(c.topics);
    }
    // Postgres NOTIFY's 8000 bytes, with room for the transport's envelope.
    expect(MEMBERS_MESSAGE_MAX_BYTES).toBeLessThanOrEqual(6144);
  });

  it('⚠ live messages held for a joiner are released without what it already has', () => {
    expect(fixture.held.length).toBeGreaterThan(0);
    for (const c of fixture.held) expect(heldToRelease(c.queued, c.covered), JSON.stringify(c)).toEqual(c.release);
    expect(frameIds(['{"topic":"t","n":1,"id":"a"}', '{"topic":"t","action":"state","state":null}', 'not json'])).toEqual(['a']);
  });

  it('⚠ state requests: shared per topic, answered once and only in time; asked only when someone could hold it; answered only to the asker\'s base', () => {
    expect(fixture.transfer.waitMs).toBe(TRANSFER_WAIT_MS);
    for (const { name, steps } of fixture.transfer.books) {
      const book = new TransferBook();
      for (const step of steps) {
        const got = step.op === 'request' ? book.request(step.topic!, step.id!, step.now!, step.fresh)
          : step.op === 'answer' ? book.answer(step.id!, step.now!) ?? null
          : step.op === 'timeout' ? book.timeout(step.id!)
          : book.expire(step.now!);
        expect(got, `${name}: ${JSON.stringify(step)}`).toEqual(step.result);
        expect(book.size, `${name}: ${JSON.stringify(step)}`).toBe(step.pending);
      }
    }
    for (const c of fixture.transfer.wanted) expect(transferWanted(c.otherMembers, c.keepMs)).toBe(c.wanted);
    for (const c of fixture.transfer.replyUrls) expect(replyUrlAllowed(c.replyUrl, c.base ?? undefined), JSON.stringify(c)).toBe(c.allowed);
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
    expect(leaderFrames(reader)).toEqual([{ topic: 'doc.1', action: 'leader', leader: { connectionId: a.entry.connectionId, term: 1, you: false }, '$gatecast': true }]);
    expect(await subscribe(lead, b, 'doc.1')).toEqual({ connectionId: a.entry.connectionId, term: 1, you: false });
    await lead.leave(a.entry.connectionId, 'doc.1', false);
    expect(leaderFrames(b).at(-1)).toEqual({ topic: 'doc.1', action: 'leader', leader: { connectionId: b.entry.connectionId, term: 2, you: true }, '$gatecast': true });
    expect(await lead.leader('doc.1')).toEqual({ connectionId: b.entry.connectionId, term: 2 });
    expect(changes.map((c) => [c.leader?.connectionId ?? null, c.previous?.connectionId ?? null])).toEqual([
      [a.entry.connectionId, null], [b.entry.connectionId, a.entry.connectionId],
    ]);
    await lead.leave(b.entry.connectionId, 'doc.1', false);
    expect(leaderFrames(reader).at(-1)).toEqual({ topic: 'doc.1', action: 'leader', leader: null, '$gatecast': true });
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

describe('the topic state in memory (one instance)', () => {
  const stateRules = leadershipRules({ topics: { 'doc.*': { state: { maxBytes: 8, keepMs: 100 } }, 'tmp.*': { state: {} } } });
  const stateFrames = (c: Conn) => c.frames.filter((f) => f.action === 'state' || f.action === 'stateWanted');

  it('⚠ only the leader sets it, with its current term; a deposed leader is fenced; too large is refused', async () => {
    const lead = new Leadership({ rules: stateRules, tag: 'one', intervalMs: 50, leaseMs: 150 });
    const a = conn(); const b = conn();
    await subscribe(lead, a, 'doc.1');
    await subscribe(lead, b, 'doc.1');
    expect(await lead.setState(b.entry.connectionId, 'doc.1', 1, 'id-1', 'AQ==', 1)).toEqual({ ok: false, term: 1, leader: { connectionId: a.entry.connectionId } });
    expect(await lead.setState(a.entry.connectionId, 'doc.1', 0, 'id-1', 'AQ==', 1)).toMatchObject({ ok: false });
    expect(await lead.setState(a.entry.connectionId, 'doc.1', 1, 'id-1', 'AAAAAAAAAAAA', 9)).toEqual({ ok: false, error: 'too_large' });
    expect(await lead.setState(a.entry.connectionId, 'doc.1', 1, 'id-1', 'AQ==', 1)).toEqual({ ok: true, term: 1 });
    await lead.leave(a.entry.connectionId, 'doc.1', false);
    expect(await lead.setState(a.entry.connectionId, 'doc.1', 1, 'id-2', 'Ag==', 1)).toEqual({ ok: false, term: 2, leader: { connectionId: b.entry.connectionId } });
    expect(await lead.topicState('doc.1')).toEqual({ bytes: Buffer.from([1]), covers: 'id-1', term: 1 });
    expect(await lead.setState(b.entry.connectionId, 'chat.1', 2, 'id-2', 'Ag==', 1)).toEqual({ ok: false, error: 'invalid' });
  });

  it('⚠ a subscriber told state: null waits for the next state; the leader is asked once per term', async () => {
    const lead = new Leadership({ rules: stateRules, tag: 'one', intervalMs: 50, leaseMs: 150 });
    const a = conn(); const b = conn(); const c = conn();
    await subscribe(lead, a, 'doc.2');
    lead.awaitState(a.entry.connectionId, 'doc.2');
    expect(stateFrames(a), 'the leader alone is not asked').toEqual([]);
    await subscribe(lead, b, 'doc.2');
    lead.awaitState(b.entry.connectionId, 'doc.2');
    await subscribe(lead, c, 'doc.2');
    lead.awaitState(c.entry.connectionId, 'doc.2');
    expect(stateFrames(a)).toEqual([{ topic: 'doc.2', action: 'stateWanted', stateWanted: true, '$gatecast': true }]);
    expect(await lead.setState(a.entry.connectionId, 'doc.2', 1, 'id-1', 'AQID', 3)).toMatchObject({ ok: true });
    const state = { topic: 'doc.2', action: 'state', state: { dataBase64: 'AQID', covers: 'id-1', term: 1 }, '$gatecast': true };
    expect(stateFrames(b)).toEqual([state]);
    expect(stateFrames(c)).toEqual([state]);
    // Waiting no more: the next state reaches nobody but those who ask.
    await lead.setState(a.entry.connectionId, 'doc.2', 1, 'id-2', 'AQ==', 1);
    expect(stateFrames(b)).toHaveLength(1);
  });

  it('⚠ keepMs: the state outlives its last member for keepMs; the first to rejoin gets it; then it is gone', async () => {
    const lead = new Leadership({ rules: stateRules, tag: 'one', intervalMs: 50, leaseMs: 150 });
    const a = conn();
    await subscribe(lead, a, 'doc.3');
    await lead.setState(a.entry.connectionId, 'doc.3', 1, 'id-1', 'AQ==', 1);
    await lead.leave(a.entry.connectionId, 'doc.3', false);
    expect(await lead.stateFor('doc.3')).toEqual({ data: 'AQ==', covers: 'id-1', term: 1 });
    const b = conn();
    expect(await subscribe(lead, b, 'doc.3')).toMatchObject({ connectionId: b.entry.connectionId, you: true });
    expect(await lead.stateFor('doc.3'), 'kept while it has members').toEqual({ data: 'AQ==', covers: 'id-1', term: 1 });
    await new Promise((r) => setTimeout(r, 150));
    expect(await lead.stateFor('doc.3'), 'still: the countdown stopped').not.toBeNull();
    await lead.leave(b.entry.connectionId, 'doc.3', false);
    await new Promise((r) => setTimeout(r, 150));
    expect(await lead.stateFor('doc.3')).toBeNull();
    // keepMs 0: dropped with the last member.
    const c = conn();
    await subscribe(lead, c, 'tmp.1');
    await lead.setState(c.entry.connectionId, 'tmp.1', 1, 'id-1', 'AQ==', 1);
    await lead.leave(c.entry.connectionId, 'tmp.1', false);
    expect(await lead.stateFor('tmp.1')).toBeNull();
  });
});

/** Instances on one fake transport: every `send` reaches every other instance's listeners. */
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
    async goneByLease() { return undefined; },
  }) as unknown as Cluster;
  // Cut off: hears nothing and is heard no more, as a killed instance.
  return { cluster, sent, cut: (tag: string) => { listeners.delete(tag); silent.add(tag); } };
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

  it('⚠ member lists go in parts of at most 6000 bytes, and the others put them back together whole', async () => {
    const fleet = fakeFleet();
    const one = instance(fleet, 'one'); const two = instance(fleet, 'two');
    const many: Conn[] = [];
    for (let i = 0; i < 120; i++) {
      const c = conn(`principal-${i}-${'x'.repeat(60)}`);
      many.push(c);
      await subscribe(one, c, 'doc.big');
    }
    await new Promise((r) => setTimeout(r, 120));
    const members = fleet.sent.filter((m) => m.op === 'members' && m.from === 'one');
    expect(members.some((m) => m.parts !== undefined), 'a full list went in parts').toBe(true);
    for (const m of members) expect(Buffer.byteLength(JSON.stringify(m))).toBeLessThanOrEqual(6000);
    // Two knows every member: as leaders leave, it agrees with one on the next.
    for (let i = 0; i < 3; i++) {
      const leader = (await one.leader('doc.big'))!.connectionId;
      expect((await two.leader('doc.big'))?.connectionId).toBe(leader);
      await one.leave(leader, 'doc.big', false);
      await new Promise((r) => setTimeout(r, 60));
    }
    expect((await two.leader('doc.big'))?.connectionId).toBe((await one.leader('doc.big'))?.connectionId);
  });

  it('⚠ a joiner on an instance without a copy gets state: null; the leader on another instance is asked for it', async () => {
    const fleet = fakeFleet();
    const stateRules = leadershipRules({ topics: { 'doc.*': { state: {} } } });
    const make = (tag: string) => {
      const lead = new Leadership({ rules: stateRules, tag, cluster: fleet.cluster(tag), intervalMs: 40, leaseMs: 150 });
      lead.start();
      started.push(lead);
      return lead;
    };
    const one = make('one'); const two = make('two');
    const a = conn(); const b = conn();
    await subscribe(one, a, 'doc.5');
    await new Promise((r) => setTimeout(r, 5));
    await subscribe(two, b, 'doc.5');
    expect(await two.stateFor('doc.5')).toBeNull();
    two.awaitState(b.entry.connectionId, 'doc.5');
    expect(a.frames.filter((f) => f.action === 'stateWanted')).toEqual([{ topic: 'doc.5', action: 'stateWanted', stateWanted: true, '$gatecast': true }]);
    // Asked once per term.
    const c = conn();
    await subscribe(two, c, 'doc.5');
    two.awaitState(c.entry.connectionId, 'doc.5');
    expect(a.frames.filter((f) => f.action === 'stateWanted')).toHaveLength(1);
    expect(await one.setState(a.entry.connectionId, 'doc.5', 1, 'id-1', 'AQ==', 1)).toEqual({ ok: true, term: 1 });
    expect(await one.stateFor('doc.5')).toEqual({ data: 'AQ==', covers: 'id-1', term: 1 });
    expect(await two.stateFor('doc.5'), 'no copy on two, and no reply URL: nobody can answer it').toBeNull();
    expect(fleet.sent.some((m) => m.op === 'state.changed' && m.subject === 'doc.5' && m.term === 1)).toBe(true);
  });
});

/**
 * Instances whose cluster can be answered directly (`replyUrl`, a registered
 * base): `fetch` to `http://<tag>.pod/…` reaches that instance's
 * `acceptTransfer`, as its cluster callback would.
 */
function reachableFleet() {
  const fleet = fakeFleet();
  const leads = new Map<string, Leadership>();
  const posts: { url: string; headers: Record<string, string>; body: Buffer }[] = [];
  let paused = false;
  const parked: (() => void)[] = [];
  vi.stubGlobal('fetch', async (url: string, init: { headers: Record<string, string>; body: Buffer }) => {
    if (paused) await new Promise<void>((r) => parked.push(r));
    posts.push({ url, headers: init.headers, body: init.body });
    const target = leads.get(new URL(url).hostname.split('.')[0]);
    const ok = target?.acceptTransfer(init.headers['gatecast-request'], init.headers['gatecast-covers'], Number(init.headers['gatecast-term']), Buffer.from(init.body));
    return new Response(JSON.stringify(ok ? { ok: true } : { error: 'Not found' }), { status: ok ? 200 : 404 });
  });
  const cluster = (tag: string): Cluster => Object.assign(fleet.cluster(tag), {
    replyUrl: `http://${tag}.pod/_/i/${tag}/callback/cluster:${tag}/sig`,
    registry: { baseOf: (other: string) => `http://${other}.pod` },
  }) as unknown as Cluster;
  return {
    ...fleet, leads, posts, cluster,
    /** Hold answers in flight until `resume`. */
    pause: () => { paused = true; },
    resume: () => { paused = false; for (const r of parked.splice(0)) r(); },
  };
}

describe('moving the state between instances (transport only)', () => {
  const started: Leadership[] = [];
  afterEach(async () => {
    for (const l of started.splice(0)) await l.stop();
    vi.unstubAllGlobals();
  });
  const stateRules = leadershipRules({ topics: { 'doc.*': { state: {} }, 'kept.*': { state: { keepMs: 60_000 } } } });
  const make = (fleet: ReturnType<typeof reachableFleet>, tag: string) => {
    const lead = new Leadership({ rules: stateRules, tag, cluster: fleet.cluster(tag), intervalMs: 40, leaseMs: 1000 });
    lead.start();
    started.push(lead);
    fleet.leads.set(tag, lead);
    return lead;
  };
  const requests = (fleet: ReturnType<typeof reachableFleet>, topic: string) => fleet.sent.filter((m) => m.op === 'state.request' && m.subject === topic);

  it('⚠ a joiner without a copy gets the holder\'s; joiners share one request; the copy serves later joiners', async () => {
    const fleet = reachableFleet();
    const one = make(fleet, 'one'); const two = make(fleet, 'two');
    const a = conn();
    await subscribe(one, a, 'doc.1');
    await one.setState(a.entry.connectionId, 'doc.1', 1, 'id-1', 'AQID', 3);
    await new Promise((r) => setTimeout(r, 5));
    const b = conn(); const c = conn();
    await subscribe(two, b, 'doc.1');
    await subscribe(two, c, 'doc.1');
    const [sb, sc] = await Promise.all([two.stateFor('doc.1', b.entry.connectionId), two.stateFor('doc.1', c.entry.connectionId)]);
    expect(sb).toEqual({ data: 'AQID', covers: 'id-1', term: 1 });
    expect(sc).toEqual(sb);
    expect(requests(fleet, 'doc.1')).toHaveLength(1);
    expect(requests(fleet, 'doc.1')[0]).toMatchObject({ from: 'two', replyUrl: 'http://two.pod/_/i/two/callback/cluster:two/sig', requestId: expect.stringMatching(/^[A-Za-z0-9_-]{22}$/) });
    expect(fleet.posts).toHaveLength(1);
    expect(fleet.posts[0].headers).toMatchObject({ 'content-type': 'application/octet-stream', 'gatecast-covers': 'id-1', 'gatecast-term': '1' });
    expect([...fleet.posts[0].body]).toEqual([1, 2, 3]);
    // Kept: a later joiner is served from it, with no request.
    const d = conn();
    await subscribe(two, d, 'doc.1');
    expect(await two.stateFor('doc.1', d.entry.connectionId)).toEqual(sb);
    expect(requests(fleet, 'doc.1')).toHaveLength(1);
    // A newer state on one drops two's copy.
    await one.setState(a.entry.connectionId, 'doc.1', 1, 'id-2', 'BA==', 1);
    expect(await two.stateFor('doc.1', d.entry.connectionId)).toEqual({ data: 'BA==', covers: 'id-2', term: 1 });
    expect(requests(fleet, 'doc.1')).toHaveLength(2);
  });

  it('⚠ only an instance holding a copy answers, and only to the asker\'s registered base', async () => {
    const fleet = reachableFleet();
    const one = make(fleet, 'one'); make(fleet, 'two'); make(fleet, 'three');
    const a = conn();
    await subscribe(one, a, 'doc.2');
    await one.setState(a.entry.connectionId, 'doc.2', 1, 'id-1', 'AQ==', 1);
    // A request whose reply URL is not under the asker's base is ignored.
    (one as unknown as { receive(m: ClusterMessage): void }).receive({ op: 'state.request', from: 'two', subject: 'doc.2', requestId: 'x'.repeat(22), replyUrl: 'http://evil.example/_/callback/x/y' });
    (one as unknown as { receive(m: ClusterMessage): void }).receive({ op: 'state.request', from: 'two', subject: 'doc.9', requestId: 'y'.repeat(22), replyUrl: 'http://two.pod/_/x' });
    await new Promise((r) => setTimeout(r, 20));
    expect(fleet.posts, 'neither answered: a foreign URL, a topic one holds no copy of').toHaveLength(0);
    (one as unknown as { receive(m: ClusterMessage): void }).receive({ op: 'state.request', from: 'two', subject: 'doc.2', requestId: 'z'.repeat(22), replyUrl: 'http://two.pod/_/x' });
    await new Promise((r) => setTimeout(r, 20));
    expect(fleet.posts.map((p) => p.url)).toEqual(['http://two.pod/_/x']);
  });

  it('⚠ no answer within the wait: null; a late answer is discarded; a wrong id is never taken; the next state reaches the waiting', async () => {
    const fleet = reachableFleet();
    const one = make(fleet, 'one'); const two = make(fleet, 'two');
    const a = conn(); const b = conn();
    await subscribe(one, a, 'doc.3');
    await new Promise((r) => setTimeout(r, 5));
    await subscribe(two, b, 'doc.3');
    const started = Date.now();
    expect(await two.stateFor('doc.3', b.entry.connectionId), 'one holds no copy: nobody answers').toBeNull();
    expect(Date.now() - started).toBeGreaterThanOrEqual(1900);
    const [request] = requests(fleet, 'doc.3');
    expect(two.acceptTransfer(request.requestId as string, 'id-1', 1, Buffer.from([1])), 'late').toBe(false);
    two.awaitState(b.entry.connectionId, 'doc.3');
    expect(a.frames.filter((f) => f.action === 'stateWanted')).toHaveLength(1);
    // A wrong id is never taken; the right one once.
    fleet.pause();
    await one.setState(a.entry.connectionId, 'doc.3', 1, 'id-1', 'AQ==', 1);
    await until(() => requests(fleet, 'doc.3').length === 2, 'two asks again for its waiting subscriber');
    const second = requests(fleet, 'doc.3')[1].requestId as string;
    expect(two.acceptTransfer('w'.repeat(22), 'id-1', 1, Buffer.from([9]))).toBe(false);
    fleet.resume();
    await until(() => b.frames.some((f) => f.action === 'state'), 'the waiting subscriber is sent the state');
    expect(b.frames.filter((f) => f.action === 'state')).toEqual([{ topic: 'doc.3', action: 'state', state: { dataBase64: 'AQ==', covers: 'id-1', term: 1 }, '$gatecast': true }]);
    expect(two.acceptTransfer(second, 'id-1', 1, Buffer.from([1])), 'used').toBe(false);
  }, 10_000);

  it('a topic nobody else is a member of, with no keepMs, is not asked about: null at once', async () => {
    const fleet = reachableFleet();
    make(fleet, 'one'); const two = make(fleet, 'two');
    const b = conn();
    await subscribe(two, b, 'doc.4');
    const started = Date.now();
    expect(await two.stateFor('doc.4', b.entry.connectionId)).toBeNull();
    expect(Date.now() - started).toBeLessThan(500);
    expect(requests(fleet, 'doc.4')).toHaveLength(0);
    // With a keepMs, someone may keep it after its last member: asked.
    const c = conn();
    await subscribe(two, c, 'kept.1');
    const kept = two.stateFor('kept.1', c.entry.connectionId);
    await new Promise((r) => setTimeout(r, 10));
    expect(requests(fleet, 'kept.1')).toHaveLength(1);
    expect(await kept).toBeNull();
  }, 10_000);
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
  return { id: hello.connectionId as string, hello, frames, reply, close: () => ws.close() };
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
    expect(reader.frames.find((f) => f.action === 'leader')).toEqual({ topic: 'doc.9', action: 'leader', leader: { connectionId: a.id, term: 1, you: false }, '$gatecast': true });
    // A topic no rule leads: no `leader` at all.
    expect('leader' in (await a.reply({ topic: 'chat.1', action: 'subscribe', _ref: 'c' }))).toBe(false);
    expect(await server.leader('doc.9')).toEqual({ connectionId: a.id, term: 1 });
    expect(await server.leader('chat.1')).toBeNull();

    // Disconnecting hands over (no grace configured): the reader stays without a leader.
    const b = await socket(`ws://127.0.0.1:${port}/`);
    await b.reply({ topic: 'doc.9', action: 'subscribe', _ref: 'b' });
    a.close();
    await until(() => b.frames.some((f) => f.action === 'leader'), 'handover');
    expect(b.frames.find((f) => f.action === 'leader')).toEqual({ topic: 'doc.9', action: 'leader', leader: { connectionId: b.id, term: 2, you: true }, '$gatecast': true });
    await b.reply({ topic: 'doc.9', action: 'unsubscribe', _ref: 'u' });
    await until(() => reader.frames.filter((f) => f.action === 'leader').length >= 3, 'no leader');
    expect(reader.frames.filter((f) => f.action === 'leader').at(-1)).toEqual({ topic: 'doc.9', action: 'leader', leader: null, '$gatecast': true });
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

describe('a server with topic state (memory, the raw protocol)', () => {
  let server: StartServerResult;
  let port: number;
  // Stops a joiner part-way through its subscribe — as its state is read,
  // after it is subscribed — so the test can publish in between.
  let gate: { topic: string; reached: () => void; open: Promise<void> } | undefined;
  const arm = (topic: string) => {
    let reached!: () => void;
    let open!: () => void;
    const atGate = new Promise<void>((r) => { reached = r; });
    gate = { topic, reached, open: new Promise<void>((r) => { open = r; }) };
    return { atGate, open: () => { gate = undefined; open(); } };
  };

  beforeAll(async () => {
    port = await freePort();
    server = await startServer({
      port,
      logPrefix: 'leadership-state-test',
      handlersDir: false,
      builtinPlugins: false,
      backends: { default: 'http://127.0.0.1:9' },
      hooks: {
        messaging: true,
        replay: { maxMessages: 3 },
        leadership: { topics: { 'doc.*': { state: { maxBytes: 16 } } } },
      },
    });
    // The gate is at the joiner's join (after it is subscribed and its
    // resume's replay is read, before its state is read), as Rust's is.
    const leadership = getLeadership()!;
    const joinTopic = leadership.join.bind(leadership);
    leadership.join = async (entry, topic, eligible) => {
      const g = gate;
      if (g && g.topic === topic) {
        g.reached();
        await g.open;
      }
      return joinTopic(entry, topic, eligible);
    };
  });
  afterAll(async () => { await server?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }); });

  it('⚠ the publish ack carries the replay id; a joiner gets the state, the replay after it, then live messages', async () => {
    const a = await socket(`ws://127.0.0.1:${port}/`);
    expect(await a.reply({ topic: 'doc.1', action: 'subscribe', _ref: 's' })).toMatchObject({ leader: { connectionId: a.id, term: 1, you: true } });
    expect(a.frames.find((f) => f.action === 'state')).toEqual({ topic: 'doc.1', action: 'state', state: null, '$gatecast': true });
    const p1 = await a.reply({ topic: 'doc.1', n: 1, _ref: 'p1' });
    expect(p1).toMatchObject({ action: 'published', data: { recipients: 0, id: expect.any(String) } });
    const id1 = (p1.data as { id: string }).id;
    expect(await a.reply({ topic: 'doc.1', action: 'state', dataBase64: 'AQID', covers: id1, term: 1, _ref: 'st' })).toEqual({ topic: 'doc.1', action: 'state', _ref: 'st', ok: true });
    await a.reply({ topic: 'doc.1', n: 2, _ref: 'p2' });

    const b = await socket(`ws://127.0.0.1:${port}/`);
    const reply = await b.reply({ topic: 'doc.1', action: 'subscribe', _ref: 's' });
    expect(reply).toMatchObject({ action: 'subscribed', data: { replayed: 1 }, leader: { connectionId: a.id, you: false } });
    await a.reply({ topic: 'doc.1', n: 3, _ref: 'p3' });
    await until(() => b.frames.some((f) => f.n === 3), 'live');
    const order = b.frames.map((f) => (f.action === 'state' ? 'state' : f.action === 'subscribed' ? 'reply' : `n${String(f.n)}`));
    expect(order).toEqual(['state', 'n2', 'reply', 'n3']);
    expect(b.frames[0]).toEqual({ topic: 'doc.1', action: 'state', state: { dataBase64: 'AQID', covers: id1, term: 1 }, '$gatecast': true });
    expect(await server.topicState('doc.1')).toEqual({ bytes: Buffer.from([1, 2, 3]), covers: id1, term: 1 });

    // Only the leader; too large; malformed.
    expect(await b.reply({ topic: 'doc.1', action: 'state', dataBase64: 'AQ==', covers: id1, term: 1, _ref: 'x' }))
      .toEqual({ topic: 'doc.1', action: 'error', _ref: 'x', error: 'not_leader', leader: { connectionId: a.id, term: 1, you: false } });
    expect(await a.reply({ topic: 'doc.1', action: 'state', dataBase64: Buffer.alloc(17).toString('base64'), covers: id1, term: 1, _ref: 'y' }))
      .toMatchObject({ action: 'error', error: 'too_large' });
    expect(await a.reply({ topic: 'doc.1', action: 'state', dataBase64: 'not base64!', covers: id1, term: 1, _ref: 'z' }))
      .toMatchObject({ action: 'error', error: 'invalid' });
    // A topic with no state: `action: 'state'` is an ordinary publish, as before.
    expect(await a.reply({ topic: 'chat.1', action: 'state', dataBase64: 'AQ==', _ref: 'c' })).toMatchObject({ action: 'published' });

    // Covers trimmed from replay (it keeps 3): the state, then a gap.
    for (const n of [4, 5, 6]) await a.reply({ topic: 'doc.1', n, _ref: `p${n}` });
    const c = await socket(`ws://127.0.0.1:${port}/`);
    expect((await c.reply({ topic: 'doc.1', action: 'subscribe', _ref: 's' })).data).toEqual({ replayed: 0, gap: true });
    expect(c.frames[0]).toMatchObject({ action: 'state', state: { covers: id1 }, '$gatecast': true });
    // A resume that is exact gets no state.
    const d = await socket(`ws://127.0.0.1:${port}/`);
    const last = [...a.frames].reverse().find((f) => f._ref === 'p6')!.data as { id: string };
    expect((await d.reply({ topic: 'doc.1', action: 'subscribe', since: last.id, _ref: 's' })).data).toEqual({ replayed: 0 });
    expect(d.frames.some((f) => f.action === 'state')).toBe(false);
    for (const x of [a, b, c, d]) x.close();
  });

  it('⚠ a live message published while a joiner\'s state is prepared waits, and is sent once, after the state and replay', async () => {
    const a = await socket(`ws://127.0.0.1:${port}/`);
    await a.reply({ topic: 'doc.r', action: 'subscribe', _ref: 's' });
    const id1 = ((await a.reply({ topic: 'doc.r', n: 1, _ref: 'p1' })).data as { id: string }).id;
    await a.reply({ topic: 'doc.r', action: 'state', dataBase64: 'AQ==', covers: id1, term: 1, _ref: 'st' });

    const b = await socket(`ws://127.0.0.1:${port}/`);
    const g = arm('doc.r');
    b.reply({ topic: 'doc.r', action: 'subscribe', _ref: 's' }).catch(() => {});
    await g.atGate;
    // b is subscribed, its state not yet read: n2 goes live now.
    await a.reply({ topic: 'doc.r', n: 2, _ref: 'p2' });
    await new Promise((r) => setTimeout(r, 30));
    expect(b.frames, 'held, not sent ahead of the state').toEqual([]);
    g.open();
    await until(() => b.frames.some((f) => f.action === 'subscribed'), 'reply');
    await a.reply({ topic: 'doc.r', n: 3, _ref: 'p3' });
    await until(() => b.frames.some((f) => f.n === 3), 'live');
    const order = b.frames.map((f) => (f.action === 'state' ? 'state' : f.action === 'subscribed' ? 'reply' : `n${String(f.n)}`));
    // n2 was recorded before the replay was read: it comes in the replay, once.
    expect(order).toEqual(['state', 'n2', 'reply', 'n3']);
    expect(b.frames.find((f) => f.action === 'subscribed')!.data).toEqual({ replayed: 1 });
    a.close(); b.close();
  });

  it('⚠ more live messages than replay keeps, while a joiner waits: a gap, and live from where the queue was cut', async () => {
    const a = await socket(`ws://127.0.0.1:${port}/`);
    await a.reply({ topic: 'doc.o', action: 'subscribe', _ref: 's' });
    const c = ((await a.reply({ topic: 'doc.o', n: 0, _ref: 'p0' })).data as { id: string }).id;
    await a.reply({ topic: 'doc.o', action: 'state', dataBase64: 'AQ==', covers: c, term: 1, _ref: 'st' });

    const b = await socket(`ws://127.0.0.1:${port}/`);
    const g = arm('doc.o');
    b.reply({ topic: 'doc.o', action: 'subscribe', _ref: 's' }).catch(() => {});
    await g.atGate;
    // Replay keeps 3: the fourth overflows the joiner's queue too.
    for (const n of [1, 2, 3, 4]) await a.reply({ topic: 'doc.o', n, _ref: `p${n}` });
    g.open();
    await until(() => b.frames.some((f) => f.action === 'subscribed'), 'reply');
    const order = b.frames.map((f) => (f.action === 'state' ? 'state' : f.action === 'subscribed' ? 'reply' : `n${String(f.n)}`));
    expect(order).toEqual(['state', 'n4', 'reply']);
    expect(b.frames.find((f) => f.action === 'subscribed')!.data).toEqual({ replayed: 0, gap: true });
    a.close(); b.close();
  });

  it('⚠ a joiner whose state is followed by a gap (covers trimmed, or the hold overflowed) waits for the next state; the leader is asked once per term', async () => {
    await gapJoinersWait(() => socket(`ws://127.0.0.1:${port}/`), arm, 'memory');
  });

  it('⚠ the binary upload: POSTed to the message URL, capped at maxBytes (413), fenced (409), and served to joiners', async () => {
    const a = await socket(`ws://127.0.0.1:${port}/`);
    await a.reply({ topic: 'doc.2', action: 'subscribe', _ref: 's' });
    const b = await socket(`ws://127.0.0.1:${port}/`);
    await b.reply({ topic: 'doc.2', action: 'subscribe', _ref: 's' });
    // b waits; a, the leader, was asked for its state.
    await until(() => a.frames.some((f) => f.action === 'stateWanted'), 'stateWanted');
    const post = (who: { hello: Frame }, bytes: Buffer, headers: Record<string, string>) => fetch(String(who.hello.messageUrl), {
      method: 'POST', body: bytes, headers: { 'content-type': 'application/octet-stream', 'gatecast-topic': 'doc.2', ...headers },
    });
    const big = await post(a, Buffer.alloc(17), { 'gatecast-covers': 'x', 'gatecast-term': '1' });
    expect([big.status, await big.json()]).toEqual([413, { topic: 'doc.2', action: 'error', error: 'too_large' }]);
    const notLeader = await post(b, Buffer.from([9]), { 'gatecast-covers': 'x', 'gatecast-term': '1' });
    expect([notLeader.status, await notLeader.json()]).toEqual([409, { topic: 'doc.2', action: 'error', error: 'not_leader', leader: { connectionId: a.id, term: 1, you: false } }]);
    const invalid = await post(a, Buffer.from([9]), { 'gatecast-covers': 'x' });
    expect([invalid.status, await invalid.json()]).toEqual([400, { topic: 'doc.2', action: 'error', error: 'invalid' }]);
    const ok = await post(a, Buffer.from([0, 255, 7]), { 'gatecast-covers': 'id-x', 'gatecast-term': '1' });
    expect([ok.status, await ok.json()]).toEqual([200, { topic: 'doc.2', action: 'state', ok: true }]);
    await until(() => b.frames.some((f) => f.action === 'state' && f.state !== null), 'the waiting subscriber gets it');
    expect(b.frames.filter((f) => f.action === 'state')).toEqual([
      { topic: 'doc.2', action: 'state', state: null, '$gatecast': true },
      { topic: 'doc.2', action: 'state', state: { dataBase64: Buffer.from([0, 255, 7]).toString('base64'), covers: 'id-x', term: 1 }, '$gatecast': true },
    ]);
    // Not a connection of the route's: refused like every message POST.
    const unknown = await fetch(String(a.hello.messageUrl).replace(a.id, 'nobody'), {
      method: 'POST', body: Buffer.from([1]), headers: { 'content-type': 'application/octet-stream', 'gatecast-topic': 'doc.2', 'gatecast-covers': 'x', 'gatecast-term': '1' },
    });
    expect(unknown.status).toBe(404);
    a.close(); b.close();
  });
});

describe.runIf(process.env.LEADERSHIP_REDIS_URL)('gap joiners wait for the next state, through Redis (live)', () => {
  let server: StartServerResult;
  let port: number;
  let gate: { topic: string; reached: () => void; open: Promise<void> } | undefined;
  const arm = (topic: string) => {
    let reached!: () => void;
    let open!: () => void;
    const atGate = new Promise<void>((r) => { reached = r; });
    gate = { topic, reached, open: new Promise<void>((r) => { open = r; }) };
    return { atGate, open: () => { gate = undefined; open(); } };
  };

  beforeAll(async () => {
    port = await freePort();
    server = await startServer({
      port,
      logPrefix: 'leadership-gap-redis',
      handlersDir: false,
      builtinPlugins: true,
      backends: { default: 'http://127.0.0.1:9' },
      pubsubConfig: { redis: { url: process.env.LEADERSHIP_REDIS_URL!, keyPrefix: `gctest-gap-${Date.now().toString(36)}:` } },
      hooks: { messaging: true, replay: { maxMessages: 3 }, leadership: { topics: { 'doc.*': { state: {} } } } },
    });
    const leadership = getLeadership()!;
    expect(leadership.mode).toBe('redis');
    const joinTopic = leadership.join.bind(leadership);
    leadership.join = async (entry, topic, eligible) => {
      const g = gate;
      if (g && g.topic === topic) { g.reached(); await g.open; }
      return joinTopic(entry, topic, eligible);
    };
  });
  afterAll(async () => { await server?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }); });

  it('⚠ a joiner whose state is followed by a gap (covers trimmed, or the hold overflowed) waits for the next state; the leader is asked once per term', async () => {
    // The replay writes to Redis are in the background: 100 ms for them to land.
    await gapJoinersWait(() => socket(`ws://127.0.0.1:${port}/`), arm, 'redis', { settleMs: 100 });
  });
});

describe.runIf(process.env.LEADERSHIP_REDIS_URL)('a server with topic state through Redis (live), the raw protocol', () => {
  let server: StartServerResult;
  let port: number;
  let gate: { reached: () => void; open: Promise<void> } | undefined;

  beforeAll(async () => {
    port = await freePort();
    server = await startServer({
      port,
      logPrefix: 'leadership-state-redis',
      handlersDir: false,
      builtinPlugins: true,
      backends: { default: 'http://127.0.0.1:9' },
      pubsubConfig: { redis: { url: process.env.LEADERSHIP_REDIS_URL!, keyPrefix: `gctest-${Date.now().toString(36)}:` } },
      hooks: { messaging: true, replay: { maxMessages: 50 }, leadership: { topics: { 'doc.*': { state: {} } } } },
    });
    const leadership = getLeadership()!;
    expect(leadership.mode).toBe('redis');
    const read = leadership.stateFor.bind(leadership);
    leadership.stateFor = async (topic: string) => {
      const g = gate;
      if (g) { g.reached(); await g.open; }
      return read(topic);
    };
  });
  afterAll(async () => { await server?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }); });

  it('⚠ a live message published while a joiner\'s state is read from Redis waits, and is sent once, after the state and replay', async () => {
    const a = await socket(`ws://127.0.0.1:${port}/`);
    await a.reply({ topic: 'doc.r', action: 'subscribe', _ref: 's' });
    const id1 = ((await a.reply({ topic: 'doc.r', n: 1, _ref: 'p1' })).data as { id: string }).id;
    await a.reply({ topic: 'doc.r', action: 'state', dataBase64: 'AQ==', covers: id1, term: 1, _ref: 'st' });
    const b = await socket(`ws://127.0.0.1:${port}/`);
    let reached!: () => void;
    let open!: () => void;
    const atGate = new Promise<void>((r) => { reached = r; });
    gate = { reached, open: new Promise<void>((r) => { open = r; }) };
    b.reply({ topic: 'doc.r', action: 'subscribe', _ref: 's' }).catch(() => {});
    await atGate;
    await a.reply({ topic: 'doc.r', n: 2, _ref: 'p2' });
    // The replay write to Redis is in the background: let it land before the read.
    await new Promise((r) => setTimeout(r, 100));
    expect(b.frames, 'held, not sent ahead of the state').toEqual([]);
    gate = undefined;
    open();
    await until(() => b.frames.some((f) => f.action === 'subscribed'), 'reply');
    await a.reply({ topic: 'doc.r', n: 3, _ref: 'p3' });
    await until(() => b.frames.some((f) => f.n === 3), 'live');
    const order = b.frames.map((f) => (f.action === 'state' ? 'state' : f.action === 'subscribed' ? 'reply' : `n${String(f.n)}`));
    expect(order).toEqual(['state', 'n2', 'reply', 'n3']);
    expect(b.frames[0]).toMatchObject({ state: { covers: id1, term: 1 } });
    a.close(); b.close();
  });
});
