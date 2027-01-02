#!/usr/bin/env node
// Regenerates packages/gatecast/test/fixtures/leadership.json: the topic
// leadership rules (docs/LEADERSHIP.md) — option parsing, glob lookup, who
// leads, grace, Redis keys, the membership boards step by step, and the wire
// shape. Both runtimes are held to it (packages/gatecast/test/leadership.test.ts,
// crates/gatecast-core/tests/leadership.rs), and the Redis boards are replayed
// through the Lua script by the live-Redis tests.
//
// Expectations come from the TypeScript rules as BUILT:
//   npm run build -w gatecast && node scripts/gen-leadership-fixture.mjs
// Only regenerate for an intended change, and read the diff.
import { writeFileSync } from 'node:fs';
import {
  boardGetState, boardJoin, boardLeave, boardReap, boardRead, boardSetState, emptyBoard, graceHold, joinWithState, joinWaits, leadershipKeys,
  leadershipRules, membersMessages, pickLeader, ruleFor, stateWantedFrame, heldToRelease, wireLeader,
  TransferBook, transferWanted, replyUrlAllowed, TRANSFER_WAIT_MS,
} from '../packages/gatecast/dist/leadership-rules.js';
import { replayAfterCovers } from '../packages/gatecast/dist/replay.js';

const OUT = new URL('../packages/gatecast/test/fixtures/leadership.json', import.meta.url);

// ── rules ──
const ruleCases = [
  { topics: { 'doc.*': {} } },
  { topics: { 'doc.**': { graceMs: 2000 } } },
  { topics: { 'doc.*': true, 'room.**': { eligible: 'all', graceMs: 5000, state: { maxBytes: 4096, keepMs: 60000 } } } },
  { topics: {} },
  'yes',
  { topics: { 'doc.*': {} }, extra: 1 },
  { topics: [] },
  { topics: { 'doc.*': { eligible: 'readers' } } },
  { topics: { 'doc.*': { graceMs: -1 } } },
  { topics: { 'doc.*': { graceMs: '5' } } },
  { topics: { 'doc.*': { state: { maxBytes: 0 } } } },
  { topics: { 'doc.*': { state: { maxBytes: 1.5 } } } },
  { topics: { 'doc.*': { state: { keepMs: -5 } } } },
  { topics: { 'doc.*': { state: { other: 1 } } } },
  { topics: { 'doc.*': { mode: 'x' } } },
  { topics: { 'doc.*': 3 } },
  { topics: { '': {} } },
  { topics: { 'doc.*': { state: true } } },
  { topics: { 'doc.*': { state: {} }, 'room.*': { state: null } } },
  { topics: { 'doc.*': { state: 5 } } },
];
const rules = ruleCases.map((option) => {
  try {
    return { option, rules: leadershipRules(option) };
  } catch (err) {
    return { option, error: err.message };
  }
});

// ── ruleFor ──
// Kept as text too: the order of the globs is the point, and a JSON parser
// that sorts keys (serde_json's default) would lose it.
const someOption = { topics: { 'doc.secret': { eligible: 'all' }, 'doc.*': {}, 'doc.**': { graceMs: 20 }, 'room.**': { graceMs: 10 } } };
const someRules = leadershipRules(someOption);
const ruleForCases = ['doc.1', 'doc.secret', 'room.a.b', 'chat.1', 'doc.*', 'room.**', 'doc.1.x', 'doc.a.b.c', 'doc', 'docs.1', 'doc.**'].map((topic) => ({
  topic, pattern: ruleFor(someRules, topic)?.pattern ?? null,
}));

// ── pick ──
const m = (connectionId, join, extra = {}) => ({ connectionId, eligible: true, instance: 'a', join, ...extra });
const pickCases = [
  { members: [], now: 0 },
  { members: [m('c2', 2), m('c1', 1)], now: 0 },
  { members: [m('c1', 1, { eligible: false }), m('c2', 2)], now: 0 },
  { members: [m('c1', 1, { eligible: false }), m('c2', 2, { eligible: false })], now: 0 },
  { members: [m('c1', 1, { heldUntil: 100, principal: 'u1' }), m('c2', 2)], now: 50 },
  { members: [m('c1', 1, { heldUntil: 100, principal: 'u1' }), m('c2', 2)], now: 100 },
  // Transport only: equal subscribe times are ordered by instance, then connection.
  { members: [m('z', 5, { instance: 'b' }), m('y', 5, { instance: 'a' }), m('x', 5, { instance: 'b' })], now: 0 },
  { members: [m('b', 5, { instance: 'a' }), m('a', 5, { instance: 'a' })], now: 0 },
];
const pick = pickCases.map((c) => ({ ...c, leader: pickLeader(c.members, c.now)?.connectionId ?? null }));

// ── grace ──
const graceCases = [
  [true, 'u1', 5000, 1000], [true, undefined, 5000, 1000], [false, 'u1', 5000, 1000], [true, 'u1', 0, 1000],
];
const grace = graceCases.map(([isLeader, principal, graceMs, now]) => ({
  isLeader, principal: principal ?? null, graceMs, now, holdUntil: graceHold(isLeader, principal, graceMs, now) ?? null,
}));

// ── keys ──
const keys = [['gatecast', 'doc.1'], ['app:prod', 'room.a.b']].map(([keyBase, topic]) => ({ keyBase, topic, keys: leadershipKeys(keyBase, topic) }));

// ── boards ──
const J = (connectionId, now, extra = {}) => ({
  op: 'join',
  member: { connectionId, ...(extra.principal ? { principal: extra.principal } : {}), eligible: extra.eligible ?? true, instance: extra.instance ?? 'a' },
  now,
  ...(extra.join !== undefined ? { join: extra.join } : {}),
});
const L = (connectionId, now, holdUntil) => ({ op: 'leave', connectionId, now, ...(holdUntil !== undefined ? { holdUntil } : {}) });
const R = (dead, now) => ({ op: 'reap', dead, now });

const scenarios = [
  { name: 'the first eligible joiner leads; an orderly leave hands over at once', redis: true,
    steps: [J('c1', 1), J('c2', 2), J('c3', 3), L('c1', 4), L('c3', 5), { op: 'read' }] },
  { name: 'readers never lead; the first writer does', redis: true,
    steps: [J('r1', 1, { eligible: false }), J('w1', 2), J('r2', 3, { eligible: false }), L('w1', 4), J('w2', 5)] },
  { name: 'the last member leaving leaves no leader; the term and the numbers go on', redis: true,
    steps: [J('c1', 1), L('c1', 2), J('c2', 3), J('c3', 4), L('c2', 5)] },
  { name: 're-subscribing updates eligibility and keeps the place', redis: true,
    steps: [J('c1', 1), J('c2', 2), J('c1', 3, { eligible: false }), J('c1', 4)] },
  { name: 'grace: a leader that disconnects keeps its place; its principal reclaims it', redis: true,
    steps: [J('c1', 1, { principal: 'u1' }), J('c2', 2, { principal: 'u2' }), L('c1', 10, 1010), J('c3', 20, { principal: 'u3' }), J('c4', 500, { principal: 'u1' }), { op: 'read' }] },
  { name: 'grace runs out: the place is reaped and the next member leads', redis: true,
    steps: [J('c1', 1, { principal: 'u1' }), J('c2', 2, { principal: 'u2' }), L('c1', 10, 1010), R([], 1009), R([], 1010), J('c9', 1100, { principal: 'u1' })] },
  { name: 'grace holds only the leader, and only with a principal', redis: true,
    steps: [J('c1', 1), J('c2', 2, { principal: 'u2' }), L('c2', 3, 1000), L('c1', 4, 1000), J('c3', 5, { principal: 'u2' })] },
  { name: 'another principal does not reclaim a held place', redis: true,
    steps: [J('c1', 1, { principal: 'u1' }), L('c1', 2, 100), J('c2', 3, { principal: 'u2' }), J('c3', 4, { principal: 'u1' })] },
  { name: 'a place whose grace ran out is not reclaimed: its principal joins anew', redis: true,
    steps: [J('c1', 1, { principal: 'u1' }), J('c2', 2), L('c1', 3, 100), R([], 200), J('c3', 201, { principal: 'u1' })] },
  { name: 'reaping a gone instance hands its leader over', redis: true,
    steps: [J('a1', 1, { instance: 'a' }), J('b1', 2, { instance: 'b' }), J('a2', 3, { instance: 'a' }), R(['a'], 4), R(['b'], 5), J('c1', 6, { instance: 'c' })] },
  { name: 'transport only: places are subscribe times; ties by instance, then connection', redis: false,
    steps: [J('y', 100, { instance: 'b', join: 100 }), J('x', 100, { instance: 'a', join: 100 }), J('z', 90, { instance: 'c', join: 90 }), L('z', 101), L('x', 102)] },
];
const boards = scenarios.map(({ name, redis, steps }) => {
  const board = emptyBoard();
  return {
    name,
    redis,
    steps: steps.map((step) => {
      let outcome;
      if (step.op === 'join') outcome = boardJoin(board, step.member, step.now, step.join);
      else if (step.op === 'leave') outcome = boardLeave(board, step.connectionId, step.holdUntil, step.now);
      else if (step.op === 'reap') outcome = boardReap(board, step.dead, step.now);
      else outcome = boardRead(board);
      return { ...step, outcome };
    }),
  };
});

// ── the topic state, step by step (memory, and the Lua script) ──
const S = (connectionId, term, covers, data, keepMs, now) => ({ op: 'setState', connectionId, term, covers, data, keepMs, now });
const G = (now) => ({ op: 'getState', now });
const stateScenarios = [
  { name: 'only the current leader sets the state, naming its current term',
    steps: [J('c1', 1), J('c2', 2), S('c2', 1, 'id-1', 'AAEC', 0, 3), S('c1', 0, 'id-1', 'AAEC', 0, 4), G(4), S('c1', 1, 'id-1', 'AAEC', 0, 5), G(6)] },
  { name: 'fencing: a deposed leader cannot overwrite its successor\'s state',
    steps: [J('c1', 1), J('c2', 2), S('c1', 1, 'id-1', 'AQ==', 0, 3), L('c1', 4), S('c1', 1, 'id-2', 'Ag==', 0, 5), G(6), S('c2', 2, 'id-3', 'Aw==', 0, 7), G(8)] },
  { name: 'keepMs 0: the last member leaving drops the state',
    steps: [J('c1', 1), S('c1', 1, 'id-1', 'AQ==', 0, 2), L('c1', 3), G(4), J('c2', 5), G(6)] },
  { name: 'keepMs: the state is kept from the last leave until it runs out',
    steps: [J('c1', 1), S('c1', 1, 'id-1', 'AQ==', 1000, 2), L('c1', 10), G(500), G(1009), G(1010), J('c2', 1011), G(1012)] },
  { name: 'the first member to rejoin within keepMs gets the kept state and leads; the countdown stops, and starts again when it leaves',
    steps: [J('c1', 1), S('c1', 1, 'id-1', 'AQ==', 1000, 2), L('c1', 10), J('c2', 500), G(2000), L('c2', 2100), G(3099), G(3100)] },
  { name: 'a held leader is still a member: the state stays through its grace',
    steps: [J('c1', 1, { principal: 'u1' }), S('c1', 1, 'id-1', 'AQ==', 0, 2), L('c1', 10, 1010), G(500), R([], 1010), G(1011)] },
  { name: 'a gone instance\'s members are reaped; the state is kept for its keepMs',
    steps: [J('a1', 1, { instance: 'a' }), S('a1', 1, 'id-1', 'AQ==', 50, 2), R(['a'], 3), G(52), G(53)] },
  { name: 'a new state replaces the old one, with its own keepMs',
    steps: [J('c1', 1), S('c1', 1, 'id-1', 'AQ==', 1000, 2), S('c1', 1, 'id-2', 'Ag==', 0, 3), L('c1', 4), G(5)] },
];
const stateBoards = stateScenarios.map(({ name, steps }) => {
  const board = emptyBoard();
  return {
    name,
    steps: steps.map((step) => {
      if (step.op === 'join') return { ...step, outcome: boardJoin(board, step.member, step.now, step.join) };
      if (step.op === 'leave') return { ...step, outcome: boardLeave(board, step.connectionId, step.holdUntil, step.now) };
      if (step.op === 'reap') return { ...step, outcome: boardReap(board, step.dead, step.now) };
      if (step.op === 'setState') return { ...step, answer: boardSetState(board, step.connectionId, step.term, step.covers, step.data, step.keepMs, step.now) };
      return { ...step, state: boardGetState(board, step.now) };
    }),
  };
});

// ── what a joiner is sent ──
const st = { data: 'AQID', covers: 'lfx2a-3-ab12', term: 2 };
const joinCases = [
  { topic: 'doc.1', state: st, resumeGiven: false, afterCovers: { frames: ['{"topic":"doc.1","n":1,"id":"lfx2a-4-ab12"}', '{"topic":"doc.1","n":2,"id":"lfx2a-5-ab12"}'] } },
  { topic: 'doc.1', state: st, resumeGiven: false, afterCovers: { frames: [] } },
  { topic: 'doc.1', state: st, resumeGiven: false, afterCovers: { gap: true } },
  { topic: 'doc.1', state: st, resumeGiven: true, afterCovers: { frames: ['{"topic":"doc.1","n":1,"id":"lfx2a-4-ab12"}'] } },
  { topic: 'doc.1', state: null, resumeGiven: false },
  { topic: 'doc.1', state: null, resumeGiven: true },
  { topic: 'doc."q"', state: { data: '', covers: '', term: 7 }, resumeGiven: false, afterCovers: { gap: true } },
  // An empty `covers`: everything replay still held (afterCovers, below).
  { topic: 'doc.1', state: { data: 'AQID', covers: '', term: 1 }, resumeGiven: false, afterCovers: { frames: ['{"topic":"doc.1","n":1,"id":"lfx2a-1-ab12"}', '{"topic":"doc.1","n":2,"id":"lfx2a-2-ab12"}'] } },
];
const joins = joinCases.map((c) => ({ ...c, ...joinWithState(c.topic, c.state, c.resumeGiven, c.afterCovers) }));

// ── what replay sends after a state's covers (an empty covers: everything held) ──
const ent = (n, at) => ({ id: `lfx2a-${n}-ab12`, at, frame: `{"topic":"doc.1","n":${n},"id":"lfx2a-${n}-ab12"}` });
const held3 = [ent(1, 1000), ent(2, 2000), ent(3, 3000)];
const afterCoversCases = [
  { name: 'an empty covers: every frame still held', entries: held3, covers: '', trimmed: false, now: 4000, maxAgeMs: 300000 },
  { name: 'an empty covers, nothing held yet: no frames, no gap', entries: [], covers: '', trimmed: false, now: 4000, maxAgeMs: 300000 },
  { name: 'an empty covers, an older message already trimmed: a gap', entries: held3, covers: '', trimmed: true, now: 4000, maxAgeMs: 300000 },
  { name: 'an empty covers, nothing held but something trimmed: a gap', entries: [], covers: '', trimmed: true, now: 4000, maxAgeMs: 300000 },
  { name: 'an empty covers, a held message past maxAgeMs (trimmed by age): a gap', entries: held3, covers: '', trimmed: false, now: 302500, maxAgeMs: 300000 },
  { name: 'a covers replay holds: the frames after it', entries: held3, covers: 'lfx2a-1-ab12', trimmed: true, now: 4000, maxAgeMs: 300000 },
  { name: 'a covers replay holds, the last: no frames', entries: held3, covers: 'lfx2a-3-ab12', trimmed: false, now: 4000, maxAgeMs: 300000 },
  { name: 'a covers replay no longer holds: a gap', entries: held3, covers: 'lfx2a-0-ab12', trimmed: false, now: 4000, maxAgeMs: 300000 },
  { name: 'a covers replay holds: frames past maxAgeMs are not sent', entries: held3, covers: 'lfx2a-1-ab12', trimmed: false, now: 302500, maxAgeMs: 300000 },
];
const afterCovers = afterCoversCases.map((c) => {
  const frames = replayAfterCovers(c.entries, c.covers, c.trimmed, c.now, c.maxAgeMs);
  return { ...c, result: frames === undefined ? { gap: true } : { frames } };
});

// ── which subscribers wait for the next state ──
// `state` absent: no state frame was sent (an exact resume).
const joinWaitCases = [
  { name: 'sent state: null', stateConfigured: true, state: null, replyGap: false },
  { name: 'sent state: null, a resume that was a gap', stateConfigured: true, state: null, replyGap: true },
  { name: 'sent a state, then the replay after it', stateConfigured: true, state: st, replyGap: false },
  { name: 'sent a state whose covers was trimmed from replay', stateConfigured: true, state: st, replyGap: true },
  { name: 'sent a state, then more live messages than the hold keeps', stateConfigured: true, state: st, replyGap: true },
  { name: 'an exact resume: no state sent', stateConfigured: true, replyGap: false },
  { name: 'an exact resume whose hold overflowed: no state sent', stateConfigured: true, replyGap: true },
  { name: 'a led topic without state, a resume that was a gap', stateConfigured: false, replyGap: true },
];
const joinWaitsCases = joinWaitCases.map((c) => ({ ...c, waits: joinWaits(c.stateConfigured, c.state, c.replyGap) }));

// ── transport-only member lists, in parts ──
// In the wire's key order: c, p?, e, j, h?.
const wm = (n, extra = {}) => {
  const p = extra.p ?? (n % 3 === 0 ? `user-${n}@example.test` : undefined);
  return { c: `c-${String(n).padStart(6, '0')}-9f2b7c1e`, ...(p !== undefined ? { p } : {}), e: n % 5 !== 0, j: 1796000000000 + n, ...(extra.h !== undefined ? { h: extra.h } : {}) };
};
const range = (from, count) => Array.from({ length: count }, (_, i) => from + i);
const memberCases = [
  { from: 'aaaa', full: false, topics: [['doc.1', { members: [wm(1), wm(2)], term: 3 }]], round: 1 },
  { from: 'aaaa', full: true, topics: [], round: 2 },
  { from: 'bbbb', full: false, topics: [['doc.1', { members: [], term: 4 }]], round: 3 },
  { from: 'bbbb', full: true, topics: [['doc.big', { members: range(1, 200).map((n) => wm(n)), term: 9 }]], round: 4 },
  { from: 'cccc', full: true, topics: range(1, 300).map((n) => [`room.${n}`, { members: [wm(n)], term: n }]), round: 5 },
  { from: 'cccc', full: false, topics: [['a', { members: [], term: 1 }], ['b', { members: range(1, 12).map((n) => wm(n, { h: 1796000005000 })), term: 2 }], ['c', { members: [wm(99)], term: 3 }]], round: 6, maxBytes: 400 },
  { from: 'dddd', full: true, topics: [['x', { members: [wm(1, { p: 'p'.repeat(700) })], term: 1 }], ['y', { members: [wm(2)], term: 1 }]], round: 7, maxBytes: 300 },
];
const members = memberCases.map((c) => ({ ...c, messages: membersMessages(c.from, c.full, c.topics, c.round, c.maxBytes).map((m) => JSON.stringify(m)) }));

// ── live messages held for a joiner, released after its state and replay ──
const heldCases = [
  { queued: [], covered: ['a'] },
  { queued: ['m1', 'm2'], covered: [] },
  { queued: ['m1', 'm2', 'm3'], covered: ['c', 'm1', 'm2'] },
  { queued: ['m0', 'm1', 'm2'], covered: ['m1'] },
  { queued: ['m1', 'x', 'm2', 'm3'], covered: ['m2'] },
  { queued: ['m1', null, 'm2'], covered: ['m1'] },
  { queued: [null, null], covered: ['m1'] },
  { queued: ['m1', 'm2', 'm3'], covered: ['m3', 'm9'] },
  { queued: ['m4'], covered: ['c'] },
];
const held = heldCases.map((c) => ({ ...c, release: heldToRelease(c.queued, c.covered) }));

// ── wire ──
const wire = [
  { leader: { connectionId: 'c1', principal: 'u1' }, term: 3, recipient: 'c1' },
  { leader: { connectionId: 'c1' }, term: 1, recipient: 'c2' },
  { leader: null, term: 4, recipient: 'c1' },
].map((c) => ({ ...c, wire: wireLeader(c.leader ?? undefined, c.term, c.recipient) }));

// ── moving the state between instances (transport only) ──
// A book's steps: request (topic, id, now, fresh?) → the id waited on and
// whether it is shared; answer (id, now) → the topic accepted, or null;
// timeout (id) → whether it was still pending; expire (now) → the ids gone.
const Q = (topic, id, now, fresh = false) => ({ op: 'request', topic, id, now, fresh });
const A = (id, now) => ({ op: 'answer', id, now });
const T = (id) => ({ op: 'timeout', id });
const E = (now) => ({ op: 'expire', now });
const transferScenarios = [
  { name: 'joiners for one topic share a request; it is answered once', steps: [Q('doc.1', 'r1', 0), Q('doc.1', 'r2', 500), Q('doc.2', 'r3', 600), A('r1', 900), A('r1', 950), Q('doc.1', 'r4', 1000)] },
  { name: 'an answer after the wait is discarded', steps: [Q('doc.1', 'r1', 0), A('r1', TRANSFER_WAIT_MS), Q('doc.1', 'r2', TRANSFER_WAIT_MS)] },
  { name: 'an answer just in time is taken', steps: [Q('doc.1', 'r1', 0), A('r1', TRANSFER_WAIT_MS - 1)] },
  { name: 'the wait ends: the request is no longer pending, and is not answered', steps: [Q('doc.1', 'r1', 0), T('r1'), T('r1'), A('r1', 10)] },
  { name: 'an unknown id is never taken', steps: [Q('doc.1', 'r1', 0), A('nope', 10), A('r1', 20)] },
  { name: 'a fresh request does not share; the older one is still answered', steps: [Q('doc.1', 'r1', 0), Q('doc.1', 'r2', 100, true), Q('doc.1', 'r3', 200), A('r1', 300), A('r2', 400)] },
  { name: 'expired requests are forgotten', steps: [Q('doc.1', 'r1', 0), Q('doc.2', 'r2', 1500), E(TRANSFER_WAIT_MS + 1), A('r2', TRANSFER_WAIT_MS + 2)] },
];
const transferBooks = transferScenarios.map(({ name, steps }) => {
  const book = new TransferBook();
  return {
    name,
    steps: steps.map((step) => {
      const result = step.op === 'request' ? book.request(step.topic, step.id, step.now, step.fresh)
        : step.op === 'answer' ? book.answer(step.id, step.now) ?? null
        : step.op === 'timeout' ? book.timeout(step.id)
        : book.expire(step.now);
      return { ...step, result, pending: book.size };
    }),
  };
});
const transferWantedCases = [[0, 0], [1, 0], [0, 1], [3, 60000]].map(([otherMembers, keepMs]) => ({ otherMembers, keepMs, wanted: transferWanted(otherMembers, keepMs) }));
const replyUrlCases = [
  ['http://10.0.0.2:9001/_/i/abc/callback/cluster:x/sig', 'http://10.0.0.2:9001'],
  ['http://10.0.0.2:9001/_/i/abc/callback/cluster:x/sig', 'http://10.0.0.2:9001/'],
  ['http://10.0.0.2:90011/_/callback/x/sig', 'http://10.0.0.2:9001'],
  ['http://evil.example/_/callback/x/sig', 'http://10.0.0.2:9001'],
  ['http://10.0.0.2:9001', 'http://10.0.0.2:9001'],
  ['http://10.0.0.2:9001/x', undefined],
  ['http://10.0.0.2:9001/x', ''],
].map(([replyUrl, base]) => ({ replyUrl, base: base ?? null, allowed: replyUrlAllowed(replyUrl, base) }));

writeFileSync(OUT, JSON.stringify({
  rules, ruleFor: { option: JSON.stringify(someOption), rules: someRules, cases: ruleForCases }, pick, grace, keys, boards, wire,
  stateBoards, joins, afterCovers, joinWaits: joinWaitsCases, wanted: { topic: 'doc.1', frame: stateWantedFrame('doc.1') }, members, held,
  transfer: { waitMs: TRANSFER_WAIT_MS, books: transferBooks, wanted: transferWantedCases, replyUrls: replyUrlCases },
}, null, 2) + '\n');
console.log('wrote', OUT.pathname);
