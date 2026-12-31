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
  boardJoin, boardLeave, boardReap, boardRead, emptyBoard, graceHold, leadershipKeys, leadershipRules, pickLeader, ruleFor, wireLeader,
} from '../packages/gatecast/dist/leadership-rules.js';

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

// ── wire ──
const wire = [
  { leader: { connectionId: 'c1', principal: 'u1' }, term: 3, recipient: 'c1' },
  { leader: { connectionId: 'c1' }, term: 1, recipient: 'c2' },
  { leader: null, term: 4, recipient: 'c1' },
].map((c) => ({ ...c, wire: wireLeader(c.leader ?? undefined, c.term, c.recipient) }));

writeFileSync(OUT, JSON.stringify({ rules, ruleFor: { option: JSON.stringify(someOption), rules: someRules, cases: ruleForCases }, pick, grace, keys, boards, wire }, null, 2) + '\n');
console.log('wrote', OUT.pathname);
