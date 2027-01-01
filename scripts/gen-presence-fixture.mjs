#!/usr/bin/env node
// Regenerates packages/gatecast/test/fixtures/presence.json: presence
// (docs/PRESENCE.md) — the option, which rule a topic takes, the data limit,
// the changes between two lists and the frames that carry them. Both runtimes
// are held to it (packages/gatecast/test/presence-rules.test.ts,
// crates/gatecast-core/tests/presence.rs).
//
// Expectations come from the TypeScript rules as BUILT:
//   npm run build -w gatecast && node scripts/gen-presence-fixture.mjs
// Only regenerate for an intended change, and read the diff.
import { writeFileSync } from 'node:fs';
import * as r from '../packages/gatecast/dist/presence-rules.js';

const OUT = new URL('../packages/gatecast/test/fixtures/presence.json', import.meta.url);
const opt = (presence) => { try { return { presence, rules: r.presenceRules(presence) }; } catch (e) { return { presence, error: e.message }; } };
const options = [
  null, false, true, {}, { topics: {} }, { topics: { 'doc.*': true } },
  { topics: { 'doc.*': { maxDataBytes: 256, data: 'all' }, '**': {} } },
  { topics: { 'doc.*': { maxDataBytes: 0 } } }, { topics: { 'doc.*': { maxDataBytes: 4097 } } }, { topics: { 'doc.*': { maxDataBytes: 4096 } } },
  { topics: { 'doc.*': { maxDataBytes: 1.5 } } }, { topics: { 'doc.*': { maxDataBytes: '1' } } },
  { topics: { 'doc.*': { data: 'readers' } } }, { topics: { 'doc.*': { other: 1 } } }, { topics: { '': true } },
  { topics: { 'doc.*': 1 } }, { topics: { 'doc.*': false } }, { topics: [] }, { other: 1 }, 'yes', 1, [],
].map((p) => (p === null ? { presence: null, rules: [] } : opt(p)));
const rules = r.presenceRules({ topics: { 'doc.*': { maxDataBytes: 16 }, 'chat.**': { data: 'all' } } });
const ruleFor = ['doc.1', 'doc.1.x', 'doc.*', 'chat.a.b', 'chat.*', 'other'].map((topic) => ({ topic, pattern: r.presenceRuleFor(rules, topic)?.pattern ?? null }));
const dataErrors = [
  [null, 16], [{ a: 1 }, 16], ['x'.repeat(14), 16], ['x'.repeat(15), 16], ['é'.repeat(7), 16], ['é'.repeat(8), 16],
  [[1, 2, 3], 7], [[1, 2, 3], 6], [true, 4], [1.5, 3], [{ cursor: { x: 1, y: 2 }, name: 'Ann' }, 1024],
].map(([data, max]) => ({ data, maxBytes: max, error: r.presenceDataError(data, max) ?? null }));
const m = (c, since, extra = {}) => ({ connectionId: c, since, ...extra });
const changes = [
  [[], []],
  [[], [m('a', 1)]],
  [[m('a', 1)], []],
  [[m('a', 1), m('b', 2)], [m('a', 1), m('b', 2)]],
  [[m('a', 1, { data: { x: 1, y: 2 } })], [m('a', 1, { data: { y: 2, x: 1 } })]],
  [[m('a', 1, { data: { x: 1 } })], [m('a', 1, { data: { x: 2 } })]],
  [[m('a', 1, { data: { x: 1 } })], [m('a', 1)]],
  [[m('a', 1, { principal: 'p' })], [m('a', 1, { principal: 'q' })]],
  [[m('a', 1), m('b', 2), m('c', 3)], [m('b', 2, { data: [1] }), m('d', 4), m('e', 5, { principal: 'pe' })]],
].map(([before, after]) => {
  const c = r.presenceChanges(before, after);
  return { before, after, changes: c, frame: r.presenceChangeFrame('doc.1', c) ?? null };
});
const lists = [[], [m('a', 1, { principal: 'pa', data: { n: 1 } }), m('b', 2, { data: null })]].map((members) => ({ topic: 'doc.1', members, frame: r.presenceListFrame('doc.1', members) }));
const sorted = { members: [m('c', 2), m('b', 1), m('a', 2), m('d', 1)], sorted: r.sortPresence([m('c', 2), m('b', 1), m('a', 2), m('d', 1)]).map((x) => x.connectionId) };
const fromWire = [m('a', 1), { connectionId: 'a', since: 1, principal: 'p', data: { k: 1 } }, { connectionId: 'a', since: 1, data: null }, { connectionId: '', since: 1 }, { connectionId: 'a' }, { connectionId: 'a', since: '1' }, { connectionId: 'a', since: 1, principal: 7 }, 'a', null, [1]]
  .map((value) => ({ value, member: r.presenceMemberFromWire(value) ?? null }));
writeFileSync(OUT, JSON.stringify({
  about: 'Presence rules (docs/PRESENCE.md). Read by test/presence-rules.test.ts (src/presence-rules.ts) and crates/gatecast-core/tests/presence.rs (gatecast_core::presence).',
  options, ruleFor, dataErrors, changes, lists, sorted, fromWire,
}, null, 2) + '\n');
