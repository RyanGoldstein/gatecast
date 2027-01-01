#!/usr/bin/env node
// Regenerates packages/gatecast/test/fixtures/by-reference.json: large
// messages fetched by GET (docs/BY-REFERENCE.md) — the `messaging` option,
// which frames go by reference, the byRef frame and URL, the `ref=` query,
// and a connection's kept frames step by step. Both runtimes are held to it
// (packages/gatecast/test/by-reference.test.ts,
// crates/gatecast-core/tests/by_reference.rs).
//
// Expectations come from the TypeScript rules as BUILT:
//   npm run build -w gatecast && node scripts/gen-by-reference-fixture.mjs
// Only regenerate for an intended change, and read the diff.
import { writeFileSync } from 'node:fs';
import {
  messagingEnabled, byReferenceRule, byRefWanted, byRefUrl, byRefFrame, frameTopic, refQuery, RefStore,
  BY_REFERENCE_DEFAULT_TTL_MS, BY_REFERENCE_DEFAULT_MAX_HELD_BYTES,
} from '../packages/gatecast/dist/by-reference-rules.js';

const OUT = new URL('../packages/gatecast/test/fixtures/by-reference.json', import.meta.url);

// ── the option ──
const optionCases = [
  true, false, undefined, null, 'true', 1, [], {},
  { byReference: { minBytes: 65536 } },
  { byReference: { minBytes: 1024, ttlMs: 5000, maxHeldBytes: 1048576 } },
  { byReference: { minBytes: 0 } },
  { byReference: { minBytes: 1.5 } },
  { byReference: { minBytes: '1024' } },
  { byReference: {} },
  { byReference: { minBytes: 10, ttlMs: -1 } },
  { byReference: { minBytes: 10, maxHeldBytes: 0 } },
  { byReference: { minBytes: 10, other: 1 } },
  { byReference: true },
  { byReference: null },
  { other: 1 },
];
const options = optionCases.map((messaging) => {
  const enabled = messagingEnabled(messaging);
  try {
    return { messaging: messaging ?? null, enabled, rule: byReferenceRule(messaging) ?? null };
  } catch (err) {
    return { messaging: messaging ?? null, enabled, error: err.message };
  }
});

// ── which frames ──
const rule = { minBytes: 100, ttlMs: BY_REFERENCE_DEFAULT_TTL_MS, maxHeldBytes: BY_REFERENCE_DEFAULT_MAX_HELD_BYTES };
const wanted = [[0, rule], [100, rule], [101, rule], [1_000_000, null]].map(([bytes, r]) => ({ bytes, rule: r, wanted: byRefWanted(bytes, r ?? undefined) }));

// ── the frame and its URL ──
const frames = [
  ['https://app.example.com/_/i/ab12cd/message/c-1', 'AAAAAAAAAAAAAAAAAAAAAA', 70000],
  ['http://localhost:8080/_/message/c-2', 'abcdefghij_-KLMNOPQRST', 101],
  ['http://localhost:8080/_/message/c-3', 'BBBBBBBBBBBBBBBBBBBBBB', 90000, 'doc."1"'],
].map(([messageUrl, refId, bytes, topic]) => {
  const url = byRefUrl(messageUrl, refId);
  return { messageUrl, refId, bytes, ...(topic === undefined ? {} : { topic }), url, frame: byRefFrame(url, bytes, topic) };
});

// ── the topic a byRef frame names ──
const topics = [
  '{"topic":"doc.1","action":"state","state":null}',
  '{"data":{"topic":"inner"},"topic":"room.7","id":"x"}',
  '{"action":"published","data":{"topic":"inner"}}',
  '{"topic":5}',
  '[{"topic":"a"}]',
  'not json',
].map((frame) => ({ frame, topic: frameTopic(frame) ?? null }));

// ── the query ──
const queries = [
  '?ref=AAAAAAAAAAAAAAAAAAAAAA', 'ref=abcdefghij_-KLMNOPQRST', '?x=1&ref=AAAAAAAAAAAAAAAAAAAAAA', '?ref=short', '?ref=AAAAAAAAAAAAAAAAAAAAAAA',
  '?ref=AAAAAAAAAAAAAAAAAAAA%3D%3D', '?refs=AAAAAAAAAAAAAAAAAAAAAA', '?ref', '', '?ref=AAAAAAAAAAAAAAAAAAAAAA&ref=BBBBBBBBBBBBBBBBBBBBBB',
].map((query) => ({ query, ref: refQuery(query) ?? null }));

// ── a connection's kept frames ──
// Steps: put (id, bytes, now) → the ids dropped; take (id, now) → the body or
// null; expire (now) → the ids dropped. After each: what is held.
const P = (id, bytes, now) => ({ op: 'put', id, bytes, now });
const K = (id, now) => ({ op: 'take', id, now });
const X = (now) => ({ op: 'expire', now });
const storeScenarios = [
  { name: 'single use', maxHeldBytes: 1000, ttlMs: 30000, steps: [P('a', 10, 0), K('a', 1), K('a', 2)] },
  { name: 'gone after its ttl', maxHeldBytes: 1000, ttlMs: 100, steps: [P('a', 10, 0), K('a', 100), P('b', 10, 0), K('b', 99)] },
  { name: 'expired frames are dropped as time passes', maxHeldBytes: 1000, ttlMs: 100, steps: [P('a', 10, 0), P('b', 20, 50), X(99), X(100), P('c', 5, 150), X(1000)] },
  { name: 'past the budget the oldest are dropped', maxHeldBytes: 100, ttlMs: 30000, steps: [P('a', 40, 0), P('b', 40, 1), P('c', 40, 2), K('a', 3), K('b', 4), K('c', 5)] },
  { name: 'a frame larger than the budget is kept alone', maxHeldBytes: 100, ttlMs: 30000, steps: [P('a', 40, 0), P('b', 500, 1), K('a', 2), P('c', 10, 3), K('b', 4)] },
  { name: 'an unknown id is not found, and takes nothing', maxHeldBytes: 1000, ttlMs: 30000, steps: [P('a', 10, 0), K('z', 1), K('a', 2)] },
];
const stores = storeScenarios.map(({ name, maxHeldBytes, ttlMs, steps }) => {
  const store = new RefStore(maxHeldBytes, ttlMs);
  return {
    name, maxHeldBytes, ttlMs,
    steps: steps.map((step) => {
      const result = step.op === 'put' ? store.put(step.id, `body-${step.id}`, step.bytes, step.now)
        : step.op === 'take' ? store.take(step.id, step.now) ?? null
        : store.expire(step.now);
      return { ...step, result, heldBytes: store.heldBytes, size: store.size };
    }),
  };
});

writeFileSync(OUT, JSON.stringify({
  defaults: { ttlMs: BY_REFERENCE_DEFAULT_TTL_MS, maxHeldBytes: BY_REFERENCE_DEFAULT_MAX_HELD_BYTES },
  options, wanted, frames, topics, queries, stores,
}, null, 2) + '\n');
console.log(`wrote ${OUT.pathname}`);
