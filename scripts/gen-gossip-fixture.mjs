#!/usr/bin/env node
// Regenerates packages/gatecast/test/fixtures/gossip.json: the gossip layer's
// rules (docs/GOSSIP.md) — configuration, seeds, the scale of timeouts, the
// interest digest, which record wins, the random source, the datagram codec
// (encode, sign, verify, every reject), the peer transport's `sync` frame,
// and deterministic SWIM sequences: datagrams and time in, datagrams,
// events and membership out, with an injected clock and random source. Both
// runtimes are held to it (packages/gatecast/test/gossip-rules.test.ts,
// crates/gatecast-core/tests/gossip.rs).
//
// Expectations come from the TypeScript rules as BUILT:
//   npm run build -w gatecast && node scripts/gen-gossip-fixture.mjs
// Only regenerate for an intended change, and read the diff.
import { createHmac } from 'node:crypto';
import { writeFileSync } from 'node:fs';
import * as rules from '../packages/gatecast/dist/gossip-rules.js';
import {
  decodeGossip, decodeGossipBody, encodeGossip, encodeGossipBody, gossipConfigError, gossipOverrides, gossipRetransmits, gossipScale,
  gossipSeeds, gossipSize, gossipSuspicionMs, GossipInbox, GossipMachine, GossipRandom, interestHash, isGossipAddr, resolveGossip,
  GOSSIP_MAX_BYTES,
} from '../packages/gatecast/dist/gossip-rules.js';
import { decodePeerFrame, peerConfigError, peerWantsSync, SYNC_FRAME } from '../packages/gatecast/dist/peer-rules.js';

const OUT = new URL('../packages/gatecast/test/fixtures/gossip.json', import.meta.url);
const SECRET = 'fixture-gossip-secret-0123';
const OTHER = 'another-fleet-secret-9876';
const b64 = (buf) => Buffer.from(buf).toString('base64');

// ── configuration ──
const INTERNAL = ['10.0.0.0/8'];
const configCases = [
  [{}, {}],
  [{ seeds: 'gc.ns.svc' }, {}],
  [{ seeds: 'gc.ns.svc' }, { secret: SECRET }],
  [{ seeds: 'gc.ns.svc' }, { secret: SECRET, cidrs: INTERNAL }],
  [{ seeds: 'gc.ns.svc', secret: 'short' }, { cidrs: INTERNAL }],
  [{ seeds: 'gc.ns.svc', secret: SECRET, cidrs: 'private' }, {}],
  [{ seeds: 'gc.ns.svc', secret: SECRET, cidrs: '' }, { cidrs: INTERNAL }],
  [{ seeds: ' , ' }, { secret: SECRET, cidrs: INTERNAL }],
  [{ seeds: 'GC.ns.svc:8000, 10.0.0.5, 10.0.0.5:7946' }, { secret: SECRET, cidrs: INTERNAL }],
  [{ seeds: ['a:1', 'b'], port: 9000 }, { secret: SECRET, cidrs: INTERNAL }],
  [{ seeds: 'a', port: 0 }, { secret: SECRET, cidrs: INTERNAL }],
  [{ seeds: 'a:1', port: 0 }, { secret: SECRET, cidrs: INTERNAL }],
  [{ seeds: 'a:1', port: 70000 }, { secret: SECRET, cidrs: INTERNAL }],
  [{ seeds: 'a:1', port: 1.5 }, { secret: SECRET, cidrs: INTERNAL }],
  [{ seeds: 'a:0' }, { secret: SECRET, cidrs: INTERNAL }],
  [{ seeds: 'a:65536' }, { secret: SECRET, cidrs: INTERNAL }],
  [{ seeds: '[::1]:7946' }, { secret: SECRET, cidrs: INTERNAL }],
  [{ seeds: 'bad_host:1' }, { secret: SECRET, cidrs: INTERNAL }],
  [{ seeds: 'a:1', intervalMs: 0 }, { secret: SECRET, cidrs: INTERNAL }],
  [{ seeds: 'a:1', intervalMs: 250 }, { secret: SECRET, cidrs: INTERNAL }],
  [{ seeds: 'a:1', secret: 'x'.repeat(16) }, { secret: 'ignored-default-secret', cidrs: INTERNAL }],
].map(([config, defaults]) => {
  const error = gossipConfigError(config, defaults) ?? null;
  return { config, defaults, error, settings: error ? null : resolveGossip(config, defaults) };
});

const seedCases = [
  [undefined, 7946], ['', 7946], ['a', 7946], ['a', 0], ['A:1,a:1, b:2', 7946], [['x.y.z', '10.1.2.3:99'], 1], ['a:01', 7946],
  ['256.1.1.1:1', 7946], ['-a:1', 7946], ['a-:1', 7946], ['a..b:1', 7946], ['1.2.3.4', 5],
].map(([raw, port]) => ({ raw: raw ?? null, port, result: gossipSeeds(raw, port) }));

const addrCases = ['10.0.0.1:7946', '10.0.0.1:0', '10.0.0.1', '010.0.0.1:1', '255.255.255.255:65535', '256.0.0.1:1', 'host:1', '1.2.3.4:65536', ':1']
  .map((addr) => ({ addr, ok: isGossipAddr(addr) }));

const scale = [0, 1, 2, 9, 10, 11, 99, 100, 250, 1000].map((live) => ({
  live, scale: gossipScale(live), suspicionMs: gossipSuspicionMs(live, 1000), retransmits: gossipRetransmits(live),
}));

const hashes = [[], ['a'], ['b', 'a', 'a'], ['room.*', 'doc.**', 'x'], ['ü', 'z', '☃', '😀']].map((patterns) => ({ patterns, hash: interestHash(patterns) }));

const rec = (n, st, v = 0) => ({ i: 'm1', n, st, v });
const overrides = [
  [rec(1, 'alive'), rec(0, 'dead')], [rec(0, 'alive'), rec(1, 'alive')], [rec(0, 'suspect'), rec(0, 'alive')],
  [rec(0, 'alive'), rec(0, 'suspect')], [rec(0, 'dead'), rec(0, 'suspect')], [rec(0, 'left'), rec(0, 'dead')],
  [rec(0, 'dead'), rec(0, 'left')], [rec(0, 'alive', 3), rec(0, 'alive', 2)], [rec(0, 'alive', 2), rec(0, 'alive', 2)],
  [rec(0, 'suspect', 9), rec(0, 'suspect', 1)], [rec(2, 'suspect'), rec(1, 'dead')],
].map(([incoming, current]) => ({ incoming, current, overrides: gossipOverrides(incoming, current) }));

const random = [1, 0, 0xdeadbeef].map((seed) => {
  const r = new GossipRandom(seed);
  return { seed, values: Array.from({ length: 12 }, () => r.next()), below: Array.from({ length: 6 }, (_, i) => r.below(i + 1)) };
});

// ── datagrams ──
const TAG_A = 'aaaa1111';
const TAG_B = 'bbbb2222';
const TAG_C = 'cccc3333';
const meA = { i: TAG_A, b: 'http://10.0.0.1:8081', n: 0, st: 'alive', v: 2, h: interestHash(['room.*']) };
const bodies = [
  { k: 'ping', f: TAG_A, s: 1, t: 1_700_000_000_000, p: 7, me: meA },
  { k: 'ack', f: TAG_B, s: 99, t: 1_700_000_000_001, p: 7, m: [{ i: TAG_C, a: '10.0.0.3:7946', n: 2, st: 'suspect', v: 0 }] },
  { k: 'ping-req', f: TAG_A, s: 2, t: 1_700_000_000_002, p: 8, x: TAG_C, me: meA },
  { k: 'sync', f: TAG_A, s: 3, t: 1_700_000_000_003, me: meA },
  { k: 'members', f: TAG_B, s: 4, t: 1_700_000_000_004, c: TAG_B, m: [{ i: TAG_A, b: 'https://pod-a.internal:8443', a: '10.0.0.1:7946', n: 5, st: 'dead', v: 1, h: '0123456789abcdef' }] },
  { k: 'leave', f: TAG_C, s: 5, t: 1_700_000_000_005, me: { i: TAG_C, n: 3, st: 'left', v: 0 } },
];
const encode = bodies.flatMap((body) => [0, 600, GOSSIP_MAX_BYTES].map((pad) => {
  const datagram = encodeGossip(SECRET, body, pad);
  return { secret: SECRET, body, pad, text: encodeGossipBody(body), size: gossipSize(body), datagram: b64(datagram) };
}));

const bodyTexts = [
  '{"k":"ping","f":"aaaa1111","s":1,"t":5,"p":1}',
  '{"k":"ping","f":"aaaa1111","s":1,"t":5}',
  '{"k":"ack","f":"aaaa1111","s":1,"t":5,"p":1,"extra":true}',
  '{"k":"ping-req","f":"aaaa1111","s":1,"t":5,"p":1}',
  '{"k":"ping-req","f":"aaaa1111","s":1,"t":5,"p":1,"x":"bbbb2222"}',
  '{"k":"leave","f":"aaaa1111","s":1,"t":5}',
  '{"k":"gossip","f":"aaaa1111","s":1,"t":5}',
  '{"k":"sync","f":"AAAA","s":1,"t":5}',
  '{"k":"sync","f":"aaaa1111","s":-1,"t":5}',
  '{"k":"sync","f":"aaaa1111","s":1.5,"t":5}',
  '{"k":"sync","f":"aaaa1111","s":1e3,"t":5}',
  '{"k":"sync","f":"aaaa1111","s":9007199254740992,"t":5}',
  '{"k":"sync","f":"aaaa1111","s":1,"t":5,"c":""}',
  '{"k":"sync","f":"aaaa1111","s":1,"t":5,"c":"Bad"}',
  '{"k":"sync","f":"aaaa1111","s":1,"t":5,"me":{"i":"bbbb2222","n":0,"st":"alive","v":0}}',
  '{"k":"sync","f":"aaaa1111","s":1,"t":5,"me":{"i":"aaaa1111","n":0,"st":"zombie","v":0}}',
  '{"k":"sync","f":"aaaa1111","s":1,"t":5,"m":[{"i":"b1","a":"10.0.0.1","n":0,"st":"alive","v":0}]}',
  '{"k":"sync","f":"aaaa1111","s":1,"t":5,"m":[{"i":"b1","b":"ftp://x","n":0,"st":"alive","v":0}]}',
  '{"k":"sync","f":"aaaa1111","s":1,"t":5,"m":[{"i":"b1","n":0,"st":"alive","v":0,"h":"ABC"}]}',
  '{"k":"sync","f":"aaaa1111","s":1,"t":5,"m":{}}',
  `{"k":"sync","f":"aaaa1111","s":1,"t":5,"m":[${Array.from({ length: 65 }, (_, i) => `{"i":"m${i}","n":0,"st":"alive","v":0}`).join(',')}]}`,
  '[1,2]',
  'not json',
  '{"k":"ping","f":"aaaa1111","s":1,"t":5,"p":1}   ',
].map((text) => ({ text, body: decodeGossipBody(text) ?? null }));

// The inbox: every check, in order, and replays.
const NOW = 1_700_000_100_000;
const at = (s, t = NOW, extra = {}) => encodeGossip(SECRET, { k: 'ping', f: TAG_A, s, t, p: 1, ...extra }, 0);
const tampered = Buffer.from(at(50));
tampered[tampered.length - 2] ^= 1;
const badMagic = Buffer.from(at(51));
badMagic[0] = 0x58;
const inboxSteps = [
  [at(10), '10.0.0.1'],
  [at(10), '10.0.0.1'], // replayed
  [at(12), '10.0.0.1'],
  [at(11), '10.0.0.1'], // older, inside the window: new
  [at(11), '10.0.0.1'], // seen
  [at(200), '10.0.0.1'],
  [at(136), '10.0.0.1'], // 200 - 64: outside the window
  [at(137), '10.0.0.1'],
  [at(201), '8.8.8.8'], // another network
  [encodeGossip(OTHER, { k: 'ping', f: TAG_A, s: 202, t: NOW, p: 1 }), '10.0.0.1'],
  [tampered, '10.0.0.1'],
  [badMagic, '10.0.0.1'],
  [Buffer.alloc(10, 1), '10.0.0.1'],
  [Buffer.concat([at(300), Buffer.alloc(GOSSIP_MAX_BYTES)]), '10.0.0.1'],
  [encodeGossip(SECRET, { k: 'ping', f: TAG_A, s: 301, t: NOW, p: 1 }, GOSSIP_MAX_BYTES), '10.0.0.1'],
  [at(302, NOW - 30_000), '10.0.0.1'],
  [at(303, NOW - 30_001), '10.0.0.1'],
  [at(304, NOW + 30_001), '10.0.0.1'],
  [encodeGossip(SECRET, { k: 'ping', f: TAG_B, s: 10, t: NOW, p: 1 }), '10.0.0.2'], // another sender's own sequence
  [encodeGossip(SECRET, { k: 'ping', f: TAG_B, s: 10, t: NOW, p: 1 }), '::ffff:10.0.0.2'],
];
const inbox = new GossipInbox(SECRET, INTERNAL);
const inboxCases = {
  secret: SECRET,
  cidrs: INTERNAL,
  steps: inboxSteps.map(([datagram, from]) => ({ datagram: b64(datagram), from, now: NOW, result: inbox.accept(datagram, from, NOW) })),
};

// A validly signed, malformed body (reached only past the signature), and one not UTF-8.
const signedRaw = (raw) => {
  const text = Buffer.from(raw);
  const mac = createHmac('sha256', SECRET).update(Buffer.concat([Buffer.from('GCG1'), text])).digest();
  return Buffer.concat([Buffer.from('GCG1'), mac, text]);
};
const decodeCases = [signedRaw('not json'), signedRaw(Buffer.from([0x7b, 0xff, 0x7d])), signedRaw('{"k":"ping","f":"aaaa1111","s":1,"t":1700000100000,"p":1}')]
  .map((datagram) => ({ datagram: b64(datagram), now: NOW, result: decodeGossip(SECRET, datagram, NOW) }));

// ── the peer transport's `sync` ──
const peer = {
  frames: [SYNC_FRAME, '{"op":"sync","extra":1}'].map((raw) => ({ raw, frame: decodePeerFrame(raw) })),
  wantsSync: [0, 1, 2, 3].map((mismatches) => ({ mismatches, sync: peerWantsSync(mismatches) })),
  config: [
    [{ secret: SECRET }, false], [{ secret: SECRET }, true], [{ secret: 'short' }, true],
  ].map(([config, gossip]) => ({ config, gossip, error: peerConfigError(config, gossip) ?? null })),
};

// ── SWIM sequences ──
const snapshot = (m) => ({ self: m.self(), members: m.list() });

/** One machine, fed the inputs given; what it answers is recorded. */
function scripted(name, options, inputs) {
  const m = new GossipMachine(options);
  const steps = [];
  for (const input of inputs) {
    let out = [];
    switch (input.op) {
      case 'poll': out = m.poll(input.at); break;
      case 'receive': out = m.receive(input.at, input.from, input.body, input.bytes); break;
      case 'seeds': m.setSeeds(input.seeds); break;
      case 'digest': m.setDigest(input.version, input.hash); break;
      case 'leave': out = m.leave(input.at); break;
      default: throw new Error(input.op);
    }
    steps.push({ ...input, out, events: m.takeEvents(), ...snapshot(m), wake: m.nextWake(input.at ?? 0) });
  }
  return { name, options, steps };
}

/**
 * Machines on a simulated network (1 ms per hop, datagrams sized as encoded):
 * every machine's inputs and answers are recorded, so each can be replayed
 * alone. `crash[addr] = t`: from t that machine neither sends nor receives.
 */
function simulated(name, nodes, until, crash = {}) {
  const machines = nodes.map((n) => ({ ...n, m: new GossipMachine(n.options), steps: [] }));
  const byAddr = new Map(machines.map((x) => [x.addr, x]));
  const inflight = [];
  const record = (x, input, out) => {
    x.steps.push({ ...input, out, events: x.m.takeEvents(), ...snapshot(x.m), wake: x.m.nextWake(input.at ?? 0) });
    const down = crash[x.addr] !== undefined && input.at >= crash[x.addr];
    if (down) return;
    for (const o of out) {
      inflight.push({ at: input.at + 1, to: o.to, from: x.addr, body: o.body, bytes: encodeGossip(SECRET, o.body, o.pad).length });
    }
  };
  for (const x of machines) {
    if (x.seeds) {
      x.m.setSeeds(x.seeds);
      record(x, { op: 'seeds', seeds: x.seeds }, []);
    }
  }
  for (;;) {
    const down = (x, t) => crash[x.addr] !== undefined && t >= crash[x.addr];
    const live = machines.filter((x) => !down(x, x.m.nextWake(0)));
    let next = Infinity;
    for (const x of live) next = Math.min(next, x.m.nextWake(0));
    for (const d of inflight) next = Math.min(next, d.at);
    if (next > until) break;
    // Deliveries first, in order sent; then polls, in node order.
    const due = inflight.filter((d) => d.at === next);
    for (const d of due) inflight.splice(inflight.indexOf(d), 1);
    for (const d of due) {
      const x = byAddr.get(d.to);
      if (!x || down(x, next)) continue;
      record(x, { op: 'receive', at: next, from: d.from, body: d.body, bytes: d.bytes }, x.m.receive(next, d.from, d.body, d.bytes));
    }
    for (const x of live) {
      if (down(x, next)) continue;
      if (x.m.nextWake(next) <= next) record(x, { op: 'poll', at: next }, x.m.poll(next));
    }
  }
  return machines.map((x) => ({ name: `${name}: ${x.options.tag}`, options: x.options, steps: x.steps }));
}

const opts = (tag, base, extra = {}) => ({ tag, ...(base ? { base } : {}), intervalMs: 100, seed: tag.charCodeAt(0) * 7919, seq: 1000, now: 0, ...extra });
const A1 = '10.0.0.1:7946';
const B1 = '10.0.0.2:7946';
const C1 = '10.0.0.3:7946';
const D1 = '10.0.0.4:7946';

const machines = [
  // Joining by one seed, probing in rounds; then C crashes: suspect, dead, forgotten.
  ...simulated('join, probe, fail', [
    { addr: A1, options: opts(TAG_A, 'http://10.0.0.1:8081') },
    { addr: B1, options: opts(TAG_B, 'http://10.0.0.2:8081'), seeds: [A1] },
    { addr: C1, options: opts(TAG_C, undefined), seeds: [A1] },
    { addr: D1, options: opts('dddd4444', 'http://10.0.0.4:8081'), seeds: [B1] },
  ], 2_300, { [C1]: 1_500 }),
];

// One machine, datagrams written by hand.
const body = (k, f, s, t, extra = {}) => ({ k, f, s, t, ...extra });
const rb = (i, a, n = 0, st = 'alive', v = 0, extra = {}) => ({ i, ...(extra.b ? { b: extra.b } : {}), a, n, st, v, ...(extra.h ? { h: extra.h } : {}) });
const bootstrap = (t) => ({ op: 'receive', at: t, from: A1, bytes: GOSSIP_MAX_BYTES, body: body('members', TAG_A, 1, t, {
  me: { i: TAG_A, b: 'http://10.0.0.1:8081', n: 0, st: 'alive', v: 0 },
  m: [rb(TAG_C, C1), rb('dddd4444', D1), rb('eeee5555', '10.0.0.5:7946')],
}) });

machines.push(scripted('refute a suspicion, then a death', opts(TAG_B, 'http://10.0.0.2:8081'), [
  { op: 'seeds', seeds: [A1] },
  { op: 'poll', at: 0 },
  bootstrap(1),
  { op: 'receive', at: 5, from: C1, bytes: 400, body: body('ping', TAG_C, 1, 5, { p: 3, m: [rb(TAG_B, B1, 0, 'suspect')] }) },
  { op: 'receive', at: 6, from: C1, bytes: 400, body: body('ping', TAG_C, 2, 6, { p: 4, m: [rb(TAG_B, B1, 1, 'dead')] }) },
  { op: 'receive', at: 7, from: C1, bytes: 400, body: body('ping', TAG_C, 3, 7, { p: 5, m: [rb(TAG_B, B1, 0, 'alive', 9)] }) },
  { op: 'receive', at: 7, from: C1, bytes: 400, body: body('ping', TAG_C, 30, 7, { p: 5, m: [rb(TAG_B, B1, 2, 'alive', 9)] }) },
  { op: 'receive', at: 8, from: C1, bytes: 1150, body: body('ping', TAG_C, 4, 8, { p: 6, m: [rb('dddd4444', D1, 0, 'suspect')] }) },
  { op: 'receive', at: 9, from: D1, bytes: 1150, body: body('ping', 'dddd4444', 1, 9, { p: 1, me: { i: 'dddd4444', n: 1, st: 'alive', v: 0 } }) },
  { op: 'poll', at: 100 },
  { op: 'poll', at: 150 },
  { op: 'poll', at: 200 },
]));

machines.push(scripted('indirect probes and relays; no answer larger than the question', opts(TAG_B, 'http://10.0.0.2:8081'), [
  { op: 'poll', at: 0 },
  bootstrap(1),
  { op: 'poll', at: 100 },
  { op: 'poll', at: 150 },
  { op: 'receive', at: 160, from: A1, bytes: 1150, body: body('ping-req', TAG_A, 2, 160, { p: 41, x: TAG_C }) },
  { op: 'receive', at: 161, from: C1, bytes: 300, body: body('ack', TAG_C, 9, 161, { p: 3 }) },
  { op: 'receive', at: 161, from: C1, bytes: 300, body: body('ack', TAG_C, 10, 161, { p: 2 }) },
  { op: 'receive', at: 161, from: C1, bytes: 300, body: body('ack', TAG_C, 11, 161, { p: 2 }) },
  { op: 'receive', at: 162, from: A1, bytes: 1150, body: body('ping-req', TAG_A, 3, 162, { p: 42, x: 'ffff6666' }) },
  { op: 'receive', at: 163, from: A1, bytes: 90, body: body('ping', TAG_A, 4, 163, { p: 43 }) },
  { op: 'receive', at: 164, from: A1, bytes: 250, body: body('ping', TAG_A, 5, 164, { p: 44 }) },
  { op: 'receive', at: 165, from: A1, bytes: 110, body: body('ping', TAG_A, 6, 165, { p: 45 }) },
  { op: 'poll', at: 200 },
  { op: 'poll', at: 250 },
  { op: 'poll', at: 300 },
  { op: 'poll', at: 700 },
  { op: 'poll', at: 1200 },
  { op: 'poll', at: 4000 },
]));

const many = Array.from({ length: 14 }, (_, i) => rb(`m${String(i).padStart(2, '0')}x${'9'.repeat(20)}`, `10.0.1.${i + 1}:7946`, i, i % 5 === 4 ? 'suspect' : 'alive', i, { b: `http://10.0.1.${i + 1}:8081`, h: interestHash([`t${i}`]) }));
machines.push(scripted('sync: joining pages, and answering in pages', opts(TAG_B, 'http://10.0.0.2:8081'), [
  { op: 'seeds', seeds: [A1, C1] },
  { op: 'poll', at: 0 },
  { op: 'receive', at: 2, from: A1, bytes: 1150, body: body('members', TAG_A, 7, 2, { c: many[4].i, m: many.slice(0, 5) }) },
  { op: 'receive', at: 3, from: A1, bytes: 1150, body: body('members', TAG_A, 8, 3, { m: many.slice(5, 10) }) },
  { op: 'receive', at: 4, from: '10.9.9.9:7946', bytes: 1150, body: body('members', TAG_A, 9, 4, { c: 'zz', m: many.slice(10) }) },
  { op: 'receive', at: 5, from: D1, bytes: 1150, body: body('sync', 'dddd4444', 1, 5, { me: { i: 'dddd4444', n: 0, st: 'alive', v: 0 } }) },
  { op: 'receive', at: 6, from: D1, bytes: 700, body: body('sync', 'dddd4444', 2, 6, { c: many[3].i }) },
  { op: 'receive', at: 7, from: D1, bytes: 1150, body: body('sync', 'dddd4444', 3, 7, { c: 'zzzz' }) },
  { op: 'receive', at: 8, from: D1, bytes: 60, body: body('sync', 'dddd4444', 4, 8, {}) },
  { op: 'poll', at: 100 },
]));

machines.push(scripted('interest digests ride on gossip', opts(TAG_B, 'http://10.0.0.2:8081'), [
  { op: 'poll', at: 0 },
  bootstrap(1),
  { op: 'digest', version: 3, hash: interestHash(['room.*']) },
  { op: 'poll', at: 100 },
  { op: 'receive', at: 110, from: C1, bytes: 1150, body: body('ping', TAG_C, 5, 110, { p: 1, me: { i: TAG_C, n: 0, st: 'alive', v: 4, h: interestHash(['a']) } }) },
  { op: 'receive', at: 111, from: A1, bytes: 1150, body: body('ping', TAG_A, 5, 111, { p: 2, m: [rb(TAG_C, C1, 0, 'alive', 2, { h: interestHash([]) })] }) },
  { op: 'digest', version: 3, hash: interestHash(['room.*']) },
  { op: 'digest', version: 4, hash: undefined },
  { op: 'poll', at: 200 },
]));

machines.push(scripted('leaving, and a member that left', opts(TAG_B, 'http://10.0.0.2:8081'), [
  { op: 'poll', at: 0 },
  bootstrap(1),
  { op: 'receive', at: 2, from: '10.0.0.5:7946', bytes: 400, body: body('leave', 'eeee5555', 3, 2, { me: { i: 'eeee5555', n: 1, st: 'left', v: 0 } }) },
  { op: 'leave', at: 3 },
  { op: 'receive', at: 4, from: C1, bytes: 1150, body: body('ping', TAG_C, 9, 4, { p: 1 }) },
  { op: 'poll', at: 100 },
]));

// ── every constant both runtimes must agree on ──
const constants = Object.fromEntries(
  Object.entries(rules).filter(([name, value]) => /^[A-Z][A-Z0-9_]+$/.test(name) && (typeof value === 'number' || typeof value === 'string')).sort(),
);

const fixture = {
  secret: SECRET,
  constants,
  config: configCases,
  seeds: seedCases,
  addrs: addrCases,
  scale,
  hashes,
  overrides,
  random,
  encode,
  bodies: bodyTexts,
  inbox: inboxCases,
  decode: decodeCases,
  peer,
  machines,
};
/** Pretty to three levels, each case or step on one line: a reviewable diff, a small file. */
function layout(value, depth = 0, max = 3) {
  if (depth >= max || value === null || typeof value !== 'object') return JSON.stringify(value);
  const pad = ' '.repeat(depth + 1);
  if (Array.isArray(value)) return value.length === 0 ? '[]' : `[\n${value.map((v) => pad + layout(v, depth + 1, max)).join(',\n')}\n${' '.repeat(depth)}]`;
  const entries = Object.entries(value).filter(([, v]) => v !== undefined);
  return `{\n${entries.map(([k, v]) => `${pad}${JSON.stringify(k)}: ${layout(v, depth + 1, k === 'steps' ? max + 2 : max)}`).join(',\n')}\n${' '.repeat(depth)}}`;
}
writeFileSync(OUT, `${layout(fixture)}\n`);
console.log(`wrote ${OUT.pathname}: ${machines.length} sequences, ${machines.reduce((n, m) => n + m.steps.length, 0)} steps`);
