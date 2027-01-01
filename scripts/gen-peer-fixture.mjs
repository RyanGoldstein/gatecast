#!/usr/bin/env node
// Regenerates packages/gatecast/test/fixtures/peer.json: the peer transport's
// rules (docs/PEER-TRANSPORT.md) and replay across instances (docs/REPLAY.md)
// — configuration, discovery targets, the handshake proofs, every frame on a
// peer connection, interest, who a publish goes to, which connection is kept,
// and `replay.request` with its answer. Both runtimes are held to it
// (packages/gatecast/test/peer-rules.test.ts, crates/gatecast-core/tests/peer.rs).
//
// Expectations come from the TypeScript rules as BUILT:
//   npm run build -w gatecast && node scripts/gen-peer-fixture.mjs
// Only regenerate for an intended change, and read the diff.
import { writeFileSync } from 'node:fs';
import * as rules from '../packages/gatecast/dist/peer-rules.js';
import {
  acceptFrame, authFrame, BYE_FRAME, challengeFrame, decodePeerFrame, decodeReplayAnswer, decodeReplayRequest, dnsHost, dnsTargets,
  InterestTable, interestDeltaFrame, interestFrames, keepConnection, LOST_FRAME, msgFrame, peerBackoffMs, peerConfigError, peerEndpoint,
  peerIdleMs, peerListenError, peerNetworkAllowed, peerProof, peerRecipients, peerRecorded, peerUrls, replayAnswerBody, ReplayAskBook, replayRequestMessage,
  verifyPeerProof,
} from '../packages/gatecast/dist/peer-rules.js';

const OUT = new URL('../packages/gatecast/test/fixtures/peer.json', import.meta.url);
const SECRET = 'fixture-secret-0123456789';

// ── configuration ──
const configCases = [
  undefined,
  {},
  { dns: 'http://peers:8081' },
  { secret: 'short', dns: 'http://peers:8081' },
  { secret: SECRET },
  { secret: SECRET, dns: 'http://peers:8081' },
  { secret: SECRET, dns: 'http://peers:8081/' },
  { secret: SECRET, dns: 'peers:8081' },
  { secret: SECRET, dns: 'http://peers:8081/path' },
  { secret: SECRET, urls: 'http://a:1, http://b:2/' },
  { secret: SECRET, urls: ['http://a:1', 'ftp://b'] },
  { secret: SECRET, urls: ' , ' },
  { secret: SECRET, urls: 'https://[::1]:8443' },
  { secret: SECRET, dns: 'http://peers', resolveIntervalMs: 0 },
  { secret: SECRET, dns: 'http://peers', resolveIntervalMs: 1.5 },
  { secret: SECRET, dns: 'http://peers', queueMessages: -1 },
  { secret: SECRET, dns: 'http://peers', queueBytes: 1024, queueMessages: 10, resolveIntervalMs: 500 },
].map((config) => ({ config: config ?? null, error: peerConfigError(config) ?? null }));

const urlCases = [undefined, '', 'http://a:1', 'http://a:1/, http://b:2//,,http://a:1', ['http://x', ' http://y/ ', '']]
  .map((raw) => ({ raw: raw ?? null, urls: peerUrls(raw) }));

const dnsCases = [
  ['http://peers.ns.svc:8081', ['10.0.0.5', '10.0.0.4', '10.0.0.5']],
  ['https://peers', ['10.1.0.1']],
  ['http://peers:9000/', ['fd00::1', '10.0.0.1']],
  ['http://[::1]:7000', ['::1']],
  ['nonsense', ['10.0.0.1']],
  ['http://peers:8081', []],
].map(([url, addresses]) => ({ url, addresses, targets: dnsTargets(url, addresses), host: dnsHost(url) ?? null }));

const endpointCases = [
  ['http://10.0.0.5:8081', '/_'],
  ['https://pod.internal/', '/_'],
  ['http://a:1', '/internal'],
].map(([base, prefix]) => ({ base, prefix, endpoint: peerEndpoint(base, prefix) }));

const backoff = [0, 1, 2, 3, 4, 5, 6, 7, 8, 30, 1000].map((failures) => ({ failures, ms: peerBackoffMs(failures) }));
const idle = [50, 5000].map((intervalMs) => ({ intervalMs, ms: peerIdleMs(intervalMs) }));

const networkCases = [
  [true, undefined, []],
  [false, '10.0.0.7', ['10.0.0.0/8']],
  [false, '::ffff:10.0.0.7', ['10.0.0.0/8']],
  [false, '8.8.8.8', ['10.0.0.0/8']],
  [false, '10.0.0.7', []],
  [false, undefined, ['10.0.0.0/8']],
  [false, '127.0.0.1', ['127.0.0.1']],
].map(([trusted, remote, cidrs]) => ({ trusted, remote: remote ?? null, cidrs, allowed: peerNetworkAllowed(trusted, remote, cidrs) }));

const listenCases = [[false, true, ['10.0.0.0/8']], [true, true, []], [true, false, []], [true, false, ['127.0.0.1']]]
  .map(([callbackHosted, trusted, cidrs]) => ({ callbackHosted, trusted, cidrs, error: peerListenError(callbackHosted, trusted, cidrs) ?? null }));

// ── the handshake ──
const A = 'aaaa1111';
const B = 'bbbb2222';
const NONCE_L = 'Lz0123456789abcdefABCD';
const NONCE_D = 'Dz0123456789abcdefABCD';
const proofs = [
  ['auth', A, B, NONCE_L, NONCE_D],
  ['accept', B, A, NONCE_D, NONCE_L],
  ['auth', B, A, NONCE_L, NONCE_D],
].map(([kind, from, to, a, b]) => ({ secret: SECRET, kind, from, to, nonceA: a, nonceB: b, sig: peerProof(SECRET, kind, from, to, a, b) }));
const good = proofs[0].sig;
const verifyCases = [
  { secret: SECRET, kind: 'auth', from: A, to: B, nonceA: NONCE_L, nonceB: NONCE_D, sig: good },
  { secret: `${SECRET}x`, kind: 'auth', from: A, to: B, nonceA: NONCE_L, nonceB: NONCE_D, sig: good },
  { secret: SECRET, kind: 'accept', from: A, to: B, nonceA: NONCE_L, nonceB: NONCE_D, sig: good },
  { secret: SECRET, kind: 'auth', from: A, to: 'cccc3333', nonceA: NONCE_L, nonceB: NONCE_D, sig: good },
  { secret: SECRET, kind: 'auth', from: A, to: B, nonceA: NONCE_D, nonceB: NONCE_L, sig: good },
  { secret: SECRET, kind: 'auth', from: A, to: B, nonceA: NONCE_L, nonceB: NONCE_D, sig: `${good.slice(0, -1)}${good.endsWith('A') ? 'B' : 'A'}` },
  { secret: SECRET, kind: 'auth', from: A, to: B, nonceA: NONCE_L, nonceB: NONCE_D, sig: '' },
  { secret: SECRET, kind: 'auth', from: A, to: B, nonceA: NONCE_L, nonceB: NONCE_D, sig: `${good}=` },
].map((c) => ({ ...c, valid: verifyPeerProof(c.secret, c.kind, c.from, c.to, c.nonceA, c.nonceB, c.sig) }));

const built = {
  challenge: challengeFrame(B, NONCE_L),
  auth: authFrame(SECRET, A, B, NONCE_L, NONCE_D),
  accept: acceptFrame(SECRET, B, A, NONCE_D, NONCE_L),
  msg: msgFrame('chat.1', { data: { text: 'hi' }, id: 'lz-1-abc' }),
  cluster: msgFrame('$gatecast.cluster', { op: 'hello', from: A, base: 'http://10.0.0.5:8081' }),
  delta: interestDeltaFrame(['chat.*', 'doc.1'], ['old.1']),
  lost: LOST_FRAME,
  bye: BYE_FRAME,
};

// ── frames ──
const frameTexts = [
  ...Object.values(built),
  'not json',
  '[]',
  '{}',
  '{"op":5}',
  '{"op":""}',
  '{"op":"later","x":1}',
  '{"op":"challenge","from":"ABC","nonce":"Lz0123456789abcdefABCD"}',
  '{"op":"challenge","from":"abc","nonce":"short"}',
  '{"op":"auth","from":"abc","to":"def","nonce":"Lz0123456789abcdefABCD"}',
  '{"op":"accept","from":"abc"}',
  '{"op":"msg","topic":"","message":{}}',
  '{"op":"msg","topic":"t","message":[1]}',
  '{"op":"msg","topic":"t"}',
  '{"op":"interest","full":true,"round":1,"part":0,"parts":1,"patterns":["a","b.*"]}',
  '{"op":"interest","full":true,"round":1,"part":1,"parts":1,"patterns":[]}',
  '{"op":"interest","full":true,"round":-1,"part":0,"parts":1,"patterns":[]}',
  '{"op":"interest","full":true,"round":1,"part":0,"parts":1,"patterns":["a",""]}',
  '{"op":"interest","full":true,"round":1,"part":0,"parts":1}',
  '{"op":"interest","full":"yes","add":[]}',
  '{"op":"interest"}',
  '{"op":"interest","full":false,"add":["x"]}',
  '{"op":"interest","add":[1]}',
  '{"op":"lost","extra":true}',
];
const frames = frameTexts.map((text) => ({ text, frame: decodePeerFrame(text) }));

const manyPatterns = Array.from({ length: 40 }, (_, i) => `topic.${String(i).padStart(3, '0')}.${'x'.repeat(20)}`);
const interestFrameCases = [
  { patterns: [], round: 0, maxBytes: 60000 },
  { patterns: ['b', 'a.*', 'b', '**'], round: 3, maxBytes: 60000 },
  { patterns: manyPatterns, round: 7, maxBytes: 400 },
  { patterns: ['x'.repeat(500), 'y'], round: 1, maxBytes: 200 },
].map((c) => ({ ...c, frames: interestFrames(c.patterns, c.round, c.maxBytes) }));

// ── the interest table, step by step ──
const table = new InterestTable();
const probe = ['chat.1', 'chat.1.x', 'doc.1', 'doc.2', 'room.a.b', 'other'];
const stepFrames = [
  ['p1', interestFrames(['chat.*', 'doc.1'], 1)[0]],
  ['p2', interestFrames(['room.**'], 1)[0]],
  ['p1', interestDeltaFrame(['doc.2'], ['doc.1'])],
  ['p1', interestDeltaFrame([], [])],
  ['p1', interestDeltaFrame(['doc.2'], [])],
  ['p2', interestFrames(manyPatterns.slice(0, 6), 2, 200)[0]],
  ['p2', interestFrames(manyPatterns.slice(0, 6), 2, 200)[1]],
  ['p2', interestFrames(['**'], 3)[0]],
  ['p3', interestFrames([], 1)[0]],
  ['forget', 'p1'],
];
const steps = [];
for (const [tag, text] of stepFrames) {
  let changed = null;
  if (tag === 'forget') table.forget(text);
  else changed = table.receive(tag, decodePeerFrame(text));
  steps.push({
    tag, frame: text, changed,
    patterns: Object.fromEntries(['p1', 'p2', 'p3'].map((t) => [t, table.patterns(t)])),
    size: table.size,
    wants: Object.fromEntries(['p1', 'p2', 'p3'].map((t) => [t, probe.filter((topic) => table.wants(t, topic))])),
  });
}

// ── recipients ──
const rt = new InterestTable();
rt.receive('p1', decodePeerFrame(interestFrames(['chat.*'], 1)[0]));
rt.receive('p2', decodePeerFrame(interestFrames(['doc.1'], 1)[0]));
const recipientCases = [
  ['$gatecast.cluster', { op: 'hello', from: 'x' }],
  ['chat.1', { data: 1 }],
  ['chat.1', { data: 1, id: 'lz-1-a' }],
  ['chat.1', { data: 1, id: 'lz-1-a', ephemeral: true }],
  ['doc.1', { data: 1, ephemeral: true }],
  ['other', { data: 1 }],
  ['other', { data: 1, id: 5 }],
  ['other', { data: 1, id: 'lz-2-a' }],
  ['chat.1', { action: 'signal', from: 'c1', data: {} }],
].map(([topic, message]) => ({ topic, message, recorded: peerRecorded(message), recipients: peerRecipients(topic, message, ['p1', 'p2', 'p3'], rt) }));
const recipientInterest = { p1: ['chat.*'], p2: ['doc.1'], p3: [] };

// ── which connection is kept ──
const keepCases = [];
for (const [local, remote] of [['aaa', 'bbb'], ['bbb', 'aaa']]) {
  for (const existing of [local, remote]) {
    for (const incoming of [local, remote]) {
      keepCases.push({ local, remote, existingDialer: existing, incomingDialer: incoming, keep: keepConnection(local, remote, existing, incoming) });
    }
  }
}

// ── replay across instances ──
const requestId = 'R0123456789abcdefABCDx';
const replay = {
  request: replayRequestMessage('aaaa1111', 'chat.1', 'lz-3-abc', requestId, 'http://10.0.0.5:8081/_/i/aaaa1111/callback/cluster:x/sig'),
  decode: [
    replayRequestMessage('a', 'chat.1', 'lz-3-abc', requestId, 'http://h/_/callback/x/y'),
    { op: 'replay.request', from: 'a', subject: 'chat.*', since: 'x', requestId, replyUrl: 'http://h/' },
    { op: 'replay.request', from: 'a', subject: 'chat.1', since: '', requestId, replyUrl: 'http://h/' },
    { op: 'replay.request', from: 'a', subject: 'chat.1', since: 'x', requestId: 'short', replyUrl: 'http://h/' },
    { op: 'replay.request', from: 'a', subject: 'chat.1', since: 'x', requestId, replyUrl: 'ftp://h/' },
    { op: 'replay.request', from: 'a', topic: 'chat.1', since: 'x', requestId, replyUrl: 'http://h/' },
    { op: 'state.request', from: 'a', subject: 'chat.1', since: 'x', requestId, replyUrl: 'http://h/' },
  ].map((message) => ({ message, decoded: decodeReplayRequest(message) ?? null })),
  bodies: [
    { frames: [], maxBytes: 1000 },
    { frames: ['{"topic":"chat.1","data":1,"id":"a"}', '{"topic":"chat.1","data":"é","id":"b"}'], maxBytes: 1000 },
    { frames: ['{"topic":"chat.1","data":"' + 'x'.repeat(100) + '","id":"a"}'], maxBytes: 100 },
  ].map((c) => ({ ...c, body: replayAnswerBody(c.frames, c.maxBytes) ?? null })),
  answers: [
    '{"frames":[]}',
    '{"frames":["{\\"topic\\":\\"chat.1\\",\\"id\\":\\"a\\"}"]}',
    '{"frames":["not json"]}',
    '{"frames":["[1]"]}',
    '{"frames":[1]}',
    '{"frames":{}}',
    '[]',
    'nope',
  ].map((text) => ({ text, frames: decodeReplayAnswer(text) ?? null })),
};
const book = new ReplayAskBook(1000);
const bookSteps = [];
const bookOps = [
  ['ask', 'r1', 'chat.1', 'a', 0],
  ['ask', 'r2', 'chat.2', 'b', 100],
  ['waiting', 'r1', 500],
  ['answer', 'r1', 500],
  ['answer', 'r1', 600],
  ['waiting', 'r2', 1100],
  ['answer', 'r2', 1100],
  ['ask', 'r3', 'chat.3', 'c', 2000],
  ['timeout', 'r3'],
  ['timeout', 'r3'],
  ['ask', 'r4', 'chat.4', 'd', 3000],
  ['ask', 'r5', 'chat.5', 'e', 4500],
];
for (const op of bookOps) {
  let result = null;
  if (op[0] === 'ask') book.ask(op[1], op[2], op[3], op[4]);
  else if (op[0] === 'waiting') result = book.waiting(op[1], op[2]);
  else if (op[0] === 'answer') result = book.answer(op[1], op[2]) ?? null;
  else if (op[0] === 'timeout') result = book.timeout(op[1]);
  bookSteps.push({ op, result, size: book.size });
}

// ── every constant both runtimes must agree on ──
const constants = Object.fromEntries(
  Object.entries(rules).filter(([name, value]) => /^[A-Z][A-Z0-9_]+$/.test(name) && (typeof value === 'number' || typeof value === 'string')).sort(),
);

const fixture = {
  description: 'The peer transport (docs/PEER-TRANSPORT.md) and replay across instances (docs/REPLAY.md): peer-rules.ts (TS) / gatecast_core::peer (Rust). Generated by scripts/gen-peer-fixture.mjs from the TypeScript; Rust must match.',
  config: configCases,
  urls: urlCases,
  dns: dnsCases,
  endpoints: endpointCases,
  backoff,
  idle,
  network: networkCases,
  listen: listenCases,
  proofs,
  verify: verifyCases,
  built,
  frames,
  interestFrames: interestFrameCases,
  interestTable: { probe, steps },
  recipients: { interest: recipientInterest, peers: ['p1', 'p2', 'p3'], cases: recipientCases },
  keep: keepCases,
  replay: { ...replay, book: { waitMs: 1000, steps: bookSteps } },
  constants,
};

writeFileSync(OUT, `${JSON.stringify(fixture, null, 2)}\n`);
console.log(`wrote ${OUT.pathname}`);
