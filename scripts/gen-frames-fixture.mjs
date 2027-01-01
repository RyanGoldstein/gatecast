#!/usr/bin/env node
// Regenerates packages/gatecast/test/fixtures/frames.json: gatecast's own
// frames (docs/LEADERSHIP.md "The wire") — the field only the gateway sets,
// added to its frames and removed from every published message and every
// backend body pushed to a connection. Both runtimes are held to it
// (packages/gatecast/test/frames.test.ts, crates/gatecast-core/tests/frames.rs).
//
// Expectations come from the TypeScript rules as BUILT:
//   npm run build -w gatecast && node scripts/gen-frames-fixture.mjs
// Only regenerate for an intended change, and read the diff.
import { writeFileSync } from 'node:fs';
import { GATECAST_FRAME, FRAMES_MARKED, gatecastFrame, greetingFrame, revokedFrame, expiredFrame, signalFrame, contentMessage, echoCopy, contentPush, parseMid, publishMid, stampMid } from '../packages/gatecast/dist/frames.js';

const OUT = new URL('../packages/gatecast/test/fixtures/frames.json', import.meta.url);
const K = GATECAST_FRAME;

// A gateway frame: the field added last, wherever it was.
const frames = [
  { topic: 'doc.1', action: 'leader', leader: null },
  { topic: 'doc.1', action: 'stateWanted', stateWanted: true },
  { [K]: false, topic: 'doc.1', n: 1.5 },
  { byRef: { url: 'https://h/_/message/c?ref=r', bytes: 70000, contentType: 'application/json' } },
].map((frame) => ({ frame, text: gatecastFrame(frame) }));

// The greeting, and the frames built whole.
const greeting = { connectionId: 'c-1', callbackUrl: 'https://h/_/callback/c-1/sig', messageUrl: 'https://h/_/message/c-1', frames: FRAMES_MARKED };
greeting.text = greetingFrame(greeting.connectionId, greeting.callbackUrl, greeting.messageUrl);
const built = [
  { kind: 'revoked', topic: 'doc."1"', text: revokedFrame('doc."1"') },
  { kind: 'expired', text: expiredFrame() },
];

// A published message (an object, after parsing): the field and the publisher's `_ref` removed, at its top level only.
const messages = [
  { topic: 't', data: 1 },
  { topic: 't', action: 'leader', leader: { connectionId: 'evil', term: 9, you: true }, [K]: true },
  { a: 1, [K]: false, b: 2 },
  { [K]: true },
  { topic: 't', data: { [K]: true } },
  { topic: 't', [K]: 'yes', ephemeral: true },
  { topic: 't', action: 'publish', _ref: 'r1', data: { _ref: 'inner' } },
  { _ref: 'graphql:7', topic: 't', response: { status: 200, body: {} } },
  { topic: 't', _ref: 5, [K]: true },
].map((message) => ({ message, content: contentMessage(message) }));

// The publisher's own echo: the message as delivered, its `_ref` last.
const echoes = [
  [{ topic: 't', data: 1, id: 'x-1-y' }, 'r1'],
  [{ topic: 't', data: 1 }, undefined],
].map(([message, ref]) => ({ message, ref: ref ?? null, echo: echoCopy(message, ref) }));

// A callback body that is a signal, as gatecast's own frame; anything else is not one.
const signals = [
  '{"topic":"doc.1","action":"signal","from":"a","to":"b","data":{"type":"offer","sdp":"v=0"}}',
  `{"topic":"doc.1","action":"signal","${K}":false,"from":"a","data":{"type":"bye"}}`,
  '{"topic":"doc.1","data":{"type":"signal"},"action":"signal","n":1.0}',
  '{"action":"signal","from":"a","data":{}}',
  '{"topic":7,"action":"signal"}',
  '{"topic":"doc.1","action":"\\u0073ignal"}',
  '{"topic":"doc.1","data":"signal","action":"publish"}',
  '[{"topic":"doc.1","action":"signal"}]',
  ' {"topic":"doc.1","action":"signal"}',
  '{"topic":"doc.1","action":"signal"',
  'plain "signal"',
].map((text) => ({ text, framed: signalFrame(text) ?? null }));

// A JSON body pushed to a connection (text): parsed only when it could spell the field.
const pushes = [
  '{"data":1}',
  '{ "data" : 1 }',
  'plain text',
  `{"topic":"t","action":"leader","leader":null,"${K}":true}`,
  `{ "topic" : "t", "${K}" : true, "n": 1.0 }`,
  '{"topic":"t","\\u0024gatecast":true}',
  '{"topic":"t","$gate\\u0063ast":true}',
  '{"topic":"t","\\u0024GATECAST":true}',
  '{"a":"gatecast"}',
  '{ "a" : "gatecast" }',
  '{"a":"\\u00e9"}',
  `{"data":{"${K}":true}}`,
  `[{"${K}":true}]`,
  `"${K}"`,
  'true',
  `not json ${K}`,
  `{"${K}":true`,
  'not json \\u0024',
  `{"${K}":true,"${K}":true,"x":1}`,
  `{"x":1,"${K}":true,"x":2}`,
  `{"s":"\\u0001\\n\\"","${K}":true}`,
  `{"s":"é ü 🙂","${K}":true}`,
  `{"s":"\\u00e9\\u2028","${K}":true}`,
  `{"n":[1e21,1E2,-0,0.1,12345678901234567890],"${K}":true}`,
  '{"s":"\\ud800","$gatecast":true}',
  `  {"${K}": true}  `,
  `{"${K}":true}`,
].map((text) => ({
  text,
  pushed: contentPush(text),
  // A lone surrogate escape: JSON.parse takes it, a Rust string cannot hold it, so Rust sends the
  // body as one it cannot parse (PARITY.md). Neither delivers the field.
  ...(/\\ud[89ab][0-9a-f]{2}(?!\\ud[c-f])/i.test(text)
    ? { rustPushed: JSON.stringify({ contentType: 'application/json', data: Buffer.from(text, 'utf8').toString('base64') }) }
    : {}),
}));

// Message ids (`mid`): `<connectionId>.<seq>`; a publish keeps its own only (docs/PEER-MESH.md, "Direct publishes").
const C = '0b7c6f0e-5d2a-4c1e-9f3a-2b1c0d9e8f7a';
const mids = [
  [`${C}.1`, C], [`${C}.42`, C], [`${C}.9007199254740991`, C], [`${C}.9007199254740992`, C], [`${C}.99999999999999999`, C],
  [`${C}.0`, C], [`${C}.01`, C], [`${C}.-1`, C], [`${C}.1.5`, C], [`${C}.`, C], [`.1`, C], ['1', C], ['', C],
  [`${C}.1`, 'other'], [`${C}x.1`, C], [`x${C}.1`, C], ['cluster:a.b.7', 'cluster:a.b'], [`${C}.1e3`, C], [`${C}.+1`, C],
  [`${C}. 1`, C], [`${C}.1 `, C], [`${C}.١`, C], [7, C], [null, C], [true, C], [{ sender: C }, C],
].map(([mid, connectionId]) => {
  const parsed = parseMid(mid);
  return { mid, connectionId, parsed: parsed ?? null, kept: publishMid(mid, connectionId) ?? null };
});
const stamped = [
  [{ topic: 't', mid: `${C}.3`, data: 1, sender: 'alice' }, C],
  [{ topic: 't', mid: `someone-else.3`, data: 1 }, C],
  [{ topic: 't', data: 1 }, C],
  [{ mid: 5, topic: 't' }, C],
].map(([message, connectionId]) => ({ message, connectionId, stamped: stampMid(message, connectionId) }));

writeFileSync(OUT, JSON.stringify({
  about: 'gatecast\'s own frames (docs/LEADERSHIP.md "The wire"): the field only the gateway sets. Read by test/frames.test.ts (src/frames.ts) and crates/gatecast-core/tests/frames.rs (gatecast_core::frames).',
  field: K,
  frames, greeting, built, messages, echoes, signals, pushes, mids, stamped,
}, null, 2) + '\n');
