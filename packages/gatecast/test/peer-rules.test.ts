/**
 * The peer transport's rules (docs/PEER-TRANSPORT.md) held to
 * `fixtures/peer.json` — the file the Rust twin (`gatecast_core::peer`,
 * crates/gatecast-core/tests/peer.rs) reads too. Generated from these rules by
 * scripts/gen-peer-fixture.mjs: this test catches the TypeScript drifting
 * from the file it generated, Rust's catches Rust drifting from TypeScript.
 */
import { describe, expect, it } from 'vitest';

import * as rules from '../src/peer-rules.js';
import {
  InterestTable, ReplayAskBook, acceptFrame, authFrame, challengeFrame, decodePeerFrame, decodeReplayAnswer, decodeReplayRequest,
  dnsHost, dnsTargets, interestDeltaFrame, interestFrames, keepConnection, msgFrame, peerBackoffMs, peerConfigError, peerEndpoint,
  peerIdleMs, peerListenError, peerNetworkAllowed, peerProof, peerRecipients, peerRecorded, peerUrls, replayAnswerBody,
  replayRequestMessage, verifyPeerProof, BYE_FRAME, LOST_FRAME, type PeerConfig, type PeerFrame,
} from '../src/peer-rules.js';
import { readFileSync } from 'node:fs';

// eslint-disable-next-line @typescript-eslint/no-explicit-any
const fixture = JSON.parse(readFileSync(new URL('./fixtures/peer.json', import.meta.url), 'utf8')) as any;

type Frame = Extract<PeerFrame, { op: 'interest' }>;

describe('peer rules — held to fixtures/peer.json', () => {
  it('configuration: what cannot run, and why', () => {
    for (const c of fixture.config) {
      expect(peerConfigError((c.config ?? undefined) as PeerConfig | undefined) ?? null, JSON.stringify(c.config)).toBe(c.error);
    }
  });

  it('urls, DNS targets and endpoints', () => {
    for (const c of fixture.urls) expect(peerUrls((c.raw ?? undefined) as string | string[] | undefined)).toEqual(c.urls);
    for (const c of fixture.dns) {
      expect(dnsTargets(c.url as string, c.addresses as string[])).toEqual(c.targets);
      expect(dnsHost(c.url as string) ?? null).toBe(c.host);
    }
    for (const c of fixture.endpoints) expect(peerEndpoint(c.base, c.prefix)).toBe(c.endpoint);
  });

  it('backoff and idle', () => {
    for (const c of fixture.backoff) expect(peerBackoffMs(c.failures)).toBe(c.ms);
    for (const c of fixture.idle) expect(peerIdleMs(c.intervalMs)).toBe(c.ms);
  });

  it('who may connect, and where peers cannot', () => {
    for (const c of fixture.network) {
      expect(peerNetworkAllowed(c.trusted as boolean, (c.remote ?? undefined) as string | undefined, c.cidrs as string[]), JSON.stringify(c)).toBe(c.allowed);
    }
    for (const c of fixture.listen) {
      expect(peerListenError(c.callbackHosted as boolean, c.trusted as boolean, c.cidrs as string[]) ?? null).toBe(c.error);
    }
  });

  it('the handshake: proofs, and what verifies', () => {
    for (const p of fixture.proofs) {
      expect(peerProof(p.secret, p.kind as 'auth' | 'accept', p.from, p.to, p.nonceA, p.nonceB)).toBe(p.sig);
    }
    for (const v of fixture.verify) {
      expect(verifyPeerProof(v.secret, v.kind as 'auth' | 'accept', v.from, v.to, v.nonceA, v.nonceB, v.sig), JSON.stringify(v)).toBe(v.valid);
    }
  });

  it('frames built, byte for byte', () => {
    const [a, b] = ['aaaa1111', 'bbbb2222'];
    const secret = fixture.proofs[0].secret;
    const [nl, nd] = [fixture.proofs[0].nonceA, fixture.proofs[0].nonceB];
    expect(challengeFrame(b, nl)).toBe(fixture.built.challenge);
    expect(authFrame(secret, a, b, nl, nd)).toBe(fixture.built.auth);
    expect(acceptFrame(secret, b, a, nd, nl)).toBe(fixture.built.accept);
    expect(msgFrame('chat.1', { data: { text: 'hi' }, id: 'lz-1-abc' })).toBe(fixture.built.msg);
    expect(interestDeltaFrame(['chat.*', 'doc.1'], ['old.1'])).toBe(fixture.built.delta);
    expect(LOST_FRAME).toBe(fixture.built.lost);
    expect(BYE_FRAME).toBe(fixture.built.bye);
  });

  it('frames decoded: every op, and every malformed one refused', () => {
    for (const f of fixture.frames) expect(decodePeerFrame(f.text), f.text).toEqual(f.frame);
  });

  it('interest: full lists split into parts under the byte bound', () => {
    for (const c of fixture.interestFrames) expect(interestFrames(c.patterns, c.round, c.maxBytes)).toEqual(c.frames);
  });

  it('the interest table, step by step', () => {
    const table = new InterestTable();
    for (const step of fixture.interestTable.steps) {
      const changed = step.tag === 'forget' ? (table.forget(step.frame), null) : table.receive(step.tag, decodePeerFrame(step.frame) as Frame);
      expect(changed, step.frame).toBe(step.changed);
      for (const tag of ['p1', 'p2', 'p3']) {
        expect(table.patterns(tag)).toEqual((step.patterns as Record<string, string[]>)[tag]);
        expect(fixture.interestTable.probe.filter((topic) => table.wants(tag, topic))).toEqual((step.wants as Record<string, string[]>)[tag]);
      }
      expect(table.size).toBe(step.size);
    }
  });

  it('who a publish goes to: every peer for cluster and recorded messages, else by interest', () => {
    const table = new InterestTable();
    for (const [tag, patterns] of Object.entries(fixture.recipients.interest)) {
      if (patterns.length > 0) table.receive(tag, decodePeerFrame(interestFrames(patterns, 1)[0]) as Frame);
    }
    for (const c of fixture.recipients.cases) {
      const message = c.message as Record<string, unknown>;
      expect(peerRecorded(message)).toBe(c.recorded);
      expect(peerRecipients(c.topic, message, fixture.recipients.peers, table), JSON.stringify(c)).toEqual(c.recipients);
    }
  });

  it('which of two connections is kept', () => {
    for (const c of fixture.keep) expect(keepConnection(c.local, c.remote, c.existingDialer, c.incomingDialer)).toBe(c.keep);
  });

  it('replay.request, its answer and the book of requests waiting', () => {
    const { replay } = fixture;
    expect(replayRequestMessage('aaaa1111', 'chat.1', 'lz-3-abc', replay.request.requestId, replay.request.replyUrl)).toEqual(replay.request);
    for (const c of replay.decode) expect(decodeReplayRequest(c.message as Record<string, unknown>) ?? null).toEqual(c.decoded);
    for (const c of replay.bodies) expect(replayAnswerBody(c.frames, c.maxBytes) ?? null).toBe(c.body);
    for (const c of replay.answers) expect(decodeReplayAnswer(c.text) ?? null, c.text).toEqual(c.frames);
    const book = new ReplayAskBook(replay.book.waitMs);
    for (const step of replay.book.steps) {
      const op = step.op as [string, string, ...unknown[]];
      let result: unknown = null;
      if (op[0] === 'ask') book.ask(op[1], op[2] as string, op[3] as string, op[4] as number);
      else if (op[0] === 'waiting') result = book.waiting(op[1], op[2] as number);
      else if (op[0] === 'answer') result = book.answer(op[1], op[2] as number) ?? null;
      else if (op[0] === 'timeout') result = book.timeout(op[1]);
      expect(result, JSON.stringify(op)).toEqual(step.result);
      expect(book.size).toBe(step.size);
    }
  });

  it('every constant is in the fixture, so Rust compares each one', () => {
    const constants = Object.fromEntries(
      Object.entries(rules).filter(([name, value]) => /^[A-Z][A-Z0-9_]+$/.test(name) && (typeof value === 'number' || typeof value === 'string')).sort(),
    );
    expect(constants).toEqual(fixture.constants);
  });
});
