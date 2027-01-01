/**
 * Peer-mesh decisions, TypeScript (`src/peer-mesh.ts`) against Rust
 * (`gatecast_core::peer_mesh`), over every combination that matters.
 *
 * ⚠ These are privacy decisions: a signal carries SDP — IP addresses — and
 * `signalEligible` is what keeps it from non-members. Two implementations that
 * disagree about who may receive one is a leak waiting for the day the Rust
 * pipeline serves a mesh.
 */
import { describe, expect, it } from 'vitest';
import { createRequire } from 'node:module';

import { readFileSync } from 'node:fs';
import { joinOutcome, maySend, signalEligibleFor, validateSignal, SIGNAL_TYPES } from '../../src/peer-mesh.js';
import { CANDIDATE_POLICIES, candidateAllowed, isPrivateAddress, signalWithinCandidates } from '../../src/browser/ice-candidates.js';
import { nativeAvailable } from '../../src/native.js';

interface NativeMesh {
  peerValidateSignal(topic: string, signalType: string | null, toIsValid: boolean, dataBytes: number, maxBytes: number): boolean;
  peerJoinOutcome(allowed: boolean, unavailable: boolean): string;
  peerSignalEligible(recipient: string, isMember: boolean, from: string, to?: string | null): boolean;
  peerMaySend(signalType: string, writer: boolean): boolean;
  peerCandidatePolicy(policy: string): string | null;
  peerIsPrivateAddress(address: string): boolean;
  peerCandidateAllowed(policy: string, candidate: string): boolean;
  peerSignalWithinCandidates(policy: string, signalType: string, dataJson?: string | null): boolean;
}

const candidates = JSON.parse(readFileSync(new URL('../fixtures/peer-mesh-candidates.json', import.meta.url), 'utf8')) as {
  addresses: { address: string }[];
  candidates: { candidate: string }[];
  signals: { type: string; data: Record<string, unknown> }[];
};
const native = (): NativeMesh => createRequire(import.meta.url)('@gatecast/native') as NativeMesh;

const TYPES = [...SIGNAL_TYPES, 'sabotage', ''];
const bools = [true, false];

describe.runIf(nativeAvailable())('peer mesh — TypeScript vs Rust', () => {
  it('validateSignal agrees on every topic × type × to × size combination', () => {
    const disagreements: string[] = [];
    for (const topic of ['doc.1', 'doc.*', 'doc.**', 'a', '']) {
      for (const type of [...TYPES, null]) {
        for (const toIsValid of bools) {
          for (const [bytes, max] of [[0, 65536], [65536, 65536], [65537, 65536], [10, 0]]) {
            const ts = validateSignal(topic, type, toIsValid, bytes, max);
            const rs = native().peerValidateSignal(topic, type, toIsValid, bytes, max);
            if (ts !== rs) disagreements.push(`${topic}|${type}|${toIsValid}|${bytes}/${max}: ts=${ts} rs=${rs}`);
          }
        }
      }
    }
    expect(disagreements).toEqual([]);
  });

  it('joinOutcome agrees — and only an unavailable authorizer refuses', () => {
    for (const allowed of bools) {
      for (const unavailable of bools) {
        expect(native().peerJoinOutcome(allowed, unavailable)).toBe(joinOutcome(allowed, unavailable));
      }
    }
    expect(joinOutcome(false, false)).toBe('reader');
  });

  it('⚠ signalEligible agrees on every recipient × membership × author × addressee', () => {
    const ids = ['a', 'b', 'c'];
    const disagreements: string[] = [];
    for (const recipient of ids) {
      for (const isMember of bools) {
        for (const from of ids) {
          for (const to of [undefined, ...ids]) {
            const ts = signalEligibleFor(recipient, isMember, from, to);
            const rs = native().peerSignalEligible(recipient, isMember, from, to ?? null);
            if (ts !== rs) disagreements.push(`${recipient}|${isMember}|${from}->${to}: ts=${ts} rs=${rs}`);
          }
        }
      }
    }
    expect(disagreements).toEqual([]);
    // Not vacuous: a non-member is refused even when addressed.
    expect(signalEligibleFor('b', false, 'a', 'b')).toBe(false);
  });

  it('maySend agrees for writers and readers', () => {
    for (const type of TYPES) {
      for (const writer of bools) {
        expect(native().peerMaySend(type, writer), `${type} writer=${writer}`).toBe(maySend(type, writer));
      }
    }
  });

  it('⚠ the candidate policies agree: names, private addresses, candidates and signals (fixtures/peer-mesh-candidates.json, and more)', () => {
    for (const name of [...CANDIDATE_POLICIES, 'LAN', 'public', '', 'all ']) {
      expect(native().peerCandidatePolicy(name), name).toBe((CANDIDATE_POLICIES as readonly string[]).includes(name) ? name : null);
    }
    const disagreements: string[] = [];
    for (const { address } of candidates.addresses) {
      if (native().peerIsPrivateAddress(address) !== isPrivateAddress(address)) disagreements.push(`address ${address}`);
    }
    const lines = [...candidates.candidates.map((c) => c.candidate), 'candidate:1 1 UDP 1 192.168.1.4 9 typ host', 'candidate:x', 'a=candidate:1 1 udp 1 10.1.1.1 9 typ srflx raddr 0.0.0.0'];
    for (const policy of CANDIDATE_POLICIES) {
      for (const line of lines) {
        if (native().peerCandidateAllowed(policy, line) !== candidateAllowed(policy, line)) disagreements.push(`${policy} candidate ${JSON.stringify(line)}`);
      }
      for (const signal of candidates.signals) {
        const rs = native().peerSignalWithinCandidates(policy, signal.type, JSON.stringify(signal.data));
        if (rs !== signalWithinCandidates(policy, signal.type, signal.data)) disagreements.push(`${policy} ${signal.type} ${JSON.stringify(signal.data).slice(0, 60)}`);
      }
      if (native().peerSignalWithinCandidates(policy, 'offer', null) !== signalWithinCandidates(policy, 'offer', undefined)) disagreements.push(`${policy} offer without data`);
    }
    expect(disagreements).toEqual([]);
  });
});
