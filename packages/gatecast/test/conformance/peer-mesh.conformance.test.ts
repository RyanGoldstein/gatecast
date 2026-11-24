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

import { joinOutcome, maySend, signalEligibleFor, validateSignal, SIGNAL_TYPES } from '../../src/peer-mesh.js';
import { nativeAvailable } from '../../src/native.js';

interface NativeMesh {
  peerValidateSignal(topic: string, signalType: string | null, toIsValid: boolean, dataBytes: number, maxBytes: number): boolean;
  peerJoinOutcome(allowed: boolean, unavailable: boolean): string;
  peerSignalEligible(recipient: string, isMember: boolean, from: string, to?: string | null): boolean;
  peerMaySend(signalType: string, writer: boolean): boolean;
}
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
});
