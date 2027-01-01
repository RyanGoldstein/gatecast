/**
 * Peer-mesh candidate policies (src/browser/ice-candidates.ts), held to
 * `fixtures/peer-mesh-candidates.json` — the Rust twin
 * (`gatecast_core::peer_mesh`) reads the same file.
 */
import { describe, expect, it } from 'vitest';
import { readFileSync } from 'node:fs';
import { CANDIDATE_POLICIES, candidateAllowed, filterSdp, isPrivateAddress, signalWithinCandidates, type CandidatePolicy } from '../src/browser/ice-candidates.js';

type Allowed = Record<CandidatePolicy, boolean>;
const fixture = JSON.parse(readFileSync(new URL('./fixtures/peer-mesh-candidates.json', import.meta.url), 'utf8')) as {
  addresses: { address: string; private: boolean }[];
  candidates: { candidate: string; allowed: Allowed }[];
  signals: { type: string; data: Record<string, unknown>; allowed: Allowed }[];
};

describe('candidate policies (fixtures/peer-mesh-candidates.json)', () => {
  it.each(fixture.addresses.map((a) => [a.address, a.private] as const))('isPrivateAddress(%j) is %s', (address, expected) => {
    expect(isPrivateAddress(address)).toBe(expected);
  });

  it('candidateAllowed, every candidate under every policy', () => {
    const got = fixture.candidates.map((c) => ({ candidate: c.candidate, allowed: Object.fromEntries(CANDIDATE_POLICIES.map((p) => [p, candidateAllowed(p, c.candidate)])) }));
    expect(got).toEqual(fixture.candidates);
  });

  it('⚠ signalWithinCandidates, every signal under every policy', () => {
    const got = fixture.signals.map((s) => ({ ...s, allowed: Object.fromEntries(CANDIDATE_POLICIES.map((p) => [p, signalWithinCandidates(p, s.type, s.data)])) }));
    expect(got).toEqual(fixture.signals);
  });

  it('filterSdp keeps every other line, in order, with its ending; what it leaves always passes', () => {
    for (const s of fixture.signals) {
      const sdp = s.data.sdp;
      if (typeof sdp !== 'string') continue;
      for (const policy of CANDIDATE_POLICIES) {
        const out = filterSdp(policy, sdp);
        expect(signalWithinCandidates(policy === 'none' ? 'private' : policy, s.type, { sdp: out })).toBe(true);
        const kept = (l: string) => !l.startsWith('a=candidate:');
        expect(out.split('\n').filter(kept)).toEqual(sdp.split('\n').filter(kept));
      }
    }
    expect(filterSdp('private', 'v=0\r\na=candidate:1 1 udp 1 8.8.8.8 9 typ srflx\r\na=candidate:1 1 udp 1 10.0.0.1 9 typ srflx\r\n'))
      .toBe('v=0\r\na=candidate:1 1 udp 1 10.0.0.1 9 typ srflx\r\n');
  });
});
