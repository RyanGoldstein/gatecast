/**
 * Which ICE candidates peer-mesh members may exchange (docs/PEER-MESH.md,
 * "Choosing candidates"). Used by the browser mesh, on both ends, and by the
 * gateway, which refuses a signal that breaks the policy. ⇄ Rust
 * `gatecast_core::peer_mesh::{candidate_allowed, signal_within_candidates}`;
 * both held to `test/fixtures/peer-mesh-candidates.json`.
 *
 * - `all`: every candidate — STUN's server-reflexive ones disclose public addresses.
 * - `lan`: host candidates only (a browser's own interfaces, often mDNS `.local` names).
 * - `private`: host candidates, and server-reflexive ones whose address is
 *   private (10/8, 172.16/12, 192.168/16, 100.64/10, fc00::/7) — what an
 *   internal STUN server reports across routed segments of one network.
 * - `none`: no direct connections; everything goes through the gateway.
 *
 * No imports: the gateway loads it too.
 */

export type CandidatePolicy = 'all' | 'lan' | 'private' | 'none';

export const CANDIDATE_POLICIES: readonly CandidatePolicy[] = ['all', 'lan', 'private', 'none'];

function ipv4Private(address: string): boolean | undefined {
  const m = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(address);
  if (!m) return undefined;
  const [a, b] = [Number(m[1]), Number(m[2])];
  if ([a, b, Number(m[3]), Number(m[4])].some((n) => n > 255)) return false;
  return a === 10 || (a === 172 && b >= 16 && b <= 31) || (a === 192 && b === 168) || (a === 100 && b >= 64 && b <= 127);
}

/** Whether `address` (an IP literal) is private: RFC 1918, RFC 6598 shared space, or IPv6 unique-local. */
export function isPrivateAddress(address: string): boolean {
  const v4 = ipv4Private(address);
  if (v4 !== undefined) return v4;
  const v6 = address.replace(/^\[|\]$/g, '').toLowerCase();
  if (!/^[0-9a-f:]+$/.test(v6) || !v6.includes(':')) return false;
  const group = v6.split(':')[0];
  if (group.length > 4) return false;
  const first = group === '' ? 0 : parseInt(group, 16);
  return (first & 0xfe00) === 0xfc00;
}

/**
 * May a candidate (`candidate:…`, with or without `a=`) be exchanged under
 * `policy`? The empty candidate (end of candidates) always may; one that does
 * not parse never may, except under `all`.
 */
export function candidateAllowed(policy: CandidatePolicy, candidate: string): boolean {
  if (policy === 'all') return true;
  const line = candidate.trim().replace(/^a=/, '');
  if (line === '') return true;
  if (policy === 'none') return false;
  const fields = line.split(/\s+/);
  const typAt = fields.indexOf('typ');
  if (!fields[0].startsWith('candidate:') || fields.length < 8 || typAt !== 6) return false;
  const type = fields[7];
  if (type === 'host') return true;
  return policy === 'private' && type === 'srflx' && isPrivateAddress(fields[4]);
}

/** `sdp` without the candidate lines `policy` refuses (lines kept in order, endings as found). */
export function filterSdp(policy: CandidatePolicy, sdp: string): string {
  if (policy === 'all') return sdp;
  return (sdp.match(/[^\n]*\n|[^\n]+$/g) ?? []).filter((line) => !line.startsWith('a=candidate:') || candidateAllowed(policy, line)).join('');
}

/**
 * Does a signal keep to `policy`? Under `none` no offer, answer or candidate
 * is sent at all; otherwise a `candidate` signal's candidate, and every
 * candidate line in an offer's or answer's SDP, must be allowed. Other
 * signals (hello, relay, bye) always may.
 */
export function signalWithinCandidates(policy: CandidatePolicy, type: unknown, data: unknown): boolean {
  if (policy === 'all') return true;
  if (type !== 'offer' && type !== 'answer' && type !== 'candidate') return true;
  if (policy === 'none') return false;
  const body = data !== null && typeof data === 'object' ? (data as Record<string, unknown>) : {};
  if (type === 'candidate') {
    // A candidate as `RTCIceCandidateInit` (`{ candidate }`) or as its string.
    const c = body.candidate;
    const text = c !== null && typeof c === 'object' && !Array.isArray(c) ? (c as Record<string, unknown>).candidate : c;
    if (text === undefined || text === null) return true;
    return typeof text === 'string' && candidateAllowed(policy, text);
  }
  const sdp = body.sdp;
  if (sdp === undefined || sdp === null) return true;
  if (typeof sdp !== 'string') return false;
  return sdp.split(/\r?\n/).every((line) => !line.startsWith('a=candidate:') || candidateAllowed(policy, line));
}
