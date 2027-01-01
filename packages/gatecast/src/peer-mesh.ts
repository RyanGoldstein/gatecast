import type { ConnectionEntry } from './connections.js';
import { onConnectionClosed } from './connections.js';
import { findSubscribers, getSubscriptions, onSubscriptionsRevoked } from './topics.js';
import { debug } from './debug.js';
import { gatecastFrame } from './frames.js';
import { getInstruments } from './telemetry.js';
import { CANDIDATE_POLICIES, type CandidatePolicy } from './browser/ice-candidates.js';

export { signalWithinCandidates, type CandidatePolicy } from './browser/ice-candidates.js';

/**
 * Peer mesh — browsers on the same topic exchange messages DIRECTLY (WebRTC
 * data channels), with the proxy as signaling channel and fallback relay.
 *
 * The proxy already relays every message (the "TURN" role, at the application
 * layer). This adds the other half: it introduces peers to each other so they
 * can stop needing it. What the proxy does here:
 *
 * 1. **Membership.** A connection joins a topic's mesh with a `hello` signal.
 *    It must already be SUBSCRIBED to the topic (that authorized it to read).
 *    The join is also decided as a PUBLISH (`onTopicAuth`): allowed makes the
 *    member a WRITER; denied still admits it, read-only. A member can send to
 *    other members over a channel the proxy never sees, so the proxy stamps
 *    every signal with the sender's `writer` status — readers may not relay
 *    through the proxy, and peers drop what a reader sends them directly.
 * 2. **Signaling.** Offers, answers and ICE candidates are relayed to exactly
 *    the addressed connection (`to`), stamped with the VERIFIED sender (`from`
 *    = connection id, `sender` = principal id). Because the DTLS fingerprint
 *    travels inside that stamped SDP, a data channel that comes up is bound to
 *    the identity the proxy vouched for.
 * 3. **Departure.** When a member unsubscribes, is revoked or disconnects, the
 *    proxy tells the remaining members (`bye`) so they close the channel. A
 *    revoked collaborator is cut off from peers as well as from the proxy.
 * 4. **Relay.** A `relay` signal without `to` reaches every member — the path
 *    for peers that could not connect directly.
 *
 * Signals are never shown to non-members, never dispatched to server-side
 * topic handlers, and never stored: they cross pods through the configured
 * transport like a publish, and every delivery path filters them through
 * `signalEligible`.
 *
 * Off unless `ServerOptions.peerMesh` is given.
 */

/** An ICE server as a browser's RTCConfiguration takes it. */
export interface IceServer {
  urls: string | readonly string[];
  username?: string;
  credential?: string;
}

export interface PeerMeshOptions {
  /**
   * Handed to every member on join, so clients need no ICE configuration of
   * their own — typically this proxy's STUN listener
   * (`stun:stun.example.com:3478`). Empty means host candidates only: peers on
   * the same network still connect directly; peers behind different NATs fall
   * back to the relay.
   */
  iceServers?: readonly IceServer[];
  /**
   * Which ICE candidates members exchange (docs/PEER-MESH.md). `all` (default)
   * includes the server-reflexive candidates STUN discovers — which disclose
   * each member's PUBLIC IP address to the other members. `lan` keeps only
   * host candidates: direct connections inside a network, the relay for
   * everything else. `private`: host candidates and server-reflexive ones
   * whose address is private (an internal STUN server across routed segments
   * of one network) — never a public one. `none`: no direct connections, the
   * relay for everything. Enforced by both members' clients, and here: a
   * signal that breaks the policy is refused.
   */
  candidates?: CandidatePolicy;
  /** Largest signal accepted, in bytes of JSON. Default 64 KiB — an SDP is a few KB; relay payloads share the cap. */
  maxSignalBytes?: number;
}

export type ResolvedPeerMesh = Required<Pick<PeerMeshOptions, 'candidates' | 'maxSignalBytes'>> & {
  iceServers: readonly IceServer[];
};

/** The signal kinds a client may send. `bye` is also sent by the proxy itself. */
export const SIGNAL_TYPES = ['hello', 'offer', 'answer', 'candidate', 'relay', 'bye'] as const;
export type SignalType = (typeof SIGNAL_TYPES)[number];

/** A signal as delivered: always carries the proxy-stamped `from`. */
export interface SignalMessage {
  topic: string;
  action: 'signal';
  from: string;
  sender?: string;
  /** Whether the sender may send in this mesh — stamped by the proxy, never the client. */
  writer?: boolean;
  to?: string;
  data: { type: SignalType } & Record<string, unknown>;
}

let mesh: ResolvedPeerMesh | undefined;
let forward: (topic: string, message: SignalMessage) => void = () => {};
let stopWatching: (() => void)[] = [];

/**
 * Turn the mesh on (or off, with `undefined`). `forwardToTransport` sends a
 * signal to the other pods — the same path a publish takes.
 */
export function configurePeerMesh(
  options: PeerMeshOptions | undefined,
  forwardToTransport: (topic: string, message: SignalMessage) => void = () => {},
): void {
  for (const stop of stopWatching) stop();
  stopWatching = [];
  if (options === undefined) {
    mesh = undefined;
    return;
  }
  const candidates = options.candidates ?? 'all';
  if (!CANDIDATE_POLICIES.includes(candidates)) {
    throw new Error(`peerMesh.candidates must be "all", "lan", "private" or "none", not "${String(candidates)}"`);
  }
  mesh = {
    iceServers: options.iceServers ?? [],
    candidates,
    maxSignalBytes: options.maxSignalBytes ?? 64 * 1024,
  };
  forward = forwardToTransport;
  stopWatching = [
    onConnectionClosed((entry) => {
      for (const topic of [...(entry.peerTopics?.keys() ?? [])]) leaveMesh(entry, topic, 'disconnected');
    }),
    onSubscriptionsRevoked((entry) => pruneMeshes(entry, 'revoked')),
  ];
}

export function peerMeshConfig(): ResolvedPeerMesh | undefined {
  return mesh;
}

// ── The decisions — each pinned to its Rust twin (gatecast_core::peer_mesh) by
//    test/conformance/peer-mesh.conformance.test.ts. Same names, same
//    arguments, so a change to one is visibly a change to both.

/** Well-formed: concrete topic, known type, a string `to` if any, data within the cap. */
export function validateSignal(topic: string, signalType: unknown, toIsValid: boolean, dataBytes: number, maxBytes: number): boolean {
  return !topic.includes('*')
    && typeof signalType === 'string'
    && (SIGNAL_TYPES as readonly string[]).includes(signalType)
    && toIsValid
    && dataBytes <= maxBytes;
}

/** What a `hello` becomes, given its publish decision. Only `unavailable` refuses. */
export function joinOutcome(allowed: boolean, unavailable: boolean): 'writer' | 'reader' | 'refused' {
  if (allowed) return 'writer';
  return unavailable ? 'refused' : 'reader';
}

/** A member, not the author, and the addressee when addressed. */
export function signalEligibleFor(recipient: string, isMember: boolean, from: string, to: string | undefined): boolean {
  return isMember && recipient !== from && (to === undefined || to === recipient);
}

/** Readers set up channels (to receive) but may not relay through the proxy. */
export function maySend(signalType: string, writer: boolean): boolean {
  return writer || signalType !== 'relay';
}

/** Is `message` a peer-mesh signal? Cheap enough to call on every delivery. */
export function isSignal(message: Record<string, unknown>): message is SignalMessage & Record<string, unknown> {
  return message.action === 'signal';
}

/**
 * May `entry` receive this signal? A member of the mesh, not its author, and
 * the addressee when it is addressed. Every delivery path asks this — the local
 * fan-out, the transport's `deliver`, the publish endpoint and the
 * per-connection callback a directed transport POSTs to.
 */
export function signalEligible(entry: ConnectionEntry, message: SignalMessage): boolean {
  return signalEligibleFor(entry.connectionId, entry.peerTopics?.has(message.topic) === true, message.from, message.to);
}

/** The local connections a signal goes to. */
export function signalRecipients(message: SignalMessage): ConnectionEntry[] {
  return findSubscribers(message.topic).filter((entry) => signalEligible(entry, message));
}

/** Deliver a signal to local members and hand it to the transport for the rest. */
export function emitSignal(message: SignalMessage): number {
  // Marked as gatecast's own where it is pushed; the transport carries it unmarked.
  const payload = gatecastFrame(message as unknown as Record<string, unknown>);
  const recipients = signalRecipients(message);
  for (const entry of recipients) entry.push(payload);
  getInstruments().peerSignals.add(1, { type: message.data.type });
  forward(message.topic, message);
  return recipients.length;
}

/** Deliver a signal that arrived from another pod. Never re-forwarded. */
export function deliverSignal(message: SignalMessage): number {
  // Marked as gatecast's own here, where it is pushed: what crosses the transport is not.
  const payload = gatecastFrame(message as unknown as Record<string, unknown>);
  const recipients = signalRecipients(message);
  for (const entry of recipients) entry.push(payload);
  return recipients.length;
}

/** Does the connection still hold a subscription covering `topic`? */
export function subscribedTo(entry: ConnectionEntry, topic: string): boolean {
  return getSubscriptions(entry.connectionId).some((sub) => sub.match(topic));
}

export function joinMesh(entry: ConnectionEntry, topic: string, writer: boolean): void {
  (entry.peerTopics ??= new Map()).set(topic, { writer });
}

/** The member's writer status in `topic`'s mesh; undefined for a non-member. */
export function meshWriter(entry: ConnectionEntry, topic: string): boolean | undefined {
  return entry.peerTopics?.get(topic)?.writer;
}

/** Leave one mesh and tell its members. No-op for a non-member. */
export function leaveMesh(entry: ConnectionEntry, topic: string, reason: string): void {
  if (!entry.peerTopics?.delete(topic)) return;
  debug('[peer] %s left mesh %s (%s)', entry.connectionId, topic, reason);
  emitSignal({
    topic,
    action: 'signal',
    from: entry.connectionId,
    ...(entry.principal ? { sender: entry.principal.id } : {}),
    data: { type: 'bye', reason },
  });
}

/**
 * After subscriptions were removed: leave every mesh the connection is no
 * longer subscribed to. Called on unsubscribe and revocation.
 */
export function pruneMeshes(entry: ConnectionEntry, reason: string): void {
  for (const topic of [...(entry.peerTopics?.keys() ?? [])]) {
    if (!subscribedTo(entry, topic)) leaveMesh(entry, topic, reason);
  }
}
