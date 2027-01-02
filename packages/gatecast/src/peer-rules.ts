/**
 * The peer transport's pure rules (docs/PEER-TRANSPORT.md): instances talking
 * to each other directly, with no broker. The handshake that authenticates a
 * peer, the frames on a peer connection, who a publish goes to (interest),
 * which of two connections to one peer is kept, discovery targets, and the
 * configuration check.
 *
 * Nothing here does I/O; `peer.ts` runs it. Held to
 * `test/fixtures/peer.json`, which the Rust twin (`gatecast_core::peer`) reads
 * too.
 */
import { createHmac, timingSafeEqual } from 'node:crypto';

import { matchesAny } from './auth/net.js';
import { CLUSTER_TOPIC } from './cluster-route.js';
import { topicMatch } from './topics.js';

/** Appended to the prefix of the surface hosting `callback`: where peers connect. ⇄ Rust `PEER_PATH`. */
export const PEER_PATH = '/peer';

/** The WebSocket subprotocol of a peer connection. ⇄ Rust `PEER_SUBPROTOCOL`. */
export const PEER_SUBPROTOCOL = 'gatecast.peer.v1';

/** How long either side has to finish the handshake. ⇄ Rust `PEER_HANDSHAKE_MS`. */
export const PEER_HANDSHAKE_MS = 5_000;

/** How often the DNS name is resolved again. ⇄ Rust `PEER_RESOLVE_INTERVAL_MS`. */
export const PEER_RESOLVE_INTERVAL_MS = 10_000;

/** The first and the longest wait before dialing a peer again. ⇄ Rust `PEER_BACKOFF_MIN_MS`, `PEER_BACKOFF_MAX_MS`. */
export const PEER_BACKOFF_MIN_MS = 100;
export const PEER_BACKOFF_MAX_MS = 5_000;

/** A peer's outbound queue: at most this many messages, bytes, and this old. ⇄ Rust `PEER_QUEUE_*`. */
export const PEER_QUEUE_MESSAGES = 10_000;
export const PEER_QUEUE_BYTES = 16 * 1024 * 1024;
export const PEER_QUEUE_MAX_AGE_MS = 30_000;

/** Bytes written to a peer's socket and not yet flushed before writing waits (backpressure). ⇄ Rust `PEER_HIGH_WATER_BYTES`. */
export const PEER_HIGH_WATER_BYTES = 1024 * 1024;

/** The largest frame on a peer connection. ⇄ Rust `PEER_MAX_FRAME_BYTES`. */
export const PEER_MAX_FRAME_BYTES = 16 * 1024 * 1024;

/** A full interest list goes in parts of at most this many bytes. ⇄ Rust `INTEREST_PART_MAX_BYTES`. */
export const INTEREST_PART_MAX_BYTES = 60_000;

/** The shortest secret accepted. ⇄ Rust `PEER_SECRET_MIN_LENGTH`. */
export const PEER_SECRET_MIN_LENGTH = 16;

/** A WebSocket close code: the peer failed the handshake. ⇄ Rust `PEER_CLOSE_UNAUTHORIZED`. */
export const PEER_CLOSE_UNAUTHORIZED = 4401;
/** A WebSocket close code: the connection reached this instance itself. ⇄ Rust `PEER_CLOSE_SELF`. */
export const PEER_CLOSE_SELF = 4000;
/** A WebSocket close code: another connection to the same peer is kept. ⇄ Rust `PEER_CLOSE_DUPLICATE`. */
export const PEER_CLOSE_DUPLICATE = 4009;

/**
 * How long a peer stays connected without sending anything: each side sends
 * its full interest list every interval (with gossip on, a WebSocket ping
 * when the peer's view already matches: docs/GOSSIP.md), so three missed
 * ones. ⇄ Rust `peer_idle_ms`.
 */
export function peerIdleMs(intervalMs: number): number {
  return intervalMs * 3 + 1_000;
}

// ── Configuration ────────────────────────────────────────────────────────

/**
 * The `peer` transport's configuration (`pubsubConfig.peer`; gatecast-server
 * `pubsub.peer`, or the `PEER_*` environment). ⇄ Rust `PeerConfig`.
 */
export interface PeerConfig {
  /**
   * A URL whose host name resolves to every instance (a Kubernetes headless
   * Service), e.g. `http://gatecast-peers.app.svc:8081`: each address is
   * dialed on the URL's scheme and port. Resolved again every
   * `resolveIntervalMs`. (`PEER_DNS`)
   */
  dns?: string;
  /** Peers' base URLs (as their `callbackBaseUrl`), a list or comma-separated. (`PEER_URLS`) */
  urls?: string | readonly string[];
  /** The shared secret every instance authenticates with; at least 16 characters. **Required.** (`PEER_SECRET`) */
  secret?: string;
  /** How often `dns` is resolved again, ms. Default 10000. (`PEER_RESOLVE_INTERVAL_MS`) */
  resolveIntervalMs?: number;
  /**
   * Networks peers may connect from (CIDRs, comma-separated; `private` for
   * loopback and RFC 1918). Default: the internal networks
   * (`authConfig.internal.cidrs`; gatecast-server `INTERNAL_CIDRS`). (`PEER_CIDRS`)
   */
  cidrs?: string;
  /** A peer's outbound queue, in messages. Default 10000. (`PEER_QUEUE_MESSAGES`) */
  queueMessages?: number;
  /** A peer's outbound queue, in bytes. Default 16 MiB. (`PEER_QUEUE_BYTES`) */
  queueBytes?: number;
}

/** A list of base URLs from a list or a comma-separated string: trimmed, without a trailing `/`, unique. ⇄ Rust `peer_urls`. */
export function peerUrls(raw: string | readonly string[] | undefined): string[] {
  if (raw === undefined) return [];
  const items = typeof raw === 'string' ? raw.split(',') : raw;
  const out: string[] = [];
  for (const item of items) {
    const url = item.trim().replace(/\/+$/, '');
    if (url.length > 0 && !out.includes(url)) out.push(url);
  }
  return out;
}

/** An `http(s)://host[:port]` base with nothing after it. */
function isBase(url: string): boolean {
  return /^https?:\/\/[^/?#\s@]+$/.test(url);
}

/**
 * Why `config` cannot run, or undefined when it can: a secret of at least 16
 * characters, and a discovery setting (`dns` and/or `urls`, not needed when
 * `gossip` finds the others: docs/GOSSIP.md), each a plain
 * `http(s)://host[:port]`. ⇄ Rust `peer_config_error` (`PeerConfig.gossip`).
 */
export function peerConfigError(config: PeerConfig | undefined, gossip = false): string | undefined {
  const secret = config?.secret ?? '';
  if (secret.length === 0) return 'pubsub "peer" needs a shared secret (pubsubConfig.peer.secret, PEER_SECRET)';
  if (secret.length < PEER_SECRET_MIN_LENGTH) return `pubsub "peer": the secret must be at least ${PEER_SECRET_MIN_LENGTH} characters`;
  const dns = config?.dns?.trim().replace(/\/+$/, '') ?? '';
  const urls = peerUrls(config?.urls);
  if (dns.length === 0 && urls.length === 0 && !gossip) {
    return 'pubsub "peer" needs a discovery setting: dns (PEER_DNS) and/or urls (PEER_URLS)';
  }
  if (dns.length > 0 && !isBase(dns)) return `pubsub "peer": dns must be http(s)://host[:port], not ${JSON.stringify(dns)}`;
  for (const url of urls) {
    if (!isBase(url)) return `pubsub "peer": urls must be http(s)://host[:port], not ${JSON.stringify(url)}`;
  }
  const interval = config?.resolveIntervalMs;
  if (interval !== undefined && (!Number.isInteger(interval) || interval <= 0)) {
    return 'pubsub "peer": resolveIntervalMs must be a positive whole number';
  }
  for (const [name, value] of [['queueMessages', config?.queueMessages], ['queueBytes', config?.queueBytes]] as const) {
    if (value !== undefined && (!Number.isInteger(value) || value <= 0)) return `pubsub "peer": ${name} must be a positive whole number`;
  }
  return undefined;
}

// ── Discovery ────────────────────────────────────────────────────────────

/**
 * The base URLs a DNS answer names: each address on `dnsUrl`'s scheme and
 * port (IPv6 bracketed), sorted, unique. ⇄ Rust `dns_targets`.
 */
export function dnsTargets(dnsUrl: string, addresses: readonly string[]): string[] {
  const match = /^(https?):\/\/(\[[^\]]+\]|[^:/]+)(?::(\d+))?$/.exec(dnsUrl.trim().replace(/\/+$/, ''));
  if (!match) return [];
  const [, scheme, , port] = match;
  const out = new Set<string>();
  for (const address of addresses) {
    const host = address.includes(':') ? `[${address}]` : address;
    out.add(port === undefined ? `${scheme}://${host}` : `${scheme}://${host}:${port}`);
  }
  return [...out].sort();
}

/** The host name `dnsUrl` resolves (brackets removed), or undefined. ⇄ Rust `dns_host`. */
export function dnsHost(dnsUrl: string): string | undefined {
  const match = /^https?:\/\/(\[[^\]]+\]|[^:/]+)(?::\d+)?$/.exec(dnsUrl.trim().replace(/\/+$/, ''));
  if (!match) return undefined;
  return match[1].replace(/^\[|\]$/g, '');
}

/** Where a peer at `base` accepts connections: `ws(s)://…{prefix}/peer`. ⇄ Rust `peer_endpoint`. */
export function peerEndpoint(base: string, prefix: string): string {
  return `${base.replace(/\/+$/, '').replace(/^http/, 'ws')}${prefix}${PEER_PATH}`;
}

/**
 * The wait before dialing a peer again after `failures` failed attempts in a
 * row: doubling from `PEER_BACKOFF_MIN_MS`, capped at `PEER_BACKOFF_MAX_MS`.
 * The runtime adds jitter (between half and all of it). ⇄ Rust `peer_backoff_ms`.
 */
export function peerBackoffMs(failures: number): number {
  if (failures <= 0) return 0;
  return Math.min(PEER_BACKOFF_MAX_MS, PEER_BACKOFF_MIN_MS * 2 ** Math.min(failures - 1, 16));
}

// ── Who may connect ──────────────────────────────────────────────────────

/**
 * Whether the network may reach the peer endpoint at all: the surface is
 * trusted, or the caller's address is in `cidrs`. The handshake is checked
 * after, either way. ⇄ Rust `peer_network_allowed`.
 */
export function peerNetworkAllowed(trusted: boolean, remoteAddress: string | undefined, cidrs: readonly string[]): boolean {
  if (trusted) return true;
  return remoteAddress !== undefined && cidrs.length > 0 && matchesAny(remoteAddress, cidrs);
}

/**
 * Why peers could not connect, or undefined when they can: the endpoint is on
 * the surface hosting `callback`, which must exist, and that surface must be
 * trusted or the networks peers connect from known. ⇄ Rust `peer_listen_error`.
 */
export function peerListenError(callbackHosted: boolean, trusted: boolean, cidrs: readonly string[]): string | undefined {
  if (!callbackHosted) return 'pubsub "peer" needs a surface hosting the callback endpoint: peers connect to {prefix}/peer there';
  if (!trusted && cidrs.length === 0) {
    return 'pubsub "peer": set the networks peers connect from (pubsubConfig.peer.cidrs, PEER_CIDRS, or the internal networks), or make the surface hosting callback trusted';
  }
  return undefined;
}

// ── The handshake ────────────────────────────────────────────────────────

const TAG = /^[a-z0-9]{1,128}$/;
const NONCE = /^[A-Za-z0-9_-]{16,128}$/;
const SIG = /^[A-Za-z0-9_-]{43}$/;

/** An instance tag as a peer sends it. ⇄ Rust `is_peer_tag`. */
export function isPeerTag(value: unknown): value is string {
  return typeof value === 'string' && TAG.test(value);
}

/**
 * The proof one side of the handshake sends: HMAC-SHA256 over
 * `gatecast-peer/1\n{kind}\n{from}\n{to}\n{nonceA}\n{nonceB}` with the shared
 * secret, base64url. `auth` (the dialer): from the dialer to the listener,
 * the listener's challenge nonce then its own. `accept` (the listener): from
 * the listener to the dialer, the dialer's nonce then its own. Both nonces are
 * fresh per connection, so a recorded handshake proves nothing later, and
 * each proof names both ends, so it proves nothing to a third instance.
 * ⇄ Rust `peer_proof`.
 */
export function peerProof(secret: string, kind: 'auth' | 'accept', from: string, to: string, nonceA: string, nonceB: string): string {
  return createHmac('sha256', secret).update(`gatecast-peer/1\n${kind}\n${from}\n${to}\n${nonceA}\n${nonceB}`).digest('base64url');
}

/** `sig` is `peerProof(...)`, compared in constant time. ⇄ Rust `verify_peer_proof`. */
export function verifyPeerProof(secret: string, kind: 'auth' | 'accept', from: string, to: string, nonceA: string, nonceB: string, sig: string): boolean {
  if (!SIG.test(sig)) return false;
  const want = Buffer.from(peerProof(secret, kind, from, to, nonceA, nonceB));
  const got = Buffer.from(sig);
  return want.length === got.length && timingSafeEqual(want, got);
}

// ── Frames ───────────────────────────────────────────────────────────────

/** A frame on a peer connection, decoded. ⇄ Rust `PeerFrame`. */
export type PeerFrame =
  /** The listener, first: who it is and its nonce. */
  | { op: 'challenge'; from: string; nonce: string }
  /** The dialer: who it is, who it expects, its nonce and its proof. */
  | { op: 'auth'; from: string; to: string; nonce: string; sig: string }
  /** The listener: its proof. After it, both sides send the rest. */
  | { op: 'accept'; from: string; sig: string }
  /** A publish (a topic message, or a cluster message on `$gatecast.cluster`). */
  | { op: 'msg'; topic: string; message: Record<string, unknown> }
  /** The topics and patterns the sender has subscribers for: all of them in one round of parts. */
  | { op: 'interest'; full: true; round: number; part: number; parts: number; patterns: string[] }
  /** What changed in the sender's interest since its last message. */
  | { op: 'interest'; full: false; add: string[]; remove: string[] }
  /** The sender dropped messages meant for the receiver (its queue was full or too old). */
  | { op: 'lost' }
  /** The sender is stopping: nothing follows, and nothing it sent was lost. */
  | { op: 'bye' }
  /** Send me your full interest list: my view of it does not match your gossiped digest (docs/GOSSIP.md). */
  | { op: 'sync' }
  /** An op this version does not know: ignored, so later versions can add ones. */
  | { op: 'unknown' };

function stringList(value: unknown): string[] | undefined {
  if (!Array.isArray(value) || !value.every((item) => typeof item === 'string' && item.length > 0)) return undefined;
  return value as string[];
}

function whole(value: unknown, min: number): value is number {
  return typeof value === 'number' && Number.isInteger(value) && value >= min;
}

/** A frame from its text, or null when it is malformed. ⇄ Rust `decode_peer_frame`. */
export function decodePeerFrame(text: string): PeerFrame | null {
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    return null;
  }
  if (!value || typeof value !== 'object' || Array.isArray(value)) return null;
  const frame = value as Record<string, unknown>;
  switch (frame.op) {
    case 'challenge':
      return isPeerTag(frame.from) && typeof frame.nonce === 'string' && NONCE.test(frame.nonce)
        ? { op: 'challenge', from: frame.from, nonce: frame.nonce } : null;
    case 'auth':
      return isPeerTag(frame.from) && isPeerTag(frame.to) && typeof frame.nonce === 'string' && NONCE.test(frame.nonce) && typeof frame.sig === 'string'
        ? { op: 'auth', from: frame.from, to: frame.to, nonce: frame.nonce, sig: frame.sig } : null;
    case 'accept':
      return isPeerTag(frame.from) && typeof frame.sig === 'string' ? { op: 'accept', from: frame.from, sig: frame.sig } : null;
    case 'msg': {
      const { topic, message } = frame;
      if (typeof topic !== 'string' || topic.length === 0) return null;
      if (!message || typeof message !== 'object' || Array.isArray(message)) return null;
      return { op: 'msg', topic, message: message as Record<string, unknown> };
    }
    case 'interest': {
      if (frame.full === true) {
        const patterns = stringList(frame.patterns);
        if (!patterns || !whole(frame.round, 0) || !whole(frame.part, 0) || !whole(frame.parts, 1) || frame.part >= frame.parts) return null;
        return { op: 'interest', full: true, round: frame.round, part: frame.part, parts: frame.parts, patterns };
      }
      if (frame.full !== undefined && frame.full !== false) return null;
      const add = stringList(frame.add ?? []);
      const remove = stringList(frame.remove ?? []);
      if (!add || !remove) return null;
      return { op: 'interest', full: false, add, remove };
    }
    case 'lost':
      return { op: 'lost' };
    case 'bye':
      return { op: 'bye' };
    case 'sync':
      return { op: 'sync' };
    default:
      return typeof frame.op === 'string' && frame.op.length > 0 ? { op: 'unknown' } : null;
  }
}

/** The listener's first frame. ⇄ Rust `challenge_frame`. */
export function challengeFrame(from: string, nonce: string): string {
  return JSON.stringify({ op: 'challenge', from, nonce });
}

/** The dialer's answer. ⇄ Rust `auth_frame`. */
export function authFrame(secret: string, from: string, to: string, challenge: string, nonce: string): string {
  return JSON.stringify({ op: 'auth', from, to, nonce, sig: peerProof(secret, 'auth', from, to, challenge, nonce) });
}

/** The listener's acceptance. ⇄ Rust `accept_frame`. */
export function acceptFrame(secret: string, from: string, to: string, dialerNonce: string, challenge: string): string {
  return JSON.stringify({ op: 'accept', from, sig: peerProof(secret, 'accept', from, to, dialerNonce, challenge) });
}

/** A publish. ⇄ Rust `msg_frame`. */
export function msgFrame(topic: string, message: Record<string, unknown>): string {
  return JSON.stringify({ op: 'msg', topic, message });
}

/** An interest delta. ⇄ Rust `interest_delta_frame`. */
export function interestDeltaFrame(add: readonly string[], remove: readonly string[]): string {
  return JSON.stringify({ op: 'interest', add, remove });
}

/** `{"op":"lost"}`. ⇄ Rust `LOST_FRAME`. */
export const LOST_FRAME = '{"op":"lost"}';
/** `{"op":"bye"}`. ⇄ Rust `BYE_FRAME`. */
export const BYE_FRAME = '{"op":"bye"}';
/** `{"op":"sync"}`: send me your full interest list (docs/GOSSIP.md). ⇄ Rust `SYNC_FRAME`. */
export const SYNC_FRAME = '{"op":"sync"}';

/**
 * Whether to ask a peer for its full interest list, with gossip on: the
 * digest it gossips has not matched this instance's view of its list for
 * `mismatches` intervals in a row — two, so a delta still crossing does not
 * trigger one. ⇄ Rust `peer_wants_sync`.
 */
export function peerWantsSync(mismatches: number): boolean {
  return mismatches >= 2;
}

/**
 * A full interest list as frames of at most `maxBytes` each (one round,
 * numbered `part` of `parts`), patterns sorted. An empty list is one frame
 * with no patterns; a single pattern longer than the limit goes alone, over
 * it. ⇄ Rust `interest_frames`.
 */
export function interestFrames(patterns: Iterable<string>, round: number, maxBytes = INTEREST_PART_MAX_BYTES): string[] {
  const sorted = [...new Set(patterns)].sort();
  const groups: string[][] = [];
  let current: string[] = [];
  // The frame around the patterns, with room for large part numbers.
  const overhead = JSON.stringify({ op: 'interest', full: true, round, part: 99999, parts: 99999, patterns: [] }).length;
  let size = overhead;
  for (const pattern of sorted) {
    const cost = JSON.stringify(pattern).length + 1;
    if (current.length > 0 && size + cost > maxBytes) {
      groups.push(current);
      current = [];
      size = overhead;
    }
    current.push(pattern);
    size += cost;
  }
  groups.push(current);
  return groups.map((group, part) => JSON.stringify({ op: 'interest', full: true, round, part, parts: groups.length, patterns: group }));
}

// ── Interest ─────────────────────────────────────────────────────────────

/**
 * A local subscription as an interest pattern: a string as it is, a RegExp
 * (which no other instance can evaluate) as `**`, everything.
 * ⇄ Rust: subscriptions there are always strings.
 */
export function interestKey(pattern: string | RegExp): string {
  return typeof pattern === 'string' ? pattern : '**';
}

/** Whether a message is recorded by replay: it carries a string `id` and is not ephemeral. ⇄ Rust `peer_recorded`. */
export function peerRecorded(message: Record<string, unknown>): boolean {
  return typeof message.id === 'string' && message.ephemeral !== true;
}

/** One peer's interest: exact topics by lookup, patterns by matching. */
class Interest {
  readonly exact = new Set<string>();
  readonly globs = new Map<string, (topic: string) => boolean>();

  constructor(patterns: Iterable<string> = []) {
    for (const pattern of patterns) this.add(pattern);
  }

  add(pattern: string): void {
    if (pattern.includes('*')) {
      if (!this.globs.has(pattern)) this.globs.set(pattern, (topic) => topicMatch(pattern, topic));
    } else {
      this.exact.add(pattern);
    }
  }

  remove(pattern: string): void {
    if (pattern.includes('*')) this.globs.delete(pattern);
    else this.exact.delete(pattern);
  }

  wants(topic: string): boolean {
    if (this.exact.has(topic)) return true;
    for (const match of this.globs.values()) if (match(topic)) return true;
    return false;
  }

  get size(): number {
    return this.exact.size + this.globs.size;
  }

  list(): string[] {
    return [...this.exact, ...this.globs.keys()].sort();
  }
}

/**
 * What every other instance has subscribers for, from their `interest`
 * frames: a full list replaces what was known once all its parts arrived (a
 * newer round from the same peer replaces an incomplete one); a delta applies
 * on top. ⇄ Rust `InterestTable`.
 */
export class InterestTable {
  private readonly peers = new Map<string, Interest>();
  private readonly rounds = new Map<string, { round: number; parts: (string[] | undefined)[] }>();

  /** Apply an `interest` frame from `tag`; true when its interest changed. */
  receive(tag: string, frame: Extract<PeerFrame, { op: 'interest' }>): boolean {
    if (!frame.full) {
      const interest = this.peers.get(tag) ?? new Interest();
      const before = interest.list().join('\n');
      for (const pattern of frame.remove) interest.remove(pattern);
      for (const pattern of frame.add) interest.add(pattern);
      this.peers.set(tag, interest);
      return before !== interest.list().join('\n');
    }
    let pending = this.rounds.get(tag);
    if (!pending || pending.round !== frame.round || pending.parts.length !== frame.parts) {
      pending = { round: frame.round, parts: new Array<string[] | undefined>(frame.parts).fill(undefined) };
      this.rounds.set(tag, pending);
    }
    pending.parts[frame.part] = frame.patterns;
    if (pending.parts.some((part) => part === undefined)) return false;
    this.rounds.delete(tag);
    const next = new Interest(pending.parts.flatMap((part) => part ?? []));
    const before = this.peers.get(tag)?.list().join('\n');
    this.peers.set(tag, next);
    return before !== next.list().join('\n');
  }

  /** Forget a peer that is gone. */
  forget(tag: string): void {
    this.peers.delete(tag);
    this.rounds.delete(tag);
  }

  /** Whether `tag` has subscribers for `topic`. */
  wants(tag: string, topic: string): boolean {
    return this.peers.get(tag)?.wants(topic) ?? false;
  }

  /** `tag`'s patterns, sorted. */
  patterns(tag: string): string[] {
    return this.peers.get(tag)?.list() ?? [];
  }

  /** Entries in the table, over every peer. */
  get size(): number {
    let size = 0;
    for (const interest of this.peers.values()) size += interest.size;
    return size;
  }
}

/**
 * Which of `peers` a publish on `topic` goes to: every peer for a cluster
 * message, and for a message replay records (so every instance's replay
 * memory is whole: docs/REPLAY.md); otherwise only those with subscribers for
 * it. ⇄ Rust `peer_recipients`.
 */
export function peerRecipients(topic: string, message: Record<string, unknown>, peers: readonly string[], table: InterestTable): string[] {
  if (topic === CLUSTER_TOPIC || peerRecorded(message)) return [...peers];
  return peers.filter((tag) => table.wants(tag, topic));
}

/**
 * Of two authenticated connections to one peer, the one to keep. The one
 * dialed by the smaller tag wins, so both ends choose the same; two dialed by
 * the same end (it reached the peer under two addresses) keep the older.
 * ⇄ Rust `keep_connection`.
 */
export function keepConnection(localTag: string, remoteTag: string, existingDialer: string, incomingDialer: string): 'existing' | 'incoming' {
  if (existingDialer === incomingDialer) return 'existing';
  const preferred = localTag < remoteTag ? localTag : remoteTag;
  return incomingDialer === preferred ? 'incoming' : 'existing';
}

// ── Replay across instances (docs/REPLAY.md) ─────────────────────────────

/** How long a resume waits for another instance's answer. ⇄ Rust `REPLAY_REQUEST_WAIT_MS`. */
export const REPLAY_REQUEST_WAIT_MS = 1_000;

/** The largest answer, in bytes; a holder with more does not answer. ⇄ Rust `REPLAY_ANSWER_MAX_BYTES`. */
export const REPLAY_ANSWER_MAX_BYTES = 4 * 1024 * 1024;

/** The header an answer names its request in. ⇄ Rust `REPLAY_REQUEST_HEADER`. */
export const REPLAY_REQUEST_HEADER = 'gatecast-replay';

/** The content type of an answer. ⇄ Rust `REPLAY_ANSWER_TYPE`. */
export const REPLAY_ANSWER_TYPE = 'application/json';

/** `replay.request`, on `$gatecast.cluster`. ⇄ Rust `replay_request_message`. */
export function replayRequestMessage(from: string, subject: string, since: string, requestId: string, replyUrl: string): Record<string, string> {
  return { op: 'replay.request', from, subject, since, requestId, replyUrl };
}

/** A `replay.request`'s fields, or undefined when it is malformed. ⇄ Rust `decode_replay_request`. */
export function decodeReplayRequest(message: Record<string, unknown>): { subject: string; since: string; requestId: string; replyUrl: string } | undefined {
  const { op, subject, since, requestId, replyUrl } = message;
  if (op !== 'replay.request') return undefined;
  if (typeof subject !== 'string' || subject.length === 0 || subject.includes('*')) return undefined;
  if (typeof since !== 'string' || since.length === 0) return undefined;
  if (typeof requestId !== 'string' || !NONCE.test(requestId)) return undefined;
  if (typeof replyUrl !== 'string' || !/^https?:\/\//.test(replyUrl)) return undefined;
  return { subject, since, requestId, replyUrl };
}

/** An answer's body, or undefined when the frames exceed `maxBytes`. ⇄ Rust `replay_answer_body`. */
export function replayAnswerBody(frames: readonly string[], maxBytes = REPLAY_ANSWER_MAX_BYTES): string | undefined {
  const body = JSON.stringify({ frames });
  return Buffer.byteLength(body) <= maxBytes ? body : undefined;
}

/** An answer's frames, or undefined when it is malformed (each must be a JSON object's text). ⇄ Rust `decode_replay_answer`. */
export function decodeReplayAnswer(text: string): string[] | undefined {
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    return undefined;
  }
  if (!value || typeof value !== 'object' || Array.isArray(value)) return undefined;
  const frames = (value as { frames?: unknown }).frames;
  if (!Array.isArray(frames)) return undefined;
  for (const frame of frames) {
    if (typeof frame !== 'string') return undefined;
    try {
      const parsed: unknown = JSON.parse(frame);
      if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return undefined;
    } catch {
      return undefined;
    }
  }
  return frames as string[];
}

/**
 * An instance's pending `replay.request`s: each id answered once, and only
 * while its resume still waits (`REPLAY_REQUEST_WAIT_MS`). ⇄ Rust `ReplayAskBook`.
 */
export class ReplayAskBook {
  private readonly pending = new Map<string, { topic: string; since: string; sent: number }>();

  constructor(private readonly waitMs = REPLAY_REQUEST_WAIT_MS) {}

  /** A request `id` for `topic` after `since`, sent at `now`. */
  ask(id: string, topic: string, since: string, now: number): void {
    this.expire(now);
    this.pending.set(id, { topic, since, sent: now });
  }

  /** An answer naming `id`: what it asked, when it is pending and in time. Used either way. */
  answer(id: string, now: number): { topic: string; since: string } | undefined {
    const pending = this.pending.get(id);
    this.pending.delete(id);
    return pending && now - pending.sent < this.waitMs ? { topic: pending.topic, since: pending.since } : undefined;
  }

  /** Whether `id` is pending and in time, without using it. */
  waiting(id: string, now: number): boolean {
    const pending = this.pending.get(id);
    return pending !== undefined && now - pending.sent < this.waitMs;
  }

  /** The wait for `id` is over: whether it was still pending. */
  timeout(id: string): boolean {
    return this.pending.delete(id);
  }

  /** Forget requests no longer waited on. */
  expire(now: number): void {
    for (const [id, pending] of this.pending) if (now - pending.sent >= this.waitMs) this.pending.delete(id);
  }

  get size(): number {
    return this.pending.size;
  }
}
