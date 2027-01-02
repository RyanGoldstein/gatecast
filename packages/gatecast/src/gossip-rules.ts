/**
 * The gossip layer's pure rules (docs/GOSSIP.md): the cluster's membership
 * and failure detection by SWIM-style gossip over unicast UDP. The
 * configuration check, the datagram format (signed with the fleet secret), the
 * checks every datagram passes before it is read (networks, size, signature,
 * timestamp window, per-sender sequence numbers), the interest digest, and
 * the membership state machine itself — with the clock and the random source
 * injected, so both runtimes can be held to the same sequences.
 *
 * Nothing here does I/O; `gossip.ts` runs it. Held to
 * `test/fixtures/gossip.json`, which the Rust twin (`gatecast_core::gossip`)
 * reads too.
 */
import { createHash, createHmac, timingSafeEqual } from 'node:crypto';

import { expandRules, matchesAny, parseRules } from './auth/net.js';
import { isPeerTag } from './peer-rules.js';

/** The first four bytes of every datagram (and the start of what is signed). ⇄ Rust `GOSSIP_MAGIC`. */
export const GOSSIP_MAGIC = 'GCG1';
/** The magic and the HMAC-SHA256 before the body. ⇄ Rust `GOSSIP_HEADER_BYTES`. */
export const GOSSIP_HEADER_BYTES = 36;
/** The largest datagram sent or accepted: under 1,200 bytes, so it fits any path MTU an internal network has. ⇄ Rust `GOSSIP_MAX_BYTES`. */
export const GOSSIP_MAX_BYTES = 1_150;
/** The UDP port when none is configured. ⇄ Rust `GOSSIP_DEFAULT_PORT`. */
export const GOSSIP_DEFAULT_PORT = 7946;
/** The protocol period: one member probed per period. ⇄ Rust `GOSSIP_INTERVAL_MS`. */
export const GOSSIP_INTERVAL_MS = 1_000;
/** Members asked to probe for this one when a direct probe goes unanswered (k). ⇄ Rust `GOSSIP_INDIRECT_PROBES`. */
export const GOSSIP_INDIRECT_PROBES = 3;
/** The suspicion timeout is this many periods, times the scale (`gossipScale`). ⇄ Rust `GOSSIP_SUSPICION_MULT`. */
export const GOSSIP_SUSPICION_MULT = 4;
/** A membership change is piggybacked this many times, times the scale (λ). ⇄ Rust `GOSSIP_RETRANSMIT_MULT`. */
export const GOSSIP_RETRANSMIT_MULT = 4;
/** A datagram whose timestamp is further than this from now is refused. ⇄ Rust `GOSSIP_WINDOW_MS`. */
export const GOSSIP_WINDOW_MS = 30_000;
/** Sequence numbers remembered per sender: an older one, or one seen, is refused. ⇄ Rust `GOSSIP_REPLAY_WINDOW`. */
export const GOSSIP_REPLAY_WINDOW = 64;
/** Senders whose sequence numbers are remembered; the least recently heard is forgotten first. ⇄ Rust `GOSSIP_SENDERS_MAX`. */
export const GOSSIP_SENDERS_MAX = 4_096;
/** Every this many periods, one membership sync (anti-entropy) with a seed or a member. ⇄ Rust `GOSSIP_SYNC_EVERY`. */
export const GOSSIP_SYNC_EVERY = 30;
/** A dead (or departed) member is remembered this many periods, then forgotten. ⇄ Rust `GOSSIP_DEAD_KEEP_PERIODS`. */
export const GOSSIP_DEAD_KEEP_PERIODS = 30;
/** Seeds are resolved again every this many periods. ⇄ Rust `GOSSIP_RESOLVE_PERIODS`. */
export const GOSSIP_RESOLVE_PERIODS = 30;
/** The shortest secret accepted. ⇄ Rust `GOSSIP_SECRET_MIN_LENGTH`. */
export const GOSSIP_SECRET_MIN_LENGTH = 16;
/** Records in one datagram, at most. ⇄ Rust `GOSSIP_RECORDS_MAX`. */
export const GOSSIP_RECORDS_MAX = 64;

// ── Configuration ────────────────────────────────────────────────────────

/**
 * The gossip layer's configuration (`startServer({ gossip })`; gatecast-server
 * `"gossip"`, or the `GOSSIP_*` environment). Present: gossip is on.
 * ⇄ Rust `GossipConfig`.
 */
export interface GossipConfig {
  /** The UDP port to listen on, the same on every instance. Default 7946; 0 picks a free one (such an instance can join, but cannot be a seed). (`GOSSIP_PORT`) */
  port?: number;
  /**
   * Where to join: `host[:port]` entries, a list or comma-separated — a DNS
   * name resolving to every instance (a Kubernetes headless Service), or
   * addresses. A missing port is `port`. **Required.** (`GOSSIP_SEEDS`)
   */
  seeds?: string | readonly string[];
  /** The fleet secret every datagram is signed with; at least 16 characters. Default: the peer transport's secret, when it runs. (`GOSSIP_SECRET`) */
  secret?: string;
  /** Networks datagrams are accepted from (CIDRs, comma-separated; `private` for loopback and RFC 1918). Default: the internal networks. (`GOSSIP_CIDRS`) */
  cidrs?: string;
  /** The protocol period, ms. Default 1000. (`GOSSIP_INTERVAL_MS`) */
  intervalMs?: number;
}

/** A configuration checked and with its defaults. ⇄ Rust `GossipSettings`. */
export interface GossipSettings {
  port: number;
  /** `host:port`, lower case, unique. */
  seeds: string[];
  secret: string;
  /** Expanded CIDRs. */
  cidrs: string[];
  intervalMs: number;
}

const HOST_LABEL = /^[a-z0-9]([a-z0-9-]*[a-z0-9])?$/;
const OCTET = '(25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])';
const IPV4 = new RegExp(`^${OCTET}(\\.${OCTET}){3}$`);
const PORT = /^[1-9][0-9]{0,4}$/;

/** An IPv4 address in dotted decimal, no leading zeros. ⇄ Rust `is_ipv4`. */
export function isIpv4(value: string): boolean {
  return IPV4.test(value);
}

function isHost(value: string): boolean {
  if (isIpv4(value)) return true;
  if (value.length === 0 || value.length > 253) return false;
  return value.split('.').every((label) => label.length <= 63 && HOST_LABEL.test(label));
}

function portOf(text: string): number | undefined {
  if (!PORT.test(text)) return undefined;
  const port = Number(text);
  return port <= 65_535 ? port : undefined;
}

/** `ip:port`, as a member's address is written. ⇄ Rust `is_gossip_addr`. */
export function isGossipAddr(value: string): boolean {
  const colon = value.lastIndexOf(':');
  return colon > 0 && isIpv4(value.slice(0, colon)) && portOf(value.slice(colon + 1)) !== undefined;
}

/**
 * The seeds as `host:port` (lower case, unique, in order), or the first entry
 * that is not one. A missing port is `port`; IPv6 is not supported.
 * ⇄ Rust `gossip_seeds`.
 */
export function gossipSeeds(raw: string | readonly string[] | undefined, port: number): { seeds: string[] } | { bad: string } {
  const items = raw === undefined ? [] : typeof raw === 'string' ? raw.split(',') : raw;
  const seeds: string[] = [];
  for (const item of items) {
    const entry = item.trim().toLowerCase();
    if (entry.length === 0) continue;
    const colon = entry.lastIndexOf(':');
    const host = colon >= 0 ? entry.slice(0, colon) : entry;
    const seedPort = colon >= 0 ? portOf(entry.slice(colon + 1)) : port > 0 ? port : undefined;
    if (!isHost(host) || seedPort === undefined) return { bad: item.trim() };
    const seed = `${host}:${seedPort}`;
    if (!seeds.includes(seed)) seeds.push(seed);
  }
  return { seeds };
}

/** The defaults a configuration falls back on: the peer transport's secret, the server's internal networks. */
export interface GossipDefaults {
  secret?: string;
  cidrs?: readonly string[];
}

/**
 * Why `config` cannot run, or undefined when it can: a whole port
 * (0–65535), at least one seed, a secret of at least 16 characters (its own
 * or the default), networks to accept datagrams from (its own or the
 * default), and a positive whole interval. ⇄ Rust `gossip_config_error`.
 */
export function gossipConfigError(config: GossipConfig, defaults: GossipDefaults = {}): string | undefined {
  const port = config.port ?? GOSSIP_DEFAULT_PORT;
  if (!Number.isInteger(port) || port < 0 || port > 65_535) return 'gossip: port must be a whole number from 0 to 65535';
  const seeds = gossipSeeds(config.seeds, port);
  if ('bad' in seeds) return `gossip: seeds must be host[:port] (IPv4 or a DNS name), not ${JSON.stringify(seeds.bad)}`;
  if (seeds.seeds.length === 0) return 'gossip needs at least one seed (gossip.seeds, GOSSIP_SEEDS): a DNS name resolving to every instance, or host:port entries';
  const secret = config.secret ?? defaults.secret ?? '';
  if (secret.length === 0) return 'gossip needs the fleet secret (gossip.secret, GOSSIP_SECRET; default the peer transport\'s)';
  if (secret.length < GOSSIP_SECRET_MIN_LENGTH) return `gossip: the secret must be at least ${GOSSIP_SECRET_MIN_LENGTH} characters`;
  const interval = config.intervalMs ?? GOSSIP_INTERVAL_MS;
  if (!Number.isInteger(interval) || interval <= 0) return 'gossip: intervalMs must be a positive whole number';
  const cidrs = config.cidrs === undefined ? [...(defaults.cidrs ?? [])] : expandRules(parseRules(config.cidrs));
  if (cidrs.length === 0) return 'gossip: set the networks datagrams are accepted from (gossip.cidrs, GOSSIP_CIDRS, or the internal networks)';
  return undefined;
}

/** `config` checked (`gossipConfigError`, which it throws) and with its defaults. ⇄ Rust `resolve_gossip`. */
export function resolveGossip(config: GossipConfig, defaults: GossipDefaults = {}): GossipSettings {
  const why = gossipConfigError(config, defaults);
  if (why) throw new Error(why);
  const port = config.port ?? GOSSIP_DEFAULT_PORT;
  const seeds = gossipSeeds(config.seeds, port) as { seeds: string[] };
  return {
    port,
    seeds: seeds.seeds,
    secret: (config.secret ?? defaults.secret)!,
    cidrs: config.cidrs === undefined ? [...(defaults.cidrs ?? [])] : expandRules(parseRules(config.cidrs)),
    intervalMs: config.intervalMs ?? GOSSIP_INTERVAL_MS,
  };
}

// ── Scale ────────────────────────────────────────────────────────────────

/**
 * How timeouts and retransmissions grow with the fleet: ⌈log10(n + 1)⌉, the
 * digits of `n` (live members, this one included), at least 1. Whole numbers,
 * so both runtimes agree to the millisecond. ⇄ Rust `gossip_scale`.
 */
export function gossipScale(live: number): number {
  return Math.max(1, String(Math.max(1, Math.floor(live))).length);
}

/** How long a suspect member has to refute before it is declared dead. ⇄ Rust `gossip_suspicion_ms`. */
export function gossipSuspicionMs(live: number, intervalMs: number): number {
  return GOSSIP_SUSPICION_MULT * gossipScale(live) * intervalMs;
}

/** How many datagrams piggyback one membership change. ⇄ Rust `gossip_retransmits`. */
export function gossipRetransmits(live: number): number {
  return GOSSIP_RETRANSMIT_MULT * gossipScale(live);
}

// ── The interest digest ──────────────────────────────────────────────────

function byBytes(a: string, b: string): number {
  return Buffer.compare(Buffer.from(a), Buffer.from(b));
}

/**
 * The digest of an interest list (the peer transport's, docs/PEER-TRANSPORT.md):
 * the first 8 bytes of SHA-256 over the JSON array of its patterns, unique and
 * sorted by their UTF-8 bytes, in hex. ⇄ Rust `interest_hash`.
 */
export function interestHash(patterns: Iterable<string>): string {
  const sorted = [...new Set(patterns)].sort(byBytes);
  return createHash('sha256').update(JSON.stringify(sorted)).digest('hex').slice(0, 16);
}

// ── Datagrams ────────────────────────────────────────────────────────────

/** A member's state. ⇄ Rust `MemberState`. */
export type MemberState = 'alive' | 'suspect' | 'dead' | 'left';

const STATES: readonly MemberState[] = ['alive', 'suspect', 'dead', 'left'];

/**
 * One member, as gossip carries it. Keys are short: a datagram stays under
 * 1,200 bytes. ⇄ Rust `MemberRecord`.
 */
export interface MemberRecord {
  /** The instance tag (the cluster's, docs/CLUSTER.md). */
  i: string;
  /** Its `callbackBaseUrl`, when it has one. */
  b?: string;
  /** Its gossip address, `ip:port`. A member's own record leaves it out: the receiver takes the datagram's source. */
  a?: string;
  /** Its incarnation: only the member raises it, to refute a suspicion. */
  n: number;
  st: MemberState;
  /** The version of its interest list (the peer transport's); 0 without one. */
  v: number;
  /** The digest of its interest list (`interestHash`), when it has one. */
  h?: string;
}

/** What a datagram is. ⇄ Rust `GossipKind`. */
export type GossipKind = 'ping' | 'ack' | 'ping-req' | 'sync' | 'members' | 'leave';

const KINDS: readonly GossipKind[] = ['ping', 'ack', 'ping-req', 'sync', 'members', 'leave'];

/**
 * A datagram's body (JSON, keys in this order). ⇄ Rust `GossipBody`.
 *
 * - `ping {p}`: are you there? Answered `ack {p}`.
 * - `ping-req {p, x}`: probe `x` for me; its `ack` comes back as `ack {p}`.
 * - `sync {c?}`: the members after tag `c`; answered `members {m, c?}` (`c`: ask again from there).
 * - `leave`: the sender is stopping (its `me` says `left`).
 */
export interface GossipBody {
  k: GossipKind;
  /** The sender's tag. */
  f: string;
  /** The sender's sequence number: one more for every datagram it sends. */
  s: number;
  /** The sender's clock, ms since the epoch. */
  t: number;
  /** A probe id (`ping`, `ack`, `ping-req`). */
  p?: number;
  /** The member to probe (`ping-req`). */
  x?: string;
  /** A cursor: a member tag (`sync`, `members`). */
  c?: string;
  /** The sender's own record. */
  me?: MemberRecord;
  /** Membership changes (piggybacked), or a page of members (`members`). */
  m?: MemberRecord[];
}

function recordJson(record: MemberRecord): Record<string, unknown> {
  const out: Record<string, unknown> = { i: record.i };
  if (record.b !== undefined) out.b = record.b;
  if (record.a !== undefined) out.a = record.a;
  out.n = record.n;
  out.st = record.st;
  out.v = record.v;
  if (record.h !== undefined) out.h = record.h;
  return out;
}

/** A body as the JSON text sent, keys in the fixed order. ⇄ Rust `encode_gossip_body`. */
export function encodeGossipBody(body: GossipBody): string {
  const out: Record<string, unknown> = { k: body.k, f: body.f, s: body.s, t: body.t };
  if (body.p !== undefined) out.p = body.p;
  if (body.x !== undefined) out.x = body.x;
  if (body.c !== undefined) out.c = body.c;
  if (body.me !== undefined) out.me = recordJson(body.me);
  if (body.m !== undefined) out.m = body.m.map(recordJson);
  return JSON.stringify(out);
}

/** The bytes a body takes as a datagram, unpadded. ⇄ Rust `gossip_size`. */
export function gossipSize(body: GossipBody): number {
  return GOSSIP_HEADER_BYTES + Buffer.byteLength(encodeGossipBody(body));
}

function sign(secret: string, signed: Buffer): Buffer {
  return createHmac('sha256', secret).update(signed).digest();
}

/**
 * A datagram: `GCG1`, then HMAC-SHA256 with the secret over `GCG1` and the
 * body, then the body — padded with spaces to `padTo` bytes when that is
 * more (so the answer to it may carry as much). ⇄ Rust `encode_gossip`.
 */
export function encodeGossip(secret: string, body: GossipBody, padTo = 0): Buffer {
  let text = encodeGossipBody(body);
  const size = GOSSIP_HEADER_BYTES + Buffer.byteLength(text);
  if (padTo > size) text += ' '.repeat(padTo - size);
  const signed = Buffer.concat([Buffer.from(GOSSIP_MAGIC), Buffer.from(text)]);
  const mac = sign(secret, signed);
  return Buffer.concat([signed.subarray(0, 4), mac, signed.subarray(4)]);
}

function whole(value: unknown): value is number {
  return typeof value === 'number' && Number.isInteger(value) && value >= 0 && value <= Number.MAX_SAFE_INTEGER;
}

const BASE = /^https?:\/\/[\x21-\x7e]{1,240}$/;
const HASH = /^[0-9a-f]{16}$/;

function decodeRecord(value: unknown): MemberRecord | undefined {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return undefined;
  const r = value as Record<string, unknown>;
  if (!isPeerTag(r.i) || !whole(r.n) || !whole(r.v) || typeof r.st !== 'string' || !STATES.includes(r.st as MemberState)) return undefined;
  if (r.b !== undefined && (typeof r.b !== 'string' || !BASE.test(r.b))) return undefined;
  if (r.a !== undefined && (typeof r.a !== 'string' || !isGossipAddr(r.a))) return undefined;
  if (r.h !== undefined && (typeof r.h !== 'string' || !HASH.test(r.h))) return undefined;
  const record: MemberRecord = { i: r.i, n: r.n, st: r.st as MemberState, v: r.v };
  if (r.b !== undefined) record.b = r.b as string;
  if (r.a !== undefined) record.a = r.a as string;
  if (r.h !== undefined) record.h = r.h as string;
  return record;
}

/**
 * A body from its JSON text, or undefined when it is malformed: a known kind
 * with the fields it needs, the sender's own record (when present) naming
 * the sender, at most 64 records. Unknown keys are ignored.
 * ⇄ Rust `decode_gossip_body`.
 */
export function decodeGossipBody(text: string): GossipBody | undefined {
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    return undefined;
  }
  if (!value || typeof value !== 'object' || Array.isArray(value)) return undefined;
  const v = value as Record<string, unknown>;
  if (typeof v.k !== 'string' || !KINDS.includes(v.k as GossipKind) || !isPeerTag(v.f) || !whole(v.s) || !whole(v.t)) return undefined;
  const body: GossipBody = { k: v.k as GossipKind, f: v.f, s: v.s, t: v.t };
  if (v.p !== undefined) {
    if (!whole(v.p)) return undefined;
    body.p = v.p;
  }
  if (v.x !== undefined) {
    if (!isPeerTag(v.x)) return undefined;
    body.x = v.x;
  }
  if (v.c !== undefined) {
    if (typeof v.c !== 'string' || (v.c.length > 0 && !isPeerTag(v.c))) return undefined;
    body.c = v.c;
  }
  if (v.me !== undefined) {
    const me = decodeRecord(v.me);
    if (!me || me.i !== body.f) return undefined;
    body.me = me;
  }
  if (v.m !== undefined) {
    if (!Array.isArray(v.m) || v.m.length > GOSSIP_RECORDS_MAX) return undefined;
    const records: MemberRecord[] = [];
    for (const item of v.m) {
      const record = decodeRecord(item);
      if (!record) return undefined;
      records.push(record);
    }
    body.m = records;
  }
  switch (body.k) {
    case 'ping':
    case 'ack':
      if (body.p === undefined) return undefined;
      break;
    case 'ping-req':
      if (body.p === undefined || body.x === undefined) return undefined;
      break;
    case 'leave':
      if (body.me === undefined) return undefined;
      break;
    default:
      break;
  }
  return body;
}

/** Why a datagram was dropped. ⇄ Rust `GossipReject`. */
export type GossipReject = 'network' | 'oversize' | 'malformed' | 'signature' | 'stale' | 'replay';

/**
 * A datagram's body, once its signature checks out and its timestamp is
 * within `GOSSIP_WINDOW_MS` of `now`; else why not. The body is not read
 * before the signature is checked. ⇄ Rust `decode_gossip`.
 */
export function decodeGossip(secret: string, datagram: Uint8Array, now: number): { body: GossipBody } | { reject: GossipReject } {
  if (datagram.length > GOSSIP_MAX_BYTES) return { reject: 'oversize' };
  const bytes = Buffer.from(datagram.buffer, datagram.byteOffset, datagram.length);
  if (bytes.length < GOSSIP_HEADER_BYTES + 2 || bytes.subarray(0, 4).toString('latin1') !== GOSSIP_MAGIC) return { reject: 'malformed' };
  const signed = Buffer.concat([bytes.subarray(0, 4), bytes.subarray(GOSSIP_HEADER_BYTES)]);
  const want = sign(secret, signed);
  if (!timingSafeEqual(want, bytes.subarray(4, GOSSIP_HEADER_BYTES))) return { reject: 'signature' };
  const text = bytes.subarray(GOSSIP_HEADER_BYTES);
  // Strict UTF-8: a body that is not is malformed (Rust cannot read it either).
  let decoded: string;
  try {
    decoded = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(text);
  } catch {
    return { reject: 'malformed' };
  }
  const body = decodeGossipBody(decoded);
  if (!body) return { reject: 'malformed' };
  if (Math.abs(now - body.t) > GOSSIP_WINDOW_MS) return { reject: 'stale' };
  return { body };
}

/**
 * Per-sender sequence numbers: each accepted once, and only within the last
 * `GOSSIP_REPLAY_WINDOW` of the highest seen, so a recorded datagram cannot be
 * sent again. ⇄ Rust `GossipReplayGuard`.
 */
export class GossipReplayGuard {
  private readonly senders = new Map<string, { high: number; seen: Set<number> }>();

  constructor(private readonly window = GOSSIP_REPLAY_WINDOW, private readonly maxSenders = GOSSIP_SENDERS_MAX) {}

  /** Whether `seq` from `from` is new; it is remembered when it is. */
  accept(from: string, seq: number): boolean {
    let sender = this.senders.get(from);
    if (sender) {
      // Most recently heard last: the first is forgotten first.
      this.senders.delete(from);
      this.senders.set(from, sender);
    } else {
      sender = { high: seq, seen: new Set() };
      this.senders.set(from, sender);
      if (this.senders.size > this.maxSenders) this.senders.delete(this.senders.keys().next().value as string);
      sender.seen.add(seq);
      return true;
    }
    if (seq > sender.high) {
      sender.high = seq;
      sender.seen.add(seq);
      for (const old of sender.seen) if (old <= seq - this.window) sender.seen.delete(old);
      return true;
    }
    if (seq <= sender.high - this.window || sender.seen.has(seq)) return false;
    sender.seen.add(seq);
    return true;
  }

  get size(): number {
    return this.senders.size;
  }
}

/**
 * Every check a datagram passes before it is read, in order: the network it
 * came from (`cidrs`), its size, its signature, its timestamp, its sequence
 * number. ⇄ Rust `GossipInbox`.
 */
export class GossipInbox {
  private readonly guard: GossipReplayGuard;

  constructor(private readonly secret: string, private readonly cidrs: readonly string[], guard?: GossipReplayGuard) {
    this.guard = guard ?? new GossipReplayGuard();
  }

  accept(datagram: Uint8Array, fromIp: string, now: number): { body: GossipBody } | { reject: GossipReject } {
    if (this.cidrs.length === 0 || !matchesAny(fromIp, this.cidrs)) return { reject: 'network' };
    const decoded = decodeGossip(this.secret, datagram, now);
    if ('reject' in decoded) return decoded;
    if (!this.guard.accept(decoded.body.f, decoded.body.s)) return { reject: 'replay' };
    return decoded;
  }
}

// ── Membership ───────────────────────────────────────────────────────────

const RANK: Record<MemberState, number> = { alive: 0, suspect: 1, dead: 2, left: 2 };

/**
 * Whether what `incoming` says of a member replaces what `current` says: a
 * higher incarnation always; at the same incarnation a worse state (alive <
 * suspect < dead, left); alive over alive with a newer interest version.
 * ⇄ Rust `gossip_overrides`.
 */
export function gossipOverrides(incoming: MemberRecord, current: MemberRecord): boolean {
  if (incoming.n !== current.n) return incoming.n > current.n;
  if (RANK[incoming.st] !== RANK[current.st]) return RANK[incoming.st] > RANK[current.st];
  return incoming.st === 'alive' && current.st === 'alive' && incoming.v > current.v;
}

/** The deterministic random source of the state machine (xorshift32). ⇄ Rust `GossipRandom`. */
export class GossipRandom {
  private x: number;

  constructor(seed: number) {
    this.x = seed >>> 0 || 0x9e3779b9;
  }

  /** The next 32-bit value. */
  next(): number {
    let x = this.x;
    x = (x ^ (x << 13)) >>> 0;
    x = (x ^ (x >>> 17)) >>> 0;
    x = (x ^ (x << 5)) >>> 0;
    this.x = x;
    return x;
  }

  /** A whole number below `n` (n ≥ 1). */
  below(n: number): number {
    return this.next() % n;
  }
}

/** A datagram to send: the body, where to, and the size to pad it to (0: none). ⇄ Rust `GossipOut`. */
export interface GossipOut {
  to: string;
  body: GossipBody;
  pad: number;
}

/** What changed, for the runtime (logs, metrics, the cluster registry). ⇄ Rust `GossipEvent`. */
export type GossipEvent =
  /** A member's state changed: `from` null is a member learned, `to` null one forgotten. */
  | { kind: 'state'; tag: string; from: MemberState | null; to: MemberState | null }
  /** This instance refuted what another said of it, with a new incarnation. */
  | { kind: 'refuted'; incarnation: number };

export interface GossipMachineOptions {
  tag: string;
  base?: string;
  intervalMs: number;
  /** The random source's seed. */
  seed: number;
  /** The first sequence number. */
  seq: number;
  /** When it starts: the first period begins now. */
  now: number;
}

interface Member {
  rec: MemberRecord;
  /** When its state last changed. */
  since: number;
}

interface Update {
  id: number;
  rec: MemberRecord;
  sent: number;
}

interface Probe {
  id: number;
  target: string;
  indirectAt: number;
  acked: boolean;
  indirect: boolean;
}

interface Relay {
  requester: string;
  probe: number;
  budget: number;
  expires: number;
}

function live(st: MemberState): boolean {
  return st === 'alive' || st === 'suspect';
}

function copy(record: MemberRecord): MemberRecord {
  return recordJson(record) as unknown as MemberRecord;
}

/**
 * SWIM, as a state machine: one member probed per period in a shuffled
 * round-robin; no `ack` by half the period, `ping-req` through
 * `GOSSIP_INDIRECT_PROBES` others; none by the end of it, suspect; not
 * refuted within `gossipSuspicionMs`, dead. Membership changes ride on every
 * datagram, each `gossipRetransmits` times. Joining is a `sync` with a seed.
 * No answer is larger than what it answers.
 *
 * The clock (`now`) and the random source (`seed`) are injected: the same
 * inputs give the same datagrams and states in both runtimes.
 * ⇄ Rust `GossipMachine`.
 */
export class GossipMachine {
  readonly tag: string;
  private readonly intervalMs: number;
  private readonly random: GossipRandom;
  private me: MemberRecord;
  private seq: number;
  private readonly members = new Map<string, Member>();
  private order: string[] = [];
  private orderAt = 0;
  private queue: Update[] = [];
  private nextUpdate = 1;
  private probe: Probe | undefined;
  private probeIds = 0;
  private nextProbeAt: number;
  private period = 0;
  private readonly relays = new Map<number, Relay>();
  private readonly syncing = new Map<string, number>();
  private seeds: string[] = [];
  private events: GossipEvent[] = [];

  constructor(options: GossipMachineOptions) {
    this.tag = options.tag;
    this.intervalMs = options.intervalMs;
    this.random = new GossipRandom(options.seed);
    this.seq = options.seq;
    this.nextProbeAt = options.now;
    this.me = { i: options.tag, n: 0, st: 'alive', v: 0 };
    if (options.base !== undefined) this.me.b = options.base;
  }

  /** This instance's own record. */
  self(): MemberRecord {
    return copy(this.me);
  }

  /** Every member known but this one, by tag. */
  list(): MemberRecord[] {
    return [...this.members.keys()].sort(byBytes).map((tag) => copy(this.members.get(tag)!.rec));
  }

  /** Live members (alive or suspect), this one included. */
  live(): number {
    let n = 1;
    for (const m of this.members.values()) if (live(m.rec.st)) n += 1;
    return n;
  }

  /** The addresses to join through (`host:port` resolved to `ip:port`). */
  setSeeds(addrs: readonly string[]): void {
    this.seeds = [...new Set(addrs)].sort(byBytes);
  }

  /** This instance's interest digest (the peer transport's); a change is gossiped. */
  setDigest(version: number, hash: string | undefined): void {
    if (this.me.v === version && this.me.h === hash) return;
    this.me.v = version;
    if (hash === undefined) delete this.me.h;
    else this.me.h = hash;
    if (this.me.st === 'alive') this.enqueue(this.wireSelf());
  }

  /** What changed since the last call. */
  takeEvents(): GossipEvent[] {
    const events = this.events;
    this.events = [];
    return events;
  }

  /** When `poll` next has something to do. */
  nextWake(now: number): number {
    let wake = this.nextProbeAt;
    if (this.probe && !this.probe.acked && !this.probe.indirect) wake = Math.min(wake, this.probe.indirectAt);
    const suspicion = gossipSuspicionMs(this.live(), this.intervalMs);
    const keep = GOSSIP_DEAD_KEEP_PERIODS * this.intervalMs;
    for (const m of this.members.values()) {
      if (m.rec.st === 'suspect') wake = Math.min(wake, m.since + suspicion);
      else if (m.rec.st === 'dead' || m.rec.st === 'left') wake = Math.min(wake, m.since + keep);
    }
    return Math.max(now, wake);
  }

  // ── Time passing ───────────────────────────────────────────────────────

  /** Whatever is due at `now`: indirect probes, a new period, suspicions timing out, the dead forgotten. */
  poll(now: number): GossipOut[] {
    const out: GossipOut[] = [];
    for (const [id, relay] of this.relays) if (now >= relay.expires) this.relays.delete(id);
    for (const [addr, until] of this.syncing) if (now >= until) this.syncing.delete(addr);

    const probe = this.probe;
    if (probe && !probe.acked && !probe.indirect && now >= probe.indirectAt) {
      probe.indirect = true;
      const helpers = this.pick(this.reachable((m) => m.rec.st === 'alive' && m.rec.i !== probe.target), GOSSIP_INDIRECT_PROBES);
      for (const helper of helpers) this.send(out, now, 'ping-req', { p: probe.id, x: probe.target }, helper.rec.a!, GOSSIP_MAX_BYTES, GOSSIP_MAX_BYTES);
    }

    if (now >= this.nextProbeAt) {
      if (this.probe && !this.probe.acked) this.suspect(this.probe.target, now);
      this.probe = undefined;
      this.period += 1;
      this.nextProbeAt = now + this.intervalMs;
      const target = this.nextTarget();
      if (target) {
        this.probeIds += 1;
        this.probe = { id: this.probeIds, target: target.rec.i, indirectAt: now + Math.floor(this.intervalMs / 2), acked: false, indirect: false };
        this.send(out, now, 'ping', { p: this.probeIds }, target.rec.a!, GOSSIP_MAX_BYTES, GOSSIP_MAX_BYTES);
      }
      const alone = this.live() === 1;
      if (alone && this.seeds.length > 0) {
        for (const seed of this.pick(this.seeds, GOSSIP_INDIRECT_PROBES)) this.sync(out, now, seed);
      } else if (this.period % GOSSIP_SYNC_EVERY === 0) {
        const others = this.reachable(() => true).map((m) => m.rec.a!);
        const from = this.seeds.length > 0 ? this.seeds : others;
        if (from.length > 0) this.sync(out, now, from[this.random.below(from.length)]);
      }
    }

    const suspicion = gossipSuspicionMs(this.live(), this.intervalMs);
    for (const tag of [...this.members.keys()].sort(byBytes)) {
      const m = this.members.get(tag)!;
      if (m.rec.st === 'suspect' && now >= m.since + suspicion) this.setState(m, 'dead', now);
    }
    const keep = GOSSIP_DEAD_KEEP_PERIODS * this.intervalMs;
    for (const tag of [...this.members.keys()].sort(byBytes)) {
      const m = this.members.get(tag)!;
      if ((m.rec.st === 'dead' || m.rec.st === 'left') && now >= m.since + keep) this.forget(tag);
    }
    return out;
  }

  /** Stopping in order: every live member is told, directly. */
  leave(now: number): GossipOut[] {
    const out: GossipOut[] = [];
    if (this.me.st === 'left') return out;
    this.me.n += 1;
    this.me.st = 'left';
    this.queue = [];
    for (const m of this.reachable(() => true)) this.send(out, now, 'leave', {}, m.rec.a!, GOSSIP_MAX_BYTES, 0);
    return out;
  }

  // ── Datagrams arriving ─────────────────────────────────────────────────

  /** A datagram from `from` (`ip:port`) of `bytes` bytes, already checked (`GossipInbox`). */
  receive(now: number, from: string, body: GossipBody, bytes: number): GossipOut[] {
    const out: GossipOut[] = [];
    if (body.f === this.tag || this.me.st === 'left') return out;
    if (body.me) this.apply({ ...copy(body.me), a: from }, now);
    for (const record of body.m ?? []) this.apply(copy(record), now);
    // Never more bytes back than arrived: gossip cannot amplify.
    const budget = Math.min(bytes, GOSSIP_MAX_BYTES);
    switch (body.k) {
      case 'ping':
        this.send(out, now, 'ack', { p: body.p }, from, budget, 0);
        break;
      case 'ack': {
        const probe = this.probe;
        if (probe && !probe.acked && body.p === probe.id) {
          probe.acked = true;
          break;
        }
        const relay = this.relays.get(body.p!);
        if (relay) {
          this.relays.delete(body.p!);
          this.send(out, now, 'ack', { p: relay.probe }, relay.requester, relay.budget, 0);
        }
        break;
      }
      case 'ping-req': {
        const target = this.members.get(body.x!);
        if (!target || !live(target.rec.st) || target.rec.a === undefined || target.rec.i === this.tag) break;
        this.probeIds += 1;
        this.relays.set(this.probeIds, { requester: from, probe: body.p!, budget, expires: now + this.intervalMs });
        this.send(out, now, 'ping', { p: this.probeIds }, target.rec.a, budget, budget);
        break;
      }
      case 'sync':
        this.page(out, now, from, body.c ?? '', budget);
        break;
      case 'members':
        if (!this.syncing.has(from)) break;
        if (body.c === undefined) {
          this.syncing.delete(from);
        } else {
          this.syncing.set(from, now + 2 * this.intervalMs);
          this.send(out, now, 'sync', { c: body.c }, from, GOSSIP_MAX_BYTES, GOSSIP_MAX_BYTES);
        }
        break;
      default:
        break;
    }
    return out;
  }

  // ── Membership ─────────────────────────────────────────────────────────

  /** What a datagram says of a member. */
  private apply(record: MemberRecord, now: number): void {
    if (record.i === this.tag) {
      // Only this instance speaks for itself: anything newer than what it
      // says (a suspicion, a death, an older life) is refuted.
      if (this.me.st !== 'left' && gossipOverrides(record, this.me)) {
        this.me.n = record.n + 1;
        this.events.push({ kind: 'refuted', incarnation: this.me.n });
        this.enqueue(this.wireSelf());
      }
      return;
    }
    const current = this.members.get(record.i);
    if (!current) {
      if (!live(record.st) || record.a === undefined) return;
      const member: Member = { rec: record, since: now };
      this.members.set(record.i, member);
      // Inserted at a random place in what is left of this round.
      const at = this.orderAt + this.random.below(this.order.length - this.orderAt + 1);
      this.order.splice(at, 0, record.i);
      this.events.push({ kind: 'state', tag: record.i, from: null, to: record.st });
      this.enqueue(record);
      return;
    }
    if (!gossipOverrides(record, current.rec)) return;
    const was = current.rec.st;
    const next: MemberRecord = { ...record };
    if (next.a === undefined && current.rec.a !== undefined) next.a = current.rec.a;
    current.rec = copy(next);
    if (was !== record.st) {
      current.since = now;
      this.events.push({ kind: 'state', tag: record.i, from: was, to: record.st });
    }
    this.enqueue(current.rec);
  }

  private setState(member: Member, st: MemberState, now: number): void {
    const was = member.rec.st;
    member.rec.st = st;
    member.since = now;
    this.events.push({ kind: 'state', tag: member.rec.i, from: was, to: st });
    this.enqueue(member.rec);
  }

  /** A probe went unanswered. */
  private suspect(tag: string, now: number): void {
    const m = this.members.get(tag);
    if (m && m.rec.st === 'alive') this.setState(m, 'suspect', now);
  }

  private forget(tag: string): void {
    const m = this.members.get(tag)!;
    this.members.delete(tag);
    const at = this.order.indexOf(tag);
    if (at >= 0) {
      this.order.splice(at, 1);
      if (at < this.orderAt) this.orderAt -= 1;
    }
    this.queue = this.queue.filter((u) => u.rec.i !== tag);
    this.events.push({ kind: 'state', tag, from: m.rec.st, to: null });
  }

  private enqueue(record: MemberRecord): void {
    this.queue = this.queue.filter((u) => u.rec.i !== record.i);
    this.queue.push({ id: this.nextUpdate++, rec: copy(record), sent: 0 });
  }

  private wireSelf(): MemberRecord {
    return copy(this.me);
  }

  /** Members with an address, by tag, for which `keep` holds (live ones only). */
  private reachable(keep: (m: Member) => boolean): Member[] {
    return [...this.members.keys()].sort(byBytes)
      .map((tag) => this.members.get(tag)!)
      .filter((m) => live(m.rec.st) && m.rec.a !== undefined && keep(m));
  }

  /** Up to `k` of `items`, at random (a partial shuffle of a copy). */
  private pick<T>(items: readonly T[], k: number): T[] {
    const copyOf = [...items];
    const n = Math.min(k, copyOf.length);
    for (let i = 0; i < n; i++) {
      const j = i + this.random.below(copyOf.length - i);
      [copyOf[i], copyOf[j]] = [copyOf[j], copyOf[i]];
    }
    return copyOf.slice(0, n);
  }

  /** The next member to probe: a shuffled round-robin over the live ones. */
  private nextTarget(): Member | undefined {
    for (let pass = 0; pass < 2; pass++) {
      while (this.orderAt < this.order.length) {
        const m = this.members.get(this.order[this.orderAt]);
        this.orderAt += 1;
        if (m && live(m.rec.st) && m.rec.a !== undefined) return m;
      }
      const tags = this.reachable(() => true).map((m) => m.rec.i);
      for (let i = tags.length - 1; i > 0; i--) {
        const j = this.random.below(i + 1);
        [tags[i], tags[j]] = [tags[j], tags[i]];
      }
      this.order = tags;
      this.orderAt = 0;
      if (tags.length === 0) return undefined;
    }
    return undefined;
  }

  // ── Datagrams leaving ──────────────────────────────────────────────────

  private sync(out: GossipOut[], now: number, addr: string): void {
    this.syncing.set(addr, now + 2 * this.intervalMs);
    this.send(out, now, 'sync', {}, addr, GOSSIP_MAX_BYTES, GOSSIP_MAX_BYTES);
  }

  /** The members after `cursor`, as many as fit in `budget`: `c` says where to ask again from. */
  private page(out: GossipOut[], now: number, to: string, cursor: string, budget: number): void {
    const body: GossipBody = { k: 'members', f: this.tag, s: this.seq, t: now, me: this.wireSelf() };
    if (gossipSize(body) > budget) delete body.me;
    if (gossipSize(body) > budget) return;
    const candidates = [...this.members.keys()].filter((tag) => byBytes(tag, cursor) > 0).sort(byBytes)
      .map((tag) => copy(this.members.get(tag)!.rec));
    const picks: MemberRecord[] = [];
    for (let i = 0; i < candidates.length; i++) {
      const tentative = [...picks, candidates[i]];
      const trial: GossipBody = { ...body, m: tentative };
      if (i + 1 < candidates.length) trial.c = candidates[i].i;
      if (gossipSize(trial) > budget) break;
      picks.push(candidates[i]);
    }
    if (picks.length > 0) {
      if (picks.length < candidates.length) body.c = picks[picks.length - 1].i;
      body.m = picks;
    }
    this.seq += 1;
    out.push({ to, body: orderBody(body), pad: 0 });
  }

  /**
   * One datagram of `kind` to `to`, at most `budget` bytes: the sender's own
   * record when it fits, then as many piggybacked changes as fit (the least
   * sent first). Padded to `pad` bytes when asked (so the answer has room).
   */
  private send(out: GossipOut[], now: number, kind: GossipKind, fields: { p?: number; x?: string; c?: string }, to: string, budget: number, pad: number): void {
    const body: GossipBody = { k: kind, f: this.tag, s: this.seq, t: now, ...fields, me: this.wireSelf() };
    if (gossipSize(body) > budget) delete body.me;
    if (gossipSize(body) > budget) return;
    const limit = gossipRetransmits(this.live());
    const order = [...this.queue].sort((a, b) => a.sent - b.sent || a.id - b.id);
    const picks: Update[] = [];
    for (const update of order) {
      if (picks.length >= GOSSIP_RECORDS_MAX) break;
      const trial: GossipBody = { ...body, m: [...picks.map((u) => u.rec), update.rec] };
      if (gossipSize(trial) <= budget) picks.push(update);
    }
    if (picks.length > 0) body.m = picks.map((u) => copy(u.rec));
    for (const update of picks) update.sent += 1;
    this.queue = this.queue.filter((u) => u.sent < limit);
    this.seq += 1;
    out.push({ to, body: orderBody(body), pad: pad > 0 ? Math.min(pad, budget) : 0 });
  }
}

/** A body with its keys in the wire order (what `JSON.stringify` and the fixture see). */
function orderBody(body: GossipBody): GossipBody {
  return JSON.parse(encodeGossipBody(body)) as GossipBody;
}
