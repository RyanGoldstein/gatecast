/**
 * Topic leadership's pure rules (docs/LEADERSHIP.md): the route option, who
 * leads a topic, the grace rule, and the membership state machine every store
 * runs — in memory here, in Redis as `leadership.lua` (the same steps, the same
 * answers).
 *
 * Nothing here does I/O; `leadership.ts` runs it. Held to
 * `test/fixtures/leadership.json`, which the Rust twin
 * (`gatecast_core::leadership`) and the Lua script's live tests read too.
 */
import { topicMatch } from './topics.js';

// ── The route option ─────────────────────────────────────────────────────

/** One topic glob's settings. ⇄ Rust `LeadershipRule`. */
export interface LeadershipTopicOption {
  /** Who may lead: `'writers'` (default), members whose `publish` was allowed when they subscribed; or `'all'`. */
  eligible?: 'writers' | 'all';
  /** How long a leader that disconnects keeps its place for a reconnect with the same principal. Default 0. */
  graceMs?: number;
  /** The leader-held topic state (a later step): parsed and checked now, not yet used. */
  state?: { maxBytes?: number; keepMs?: number };
}

/** A route's `leadership`: settings per topic glob, first match wins. */
export interface LeadershipOption {
  topics: Record<string, LeadershipTopicOption | true>;
}

/** The state's largest size when not given: 1 MiB. ⇄ Rust `DEFAULT_STATE_MAX_BYTES`. */
export const DEFAULT_STATE_MAX_BYTES = 1_048_576;

/** One rule: a topic glob and how its topics are led. */
export interface LeadershipRule {
  pattern: string;
  eligible: 'writers' | 'all';
  graceMs: number;
  state: { maxBytes: number; keepMs: number };
}

const isObject = (v: unknown): v is Record<string, unknown> => v !== null && typeof v === 'object' && !Array.isArray(v);
const nonNegative = (v: unknown): v is number => typeof v === 'number' && Number.isFinite(v) && v >= 0;

/**
 * A route's `leadership` as rules, in order; absent is none. A malformed
 * option throws, naming the field. ⇄ Rust `leadership_rules`.
 */
export function leadershipRules(option: unknown): LeadershipRule[] {
  if (option === undefined) return [];
  if (!isObject(option)) throw new Error('leadership must be an object: { topics: { "<glob>": { … } } }');
  for (const key of Object.keys(option)) if (key !== 'topics') throw new Error(`leadership: unknown field "${key}"`);
  if (!isObject(option.topics)) throw new Error('leadership.topics must be an object of topic globs');
  return Object.entries(option.topics).map(([pattern, value]) => {
    const at = `leadership.topics[${JSON.stringify(pattern)}]`;
    if (pattern === '') throw new Error(`${at}: a topic glob cannot be empty`);
    const settings: Record<string, unknown> = value === true ? {} : isObject(value) ? value : (() => { throw new Error(`${at} must be an object or true`); })();
    for (const key of Object.keys(settings)) {
      if (key !== 'eligible' && key !== 'graceMs' && key !== 'state') throw new Error(`${at}: unknown field "${key}"`);
    }
    const eligible = settings.eligible ?? 'writers';
    if (eligible !== 'writers' && eligible !== 'all') throw new Error(`${at}.eligible must be "writers" or "all"`);
    const graceMs = settings.graceMs ?? 0;
    if (!nonNegative(graceMs)) throw new Error(`${at}.graceMs must be a number of milliseconds, 0 or more`);
    const state = settings.state ?? {};
    if (!isObject(state)) throw new Error(`${at}.state must be an object`);
    for (const key of Object.keys(state)) {
      if (key !== 'maxBytes' && key !== 'keepMs') throw new Error(`${at}.state: unknown field "${key}"`);
    }
    const maxBytes = state.maxBytes ?? DEFAULT_STATE_MAX_BYTES;
    if (typeof maxBytes !== 'number' || !Number.isInteger(maxBytes) || maxBytes <= 0) throw new Error(`${at}.state.maxBytes must be a whole number of bytes, more than 0`);
    const keepMs = state.keepMs ?? 0;
    if (!nonNegative(keepMs)) throw new Error(`${at}.state.keepMs must be a number of milliseconds, 0 or more`);
    return { pattern, eligible, graceMs, state: { maxBytes, keepMs } };
  });
}

/**
 * The rule `topic` is led under (first match wins), or undefined. A pattern
 * subscription (`doc.*`) is never led: leadership is per exact topic.
 * ⇄ Rust `rule_for`.
 */
export function ruleFor(rules: readonly LeadershipRule[], topic: string): LeadershipRule | undefined {
  if (topic.includes('*')) return undefined;
  return rules.find((rule) => topicMatch(rule.pattern, topic));
}

/** Whether any route asks for leadership. */
export function routesUseLeadership(routes: readonly object[]): boolean {
  return routes.some((route) => (route as { leadership?: unknown }).leadership !== undefined);
}

// ── Who leads ────────────────────────────────────────────────────────────

/** A member of a topic. ⇄ Rust `Member`. */
export interface Member {
  connectionId: string;
  /** Its principal's id, when it has one. */
  principal?: string;
  /** May it lead (`eligible`, decided when it subscribed). */
  eligible: boolean;
  /** The instance holding its connection (its cluster tag). */
  instance: string;
  /** Its place: the topic's join number (memory, Redis) or its subscribe time (transport only). */
  join: number;
  /** Disconnected, keeping its place until then (grace). */
  heldUntil?: number;
}

/** The order of members: join, then instance, then connection id. ⇄ Rust `compare_members`. */
export function compareMembers(a: Member, b: Member): number {
  if (a.join !== b.join) return a.join < b.join ? -1 : 1;
  if (a.instance !== b.instance) return a.instance < b.instance ? -1 : 1;
  if (a.connectionId !== b.connectionId) return a.connectionId < b.connectionId ? -1 : 1;
  return 0;
}

/** A held member whose grace has run out no longer counts. */
export function memberLive(member: Member, now: number): boolean {
  return member.heldUntil === undefined || member.heldUntil > now;
}

/** The leader: the eligible, live member with the first place, or undefined. ⇄ Rust `pick_leader`. */
export function pickLeader(members: readonly Member[], now: number): Member | undefined {
  let best: Member | undefined;
  for (const member of members) {
    if (!member.eligible || !memberLive(member, now)) continue;
    if (!best || compareMembers(member, best) < 0) best = member;
  }
  return best;
}

/**
 * When a disconnecting member keeps its place until: only the leader, only
 * with a principal to reclaim it by, only with `graceMs`. ⇄ Rust `grace_hold`.
 */
export function graceHold(isLeader: boolean, principal: string | undefined, graceMs: number, now: number): number | undefined {
  return isLeader && principal !== undefined && graceMs > 0 ? now + graceMs : undefined;
}

// ── The state machine ────────────────────────────────────────────────────

/** Who leads, as stores and the wire name it: the connection and its principal. */
export interface LeaderId {
  connectionId: string;
  principal?: string;
}

/** One topic's membership: what Redis keeps in its three keys, and memory in one object. */
export interface Board {
  /** The last join number given. */
  seq: number;
  /** Bumped on every change of leader. */
  term: number;
  leader?: LeaderId;
  members: Member[];
}

/** What a step answers: did the leader change, the term, and who leads. ⇄ Lua's JSON reply. */
export interface Outcome {
  changed: boolean;
  term: number;
  leader?: LeaderId;
}

export function emptyBoard(): Board {
  return { seq: 0, term: 0, members: [] };
}

function settle(board: Board, now: number): Outcome {
  const next = pickLeader(board.members, now);
  const changed = next?.connectionId !== board.leader?.connectionId;
  if (changed) {
    board.term += 1;
    board.leader = next ? leaderIdOf(next) : undefined;
  }
  return { changed, term: board.term, ...(board.leader ? { leader: { ...board.leader } } : {}) };
}

function leaderIdOf(member: Member): LeaderId {
  return member.principal !== undefined ? { connectionId: member.connectionId, principal: member.principal } : { connectionId: member.connectionId };
}

/**
 * A connection joins (or re-subscribes, updating its eligibility). With a
 * principal, it first reclaims a held place of that principal's. Otherwise
 * it takes `join` when given (transport only: its subscribe time), else the
 * next number. ⇄ Rust `Board::join`, Lua `join`.
 */
export function boardJoin(board: Board, joiner: Omit<Member, 'join' | 'heldUntil'>, now: number, join?: number): Outcome {
  const existing = board.members.find((m) => m.connectionId === joiner.connectionId);
  if (existing) {
    existing.eligible = joiner.eligible;
    existing.instance = joiner.instance;
    if (joiner.principal !== undefined) existing.principal = joiner.principal; else delete existing.principal;
    delete existing.heldUntil;
    return settle(board, now);
  }
  let place: number | undefined;
  if (joiner.principal !== undefined) {
    const held = board.members
      .filter((m) => m.heldUntil !== undefined && m.heldUntil > now && m.principal === joiner.principal)
      .sort(compareMembers)[0];
    if (held) {
      place = held.join;
      board.members.splice(board.members.indexOf(held), 1);
    }
  }
  if (place === undefined) {
    if (join !== undefined) place = join;
    else place = board.seq += 1;
  }
  const member: Member = { connectionId: joiner.connectionId, eligible: joiner.eligible, instance: joiner.instance, join: place };
  if (joiner.principal !== undefined) member.principal = joiner.principal;
  board.members.push(member);
  return settle(board, now);
}

/**
 * A connection leaves. With `holdUntil` (see `graceHold`) and while it leads,
 * it keeps its place until then; otherwise it is gone. ⇄ Rust `Board::leave`, Lua `leave`.
 */
export function boardLeave(board: Board, connectionId: string, holdUntil: number | undefined, now: number): Outcome {
  const at = board.members.findIndex((m) => m.connectionId === connectionId);
  if (at >= 0) {
    const member = board.members[at];
    if (holdUntil !== undefined && holdUntil > now && board.leader?.connectionId === connectionId && member.principal !== undefined) {
      member.heldUntil = holdUntil;
    } else {
      board.members.splice(at, 1);
    }
  }
  return settle(board, now);
}

/**
 * Drop the members of instances that are gone (their lease expired), and held
 * places whose grace ran out. ⇄ Rust `Board::reap`, Lua `reap`.
 */
export function boardReap(board: Board, deadInstances: readonly string[], now: number): Outcome {
  board.members = board.members.filter((m) => !deadInstances.includes(m.instance) && memberLive(m, now));
  return settle(board, now);
}

/** Who leads, as last settled; changes nothing. ⇄ Rust `Board::read`, Lua `read`. */
export function boardRead(board: Board): Outcome {
  return { changed: false, term: board.term, ...(board.leader ? { leader: { ...board.leader } } : {}) };
}

/**
 * A topic's three Redis keys (members, details, state), under the app's key
 * base, sharing the `{<topic>}` hash tag. ⇄ Rust `redis_keys`.
 */
export function leadershipKeys(keyBase: string, topic: string): [string, string, string] {
  const base = `${keyBase}:lead:{${topic}}`;
  return [`${base}:m`, `${base}:d`, `${base}:s`];
}

/** How long a topic's keys live untouched: refreshed by every step, and by the sweep while it has members. */
export const LEADERSHIP_KEY_TTL_MS = 600_000;

// ── The wire ─────────────────────────────────────────────────────────────

/** A leader as a client is told: `{ connectionId, principal?, term, you }`. ⇄ Rust `leader_frame`. */
export interface WireLeader {
  connectionId: string;
  principal?: string;
  term: number;
  you: boolean;
}

/** `leader` for one recipient, or null. */
export function wireLeader(leader: LeaderId | undefined, term: number, recipient: string): WireLeader | null {
  if (!leader) return null;
  return {
    connectionId: leader.connectionId,
    ...(leader.principal !== undefined ? { principal: leader.principal } : {}),
    term,
    you: leader.connectionId === recipient,
  };
}
