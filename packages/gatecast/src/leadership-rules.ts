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
import { gatecastFrame } from './frames.js';

// ── The route option ─────────────────────────────────────────────────────

/** One topic glob's settings. ⇄ Rust `LeadershipRule`. */
export interface LeadershipTopicOption {
  /** Who may lead: `'writers'` (default), members whose `publish` was allowed when they subscribed; or `'all'`. */
  eligible?: 'writers' | 'all';
  /** How long a leader that disconnects keeps its place for a reconnect with the same principal. Default 0. */
  graceMs?: number;
  /**
   * The leader-held topic state (docs/LEADERSHIP.md): opaque bytes only the
   * leader sets, handed to joiners before the replay after them. On only when
   * given (`{}` or `true` for the defaults).
   */
  state?: { maxBytes?: number; keepMs?: number } | true;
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
  /** The topic state's settings; absent: the topic has no state. ⇄ Rust `StateRule`. */
  state?: { maxBytes: number; keepMs: number };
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
    const rule: LeadershipRule = { pattern, eligible, graceMs };
    if (settings.state === undefined || settings.state === null) return rule;
    const state = settings.state === true ? {} : settings.state;
    if (!isObject(state)) throw new Error(`${at}.state must be an object or true`);
    for (const key of Object.keys(state)) {
      if (key !== 'maxBytes' && key !== 'keepMs') throw new Error(`${at}.state: unknown field "${key}"`);
    }
    const maxBytes = state.maxBytes ?? DEFAULT_STATE_MAX_BYTES;
    if (typeof maxBytes !== 'number' || !Number.isInteger(maxBytes) || maxBytes <= 0) throw new Error(`${at}.state.maxBytes must be a whole number of bytes, more than 0`);
    const keepMs = state.keepMs ?? 0;
    if (!nonNegative(keepMs)) throw new Error(`${at}.state.keepMs must be a number of milliseconds, 0 or more`);
    rule.state = { maxBytes, keepMs };
    return rule;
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

/**
 * A topic's state as a store keeps it: the bytes (base64), the replay id they
 * cover, the term of the leader that set them, how long they are kept after
 * the last member leaves, and — once nobody is left — until when.
 */
export interface StoredState {
  data: string;
  covers: string;
  term: number;
  keepMs: number;
  until?: number;
}

/** One topic's membership: what Redis keeps in its four keys, and memory in one object. */
export interface Board {
  /** The last join number given. */
  seq: number;
  /** Bumped on every change of leader. */
  term: number;
  leader?: LeaderId;
  members: Member[];
  /** The leader-held state, when one was set (docs/LEADERSHIP.md). */
  state?: StoredState;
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
  settleState(board, now);
  return { changed, term: board.term, ...(board.leader ? { leader: { ...board.leader } } : {}) };
}

/**
 * The state after a step: with members, it stays (and any countdown stops);
 * with none, it is dropped, or kept for its `keepMs` from the moment the last
 * one left. A countdown that ran out drops it.
 */
function settleState(board: Board, now: number): void {
  const state = board.state;
  if (!state) return;
  if (state.until !== undefined && state.until <= now) {
    delete board.state;
    return;
  }
  if (board.members.length > 0) {
    delete state.until;
  } else if (state.keepMs <= 0) {
    delete board.state;
  } else if (state.until === undefined) {
    state.until = now + state.keepMs;
  }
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

// ── The topic state ──────────────────────────────────────────────────────

/** A topic's state as served: the bytes (base64), the replay id they cover, the setter's term. ⇄ Rust `TopicState`. */
export interface TopicState {
  data: string;
  covers: string;
  term: number;
}

/** What setting the state answers. ⇄ Rust `StateAnswer`, Lua `state`. */
export type StateAnswer =
  | { ok: true; term: number }
  | { ok: false; term: number; leader?: LeaderId };

/**
 * The leader sets the topic's state: only the current leader, naming its
 * current term (fencing: a leader that has just lost its place cannot
 * overwrite its successor's state). ⇄ Rust `Board::set_state`, Lua `state`.
 */
export function boardSetState(
  board: Board, connectionId: string, term: number, covers: string, data: string, keepMs: number, now: number,
): StateAnswer {
  settleState(board, now);
  if (board.leader?.connectionId !== connectionId || board.term !== term) {
    return { ok: false, term: board.term, ...(board.leader ? { leader: { ...board.leader } } : {}) };
  }
  board.state = { data, covers, term, keepMs };
  settleState(board, now);
  return { ok: true, term };
}

/** The topic's state, or null: none set, dropped, or its keep ran out. ⇄ Rust `Board::get_state`, Lua `getstate`. */
export function boardGetState(board: Board, now: number): TopicState | null {
  settleState(board, now);
  const state = board.state;
  return state ? { data: state.data, covers: state.covers, term: state.term } : null;
}

/**
 * A topic's four Redis keys (members, details, leader state, topic state),
 * under the app's key base, sharing the `{<topic>}` hash tag. ⇄ Rust `redis_keys`.
 */
export function leadershipKeys(keyBase: string, topic: string): [string, string, string, string] {
  const base = `${keyBase}:lead:{${topic}}`;
  return [`${base}:m`, `${base}:d`, `${base}:s`, `${base}:t`];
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

/** `state` as a client is told: `{ dataBase64, covers, term }`, or null. ⇄ Rust `wire_state`. */
export function wireState(state: TopicState | null): { dataBase64: string; covers: string; term: number } | null {
  return state ? { dataBase64: state.data, covers: state.covers, term: state.term } : null;
}

/** The frame telling a subscriber its topic's leader (`leader` from `wireLeader`). ⇄ Rust `leader_frame`. */
export function leaderFrame(topic: string, leader: WireLeader | null): string {
  return gatecastFrame({ topic, action: 'leader', leader });
}

/** The frame carrying a topic's state (or `null`: none available). ⇄ Rust `state_frame`. */
export function stateFrame(topic: string, state: TopicState | null): string {
  return gatecastFrame({ topic, action: 'state', state: wireState(state) });
}

/** The frame asking a leader to set its topic's state now. ⇄ Rust `state_wanted_frame`. */
export function stateWantedFrame(topic: string): string {
  return gatecastFrame({ topic, action: 'stateWanted', stateWanted: true });
}

/** A replay read: the frames after an id, or a gap. */
export type ReplayRead = { frames: string[] } | { gap: true };

/** What a joiner of a topic with state is sent before its reply, and what the reply's `data` says. */
export interface StateJoin {
  frames: string[];
  resumed?: { replayed: number; gap?: true };
}

/**
 * A joiner that gets the state (no `since`, or a resume that was a gap):
 * the state, then the replay after `covers` — or, when `covers` is no longer
 * in replay, a gap (the reply's `data.gap`). With no state: `state: null`,
 * and the reply says what the resume said (a gap when there was one).
 * ⇄ Rust `join_with_state`.
 */
export function joinWithState(topic: string, state: TopicState | null, resumeGiven: boolean, afterCovers: ReplayRead | undefined): StateJoin {
  if (!state) return resumeGiven ? { frames: [stateFrame(topic, null)], resumed: { replayed: 0, gap: true } } : { frames: [stateFrame(topic, null)] };
  if (afterCovers && 'frames' in afterCovers) {
    return { frames: [stateFrame(topic, state), ...afterCovers.frames], resumed: { replayed: afterCovers.frames.length } };
  }
  return { frames: [stateFrame(topic, state)], resumed: { replayed: 0, gap: true } };
}

/**
 * Whether a subscriber of a led topic waits for the next state the leader
 * sets (and the leader is asked, `stateWanted`). Only on a topic with state
 * (`stateConfigured`); there, when it was sent `state: null`, or when its
 * reply says `gap: true` — `covers` trimmed from replay, more live messages
 * held than the hold keeps, or an exact resume whose hold overflowed —
 * since what it has is incomplete. `state` is what it was sent: `undefined`
 * when no state frame was sent (an exact resume). ⇄ Rust `join_waits`.
 */
export function joinWaits(stateConfigured: boolean, state: TopicState | null | undefined, replyGap: boolean): boolean {
  if (!stateConfigured) return false;
  return state === null || replyGap;
}

// ── Transport-only member lists ──────────────────────────────────────────

/** A member as `members` cluster messages carry it. */
export interface WireMember { c: string; p?: string; e: boolean; j: number; h?: number }

/**
 * The most bytes one `members` cluster message takes, serialized: well under
 * the smallest transport cap (Postgres NOTIFY, 8000 bytes), with room for the
 * transport's own envelope. ⇄ Rust `MEMBERS_MESSAGE_MAX_BYTES`.
 */
export const MEMBERS_MESSAGE_MAX_BYTES = 6000;

/**
 * The most live messages held for one joiner while its state and replay are
 * prepared, when replay does not record the topic (otherwise replay's own
 * `maxMessages` for it). ⇄ Rust `DEFAULT_HOLD_MAX`.
 */
export const DEFAULT_HOLD_MAX = 1000;

/**
 * Which held live messages a joiner is sent once its state and replay are:
 * by position in the queue, in order. `queued` holds each message's replay id
 * (`null` when replay did not record it); `covered` the ids already sent or
 * included (the replay frames sent, the state's `covers` or the resume's
 * `since`). Everything up to the last covered one in the queue was recorded
 * before the replay was read, so it is in the state or the replay: dropped,
 * as is any later covered one. ⇄ Rust `held_to_release`.
 */
export function heldToRelease(queued: readonly (string | null)[], covered: readonly string[]): number[] {
  const seen = new Set(covered);
  let last = -1;
  queued.forEach((id, i) => { if (id !== null && seen.has(id)) last = i; });
  const out: number[] = [];
  queued.forEach((id, i) => { if (i > last && (id === null || !seen.has(id))) out.push(i); });
  return out;
}

/** The replay ids in `frames` (recorded messages, as sent). */
export function frameIds(frames: readonly string[]): string[] {
  const ids: string[] = [];
  for (const frame of frames) {
    try {
      const id = (JSON.parse(frame) as { id?: unknown }).id;
      if (typeof id === 'string') ids.push(id);
    } catch { /* not JSON: no id */ }
  }
  return ids;
}

/** Room kept for `round`, `part` and `parts` in a message that is one of several. */
const PART_FIELDS_BYTES = 64;

const utf8 = (text: string): number => Buffer.byteLength(text, 'utf8');

/**
 * An instance's members of `topics` as `members` cluster messages, each at
 * most `maxBytes` serialized (a single member larger than that goes alone).
 * One message is the step-2 shape; several carry `round`, `part` and `parts`,
 * and the others apply them only once they have every part. A topic's members
 * may span parts. ⇄ Rust `members_messages`.
 */
export function membersMessages(
  from: string,
  full: boolean,
  topics: ReadonlyArray<[string, { members: WireMember[]; term: number }]>,
  round: number,
  maxBytes: number = MEMBERS_MESSAGE_MAX_BYTES,
): Record<string, unknown>[] {
  const budget = maxBytes - utf8(JSON.stringify({ op: 'members', from, full, topics: {} })) - PART_FIELDS_BYTES;
  const parts: Record<string, { members: WireMember[]; term: number }>[] = [];
  let current: Record<string, { members: WireMember[]; term: number }> = {};
  let entries = 0;
  let size = 0;
  const flush = () => {
    parts.push(current);
    current = {};
    entries = 0;
    size = 0;
  };
  for (const [topic, { members, term }] of topics) {
    const overhead = utf8(JSON.stringify(topic)) + utf8(`:{"members":[],"term":${term}}`);
    let open = false;
    const openEntry = (extra: number): void => {
      const need = (entries > 0 ? 1 : 0) + overhead + extra;
      if (size + need > budget && entries > 0) flush();
      size += (entries > 0 ? 1 : 0) + overhead;
      current[topic] = { members: [], term };
      entries += 1;
      open = true;
    };
    if (members.length === 0) openEntry(0);
    for (const member of members) {
      const bytes = utf8(JSON.stringify(member));
      if (open) {
        const entry = current[topic];
        const need = (entry.members.length > 0 ? 1 : 0) + bytes;
        if (size + need > budget) {
          flush();
          open = false;
        }
      }
      if (!open) openEntry(bytes);
      const entry = current[topic];
      size += (entry.members.length > 0 ? 1 : 0) + bytes;
      entry.members.push(member);
    }
  }
  if (entries > 0 || parts.length === 0) flush();
  if (parts.length === 1) return [{ op: 'members', from, full, topics: parts[0] }];
  return parts.map((part, n) => ({ op: 'members', from, full, round, part: n, parts: parts.length, topics: part }));
}

/**
 * The parts of one round put back together, in part order: a topic's members
 * concatenated, its term the highest. ⇄ Rust `merge_member_parts`.
 */
export function mergeMemberParts(parts: ReadonlyArray<Record<string, unknown>>): Record<string, { members: unknown[]; term: number }> {
  const merged: Record<string, { members: unknown[]; term: number }> = {};
  for (const topics of parts) {
    for (const [topic, value] of Object.entries(topics)) {
      const entry = value as { members?: unknown; term?: unknown };
      if (!entry || !Array.isArray(entry.members)) continue;
      const term = typeof entry.term === 'number' ? entry.term : 0;
      const into = merged[topic];
      if (into) {
        into.members.push(...entry.members);
        into.term = Math.max(into.term, term);
      } else {
        merged[topic] = { members: [...entry.members], term };
      }
    }
  }
  return merged;
}

// ── Moving the state between instances (transport only) ───────────────────

/**
 * How long joiners wait for another instance's copy of the state; an answer
 * after this is discarded. ⇄ Rust `TRANSFER_WAIT_MS`.
 */
export const TRANSFER_WAIT_MS = 2000;

/** The header a transfer answer names its request in. */
export const TRANSFER_REQUEST_HEADER = 'gatecast-request';

/**
 * Whether an instance without a copy asks the others for one: only when one
 * could hold it — another member of the topic anywhere (the leader's instance
 * keeps its copy while there are members), or a `keepMs` (kept after the last
 * left). ⇄ Rust `transfer_wanted`.
 */
export function transferWanted(otherMembers: number, keepMs: number): boolean {
  return otherMembers > 0 || keepMs > 0;
}

/**
 * May a holder answer to `replyUrl`, sent by an instance registered at `base`?
 * Only under that base — never an address a message alone names. ⇄ Rust
 * `reply_url_allowed`.
 */
export function replyUrlAllowed(replyUrl: string, base: string | undefined): boolean {
  if (base === undefined || base === '') return false;
  return replyUrl.startsWith(`${base.replace(/\/+$/, '')}/`);
}

/**
 * An instance's `state.request`s: one per topic at a time (concurrent joiners
 * share it), each id answered once, and only while its joiners still wait
 * (`TRANSFER_WAIT_MS`). ⇄ Rust `TransferBook`.
 */
export class TransferBook {
  private readonly byTopic = new Map<string, string>();
  private readonly byId = new Map<string, { topic: string; sent: number }>();

  /**
   * The request to wait on for `topic`: the pending one (shared), or a new one
   * as `id`. `fresh`: never the pending one — the state changed since it was
   * sent (its own waiters keep it).
   */
  request(topic: string, id: string, now: number, fresh = false): { id: string; shared: boolean } {
    this.expire(now);
    const pending = this.byTopic.get(topic);
    if (pending !== undefined && !fresh) return { id: pending, shared: true };
    this.byTopic.set(topic, id);
    this.byId.set(id, { topic, sent: now });
    return { id, shared: false };
  }

  /** An answer naming `id`: its topic when accepted — known, not yet answered, in time. Used either way. */
  answer(id: string, now: number): string | undefined {
    const pending = this.forget(id);
    return pending && now - pending.sent < TRANSFER_WAIT_MS ? pending.topic : undefined;
  }

  /** The topic a pending `id` asks for, without using it (to size what is read). */
  topicOf(id: string, now: number): string | undefined {
    const pending = this.byId.get(id);
    return pending && now - pending.sent < TRANSFER_WAIT_MS ? pending.topic : undefined;
  }

  /** The wait for `id` is over: whether it was still pending (its joiners get none). */
  timeout(id: string): boolean {
    return this.forget(id) !== undefined;
  }

  /** Forget the requests no longer waited on; their ids. */
  expire(now: number): string[] {
    const gone: string[] = [];
    for (const [id, pending] of this.byId) if (now - pending.sent >= TRANSFER_WAIT_MS) gone.push(id);
    gone.sort();
    for (const id of gone) this.forget(id);
    return gone;
  }

  /** How many requests are pending. */
  get size(): number {
    return this.byId.size;
  }

  private forget(id: string): { topic: string; sent: number } | undefined {
    const pending = this.byId.get(id);
    if (!pending) return undefined;
    this.byId.delete(id);
    if (this.byTopic.get(pending.topic) === id) this.byTopic.delete(pending.topic);
    return pending;
  }
}
