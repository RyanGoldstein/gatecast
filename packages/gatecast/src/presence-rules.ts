/**
 * Presence's pure rules (docs/PRESENCE.md): the route option, what a member's
 * data may be, and what changed between two member lists — the frames a
 * client receives. Nothing here does I/O; `presence.ts` runs it. Held to
 * `test/fixtures/presence.json`, which the Rust twin (`gatecast_core::presence`)
 * reads too.
 */
import { topicMatch } from './topics.js';
import { gatecastFrame } from './frames.js';

/** One topic glob's settings. */
export interface PresenceTopicOption {
  /** The largest `data` a member may set, in bytes of JSON. Default 1024. */
  maxDataBytes?: number;
  /** Who may set data: `'writers'` (default), members whose `publish` is allowed; or `'all'`. */
  data?: 'writers' | 'all';
}

/** A route's `presence`: settings per topic glob, first match wins; `true` is every topic with the defaults. */
export type PresenceOption = true | { topics: Record<string, PresenceTopicOption | true> };

/** A member's data, at most this many bytes of JSON unless the rule says otherwise. ⇄ Rust `DEFAULT_PRESENCE_MAX_DATA_BYTES`. */
export const DEFAULT_PRESENCE_MAX_DATA_BYTES = 1024;

/** The most a rule may allow: the cluster carries every member's data. ⇄ Rust `MAX_PRESENCE_DATA_BYTES`. */
export const MAX_PRESENCE_DATA_BYTES = 4096;

/** One rule. ⇄ Rust `PresenceRule`. */
export interface PresenceRule {
  pattern: string;
  maxDataBytes: number;
  data: 'writers' | 'all';
}

const isObject = (v: unknown): v is Record<string, unknown> => v !== null && typeof v === 'object' && !Array.isArray(v);

/**
 * A route's `presence` as rules, in order; absent (or `null`, `false`) is none. A
 * malformed option throws, naming the field. ⇄ Rust `presence_rules`.
 */
export function presenceRules(option: unknown): PresenceRule[] {
  if (option === undefined || option === null || option === false) return [];
  if (option === true) return [{ pattern: '**', maxDataBytes: DEFAULT_PRESENCE_MAX_DATA_BYTES, data: 'writers' }];
  if (!isObject(option)) throw new Error('presence must be true or an object: { topics: { "<glob>": { … } } }');
  for (const key of Object.keys(option)) if (key !== 'topics') throw new Error(`presence: unknown field "${key}"`);
  if (!isObject(option.topics)) throw new Error('presence.topics must be an object of topic globs');
  return Object.entries(option.topics).map(([pattern, value]) => {
    const at = `presence.topics[${JSON.stringify(pattern)}]`;
    if (pattern === '') throw new Error(`${at}: a topic glob cannot be empty`);
    if (value !== true && !isObject(value)) throw new Error(`${at} must be an object or true`);
    const settings: Record<string, unknown> = value === true ? {} : value;
    for (const key of Object.keys(settings)) {
      if (key !== 'maxDataBytes' && key !== 'data') throw new Error(`${at}: unknown field "${key}"`);
    }
    const maxDataBytes = settings.maxDataBytes ?? DEFAULT_PRESENCE_MAX_DATA_BYTES;
    if (typeof maxDataBytes !== 'number' || !Number.isInteger(maxDataBytes) || maxDataBytes <= 0 || maxDataBytes > MAX_PRESENCE_DATA_BYTES) {
      throw new Error(`${at}.maxDataBytes must be a whole number of bytes, 1 to ${MAX_PRESENCE_DATA_BYTES}`);
    }
    const data = settings.data ?? 'writers';
    if (data !== 'writers' && data !== 'all') throw new Error(`${at}.data must be "writers" or "all"`);
    return { pattern, maxDataBytes, data };
  });
}

/** The rule for an exact topic (a pattern has no presence), or undefined. ⇄ Rust `presence_rule_for`. */
export function presenceRuleFor(rules: readonly PresenceRule[], topic: string): PresenceRule | undefined {
  if (topic.includes('*')) return undefined;
  return rules.find((rule) => topicMatch(rule.pattern, topic));
}

/**
 * Why `data` may not be set, as an error code, or undefined: absent is
 * `invalid` (`null` clears it); more than `maxBytes` bytes of JSON is
 * `too_large`. ⇄ Rust `presence_data_error`.
 */
export function presenceDataError(data: unknown, maxBytes: number): 'invalid' | 'too_large' | undefined {
  if (data === undefined) return 'invalid';
  return Buffer.byteLength(JSON.stringify(data), 'utf8') > maxBytes ? 'too_large' : undefined;
}

/** A member as clients and the cluster see it. ⇄ Rust `PresenceMember`. */
export interface PresenceMember {
  connectionId: string;
  /** Its verified principal's id, when it has one. */
  principal?: string;
  /** When it joined (subscribed), in ms since the epoch, on its own instance's clock. */
  since: number;
  /** What it set; absent until it sets some (`null` clears it). */
  data?: unknown;
}

/** Members in order: by `since`, then `connectionId`. ⇄ Rust `sort_presence`. */
export function sortPresence(members: PresenceMember[]): PresenceMember[] {
  return members.sort((a, b) => a.since - b.since || (a.connectionId < b.connectionId ? -1 : a.connectionId > b.connectionId ? 1 : 0));
}

/** JSON equality, object keys in any order (as Rust's maps compare). */
function sameJson(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (Array.isArray(a)) return Array.isArray(b) && a.length === b.length && a.every((v, i) => sameJson(v, b[i]));
  if (isObject(a) && isObject(b)) {
    const keys = Object.keys(a);
    return keys.length === Object.keys(b).length && keys.every((k) => k in b && sameJson(a[k], b[k]));
  }
  return false;
}

/** What changed from `before` to `after`. ⇄ Rust `PresenceChanges`. */
export interface PresenceChanges {
  /** Members in `after` only, in its order. */
  join: PresenceMember[];
  /** Members in both whose data or principal changed, in `after`'s order. */
  update: PresenceMember[];
  /** Connection ids in `before` only, in its order. */
  leave: string[];
}

/** The changes from `before` to `after`, members keyed by connection id. ⇄ Rust `presence_changes`. */
export function presenceChanges(before: readonly PresenceMember[], after: readonly PresenceMember[]): PresenceChanges {
  const was = new Map(before.map((m) => [m.connectionId, m]));
  const now = new Set(after.map((m) => m.connectionId));
  const join: PresenceMember[] = [];
  const update: PresenceMember[] = [];
  for (const member of after) {
    const old = was.get(member.connectionId);
    if (!old) join.push(member);
    else if (old.principal !== member.principal || !sameJson(old.data, member.data)) update.push(member);
  }
  const leave = before.filter((m) => !now.has(m.connectionId)).map((m) => m.connectionId);
  return { join, update, leave };
}

/** A member on the wire: `data` only when it has some. */
function wireMember(member: PresenceMember): PresenceMember {
  return {
    connectionId: member.connectionId,
    ...(member.principal !== undefined ? { principal: member.principal } : {}),
    since: member.since,
    ...(member.data !== undefined && member.data !== null ? { data: member.data } : {}),
  };
}

/** The full list a member receives when it joins. ⇄ Rust `presence_list_frame`. */
export function presenceListFrame(topic: string, members: readonly PresenceMember[]): string {
  return gatecastFrame({ topic, action: 'presence', members: members.map(wireMember) });
}

/** The changes as one frame, or undefined when nothing changed. ⇄ Rust `presence_change_frame`. */
export function presenceChangeFrame(topic: string, changes: PresenceChanges): string | undefined {
  if (changes.join.length === 0 && changes.update.length === 0 && changes.leave.length === 0) return undefined;
  return gatecastFrame({
    topic,
    action: 'presence',
    ...(changes.join.length > 0 ? { join: changes.join.map(wireMember) } : {}),
    ...(changes.update.length > 0 ? { update: changes.update.map(wireMember) } : {}),
    ...(changes.leave.length > 0 ? { leave: changes.leave } : {}),
  });
}

/** A member as another instance sent it, or undefined when malformed. ⇄ Rust `presence_member_from_wire`. */
export function presenceMemberFromWire(value: unknown): PresenceMember | undefined {
  if (!isObject(value)) return undefined;
  const { connectionId, principal, since, data } = value;
  if (typeof connectionId !== 'string' || connectionId === '') return undefined;
  if (principal !== undefined && typeof principal !== 'string') return undefined;
  if (typeof since !== 'number' || !Number.isFinite(since)) return undefined;
  return {
    connectionId,
    ...(principal !== undefined ? { principal } : {}),
    since,
    ...(data !== undefined && data !== null ? { data } : {}),
  };
}

/** Whether any route asks for presence. ⇄ Rust `routes_use_presence`. */
export function routesUsePresence(routes: readonly object[]): boolean {
  return routes.some((route) => {
    const presence = (route as { presence?: unknown }).presence;
    return presence !== undefined && presence !== null && presence !== false;
  });
}
