/**
 * Presence in the browser (docs/PRESENCE.md): `client.presence(topic)` — who
 * is subscribed to a topic, with the small data each member set. Each call
 * returns a handle of its own over what the connection was told: its handlers
 * are its own, and `close()` removes only them.
 *
 * The gateway sends a subscriber the topic's full list when it subscribes,
 * then each change (`join`, `update`, `leave`). Those frames are consumed here
 * and never reach the app's topic listeners as messages. The topic's
 * subscription is the app's: subscribe for the connection to be a member and
 * to be told anything.
 */
import { isGatecastFrame } from './frames';

/** A member as the wire carries it. */
export interface PresenceWireMember {
  connectionId: string;
  principal?: string;
  /** When it joined (the serving instance's clock, ms). */
  since: number;
  data?: unknown;
}

/** A member of a topic, as this connection is told. */
export interface PresenceMember<D = unknown> {
  connectionId: string;
  /** The member's authenticated principal, when it has one. */
  principal?: string;
  /** When it joined (the serving instance's clock, ms). Members are in this order. */
  since: number;
  /** What it set with `set(data)`; absent until it sets any (or after it sets `null`). */
  data?: D;
  /** This connection (on a shared connection: this browser). */
  you: boolean;
}

/** A presence frame from the gateway: the full list, or changes to it. */
export interface PresenceFrame {
  topic: string;
  members?: PresenceWireMember[];
  join?: PresenceWireMember[];
  update?: PresenceWireMember[];
  leave?: string[];
}

/** How a `TopicPresence` reaches its connection. */
export interface PresencePort {
  /** Set this connection's data on `topic`: resolves on `ok`, rejects with a pub-sub error. */
  set(topic: string, data: unknown): Promise<void>;
  /** The handle was closed: the client forgets it. */
  release(topic: string, handle: TopicPresence<any>): void; // eslint-disable-line @typescript-eslint/no-explicit-any
  /** This connection's id, for `you`. */
  connectionId(): string | null | undefined;
}

type Handler = (...args: any[]) => void; // eslint-disable-line @typescript-eslint/no-explicit-any

function isWireMember(v: unknown): v is PresenceWireMember {
  return !!v && typeof v === 'object' && typeof (v as PresenceWireMember).connectionId === 'string' && typeof (v as PresenceWireMember).since === 'number';
}

function wireMember(v: PresenceWireMember): PresenceWireMember {
  const m: PresenceWireMember = { connectionId: v.connectionId, since: v.since };
  if (typeof v.principal === 'string') m.principal = v.principal;
  if (v.data !== undefined && v.data !== null) m.data = v.data;
  return m;
}

/**
 * A presence frame, checked; undefined for anything else. Gatecast's own
 * frames carry no replay id, no `_ref` (a reply is the caller's) and no
 * `data`: a message published with `action: 'presence'` on a topic without
 * presence carries `data`, and stays a message.
 */
export function presenceFrame(data: Record<string, unknown>): PresenceFrame | undefined {
  const { topic } = data;
  // Only the gateway sets `$gatecast` (it removes it from everything published).
  if (!isGatecastFrame(data) || data.action !== 'presence' || typeof topic !== 'string' || data._ref !== undefined || data.id !== undefined || 'data' in data) return undefined;
  const list = (key: string): PresenceWireMember[] | undefined => (Array.isArray(data[key]) ? (data[key] as unknown[]).filter(isWireMember).map(wireMember) : undefined);
  const frame: PresenceFrame = { topic };
  const members = list('members');
  const join = list('join');
  const update = list('update');
  const leave = Array.isArray(data.leave) ? (data.leave as unknown[]).filter((id): id is string => typeof id === 'string') : undefined;
  if (members) frame.members = members;
  if (join) frame.join = join;
  if (update) frame.update = update;
  if (leave) frame.leave = leave;
  return members || join || update || leave ? frame : undefined;
}

/** The gateway's order: by `since`, then connection id. */
function sortMembers(list: PresenceWireMember[]): PresenceWireMember[] {
  return list.sort((a, b) => a.since - b.since || (a.connectionId < b.connectionId ? -1 : a.connectionId > b.connectionId ? 1 : 0));
}

/**
 * The list after `frame`: a full list replaces it; changes apply to it (a
 * change before any list starts from none).
 */
export function applyPresenceFrame(list: readonly PresenceWireMember[] | undefined, frame: PresenceFrame): PresenceWireMember[] {
  if (frame.members) return sortMembers([...frame.members]);
  const byId = new Map((list ?? []).map((m) => [m.connectionId, m]));
  for (const id of frame.leave ?? []) byId.delete(id);
  for (const m of [...(frame.join ?? []), ...(frame.update ?? [])]) byId.set(m.connectionId, m);
  return sortMembers([...byId.values()]);
}

function sameJson(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (Array.isArray(a)) return Array.isArray(b) && a.length === b.length && a.every((v, i) => sameJson(v, b[i]));
  if (a && b && typeof a === 'object' && typeof b === 'object' && !Array.isArray(b)) {
    const ka = Object.keys(a as object);
    const kb = Object.keys(b as object);
    return ka.length === kb.length && ka.every((k) => Object.prototype.hasOwnProperty.call(b, k) && sameJson((a as Record<string, unknown>)[k], (b as Record<string, unknown>)[k]));
  }
  return false;
}

function call(handler: Handler, ...args: unknown[]): void {
  try { handler(...args); } catch (err) { console.error('[MessageClient] presence handler error:', err); }
}

/**
 * A topic's presence, as this connection is told: `members`, and the events
 * `join`, `leave`, `update` (one member each) and `change` (the whole list).
 * The first list after subscribing fires `change` only (and resolves
 * `whenReady`); `join`/`leave`/`update` are changes to a list already known.
 * Unsubscribing or a dropped connection clears it (`change` with `[]`): the
 * next subscribe's list fills it again.
 */
export class TopicPresence<D = unknown> {
  readonly topic: string;
  private _list: PresenceWireMember[] | undefined;
  private _closed = false;
  private readonly _port: PresencePort;
  private readonly _handlers = { join: [] as Handler[], leave: [] as Handler[], update: [] as Handler[], change: [] as Handler[] };
  private _waiters: { resolve: (members: PresenceMember<D>[]) => void; reject: (err: Error) => void }[] = [];

  constructor(topic: string, port: PresencePort, known?: readonly PresenceWireMember[]) {
    this.topic = topic;
    this._port = port;
    this._list = known ? [...known] : undefined;
  }

  /** The members, in join order; empty until the list arrives (see `ready`). */
  get members(): PresenceMember<D>[] {
    const self = this._port.connectionId();
    return (this._list ?? []).map((m) => this._member(m, self));
  }

  /** The list has arrived (the topic is subscribed and the gateway told it). */
  get ready(): boolean { return this._list !== undefined; }
  /** `close()` was called. */
  get closed(): boolean { return this._closed; }

  /**
   * `join` / `leave`: a member came or went. `update`: a member set its data
   * (`(member, previous)`). `change`: the list changed, any way (the whole
   * list). Returns an unsubscribe function.
   */
  on(event: 'join' | 'leave', handler: (member: PresenceMember<D>) => void): () => void;
  on(event: 'update', handler: (member: PresenceMember<D>, previous: PresenceMember<D>) => void): () => void;
  on(event: 'change', handler: (members: PresenceMember<D>[]) => void): () => void;
  on(event: 'join' | 'leave' | 'update' | 'change', handler: Handler): () => void {
    const list = this._handlers[event];
    if (!list || this._closed) return () => {};
    list.push(handler);
    return () => { const i = list.indexOf(handler); if (i >= 0) list.splice(i, 1); };
  }

  /**
   * Set this connection's data on the topic (`null` clears it): every member
   * is told (`update`). It must be subscribed to the topic. Rejects with a
   * pub-sub error: `not_member`, `too_large` (over the topic's
   * `maxDataBytes`), `invalid`, `forbidden` (the topic's data is set by its
   * writers, and this connection is not one).
   */
  set(data: D | null): Promise<void> {
    if (this._closed) return Promise.reject(new Error('closed'));
    return this._port.set(this.topic, data === undefined ? null : data);
  }

  /** Resolves with the members once the list has arrived (at once if it has); rejects when the handle closes first. */
  whenReady(): Promise<PresenceMember<D>[]> {
    if (this._closed) return Promise.reject(new Error('closed'));
    if (this._list) return Promise.resolve(this.members);
    return new Promise((resolve, reject) => this._waiters.push({ resolve, reject }));
  }

  /** Stop listening. The topic's subscription is the app's: unsubscribe separately. */
  close(): void {
    if (this._closed) return;
    this._closed = true;
    for (const list of Object.values(this._handlers)) list.length = 0;
    for (const w of this._waiters.splice(0)) w.reject(new Error('closed'));
    this._port.release(this.topic, this);
  }

  /** @internal The connection's list now (undefined: cleared). Fires the events for the difference. */
  handleList(next: readonly PresenceWireMember[] | undefined): void {
    if (this._closed) return;
    const before = this._list;
    this._list = next ? [...next] : undefined;
    const self = this._port.connectionId();
    if (!before || !next) {
      if (!before && !next) return;
      const members = this.members;
      for (const h of [...this._handlers.change]) call(h, members);
      if (next) for (const w of this._waiters.splice(0)) w.resolve(members);
      return;
    }
    const old = new Map(before.map((m) => [m.connectionId, m]));
    const now = new Map(next.map((m) => [m.connectionId, m]));
    let changed = false;
    for (const m of before) {
      if (now.has(m.connectionId)) continue;
      changed = true;
      for (const h of [...this._handlers.leave]) call(h, this._member(m, self));
    }
    for (const m of next) {
      const was = old.get(m.connectionId);
      if (!was) {
        changed = true;
        for (const h of [...this._handlers.join]) call(h, this._member(m, self));
      } else if (was.principal !== m.principal || !sameJson(was.data, m.data)) {
        changed = true;
        for (const h of [...this._handlers.update]) call(h, this._member(m, self), this._member(was, self));
      }
    }
    if (changed) { const members = this.members; for (const h of [...this._handlers.change]) call(h, members); }
  }

  private _member(m: PresenceWireMember, self: string | null | undefined): PresenceMember<D> {
    const member: PresenceMember<D> = { connectionId: m.connectionId, since: m.since, you: !!self && m.connectionId === self };
    if (m.principal !== undefined) member.principal = m.principal;
    if (m.data !== undefined) member.data = m.data as D;
    return member;
  }
}
