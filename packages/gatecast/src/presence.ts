/**
 * Presence (docs/PRESENCE.md): who is subscribed to a topic, cluster-wide, and
 * the small data each has set. Every exact subscriber of a topic a rule names
 * is a member; it is sent the full list when it subscribes and the changes
 * after that. The rules are `presence-rules.ts`; this keeps the members.
 *
 * Each instance owns its own connections' membership and data. With the
 * cluster's transport active it tells the others its members of a topic when
 * they change (`presence` cluster messages, in parts small enough for any
 * transport) and all of them every interval; an instance not heard from for
 * the lease is dropped, and its members leave. Without one (one instance),
 * memory. Nothing is kept in Redis: membership is the live connections of each
 * instance, there is no decision to agree on, and an instance that goes away
 * takes its members with it.
 *
 * ⇄ Rust `gatecast_proxy::presence`.
 */
import { logError, logPrefix } from './log.js';
import { debug } from './debug.js';
import { findSubscribers } from './topics.js';
import type { ConnectionEntry } from './connections.js';
import type { Cluster } from './cluster.js';
import type { ClusterMessage } from './cluster-route.js';
import { membersMessages, mergeMemberParts, type WireMember } from './leadership-rules.js';
import {
  presenceChangeFrame, presenceChanges, presenceDataError, presenceListFrame, presenceMemberFromWire, presenceRuleFor, sortPresence,
  type PresenceMember, type PresenceRule,
} from './presence-rules.js';

export type PresenceMode = 'memory' | 'transport';

export interface PresenceOptions {
  rules: readonly PresenceRule[];
  /** This instance's cluster tag. */
  tag: string;
  cluster?: Cluster;
  /** How often the full list is sent, and how long an instance lasts unheard (the cluster's). */
  intervalMs: number;
  leaseMs: number;
}

/** What setting a member's data answers. */
export type PresenceSetResult = { ok: true } | { error: 'invalid' | 'too_large' | 'not_member' };

interface RemoteView {
  heard: number;
  topics: Map<string, PresenceMember[]>;
}

export class Presence {
  readonly mode: PresenceMode;
  /** This instance's members, per topic, by connection id. */
  private readonly local = new Map<string, Map<string, PresenceMember>>();
  private readonly remote = new Map<string, RemoteView>();
  /** Each topic's members as this instance's subscribers were last told. */
  private readonly told = new Map<string, PresenceMember[]>();
  private readonly parts = new Map<string, { round: number; parts: number; got: Map<number, Record<string, unknown>> }>();
  private round = 0;
  private timer: NodeJS.Timeout | undefined;
  private stopListening: (() => void) | undefined;

  constructor(private readonly options: PresenceOptions) {
    this.mode = options.cluster?.active ? 'transport' : 'memory';
  }

  ruleFor(topic: string): PresenceRule | undefined {
    return presenceRuleFor(this.options.rules, topic);
  }

  start(): void {
    if (this.mode !== 'transport') return;
    this.stopListening = this.options.cluster?.onMessage((message) => this.receive(message));
    this.timer = setInterval(() => this.sweep(), this.options.intervalMs);
    this.timer.unref?.();
  }

  stop(): void {
    this.stopListening?.();
    if (this.timer) clearInterval(this.timer);
    // An orderly stop: the others are told at once that this instance's members left.
    const topics = [...this.local.keys()];
    this.local.clear();
    this.broadcast(topics, false);
  }

  /** `topic`'s members, cluster-wide, in order. */
  members(topic: string): PresenceMember[] {
    const all = [...(this.local.get(topic)?.values() ?? [])];
    for (const view of this.remote.values()) all.push(...(view.topics.get(topic) ?? []));
    const seen = new Set<string>();
    return sortPresence(all.filter((m) => !seen.has(m.connectionId) && seen.add(m.connectionId)));
  }

  /** A connection subscribed to exactly `topic`: it joins, is sent the list, and the others are told. */
  join(entry: ConnectionEntry, topic: string): void {
    let members = this.local.get(topic);
    if (!members) { members = new Map(); this.local.set(topic, members); }
    if (members.has(entry.connectionId)) {
      entry.push(presenceListFrame(topic, this.members(topic)));
      return;
    }
    members.set(entry.connectionId, {
      connectionId: entry.connectionId,
      ...(entry.principal ? { principal: entry.principal.id } : {}),
      since: Date.now(),
    });
    this.changed(topic, entry.connectionId);
    entry.push(presenceListFrame(topic, this.told.get(topic) ?? []));
    this.broadcast([topic], false);
  }

  /** A connection stopped reading `topic` (unsubscribed, revoked, gone). */
  leave(connectionId: string, topic: string): void {
    const members = this.local.get(topic);
    if (!members?.delete(connectionId)) return;
    if (members.size === 0) this.local.delete(topic);
    this.changed(topic);
    this.broadcast([topic], false);
  }

  disconnected(entry: ConnectionEntry): void {
    for (const [topic, members] of [...this.local]) if (members.has(entry.connectionId)) this.leave(entry.connectionId, topic);
  }

  revoked(entry: ConnectionEntry, patterns: readonly string[]): void {
    for (const topic of patterns) this.leave(entry.connectionId, topic);
  }

  /**
   * A member sets its data (`null` clears it). The caller has decided whether
   * it may (the rule's `data`); this checks membership and size.
   */
  set(connectionId: string, topic: string, data: unknown): PresenceSetResult {
    const rule = this.ruleFor(topic);
    const member = this.local.get(topic)?.get(connectionId);
    if (!rule || !member) return { error: 'not_member' };
    const error = presenceDataError(data, rule.maxDataBytes);
    if (error) return { error };
    // A new object: the lists subscribers were told hold the old one.
    const { data: _old, ...rest } = member;
    this.local.get(topic)!.set(connectionId, data === null ? rest : { ...rest, data });
    this.changed(topic);
    this.broadcast([topic], false);
    return { ok: true };
  }

  /**
   * Work out `topic`'s members again and tell this instance's members what
   * changed — except `joiner`, which is sent the full list instead.
   */
  private changed(topic: string, joiner?: string): void {
    const now = this.members(topic);
    const frame = presenceChangeFrame(topic, presenceChanges(this.told.get(topic) ?? [], now));
    if (now.length > 0) this.told.set(topic, now); else this.told.delete(topic);
    if (!frame) return;
    debug('[presence] topic=%s members=%d', topic, now.length);
    const local = this.local.get(topic);
    for (const subscriber of findSubscribers(topic)) {
      if (subscriber.connectionId === joiner || !local?.has(subscriber.connectionId)) continue;
      subscriber.push(frame);
    }
  }

  /** Tell the others this instance's members of `topics` (`full`: of every topic it has). */
  private broadcast(topics: readonly string[], full: boolean): void {
    const cluster = this.options.cluster;
    if (!cluster || this.mode !== 'transport') return;
    const out: [string, { members: WireMember[]; term: number }][] = topics.map((topic) => [
      topic,
      { members: sortPresence([...(this.local.get(topic)?.values() ?? [])]) as unknown as WireMember[], term: 0 },
    ]);
    this.round += 1;
    for (const message of membersMessages(this.options.tag, full, out, this.round)) {
      void cluster.send({ ...message, op: 'presence' } as ClusterMessage);
    }
  }

  private receive(message: ClusterMessage): void {
    if (message.op !== 'presence' || message.from === this.options.tag) return;
    const { full, round, part, parts } = message as ClusterMessage & { full?: unknown; round?: unknown; part?: unknown; parts?: unknown };
    let topics = (message as { topics?: unknown }).topics;
    if (!topics || typeof topics !== 'object' || Array.isArray(topics)) return;
    let view = this.remote.get(message.from);
    if (!view) { view = { heard: 0, topics: new Map() }; this.remote.set(message.from, view); }
    view.heard = Date.now();
    if (parts !== undefined) {
      if (typeof round !== 'number' || typeof part !== 'number' || typeof parts !== 'number') return;
      if (!Number.isInteger(part) || !Number.isInteger(parts) || part < 0 || part >= parts || parts > 10_000) return;
      let pending = this.parts.get(message.from);
      if (!pending || pending.round !== round || pending.parts !== parts) {
        pending = { round, parts, got: new Map() };
        this.parts.set(message.from, pending);
      }
      pending.got.set(part, topics as Record<string, unknown>);
      if (pending.got.size < parts) return;
      this.parts.delete(message.from);
      topics = mergeMemberParts([...pending.got.entries()].sort(([a], [b]) => a - b).map(([, t]) => t));
    }
    const affected = new Set<string>(full === true ? view.topics.keys() : []);
    if (full === true) view.topics.clear();
    for (const [topic, value] of Object.entries(topics as Record<string, unknown>)) {
      const entry = value as { members?: unknown };
      if (!entry || !Array.isArray(entry.members) || !this.ruleFor(topic)) continue;
      const members = entry.members.map(presenceMemberFromWire).filter((m): m is PresenceMember => m !== undefined);
      if (members.length > 0) view.topics.set(topic, members); else view.topics.delete(topic);
      affected.add(topic);
    }
    for (const topic of affected) this.changed(topic);
  }

  /** Every interval: instances unheard for the lease are gone; this one's full list goes out. */
  private sweep(): void {
    try {
      const now = Date.now();
      for (const [tag, view] of [...this.remote]) {
        if (now - view.heard < this.options.leaseMs) continue;
        this.remote.delete(tag);
        this.parts.delete(tag);
        for (const topic of view.topics.keys()) this.changed(topic);
      }
      this.broadcast([...this.local.keys()], true);
    } catch (err) {
      logError(`${logPrefix()}: presence sweep failed:`, err);
    }
  }
}

let current: Presence | undefined;

export function setPresence(presence: Presence | undefined): void {
  current = presence;
}

export function getPresence(): Presence | undefined {
  return current;
}
