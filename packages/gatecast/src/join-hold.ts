/**
 * Live messages held for a joiner while what it is sent before them — a
 * topic's state and the replay after it, or a resume's replay — is prepared
 * (docs/LEADERSHIP.md, docs/REPLAY.md). The subscription exists from the
 * start, so nothing published meanwhile is missed; it is queued, per
 * connection and exact topic, and released after the prepared frames, without
 * the ones those frames already carry. Bounded: past `max` the queue is
 * dropped and the joiner is told of a gap. ⇄ Rust `ControlPlane::hold_live`.
 */
import { onConnectionClosed, type ConnectionEntry } from './connections.js';
import { heldToRelease } from './leadership-rules.js';

interface Hold {
  queue: { id: string | null; payload: string }[];
  max: number;
  overflowed: boolean;
}

const holds = new Map<string, Map<string, Hold>>();

onConnectionClosed((entry) => { holds.delete(entry.connectionId); });

/** Start holding `topic`'s live messages for a connection. False when they already are (another subscribe of it is preparing). */
export function holdLive(connectionId: string, topic: string, max: number): boolean {
  let topics = holds.get(connectionId);
  if (!topics) holds.set(connectionId, (topics = new Map()));
  if (topics.has(topic)) return false;
  topics.set(topic, { queue: [], max: Math.max(1, max), overflowed: false });
  return true;
}

/**
 * A live message on `topic` for `entry`: pushed, or queued while held. `id`:
 * the message's replay id, when recorded.
 */
export function pushLive(entry: ConnectionEntry, topic: string, id: unknown, payload: string): void {
  const hold = holds.size === 0 ? undefined : holds.get(entry.connectionId)?.get(topic);
  if (!hold) {
    entry.push(payload);
    return;
  }
  if (hold.queue.length >= hold.max) {
    // Too many to keep: what was queued is dropped (the joiner is told of a
    // gap) and holding goes on from this one.
    hold.queue = [];
    hold.overflowed = true;
  }
  hold.queue.push({ id: typeof id === 'string' ? id : null, payload });
}

/**
 * Stop holding: push what was queued, in order, without what `covered` (ids
 * already sent or included) shows the joiner has. Whether the queue overflowed
 * — a gap.
 */
export function releaseLive(entry: ConnectionEntry, topic: string, covered: readonly string[]): { overflowed: boolean } {
  const topics = holds.get(entry.connectionId);
  const hold = topics?.get(topic);
  if (!topics || !hold) return { overflowed: false };
  topics.delete(topic);
  if (topics.size === 0) holds.delete(entry.connectionId);
  for (const i of heldToRelease(hold.queue.map((q) => q.id), covered)) entry.push(hold.queue[i].payload);
  return { overflowed: hold.overflowed };
}

/** Drop a hold and its queue (the connection unsubscribed meanwhile). */
export function dropHold(connectionId: string, topic: string): void {
  const topics = holds.get(connectionId);
  if (!topics) return;
  topics.delete(topic);
  if (topics.size === 0) holds.delete(connectionId);
}
