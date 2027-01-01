/**
 * What this instance wants delivered from elsewhere: the topic patterns its
 * connections and its server-side topic handlers hold.
 *
 * The peer transport (docs/PEER-TRANSPORT.md) tells the other instances this
 * set, so a message crosses only to instances that have someone listening.
 * Counted per pattern: a pattern is reported when its first holder appears and
 * withdrawn when its last one goes. A topic handler with no pattern wants
 * every topic (`**`); a RegExp cannot be sent, so it also wants every topic.
 * gatecast's own `$gatecast.` topics are never reported: cluster messages
 * reach every instance regardless.
 *
 * ⇄ Rust `ControlPlane::watch_interest` (crates/gatecast-proxy/src/control.rs)
 * and `SubscriptionIndex::set_interest_hook`.
 */
import { isReservedTopic } from './cluster-route.js';

export type InterestListener = (pattern: string, wanted: boolean) => void;

const counts = new Map<string, number>();

/** A pattern as interest: a RegExp cannot be sent, so it wants every topic. ⇄ `interestKey` (peer-rules.ts). */
function interestKey(pattern: string | RegExp): string {
  return typeof pattern === 'string' ? pattern : '**';
}
const listeners: InterestListener[] = [];

/** One more holder of `pattern`. */
export function addInterest(pattern: string | RegExp | undefined): void {
  const key = pattern === undefined ? '**' : interestKey(pattern);
  if (isReservedTopic(key)) return;
  const count = (counts.get(key) ?? 0) + 1;
  counts.set(key, count);
  if (count === 1) notify(key, true);
}

/** One fewer holder of `pattern`. A pattern nobody holds is ignored. */
export function removeInterest(pattern: string | RegExp | undefined): void {
  const key = pattern === undefined ? '**' : interestKey(pattern);
  const count = counts.get(key);
  if (count === undefined) return;
  if (count <= 1) {
    counts.delete(key);
    notify(key, false);
  } else {
    counts.set(key, count - 1);
  }
}

/** The patterns held now, sorted. */
export function interestPatterns(): string[] {
  return [...counts.keys()].sort();
}

/** Be told when a pattern is first or last held. Returns an unregister function. */
export function onInterestChange(listener: InterestListener): () => void {
  listeners.push(listener);
  return () => {
    const i = listeners.indexOf(listener);
    if (i >= 0) listeners.splice(i, 1);
  };
}

/** Test seam: forget every holder and listener. */
export function clearInterest(): void {
  counts.clear();
  listeners.length = 0;
}

function notify(pattern: string, wanted: boolean): void {
  for (const listener of [...listeners]) {
    try {
      listener(pattern, wanted);
    } catch {
      // A listener's failure is its own; the count stays right.
    }
  }
}
