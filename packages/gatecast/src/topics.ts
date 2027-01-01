import { getAllConnections, getConnection, onConnectionClosed } from './connections.js';
import { revokesSubscription } from './messaging-rules.js';
import type { ConnectionEntry } from './connections.js';
import { activeEngine } from './engine.js';
import { nativeBindings } from './native.js';
import { debug } from './debug.js';
import { revokedFrame } from './frames.js';
import { getInstruments } from './telemetry.js';
import { addInterest, removeInterest } from './interest.js';

export interface TopicSubscription {
  pattern: string | RegExp;
  match(topic: string): boolean;
  /** Indexed in Rust (its route runs `topics` natively), not in JavaScript. */
  native?: boolean;
}

export interface TopicMessage {
  topic: string;
  [key: string]: unknown;
}

/**
 * Separators in a topic name.
 *
 * Both, because both conventions are already in use here: the host application publishes
 * `user.42` and the server-messaging docs use `chat/room1`. A single-segment
 * wildcard that stopped at only one of them would behave differently depending
 * on which convention a topic happened to follow.
 */
const TOPIC_SEPARATORS = './';

/**
 * Compile a topic pattern to a RegExp.
 *
 * Distinct from `globToRegex` in `router.ts`, and deliberately so. That one is
 * for PATHS, where `/` is the separator and `.` is an ordinary character —
 * `ALLOW_PATHS`, `DENY_PATHS` and route matching all depend on it, and changing
 * it would change them.
 *
 * Topics are dot-delimited here, so the same `*` meant something much wider than
 * it looked: `user.*` matched `user.42.private`. Every comparable system pairs a
 * separator with two wildcard levels — RabbitMQ (`.` with `*` and `#`), NATS
 * (`.` with `*` and `>`), MQTT (`/` with `+` and `#`). This keeps the `*`/`**`
 * spelling already used for paths and fixes the separator:
 *
 *   `*`  matches within ONE segment — stops at `.` and `/`
 *   `**` matches across segments
 *
 * So `user.*` now matches `user.42` but not `user.42.private`, and `user.**`
 * matches both. The failure the old behaviour invited was over-delivery, which
 * is a privacy bug and a silent one.
 */
export function topicToRegex(pattern: string): RegExp {
  const separatorClass = '[^' + TOPIC_SEPARATORS.replace(/[.\\]/g, '\\$&') + ']';
  let regex = '';
  let i = 0;
  while (i < pattern.length) {
    const ch = pattern[i];
    if (ch === '*') {
      if (pattern[i + 1] === '*') {
        regex += '.*';
        i += 2;
      } else {
        regex += separatorClass + '*';
        i += 1;
      }
    } else if ('.+?^${}()|[]\\'.includes(ch)) {
      regex += '\\' + ch;
      i += 1;
    } else {
      regex += ch;
      i += 1;
    }
  }
  return new RegExp('^' + regex + '$');
}

/** Test whether a topic pattern matches a topic. */
export function topicMatch(pattern: string, topic: string): boolean {
  return topicToRegex(pattern).test(topic);
}

/**
 * Create a matcher function for a topic pattern.
 * - RegExp: tests against the topic string
 * - Glob (string containing `*`): uses globMatch (`.` is not a separator — `*` matches non-`/` chars, `**` matches anything)
 * - Exact string: strict equality
 */
/**
 * The engine a subscription's `topics` stage runs in: the route's own setting,
 * or — unset — the server-wide one. Resolved once, when it subscribes.
 */
function topicsEngine(engine: 'js' | 'wasm' | 'native' | undefined): 'js' | 'native' {
  return (engine ?? (activeEngine().topics === 'native' ? 'native' : 'js')) === 'native' ? 'native' : 'js';
}

export function createMatcher(
  pattern: string | RegExp,
  engine?: 'js' | 'wasm' | 'native',
): (topic: string) => boolean {
  if (pattern instanceof RegExp) {
    // A RegExp has no native equivalent and never will — it is a JavaScript
    // value carrying JavaScript semantics.
    return (topic) => pattern.test(topic);
  }
  if (pattern.includes('*')) {
    // Resolved ONCE, here, not per match: a matcher is built per subscription
    // and then called on every publish, and the engine cannot change after boot.
    // ⚠ The route's setting wins over the server-wide one, and an unset route
    // inherits rather than reverting — a route that says nothing must not be
    // dragged back to JavaScript by the absence of an opinion.
    if (topicsEngine(engine) === 'native') {
      const native = nativeBindings();
      if (native) return (topic) => native.topicMatch(pattern, topic);
    }
    // Compiled ONCE here rather than per match. A matcher is built per
    // subscription and then called on every publish, so this is the hottest
    // path in the fan-out.
    const compiled = topicToRegex(pattern);
    return (topic) => compiled.test(topic);
  }
  return (topic) => topic === pattern;
}

// ── Subscription index ────────────────────────────────────────────────
//
// `findSubscribers` used to be `getAllConnections().filter(...)` — a linear scan
// re-running every subscription matcher on every publish. Measured at 14 ns per
// connection scanned, which is 140 µs per publish at 10,000 connections, and it
// grows with the fleet rather than with the number of recipients.
//
// It is also the wrong shape for how the proxy is actually used: the host application's
// messages handler subscribes to `user.<id>` — an EXACT pattern — so a publish
// to one user compared that string against every connected user to find one
// match. Exact patterns now resolve through a hash lookup instead.
//
// Wildcard and RegExp patterns still need a scan, because "does this pattern
// match this topic" cannot be answered by a lookup. They are kept SEPARATE so
// that scan is over the few connections that actually hold one, not over all of
// them. A deployment using only exact topics scans nothing.

/** Exact pattern → the connections subscribed to it. */
const exactIndex = new Map<string, Set<string>>();

/**
 * The same index in Rust, for string subscriptions whose route runs `topics`
 * natively — exact and wildcard alike. Everything else (a JavaScript route, a
 * RegExp) stays in the JavaScript index; a publish asks both. Created on first
 * use, so a server that never runs `topics` natively never loads it.
 */
let nativeIndex: InstanceType<NonNullable<NonNullable<ReturnType<typeof nativeBindings>>['NativeSubscriptionIndex']>> | undefined;
function theNativeIndex(): typeof nativeIndex {
  if (!nativeIndex) {
    const Native = nativeBindings()?.NativeSubscriptionIndex;
    if (Native) nativeIndex = new Native();
  }
  return nativeIndex;
}

/** connectionId → its wildcard/RegExp subscriptions, which still need matching. */
const patternSubs = new Map<string, TopicSubscription[]>();

/** A pattern answerable by lookup rather than by matching. */
function isExact(pattern: string | RegExp): pattern is string {
  return typeof pattern === 'string' && !pattern.includes('*');
}

function indexAdd(connectionId: string, sub: TopicSubscription): void {
  if (sub.native && typeof sub.pattern === 'string') {
    theNativeIndex()!.add(connectionId, sub.pattern);
    return;
  }
  if (isExact(sub.pattern)) {
    let holders = exactIndex.get(sub.pattern);
    if (!holders) {
      holders = new Set();
      exactIndex.set(sub.pattern, holders);
    }
    holders.add(connectionId);
    return;
  }
  const subs = patternSubs.get(connectionId);
  if (subs) subs.push(sub);
  else patternSubs.set(connectionId, [sub]);
}

/**
 * Rebuild this connection's index entries from its subscription list.
 *
 * Derived rather than patched, because a connection may hold the SAME pattern
 * twice — the subscription list allows duplicates — and removing one occurrence
 * must not drop the index entry the other still needs. Recomputing from the list
 * is correct by construction; incremental removal is not.
 */
function reindex(connectionId: string, subscriptions: readonly TopicSubscription[]): void {
  indexForget(connectionId);
  for (const sub of subscriptions) indexAdd(connectionId, sub);
}

/** Drop every index entry for a connection. */
function indexForget(connectionId: string): void {
  for (const [pattern, holders] of exactIndex) {
    if (holders.delete(connectionId) && holders.size === 0) exactIndex.delete(pattern);
  }
  patternSubs.delete(connectionId);
  nativeIndex?.removeConnection(connectionId);
}

// A closing connection must leave the index, or a publish keeps finding an entry
// that no longer exists. The listener fires BEFORE `entry.subscriptions` is
// cleared, which is what makes the id recoverable here.
onConnectionClosed((entry) => indexForget(entry.connectionId));

/** Test seam: drop the whole index. */
export function clearTopicIndex(): void {
  exactIndex.clear();
  patternSubs.clear();
  nativeIndex?.clear();
}

/** Subscribe a connection to messages matching the given topic pattern. */
export function addSubscription(connectionId: string, pattern: string | RegExp): void {
  const entry = getConnection(connectionId);
  if (!entry) return;
  // The route is already in hand here, which is what makes `topics` the one
  // stage that can genuinely be per-route today: a subscription belongs to a
  // connection, and a connection belongs to a route.
  const engine = entry.route.engine?.topics;
  const sub: TopicSubscription = {
    pattern,
    match: createMatcher(pattern, engine),
    // A string pattern on a native route is indexed — and matched — in Rust.
    ...(typeof pattern === 'string' && topicsEngine(engine) === 'native' && theNativeIndex() ? { native: true } : {}),
  };
  entry.subscriptions.push(sub);
  indexAdd(connectionId, sub);
  addInterest(pattern);
  debug('[topics] addSubscription connectionId=%s pattern=%s', connectionId, String(pattern));
}

/** Unsubscribe a connection from a previously subscribed pattern. */
export function removeSubscription(connectionId: string, pattern: string | RegExp): void {
  const entry = getConnection(connectionId);
  if (!entry) return;

  const patternStr = pattern.toString();
  const idx = entry.subscriptions.findIndex((s) => s.pattern.toString() === patternStr);
  if (idx >= 0) {
    const [removed] = entry.subscriptions.splice(idx, 1);
    reindex(connectionId, entry.subscriptions);
    removeInterest(removed!.pattern);
    debug('[topics] removeSubscription connectionId=%s pattern=%s', connectionId, patternStr);
  }
}

/** Remove all subscriptions for a connection. */
export function clearSubscriptions(connectionId: string): void {
  const entry = getConnection(connectionId);
  if (!entry) return;
  for (const sub of entry.subscriptions) removeInterest(sub.pattern);
  entry.subscriptions.length = 0;
  indexForget(connectionId);
}

/** Get all subscriptions for a connection. */
export function getSubscriptions(connectionId: string): TopicSubscription[] {
  const entry = getConnection(connectionId);
  return entry ? entry.subscriptions : [];
}

/** Find all connections with at least one subscription matching the given topic. */
export function findSubscribers(topic: string): ConnectionEntry[] {
  const started = performance.now();

  // Exact subscribers: one hash lookup, whatever the fleet size.
  const ids = new Set(exactIndex.get(topic));
  // The native index answers for the subscriptions it holds.
  if (nativeIndex) for (const id of nativeIndex.subscribers(topic)) ids.add(id);

  // Wildcard subscribers: matched, but only across connections that hold one.
  for (const [connectionId, subs] of patternSubs) {
    if (ids.has(connectionId)) continue;
    if (subs.some((sub) => sub.match(topic))) ids.add(connectionId);
  }

  const result: ConnectionEntry[] = [];
  for (const id of ids) {
    const entry = getConnection(id);
    // A connection can close between indexing and fan-out; skip rather than
    // pushing an undefined the caller would have to guard.
    if (entry) result.push(entry);
  }

  // Recorded because this was the proxy's one algorithmic problem — an O(fleet)
  // scan, now an index. A regression shows up here as a rising histogram rather
  // than as a vague report that publishes feel slow.
  getInstruments().pubsubFanoutDuration.record(performance.now() - started, {
    wildcard_subscribers: patternSubs.size + (nativeIndex?.wildcardSubscribers() ?? 0),
  });

  debug('[topics] findSubscribers topic=%s found=%d', topic, result.length);
  return result;
}

type RevocationListener = (entry: ConnectionEntry, patterns: readonly string[]) => void;
const revocationListeners: RevocationListener[] = [];

/**
 * Called once per connection that lost subscriptions to `revokeSubscriptions`.
 * The peer mesh uses it to cut a revoked member off from its peers too.
 */
export function onSubscriptionsRevoked(listener: RevocationListener): () => void {
  revocationListeners.push(listener);
  return () => {
    const i = revocationListeners.indexOf(listener);
    if (i >= 0) revocationListeners.splice(i, 1);
  };
}

/** What to revoke — a topic pattern, optionally narrowed to one connection or one principal. */
export interface RevokeOptions {
  /**
   * Topics or topic globs; a subscription is revoked when its pattern equals
   * one of them or falls under one. ⚠ A glob does not match its own prefix —
   * `doc.1.**` covers `doc.1.notes`, not `doc.1` — so revoking a document and
   * everything under it is `['doc.1', 'doc.1.**']`, which is why this takes a
   * list.
   */
  pattern: string | readonly string[];
  connectionId?: string;
  principalId?: string;
}

/**
 * Remove live subscriptions server-side and tell the clients.
 *
 * ⚠ Authorization happens at subscribe time; without this a revoked
 * collaborator kept receiving messages until they reconnected. A revocation
 * event (share removed, access expired) calls this and the subscription is
 * gone NOW, with a `{ action: 'revoked', topic }` push so the client can stop
 * expecting it. Returns how many subscriptions were removed.
 */
export function revokeSubscriptions(options: RevokeOptions): number {
  const patterns = typeof options.pattern === 'string' ? [options.pattern] : options.pattern;
  let removed = 0;
  for (const entry of getAllConnections()) {
    if (options.connectionId !== undefined && entry.connectionId !== options.connectionId) continue;
    if (options.principalId !== undefined && entry.principal?.id !== options.principalId) continue;
    const revokedHere: string[] = [];
    // Snapshot: removal mutates the list.
    for (const sub of [...getSubscriptions(entry.connectionId)]) {
      if (typeof sub.pattern !== 'string') continue;
      if (!revokesSubscription(patterns, sub.pattern, topicMatch)) continue;
      removeSubscription(entry.connectionId, sub.pattern);
      getInstruments().subscriptionsActive.add(-1);
      entry.push(revokedFrame(sub.pattern));
      removed += 1;
      revokedHere.push(sub.pattern);
    }
    if (revokedHere.length > 0) for (const listener of revocationListeners) listener(entry, revokedHere);
  }
  return removed;
}
