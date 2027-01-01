/**
 * Large messages fetched by GET (docs/BY-REFERENCE.md): a connection's frames
 * larger than its route's `messaging.byReference.minBytes` are kept here and
 * replaced by `{ byRef: { url, bytes, contentType } }`; the client GETs the
 * URL once. The rules are `by-reference-rules.ts`'s. ⇄ Rust
 * `ControlPlane::egress` / `take_ref`.
 */
import { randomBytes } from 'node:crypto';
import { getConnection, onConnectionClosed, type ConnectionEntry } from './connections.js';
import { RefStore, byRefFrame, byRefUrl, byRefWanted, frameTopic, type ByReferenceRule } from './by-reference-rules.js';
import { debug } from './debug.js';

interface Kept {
  store: RefStore;
  timer?: NodeJS.Timeout;
}

const kept = new Map<string, Kept>();

onConnectionClosed((entry) => {
  const connection = kept.get(entry.connectionId);
  if (connection?.timer) clearTimeout(connection.timer);
  kept.delete(entry.connectionId);
});

/** A new ref id: 128 random bits, base64url (22 characters). */
export function newRefId(): string {
  return randomBytes(16).toString('base64url');
}

/** Drop what expired, and wake again at the next expiry while anything is kept. */
function sweep(connectionId: string): void {
  const connection = kept.get(connectionId);
  if (!connection) return;
  if (connection.timer) clearTimeout(connection.timer);
  connection.timer = undefined;
  const now = Date.now();
  connection.store.expire(now);
  const next = connection.store.nextExpiry;
  if (next === undefined) return;
  connection.timer = setTimeout(() => sweep(connectionId), Math.max(0, next - now) + 1);
  connection.timer.unref?.();
}

/**
 * `push` for a connection whose route sends large frames by reference: a
 * frame larger than `minBytes` is kept and a `byRef` frame sent in its place,
 * in the same position. Everything else goes as it is.
 */
export function byReferencePush(entry: ConnectionEntry, push: (data: string) => void, rule: ByReferenceRule, messageUrl: string): (data: string) => void {
  return (data: string) => {
    const bytes = Buffer.byteLength(data, 'utf8');
    // A closed connection keeps nothing (its push goes nowhere).
    if (!byRefWanted(bytes, rule) || getConnection(entry.connectionId) !== entry) {
      push(data);
      return;
    }
    let connection = kept.get(entry.connectionId);
    if (!connection) {
      connection = { store: new RefStore(rule.maxHeldBytes, rule.ttlMs) };
      kept.set(entry.connectionId, connection);
    }
    const id = newRefId();
    const dropped = connection.store.put(id, data, bytes, Date.now());
    if (dropped.length > 0) debug('[byref] connectionId=%s dropped %d kept frame(s)', entry.connectionId, dropped.length);
    if (!connection.timer) sweep(entry.connectionId);
    push(byRefFrame(byRefUrl(messageUrl, id), bytes, frameTopic(data)));
  };
}

/** The frame kept for `connectionId` as `refId`, once; undefined when unknown, used, expired or another connection's. */
export function takeRef(connectionId: string, refId: string): string | undefined {
  const connection = kept.get(connectionId);
  if (!connection) return undefined;
  const body = connection.store.take(refId, Date.now());
  if (connection.store.size === 0) {
    if (connection.timer) clearTimeout(connection.timer);
    connection.timer = undefined;
  }
  return body;
}

/** For tests: the bytes kept for a connection. */
export function heldRefBytes(connectionId: string): number {
  return kept.get(connectionId)?.store.heldBytes ?? 0;
}
