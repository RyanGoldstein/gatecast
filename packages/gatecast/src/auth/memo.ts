import type { IncomingMessage } from 'node:http';
import type { AuthOutcome, AuthSelector } from './registry.js';
import type { ConnectionMetadata } from './types.js';

/**
 * Request-scoped memo of authentication results.
 *
 * Two things authenticate the same request: the router, resolving a candidate
 * whose `matchPrincipal` condition needs to know who is asking, and the auth
 * gate, admitting the route that won. Without this they verify the same
 * credential twice.
 *
 * Reuse is safe only when every input that could change the answer is the same,
 * so the key carries all of them rather than just the scheme:
 *
 *   - **the scheme** — obviously, but not sufficient on its own;
 *   - **`authConfig`** — two routes may both name `oidc` and demand different
 *     audiences, and sharing a result between them would accept a token the
 *     second route was configured to reject;
 *   - **surface, trust and request kind** — provenance plugins authenticate on
 *     exactly these. The `internal` plugin admits a caller *because* the surface
 *     is trusted, so a result computed for an untrusted surface must never be
 *     reused for a trusted one.
 *
 * Anything else about a request (peer address, TLS, headers) is fixed for its
 * lifetime, so it cannot differ between two lookups on the same request.
 *
 * On a miss the two callers simply authenticate separately, which is the old
 * behaviour — this can lose performance, never correctness.
 */
const memos = new WeakMap<IncomingMessage, Map<string, Promise<AuthOutcome>>>();

/** The identity of an authentication question, as a cache key. */
export function authKey(
  selector: AuthSelector,
  authConfig: Readonly<Record<string, object>> | undefined,
  connection: ConnectionMetadata,
): string {
  return JSON.stringify([
    selector ?? null,
    authConfig ?? null,
    connection.surface,
    connection.trusted,
    connection.kind,
  ]);
}

/**
 * Answer an authentication question once per request.
 *
 * Stores the PROMISE, so two callers asking concurrently share one verification
 * rather than racing two. A rejection is not cached — a transient failure
 * reaching the identity provider should not be the answer for the rest of the
 * request.
 */
export function rememberAuth(
  req: IncomingMessage,
  key: string,
  compute: () => Promise<AuthOutcome>,
): Promise<AuthOutcome> {
  let byKey = memos.get(req);
  if (!byKey) {
    byKey = new Map();
    memos.set(req, byKey);
  }
  const existing = byKey.get(key);
  if (existing) return existing;

  const pending = compute();
  byKey.set(key, pending);
  pending.catch(() => byKey!.delete(key));
  return pending;
}
