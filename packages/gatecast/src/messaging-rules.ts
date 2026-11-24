/**
 * The pure rules of realtime messaging — every decision here has a Rust twin
 * in `gatecast_core::messaging_rules`, name for name, held together by
 * test/conformance/messaging-rules.conformance.test.ts.
 *
 * Both pipelines enforce the same authorization: who may subscribe, publish
 * and join a mesh (`onTopicAuth`), what a refusal says, whose name a message
 * carries, when a credential stops counting, who may refresh it and what a
 * revocation removes. Kept free of I/O so the two can be compared directly.
 */

/** The principal key for a connection with no verified identity. */
export const ANONYMOUS_PRINCIPAL = '\u0000anonymous';

/** Default bound on remembered `onTopicAuth` decisions. */
export const MAX_CACHED_DECISIONS = 10_000;

/** `principal|action|topic` — what a decision is remembered under. */
export function decisionKey(principalId: string | undefined, action: string, topic: string): string {
  return `${principalId ?? ANONYMOUS_PRINCIPAL}|${action}|${topic}`;
}

/**
 * Remembered `onTopicAuth` decisions.
 *
 * - A decision is kept only when the hook gave a positive `ttlMs` and it was
 *   not `unavailable` — an outage says nothing about the caller's rights.
 * - Expired entries are dropped when read.
 * - Bounded: storing into a full cache evicts the OLDEST insertion first.
 *   Re-storing a key that is present keeps its place (Map semantics), and the
 *   capacity check runs before it all the same.
 */
export class TopicDecisionCache<D> {
  private readonly entries = new Map<string, { decision: D; expiresAt: number }>();

  constructor(readonly capacity: number = MAX_CACHED_DECISIONS) {}

  get size(): number {
    return this.entries.size;
  }

  get(key: string, now: number): D | undefined {
    const cached = this.entries.get(key);
    if (cached === undefined) return undefined;
    if (cached.expiresAt > now) return cached.decision;
    this.entries.delete(key);
    return undefined;
  }

  store(key: string, decision: D, ttlMs: number | undefined, unavailable: boolean, now: number): void {
    if (ttlMs === undefined || !(ttlMs > 0) || unavailable) return;
    if (this.entries.size >= this.capacity) {
      const oldest = this.entries.keys().next().value;
      if (oldest !== undefined) this.entries.delete(oldest);
    }
    this.entries.set(key, { decision, expiresAt: now + ttlMs });
  }

  /** Drop all decisions, or one principal's. Returns how many went. */
  forget(principalId?: string): number {
    if (principalId === undefined) {
      const n = this.entries.size;
      this.entries.clear();
      return n;
    }
    const prefix = `${principalId}|`;
    let n = 0;
    for (const key of [...this.entries.keys()]) {
      if (key.startsWith(prefix)) { this.entries.delete(key); n += 1; }
    }
    return n;
  }
}

/** The refusal a client is sent for a decision that was not `allowed`. */
export function refusalData(unavailable: boolean, retryAfterMs: number | undefined): { data: 'Unavailable' | 'Forbidden'; retryAfterMs?: number } {
  if (!unavailable) return { data: 'Forbidden' };
  return retryAfterMs === undefined ? { data: 'Unavailable' } : { data: 'Unavailable', retryAfterMs };
}

/**
 * The message subscribers receive for a publish. The topic is the one the
 * proxy routed on; `sender` is the VERIFIED principal and overwrites whatever
 * the client wrote. With no principal the client's `sender` is left as sent —
 * an unauthenticated route has nobody to vouch for.
 */
export function stampPublish(message: Record<string, unknown>, topic: string, principalId: string | undefined): Record<string, unknown> {
  return principalId !== undefined ? { ...message, topic, sender: principalId } : { ...message, topic };
}

/**
 * May a connection re-present a credential for `newId`? Not as somebody else:
 * its subscriptions were authorized for the first principal. A connection whose
 * credential expired holds none, and may be anyone the token names.
 */
export function reauthAllowed(currentId: string | undefined, newId: string): boolean {
  return currentId === undefined || currentId === newId;
}

/**
 * Does a revocation of `patterns` remove the subscription `subscribed`? When it
 * equals one of them or falls under one — a glob does not match its own prefix,
 * so `doc.1.**` covers `doc.1.notes`, not `doc.1`.
 *
 * The topic matcher is passed in (`topics.ts`'s `topicMatch`) rather than
 * imported: this module has no imports, so nothing it is loaded by can form a
 * cycle through it.
 */
export function revokesSubscription(
  patterns: readonly string[],
  subscribed: string,
  topicMatch: (pattern: string, topic: string) => boolean,
): boolean {
  return patterns.some((pattern) => subscribed === pattern || topicMatch(pattern, subscribed));
}

/**
 * When a credential stops counting (ms since epoch), from its `exp` claim in
 * seconds. A negative `exp` is already in the past: clamped to 0 (expired), so
 * a nonsense claim can never read as "never expires".
 */
export function expiresAtMs(claims: Record<string, unknown> | undefined): number | undefined {
  const exp = claims?.exp;
  return typeof exp === 'number' && Number.isFinite(exp) ? Math.max(0, exp * 1000) : undefined;
}

/** What is pushed when a credential reaches `exp`. */
export const EXPIRED_MESSAGE = { action: 'expired', data: 'credential expired; re-authenticate to subscribe or publish' } as const;
