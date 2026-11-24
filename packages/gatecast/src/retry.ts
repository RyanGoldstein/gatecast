/**
 * Retrying a failed forward — and the much longer list of times not to.
 *
 * # ⚠ Two conditions, and BOTH must hold
 *
 * A retry is safe only when the request is **idempotent** and the failure
 * proves the backend **never received it**. Either one alone is not enough:
 *
 *  - An idempotent request that failed mid-exchange may have been applied. A
 *    `GET` is safe to repeat, but `ECONNRESET` after the headers went out means
 *    the backend may have done the work and died replying — for a `GET` that
 *    costs a duplicate read, which is fine. For a `DELETE`, also idempotent,
 *    the second attempt is still correct. So idempotency covers the *effect*.
 *  - A non-idempotent request that never left is safe: nothing happened. But
 *    "never left" has to be PROVEN, not assumed, and only a connect-time
 *    failure proves it.
 *
 * `classifyUpstreamError` already marks a timeout as not retryable, for a
 * different reason worth keeping in view: retrying a hung backend adds load to
 * something already failing. That is a capacity argument, not a correctness one,
 * and it is why the two live apart.
 *
 * # ⚠ Why there is no exponential backoff
 *
 * The retryable failures here — `ECONNREFUSED`, `ENOTFOUND` — mean the backend
 * is absent, not busy. Waiting does not help within the lifetime of one request,
 * and a client holding a connection open while the proxy sleeps is worse than a
 * fast 503 it can act on. One immediate retry covers the case this exists for: a
 * pod that vanished between DNS and connect, where the next address works.
 */

import type { ClassifiedUpstreamError } from './proxy.js';

/**
 * Methods whose repetition has the same effect as a single call.
 *
 * ⚠ `POST` and `PATCH` are absent, and that is the whole point. RFC 9110 lists
 * the rest as idempotent; a `POST` retried after the backend acted creates two
 * of something.
 */
const IDEMPOTENT = new Set(['GET', 'HEAD', 'PUT', 'DELETE', 'OPTIONS', 'TRACE']);

/**
 * Error codes that prove the request never reached the backend.
 *
 * ⚠ `ECONNRESET` is deliberately ABSENT even though it is a connection error.
 * A reset can arrive after the request was written and acted upon — that is the
 * difference between "refused" and "died partway", and only the first is
 * evidence of nothing having happened.
 */
const NEVER_ARRIVED = new Set(['ECONNREFUSED', 'ENOTFOUND', 'EAI_AGAIN']);

export interface RetryDecision {
  retry: boolean;
  /** Why not, for the log and the metric. Absent when retrying. */
  reason?: string;
}

/**
 * Whether to replay this request once.
 *
 * `attempt` is how many have already been made: 1 means the original has failed
 * and a retry would be the second.
 */
export function shouldRetry(
  method: string,
  classified: ClassifiedUpstreamError,
  attempt: number,
  maxAttempts = 2,
): RetryDecision {
  if (attempt >= maxAttempts) return { retry: false, reason: 'attempts exhausted' };
  if (!classified.retryable) return { retry: false, reason: `not retryable: ${classified.errorClass}` };

  if (!IDEMPOTENT.has(method.toUpperCase())) {
    return { retry: false, reason: `not idempotent: ${method}` };
  }
  // ⚠ Checked SEPARATELY from `retryable`. That flag says a retry could
  // succeed; this says the request definitely never arrived. A DNS failure is
  // both; a reset is neither, despite looking like a connection problem.
  if (classified.code === undefined || !NEVER_ARRIVED.has(classified.code)) {
    return { retry: false, reason: `may have reached the backend: ${classified.code ?? 'unknown'}` };
  }

  return { retry: true };
}

/**
 * Is this method safe to replay at all?
 *
 * Exported so a caller can decide whether to BUFFER a body: a request that can
 * never be retried does not need its body kept, and keeping it is the expensive
 * part.
 */
export function isIdempotent(method: string): boolean {
  return IDEMPOTENT.has(method.toUpperCase());
}
