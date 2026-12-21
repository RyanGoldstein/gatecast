import type { IncomingMessage } from 'node:http';
import type { Principal } from './types.js';
import type { Refusal } from '../rejection-log.js';

/**
 * Request-scoped principal storage.
 *
 * Authentication happens against the raw `IncomingMessage`, but the principal is
 * needed much later — in the request context, in `onConnected`, and (via the
 * connection entry) in `onDisconnected` long after the request object is gone.
 *
 * A `WeakMap` keyed on the request carries it across that gap without adding a
 * field to Node's request type and without a cleanup path to forget: entries
 * disappear when the request is collected. The alternative that consumers reached
 * for otherwise — a module-level `Map` keyed by the credential itself, cleared in
 * `onConnected` — leaks one entry for every authenticated request that never opens
 * a connection, which is most of them.
 */
const principals = new WeakMap<IncomingMessage, Principal>();

/** Record the verified principal for a request. */
export function setPrincipal(req: IncomingMessage, principal: Principal): void {
  principals.set(req, principal);
}

/**
 * Why authentication refused a request: no valid credential (`unauthenticated`,
 * HTTP 401), or the credential could not be checked at all (`unavailable`, 503 —
 * a key supply that cannot be reached is our outage, not a bad token). Absent
 * when authentication was not what refused it.
 */
export type AuthFailure = 'unauthenticated' | 'unavailable';
const failures = new WeakMap<IncomingMessage, AuthFailure>();

export function setAuthFailure(req: IncomingMessage, failure: AuthFailure): void {
  failures.set(req, failure);
}

export function getAuthFailure(req: IncomingMessage): AuthFailure | undefined {
  return failures.get(req);
}

/**
 * Why the gate refused a request, as the rejection line names it
 * (`docs/REJECTIONS.md`): the method's reason, `auth_unavailable`, or
 * `authorize_denied` for a route's own `onAuthorize`. The gate's last answer
 * for the request.
 */
const refusals = new WeakMap<IncomingMessage, Refusal>();

export function setAuthRefusal(req: IncomingMessage, refusal: Refusal): void {
  refusals.set(req, refusal);
}

export function getAuthRefusal(req: IncomingMessage): Refusal | undefined {
  return refusals.get(req);
}

/** Read the verified principal for a request, if it was authenticated. */
export function getPrincipal(req: IncomingMessage): Principal | undefined {
  return principals.get(req);
}
