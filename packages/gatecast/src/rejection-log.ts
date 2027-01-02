/**
 * One log line for every request the gateway refuses on its own account — a
 * credential that did not verify, an origin, path or address that is not
 * allowed, a limit — naming why with a short, stable reason code
 * (`docs/REJECTIONS.md`). ⇄ Rust `gatecast_core::rejection_log`; both are held
 * to `test/fixtures/rejection-log.json`.
 *
 * ⚠ What a line never carries: the credential (token, cookie,
 * `Authorization`), the query string, any claim value. The response a caller
 * gets does not change: one body for every refusal, so the reason is not an
 * oracle for tuning a forgery one field at a time.
 */
import type { IncomingMessage } from 'node:http';
import { logPrefix, logWarn } from './log.js';

/** Every code, in the order `docs/REJECTIONS.md` lists them. ⇄ Rust `Reason::ALL`. */
export const REJECTION_REASONS = [
  'token_missing',
  'token_expired',
  'token_not_yet_valid',
  'token_malformed',
  'bad_signature',
  'unknown_key',
  'algorithm_not_allowed',
  'issuer_mismatch',
  'audience_mismatch',
  'claim_missing',
  'claim_invalid',
  'lifetime_too_long',
  'certificate_missing',
  'certificate_untrusted',
  'certificate_denied',
  'not_internal',
  'credential_rejected',
  'authorize_denied',
  'auth_unavailable',
  'origin_denied',
  'path_denied',
  'method_denied',
  'ip_denied',
  'rate_limited',
  'connection_cap',
] as const;

/** Why a request was refused. */
export type RejectionReason = (typeof REJECTION_REASONS)[number];

/** What the refused request was: a request for the pipeline, an SSE connection, a WebSocket upgrade, an SSE client's message. */
export type RejectionKind = 'http' | 'sse' | 'ws' | 'message';

/** Why one authentication method refused, with what is cheaply known. ⇄ Rust `rejection_log::Refusal`. */
export interface Refusal {
  reason: RejectionReason;
  /** For `token_expired`: how long ago `exp` passed, in seconds. */
  expiredSecondsAgo?: number;
}

/** Nothing was presented to the method. */
const ABSENCE: ReadonlySet<RejectionReason> = new Set(['token_missing', 'certificate_missing', 'not_internal']);

/**
 * Several methods refused: which refusal the line names. The later method's,
 * unless it only found nothing to check while an earlier one was handed a
 * credential and refused it — "expired" says more than "no certificate".
 * ⇄ Rust `rejection_log::prefer`.
 */
export function preferRefusal(current: Refusal | undefined, next: Refusal): Refusal {
  if (current !== undefined && ABSENCE.has(next.reason) && !ABSENCE.has(current.reason)) return current;
  return next;
}

/** One refused request. */
export interface Rejection {
  prefix: string;
  status: number;
  reason: RejectionReason;
  kind: RejectionKind;
  method: string;
  /** The request target as received; the query is left out of the line. */
  path: string;
  /** The route's name, once one was resolved. */
  route?: string;
  expiredSecondsAgo?: number;
}

/** A value as it appears after `name=`: bare when it is printable ASCII with no space or quote, else a JSON string. */
function field(value: string): string {
  return /^[!#-~]+$/.test(value) ? value : JSON.stringify(value);
}

/**
 * The line, byte for byte as Rust's `rejection_log::line`:
 *
 * `<prefix>: rejected <status> reason=<code> kind=<kind> method=<m> path=<p>[ route=<r>][ expiredSecondsAgo=<n>]`
 */
export function rejectionLine(r: Rejection): string {
  const query = r.path.indexOf('?');
  const path = query === -1 ? r.path : r.path.slice(0, query);
  let out = `${r.prefix}: rejected ${r.status} reason=${r.reason} kind=${r.kind} method=${field(r.method)} path=${field(path)}`;
  if (r.route !== undefined) out += ` route=${field(r.route)}`;
  if (r.expiredSecondsAgo !== undefined) out += ` expiredSecondsAgo=${r.expiredSecondsAgo}`;
  return out;
}

/**
 * Log the line for a refused request: one warning, on by default (`logWarn`,
 * so a configured `logger` gets it as a warning).
 */
export function logRejection(
  req: IncomingMessage,
  status: number,
  refusal: Refusal | RejectionReason,
  kind: RejectionKind,
  route?: string,
): void {
  const { reason, expiredSecondsAgo } = typeof refusal === 'string' ? { reason: refusal, expiredSecondsAgo: undefined } : refusal;
  logWarn(rejectionLine({
    prefix: logPrefix(),
    status,
    reason,
    kind,
    method: req.method ?? 'GET',
    path: req.url ?? '/',
    route,
    expiredSecondsAgo,
  }));
}

/**
 * A `jose` verification error as the line names it, with how long ago an
 * expired token expired (`now` in seconds). Undefined for an error that is not
 * about the token (an unreachable key set). ⇄ Rust `oidc::Rejection::reason`.
 */
export function joseRefusal(err: unknown, nowSec: number): Refusal | undefined {
  const e = err as { code?: unknown; claim?: unknown; payload?: unknown };
  switch (e?.code) {
    case 'ERR_JWT_EXPIRED': {
      // jose throws this only after the signature verified, so `exp` is the
      // checked one; only the duration reaches the line, never a claim.
      const exp = (e.payload as { exp?: unknown } | undefined)?.exp;
      return typeof exp === 'number' && Number.isFinite(exp)
        ? { reason: 'token_expired', expiredSecondsAgo: Math.max(0, Math.floor(nowSec - exp)) }
        : { reason: 'token_expired' };
    }
    case 'ERR_JWT_CLAIM_VALIDATION_FAILED':
      switch (e.claim) {
        case 'iss': return { reason: 'issuer_mismatch' };
        case 'aud': return { reason: 'audience_mismatch' };
        case 'nbf': return { reason: 'token_not_yet_valid' };
        default: return { reason: 'claim_invalid' };
      }
    case 'ERR_JWT_INVALID':
    case 'ERR_JWS_INVALID':
      return { reason: 'token_malformed' };
    case 'ERR_JWS_SIGNATURE_VERIFICATION_FAILED':
      return { reason: 'bad_signature' };
    case 'ERR_JWKS_NO_MATCHING_KEY':
    case 'ERR_JWKS_MULTIPLE_MATCHING_KEYS':
      return { reason: 'unknown_key' };
    case 'ERR_JOSE_ALG_NOT_ALLOWED':
    case 'ERR_JOSE_NOT_SUPPORTED':
      return { reason: 'algorithm_not_allowed' };
    default:
      return undefined;
  }
}
