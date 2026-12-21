import { cookieValue } from '../../session-core.js';
import type { IncomingMessage } from 'node:http';
import type { AuthPlugin, AuthPluginContext, AuthResult } from '../types.js';
import { joseRefusal, type Refusal } from '../../rejection-log.js';

/**
 * `signed` — provenance without a user.
 *
 * For pages with no signed-in user (a public page posting telemetry, a widget):
 * the APPLICATION mints a short-lived EdDSA (Ed25519) JWT and the page sends it
 * as `Authorization: Signed <token>`. The gateway verifies it against public
 * keys only, so it can check provenance but never mint it — a leaked gateway
 * configuration cannot forge tokens. It proves "came from our page", not who:
 * the principal is `anonymous:<audience>` with `{ via: 'signed', sub? }`, never
 * a user. Replay within the token's lifetime is accepted by design.
 *
 * Rules (⇄ `gatecast_core::oidc::verify_signed`): EdDSA only; `exp` and `iat`
 * required; the token's own lifetime `exp − iat` at most `maxLifetimeSec`; not
 * expired, not issued in the future, `nbf` honoured; `aud` names `audience`.
 *
 * Compose with OIDC for "a user if signed in, else a page we vouch for":
 * `{ methods: ['oidc', 'signed'], required: false }`.
 */
export interface SignedConfig {
  /** Ed25519 public keys as JWKs (`kty: OKP`, `crv: Ed25519`). **Activates the plugin.** */
  keys?: readonly Record<string, unknown>[];
  /** Required `aud`: this gateway. **Required with `keys`.** */
  audience?: string;
  /** Longest lifetime (`exp − iat`) a token may declare. Default 300 (five minutes). */
  maxLifetimeSec?: number;
  /** Clock tolerance in seconds. Default 60. */
  leewaySec?: number;
  /**
   * The principal is this claim's value (`uid` for a session handoff,
   * docs/SESSION.md) instead of `anonymous:<audience>`. A token without it is
   * refused, never made anonymous.
   */
  userClaim?: string;
  /** Also read the token from this cookie (a session handoff's), beside `Authorization: Signed …`. */
  cookieName?: string;
}

export interface SignedPolicy {
  audience: string;
  maxLifetimeSec: number;
  leewaySec: number;
  userClaim?: string;
}

export const SIGNED_DEFAULT_LIFETIME_SEC = 300;
const SCHEME = 'signed ';

interface JoseModule {
  jwtVerify(token: string, key: unknown, options: object): Promise<{ payload: Record<string, unknown> }>;
  createLocalJWKSet(jwks: object): unknown;
}
let jose: JoseModule | undefined;
async function loadJose(): Promise<JoseModule> {
  jose ??= (await import('jose')) as unknown as JoseModule;
  return jose;
}

/** A refusal: the reason in words (for the plugin's own log) and as the rejection line's code. */
export interface SignedRefusal {
  ok: false;
  reason: string;
  refusal: Refusal;
}

export type SignedVerdict = { ok: true; principal: NonNullable<AuthResult> } | SignedRefusal;

function audienceContains(aud: unknown, expected: string): boolean {
  return aud === expected || (Array.isArray(aud) && aud.includes(expected));
}

/**
 * Verify one token. Returns the principal, or the reason it was refused.
 * `nowSec` is supplied so expiry is testable without the wall clock.
 */
export async function verifySigned(
  token: string,
  jwks: { keys: readonly object[] },
  policy: SignedPolicy,
  nowSec: number,
): Promise<SignedVerdict> {
  const mod = await loadJose();
  let payload: Record<string, unknown>;
  try {
    // ⚠ EdDSA only: an RS/ES/HS/none header is refused before any key is used.
    ({ payload } = await mod.jwtVerify(token, mod.createLocalJWKSet(jwks), {
      algorithms: ['EdDSA'],
      currentDate: new Date(nowSec * 1000),
      clockTolerance: policy.leewaySec,
    }));
  } catch (err) {
    return {
      ok: false,
      reason: err instanceof Error ? err.message : String(err),
      refusal: joseRefusal(err, nowSec) ?? { reason: 'credential_rejected' },
    };
  }
  const { exp, iat, nbf, aud, sub } = payload;
  if (typeof exp !== 'number' || typeof iat !== 'number') return { ok: false, reason: 'no numeric exp and iat', refusal: { reason: 'claim_missing' } };
  if (exp <= iat || exp - iat > policy.maxLifetimeSec) return { ok: false, reason: 'lifetime exceeds the policy', refusal: { reason: 'lifetime_too_long' } };
  if (nowSec - policy.leewaySec >= exp) {
    return { ok: false, reason: 'expired', refusal: { reason: 'token_expired', expiredSecondsAgo: Math.max(0, Math.floor(nowSec - exp)) } };
  }
  if (nowSec + policy.leewaySec < iat) return { ok: false, reason: 'issued in the future', refusal: { reason: 'token_not_yet_valid' } };
  if (typeof nbf === 'number' && nowSec + policy.leewaySec < nbf) return { ok: false, reason: 'not yet valid', refusal: { reason: 'token_not_yet_valid' } };
  if (!audienceContains(aud, policy.audience)) return { ok: false, reason: 'unexpected audience', refusal: { reason: 'audience_mismatch' } };
  let id = `anonymous:${policy.audience}`;
  if (policy.userClaim) {
    const user = payload[policy.userClaim];
    if (typeof user !== 'string' || user === '') return { ok: false, reason: 'no usable principal claim', refusal: { reason: 'claim_missing' } };
    id = user;
  }
  // Every claim the token carries but its own audience and times: a session
  // token's copied claims (`session.mint.claims`) reach the route this way.
  const claims: Record<string, unknown> = {};
  for (const [name, value] of Object.entries(payload)) {
    if (!['aud', 'exp', 'iat', 'nbf'].includes(name)) claims[name] = value;
  }
  if (typeof sub !== 'string') delete claims.sub;
  return { ok: true, principal: { id, claims: { ...claims, via: 'signed' } } };
}

/** Reasons that mean the signature never verified with that key. */
const KEY_MISS = new Set(['signature verification failed', 'no applicable key found in the JSON Web Key Set']);

/**
 * `verifySigned` against each key on its own, so a set of raw keys (no `kid`,
 * as a rotation list of public keys arrives) verifies a token whatever `kid`
 * it names. A key with a DIFFERENT `kid` is skipped; one without is tried.
 * The signature is still required. The first key that verifies the signature
 * decides; otherwise the last refusal. ⇄ Rust `verify_signed_any`.
 */
export async function verifySignedAny(
  token: string,
  keys: readonly Record<string, unknown>[],
  policy: SignedPolicy,
  nowSec: number,
): Promise<SignedVerdict> {
  let kid: unknown;
  try {
    kid = (JSON.parse(Buffer.from(token.split('.')[0] ?? '', 'base64url').toString()) as { kid?: unknown }).kid;
  } catch {
    kid = undefined;
  }
  let last: SignedRefusal = { ok: false, reason: 'no key verified the token', refusal: { reason: 'unknown_key' } };
  for (const key of keys) {
    if (typeof kid === 'string' && key.kid !== undefined && key.kid !== kid) continue;
    const attempt = typeof kid === 'string' && key.kid === undefined ? { ...key, kid } : key;
    const verdict = await verifySigned(token, { keys: [attempt] }, policy, nowSec);
    if (verdict.ok || !KEY_MISS.has(verdict.reason)) return verdict;
    last = verdict;
  }
  return last;
}

function tokenFrom(req: IncomingMessage, cookieName: string | undefined): string | undefined {
  const header = req.headers['authorization'];
  if (typeof header === 'string' && header.length > SCHEME.length && header.slice(0, SCHEME.length).toLowerCase() === SCHEME) {
    return header.slice(SCHEME.length).trim();
  }
  const cookie = req.headers.cookie;
  return cookieName && typeof cookie === 'string' ? cookieValue(cookie, cookieName) : undefined;
}

const plugin: AuthPlugin<SignedConfig> = {
  name: 'signed',
  description: 'Short-lived EdDSA tokens minted by the application — provenance without a user',
  priority: 30,

  canActivate(ctx: AuthPluginContext<SignedConfig>): boolean {
    return Boolean(ctx.config.keys?.length);
  },

  async authenticate(req: IncomingMessage, ctx: AuthPluginContext<SignedConfig>): Promise<AuthResult> {
    const { keys, audience } = ctx.config;
    if (!keys?.length || !audience) {
      ctx.log.error('signed: keys and audience are both required — rejecting');
      return null;
    }
    const token = tokenFrom(req, ctx.config.cookieName || undefined);
    if (!token) {
      ctx.noteRefusal?.('token_missing');
      return null;
    }
    const result = await verifySignedAny(token, keys, {
      audience,
      maxLifetimeSec: ctx.config.maxLifetimeSec ?? SIGNED_DEFAULT_LIFETIME_SEC,
      leewaySec: ctx.config.leewaySec ?? 60,
      userClaim: ctx.config.userClaim || undefined,
    }, Math.floor(Date.now() / 1000));
    if (!result.ok) {
      ctx.log.error('signed token refused:', result.reason);
      ctx.noteRefusal?.(result.refusal.reason, result.refusal);
      return null;
    }
    return result.principal;
  },
};

export default plugin;
