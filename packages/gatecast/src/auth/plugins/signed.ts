import type { IncomingMessage } from 'node:http';
import type { AuthPlugin, AuthPluginContext, AuthResult } from '../types.js';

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
}

export interface SignedPolicy {
  audience: string;
  maxLifetimeSec: number;
  leewaySec: number;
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
): Promise<{ ok: true; principal: NonNullable<AuthResult> } | { ok: false; reason: string }> {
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
    return { ok: false, reason: err instanceof Error ? err.message : String(err) };
  }
  const { exp, iat, nbf, aud, sub } = payload;
  if (typeof exp !== 'number' || typeof iat !== 'number') return { ok: false, reason: 'no numeric exp and iat' };
  if (exp <= iat || exp - iat > policy.maxLifetimeSec) return { ok: false, reason: 'lifetime exceeds the policy' };
  if (nowSec - policy.leewaySec >= exp) return { ok: false, reason: 'expired' };
  if (nowSec + policy.leewaySec < iat) return { ok: false, reason: 'issued in the future' };
  if (typeof nbf === 'number' && nowSec + policy.leewaySec < nbf) return { ok: false, reason: 'not yet valid' };
  if (!audienceContains(aud, policy.audience)) return { ok: false, reason: 'unexpected audience' };
  return {
    ok: true,
    principal: {
      id: `anonymous:${policy.audience}`,
      claims: typeof sub === 'string' ? { via: 'signed', sub } : { via: 'signed' },
    },
  };
}

function tokenFrom(req: IncomingMessage): string | undefined {
  const header = req.headers['authorization'];
  if (typeof header !== 'string' || header.length <= SCHEME.length) return undefined;
  return header.slice(0, SCHEME.length).toLowerCase() === SCHEME ? header.slice(SCHEME.length).trim() : undefined;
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
    const token = tokenFrom(req);
    if (!token) return null;
    const result = await verifySigned(token, { keys }, {
      audience,
      maxLifetimeSec: ctx.config.maxLifetimeSec ?? SIGNED_DEFAULT_LIFETIME_SEC,
      leewaySec: ctx.config.leewaySec ?? 60,
    }, Math.floor(Date.now() / 1000));
    if (!result.ok) {
      ctx.log.error('signed token refused:', result.reason);
      return null;
    }
    return result.principal;
  },
};

export default plugin;
