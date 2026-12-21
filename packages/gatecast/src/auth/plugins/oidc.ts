import type { IncomingMessage } from 'node:http';
import type { AuthPlugin, AuthPluginContext, AuthResult } from '../types.js';
import { joseRefusal } from '../../rejection-log.js';

/**
 * Configuration for the `OidcConfig` consumer.
 *
 * OIDC/JWT bearer verification against a JWKS endpoint.
 */
export interface OidcConfig {
  /** JWKS endpoint. **Activates the plugin.** (was `JWKS_URI`) */
  jwksUri?: string;
  /** Required `iss`. Unset means unchecked. (was `JWT_ISSUER`) */
  issuer?: string;
  /** Required `aud`. Unset means unchecked. (was `JWT_AUDIENCE`) */
  audience?: string;
  /** Claim carrying the principal id. Default: `uid`. (was `JWT_USER_CLAIM`) */
  userClaim?: string;
  /** Permitted credential transports. Default: everything except `query` — a token in a URL reaches access logs, history and Referer. (was `JWT_TOKEN_SOURCES`) */
  tokenSources?: readonly string[];
  /** Cookie carrying the token, for the `cookie` source. (was `JWT_COOKIE`) */
  cookieName?: string;
  /** Query parameter, for the `query` source. (was `JWT_QUERY_PARAM`) */
  queryParam?: string;
  /** Header name, for the `header` source. (was `JWT_HEADER`) */
  headerName?: string;
  /** `Sec-WebSocket-Protocol` prefix. The only way to authenticate a browser WebSocket without a URL token. (was `JWT_SUBPROTOCOL_PREFIX`) */
  subprotocolPrefix?: string;
}

import {
  DEFAULT_SUBPROTOCOL_PREFIX,
  extractToken,
  parseTokenSources,
  unknownTokenSources,
  type TokenSourceOptions,
} from '../token-sources.js';

/**
 * OIDC / JWT bearer authentication.
 *
 * Verifies a JWT against a remote JWKS and returns the token's claims as the
 * principal. The JWKS is fetched once and cached for the life of the process by
 * `jose`'s own cache.
 *
 * Requires `jose`, declared as an optional peer dependency and imported lazily so
 * consumers using a different scheme never pay for it.
 *
 * Configuration:
 *   JWKS_URI        — JWKS endpoint (required)
 *   JWT_ISSUER      — expected `iss`
 *   JWT_AUDIENCE    — expected `aud`
 *   JWT_USER_CLAIM  — claim holding the user id (default: `uid`)
 *
 * Credential transport (see `token-sources.ts`):
 *   JWT_TOKEN_SOURCES      — permitted transports, comma-separated. Default:
 *                            `bearer,cookie,subprotocol,header` — everything but
 *                            `query`, which leaks tokens into logs.
 *   JWT_COOKIE             — cookie name        (default: `access_token`)
 *   JWT_QUERY_PARAM        — query parameter    (default: `access_token`)
 *   JWT_HEADER             — custom header      (default: `x-access-token`)
 *   JWT_SUBPROTOCOL_PREFIX — WS subprotocol     (default: `bearer.`)
 */

/** Minimal shape of the parts of `jose` we use, so the lazy import stays typed. */
interface JoseModule {
  createRemoteJWKSet(
    url: URL,
    options?: Record<symbol, unknown>,
  ): (...args: never[]) => unknown;
  jwtVerify(
    token: string,
    key: unknown,
    options?: { issuer?: string; audience?: string },
  ): Promise<{ payload: Record<string, unknown> }>;
  jwksCache: symbol;
}

const DEFAULT_USER_CLAIM = 'uid';

let jose: JoseModule | undefined;
/**
 * Remote JWKS per issuer URI.
 *
 * A Map, not a single slot. It used to hold one, keyed by the last URI seen —
 * fine while every route shared one issuer, and quietly catastrophic once
 * `RouteHandler.authConfig` let two routes carry different `jwksUri` values:
 * each request would evict the other's key set and rebuild it, turning a cached
 * lookup into a fetch against the identity provider on every single request.
 *
 * Unbounded, which is safe here because the keys come from configuration a
 * deployment wrote, not from anything a caller can influence.
 */
const jwksByUri = new Map<string, unknown>();

async function loadJose(): Promise<JoseModule> {
  if (!jose) {
    jose = (await import('jose')) as unknown as JoseModule;
  }
  return jose;
}

/** Build (once per URI) the remote JWKS. */
async function getJwks(uri: string): Promise<unknown> {
  const cached = jwksByUri.get(uri);
  if (cached) return cached;
  const mod = await loadJose();
  const built = mod.createRemoteJWKSet(new URL(uri), { [mod.jwksCache]: {} });
  jwksByUri.set(uri, built);
  return built;
}

/** Read the permitted credential transports from configuration, once. */
let warnedUnknown = false;

function tokenOptions(ctx: AuthPluginContext<OidcConfig>): TokenSourceOptions {
  const raw = ctx.config.tokenSources;

  if (!warnedUnknown) {
    const unknown = unknownTokenSources(raw);
    if (unknown.length > 0) {
      // Dropped rather than accepted: a typo must never widen what is trusted.
      ctx.log.warn(`ignoring unknown tokenSources entries: ${unknown.join(', ')}`);
    }
    warnedUnknown = true;
  }

  const options: TokenSourceOptions = {
    subprotocolPrefix: ctx.config.subprotocolPrefix ?? DEFAULT_SUBPROTOCOL_PREFIX,
  };
  // Only set when tokenSources is present — otherwise leave it unset so
  // extractToken falls back to the server-wide default.
  const allow = parseTokenSources(raw);
  if (allow !== undefined) options.allow = allow;
  const cookieName = ctx.config.cookieName;
  if (cookieName) options.cookieName = cookieName;
  const queryParam = ctx.config.queryParam;
  if (queryParam) options.queryParam = queryParam;
  const headerName = ctx.config.headerName;
  if (headerName) options.headerName = headerName;
  return options;
}

/** jose error codes that mean "this token is not acceptable" rather than "could not check". */
const TOKEN_ERRORS = new Set([
  'ERR_JWT_EXPIRED', 'ERR_JWT_CLAIM_VALIDATION_FAILED', 'ERR_JWT_INVALID', 'ERR_JWS_INVALID',
  'ERR_JWS_SIGNATURE_VERIFICATION_FAILED', 'ERR_JWKS_NO_MATCHING_KEY', 'ERR_JWKS_MULTIPLE_MATCHING_KEYS',
  'ERR_JOSE_ALG_NOT_ALLOWED', 'ERR_JOSE_NOT_SUPPORTED',
]);

const plugin: AuthPlugin<OidcConfig> = {
  name: 'oidc',
  description: 'JWT bearer authentication against a remote OIDC JWKS',
  priority: 10,

  canActivate(ctx: AuthPluginContext<OidcConfig>): boolean {
    return Boolean(ctx.config.jwksUri);
  },

  async authenticate(req: IncomingMessage, ctx: AuthPluginContext<OidcConfig>): Promise<AuthResult> {
    const uri = ctx.config.jwksUri;
    if (!uri) {
      ctx.log.error('JWKS_URI is not configured — rejecting');
      return null;
    }

    const extracted = extractToken(req, tokenOptions(ctx));
    if (!extracted) {
      ctx.noteRefusal?.('token_missing');
      return null;
    }
    const { token } = extracted;

    const mod = await loadJose();
    const keys = await getJwks(uri);

    const issuer = ctx.config.issuer;
    const audience = ctx.config.audience;

    let payload: Record<string, unknown>;
    try {
      ({ payload } = await mod.jwtVerify(token, keys, { issuer, audience }));
    } catch (err) {
      // A token problem (expired, forged, wrong claims, no matching key) is a
      // refusal: null → 401. Anything else — the JWKS timing out, failing to
      // fetch, or answering with something that is not a key set — means the
      // token could not be CHECKED: rethrown so the registry answers 503
      // (⇄ Rust's Outcome::Unavailable). Logged without the token itself.
      const code = (err as { code?: unknown }).code;
      if (typeof code === 'string' && TOKEN_ERRORS.has(code)) {
        ctx.log.error('JWT verification failed:', err instanceof Error ? err.message : err);
        const refusal = joseRefusal(err, Date.now() / 1000);
        if (refusal) ctx.noteRefusal?.(refusal.reason, refusal);
        return null;
      }
      throw err;
    }

    const claim = ctx.config.userClaim ?? DEFAULT_USER_CLAIM;
    const id = payload[claim];
    if (typeof id !== 'string' || id.length === 0) {
      ctx.log.error(`verified token has no usable "${claim}" claim`);
      ctx.noteRefusal?.('claim_missing');
      return null;
    }

    return { id, claims: payload, token };
  },
};

export default plugin;
