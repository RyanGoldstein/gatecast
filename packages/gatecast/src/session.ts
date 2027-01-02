/**
 * Session handoff: the `<prefix>/session` endpoint (`docs/SESSION.md`). The
 * decisions are `session-core.ts` (shared with Rust); this reads requests,
 * calls the signer and the verifier, and answers.
 * ⇄ Rust `gatecast_proxy::session`.
 */
import { logError } from './log.js';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { createPrivateKey, createPublicKey, randomUUID, sign as cryptoSign } from 'node:crypto';
import {
  DEFAULT_SESSION_COOKIE, DEFAULT_SESSION_TTL_SECONDS, MAX_SESSION_BODY_BYTES,
  sessionAssemble, sessionClearCookie, sessionCorsHeaders, sessionMintBody, sessionOriginAllowed,
  sessionRoute, sessionRouteByMethod, sessionSetCookie, sessionSigningInput, sessionTokenFromBody,
} from './session-core.js';
import { verifySignedAny } from './auth/plugins/signed.js';
import { normaliseAuth, type AuthSelector } from './auth/registry.js';

/** An anonymous token's `uid`: this, then a random UUID. ⇄ Rust `ANONYMOUS_PREFIX`. */
export const ANONYMOUS_PREFIX = 'anonymous:';
import { recordRefusal } from './telemetry.js';

/** Signs a token's signing input; returns the 64-byte Ed25519 signature. */
export type SessionSigner = (signingInput: Buffer) => Promise<Uint8Array> | Uint8Array;

export interface SessionMintOptions {
  /** Hosts where `POST` mints (exact, or `*.suffix`). */
  hosts: readonly string[];
  /**
   * Who may mint: an auth selector (e.g. `'oidc'`, reading the site's cookie).
   * Optional (`{ methods, required: false }`): a caller it verifies gets a
   * token naming them, anyone else an anonymous one (`anonymous:<uuid>`).
   * `false`: every token is anonymous.
   */
  auth: AuthSelector;
  /** The token's `aud`: the hosts' audience(s) it is good for. */
  audience: string | readonly string[];
  /** Default 900. */
  ttlSeconds?: number;
  /** The `kid` header, naming the signing key (for rotation). */
  keyId?: string;
  /** The signer: a KMS or HSM call, or `localEd25519Signer(pem)`. */
  sign: SessionSigner;
  /**
   * Claims copied from the caller's verified token into the session token, so
   * the hosts that accept it see them (`principal.claims`, through `signed`):
   * `'all'` — every claim except the token's own identity and expiry (`iss`,
   * `aud`, `exp`, `nbf`, `iat`, `jti`) — or a list of names. Default: none.
   * ⚠ The token becomes a cookie: one over ~3.8 KB is refused at mint (500)
   * rather than set and silently dropped by the browser.
   */
  claims?: 'all' | readonly string[];
}

export interface SessionAcceptOptions {
  /** Hosts where `PUT` accepts, `DELETE` clears and `OPTIONS` is the preflight. */
  hosts: readonly string[];
  /** The `aud` a token must carry to be accepted here. */
  audience: string;
  /** Public keys: Ed25519 JWKs, or base64 DER SPKI. Several for rotation. */
  keys: readonly (string | Record<string, unknown>)[];
  /** Origins allowed to `PUT`/`DELETE` cross-site, exactly. Empty: same-origin only. */
  origins?: readonly string[];
  /** Default `__Host-gatecast-session`. */
  cookieName?: string;
  /** Longest token lifetime accepted (`exp − iat`). Default 900. */
  maxLifetimeSec?: number;
  /** Clock tolerance. Default 60. */
  leewaySec?: number;
}

export interface SessionOptions {
  mint?: SessionMintOptions;
  accept?: SessionAcceptOptions;
}

/** The options, checked, with keys as JWKs. */
export interface ResolvedSession {
  mint?: SessionMintOptions & { audience: readonly string[]; ttlSeconds: number };
  accept?: Omit<SessionAcceptOptions, 'keys'> & { jwks: { keys: Record<string, unknown>[] }; cookieName: string; origins: readonly string[] };
}

/** A key as a JWK: a JWK as given, or base64 DER SPKI converted. */
export function sessionPublicKey(key: string | Record<string, unknown>): Record<string, unknown> {
  if (typeof key !== 'string') return key;
  const jwk = createPublicKey({ key: Buffer.from(key, 'base64'), format: 'der', type: 'spki' }).export({ format: 'jwk' }) as Record<string, unknown>;
  if (jwk.kty !== 'OKP' || jwk.crv !== 'Ed25519') throw new Error('session.accept.keys: a key is not Ed25519');
  return jwk;
}

/** A signer over a local Ed25519 private key (PEM, PKCS#8). */
export function localEd25519Signer(privateKeyPem: string): SessionSigner {
  const key = createPrivateKey(privateKeyPem);
  if (key.asymmetricKeyType !== 'ed25519') throw new Error('localEd25519Signer: the key is not Ed25519');
  return (input) => cryptoSign(null, input, key);
}

export function resolveSession(options: SessionOptions, routed = false): ResolvedSession {
  const out: ResolvedSession = {};
  if (options.mint) {
    const m = options.mint;
    if (!routed && !m.hosts?.length) throw new Error('session.mint.hosts is empty');
    if (typeof m.sign !== 'function') throw new Error('session.mint.sign must be a function');
    const audience = typeof m.audience === 'string' ? [m.audience] : [...m.audience];
    if (audience.length === 0 || audience.some((a) => typeof a !== 'string' || a === '')) throw new Error('session.mint.audience is empty');
    // Stated, never defaulted: `false` (every caller gets an anonymous token)
    // or an optional selector (a caller it verifies is named, anyone else is
    // anonymous) are choices a deployment makes on purpose.
    if (m.auth === undefined) throw new Error('session.mint.auth is required: who may mint (a selector; optional or false for anonymous tokens)');
    if (m.claims !== undefined && m.claims !== 'all') {
      if (!Array.isArray(m.claims) || m.claims.some((c) => typeof c !== 'string' || c === '')) throw new Error("session.mint.claims: 'all' or a list of claim names");
      const reserved = m.claims.find((c) => SESSION_RESERVED_CLAIMS.has(c) || c === 'uid');
      if (reserved) throw new Error(`session.mint.claims: ${reserved} is the token's own, never copied`);
    }
    out.mint = { ...m, audience, ttlSeconds: m.ttlSeconds ?? DEFAULT_SESSION_TTL_SECONDS };
  }
  if (options.accept) {
    const a = options.accept;
    if (!routed && !a.hosts?.length) throw new Error('session.accept.hosts is empty');
    if (!a.audience) throw new Error('session.accept.audience is required');
    if (!a.keys?.length) throw new Error('session.accept.keys is empty');
    out.accept = {
      ...a,
      jwks: { keys: a.keys.map(sessionPublicKey) },
      cookieName: a.cookieName ?? DEFAULT_SESSION_COOKIE,
      origins: a.origins ?? [],
    };
  }
  if (!out.mint && !out.accept) throw new Error('session needs mint, accept or both');
  return out;
}

/**
 * A route's `session` (`route-options.ts`): no host lists — the route's own
 * matching decides which requests reach it, and the method decides the rest.
 */
export function resolveRouteSession(options: { mint?: Omit<SessionMintOptions, 'hosts'>; accept?: Omit<SessionAcceptOptions, 'hosts'> }): ResolvedSession {
  return resolveSession({
    ...(options.mint ? { mint: { ...options.mint, hosts: [] } } : {}),
    ...(options.accept ? { accept: { ...options.accept, hosts: [] } } : {}),
  }, true);
}

function send(res: ServerResponse, status: number, headers: Record<string, string | string[]>, body?: string): void {
  res.writeHead(status, { 'cache-control': 'no-store', ...headers });
  res.end(body);
}

const json = (error: string) => JSON.stringify({ error });

function readBody(req: IncomingMessage, limit: number): Promise<Buffer | 'too-large'> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let size = 0;
    req.on('data', (c: Buffer) => {
      size += c.length;
      if (size > limit) { req.removeAllListeners('data'); req.resume(); resolve('too-large'); return; }
      chunks.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

/** A token's own identity and expiry: never copied into a session token. */
export const SESSION_RESERVED_CLAIMS: ReadonlySet<string> = new Set(['iss', 'aud', 'exp', 'nbf', 'iat', 'jti']);
/**
 * The longest session token minted: it becomes a cookie, and a browser drops a
 * cookie over 4096 bytes (name and attributes included) without saying so.
 */
export const MAX_SESSION_TOKEN_BYTES = 3800;

/** The caller's claims to copy (`session.mint.claims`), or undefined for none. */
export function copiedClaims(source: Record<string, unknown> | undefined, which: 'all' | readonly string[] | undefined): Record<string, unknown> | undefined {
  if (!source || which === undefined) return undefined;
  const names = which === 'all' ? Object.keys(source).filter((k) => !SESSION_RESERVED_CLAIMS.has(k) && k !== 'uid') : which;
  const out: Record<string, unknown> = {};
  for (const name of names) if (source[name] !== undefined) out[name] = source[name];
  return Object.keys(out).length > 0 ? out : undefined;
}

/**
 * Answer one request to the session path. `authenticate` runs the mint's auth
 * selector and gives the caller's principal id (undefined: refused; throws:
 * could not be checked).
 */
export async function handleSession(
  req: IncomingMessage,
  res: ServerResponse,
  session: ResolvedSession,
  authenticate: (selector: AuthSelector) => Promise<{ id: string; claims?: Record<string, unknown> } | undefined | 'unavailable'>,
  routed = false,
): Promise<void> {
  const host = String(req.headers.host ?? '');
  // A route's session: the route already matched; the method decides.
  const route = routed
    ? sessionRouteByMethod(req.method ?? 'GET', session.mint !== undefined, session.accept !== undefined)
    : sessionRoute(req.method ?? 'GET', host, session.mint?.hosts ?? [], session.accept?.hosts ?? []);
  const origin = typeof req.headers.origin === 'string' ? req.headers.origin : undefined;
  switch (route.kind) {
    case 'not-served':
      return send(res, 404, { 'content-type': 'application/json' }, json('Not found'));
    case 'method-not-allowed':
      return send(res, 405, { 'content-type': 'application/json', allow: route.allow }, json('Method not allowed'));
    case 'mint': {
      const mint = session.mint!;
      const { methods, required } = normaliseAuth(mint.auth, undefined);
      const caller = methods.length > 0 ? await authenticate(mint.auth) : undefined;
      let uid: string;
      let claims: Record<string, unknown> | undefined;
      if (caller !== undefined && caller !== 'unavailable') {
        uid = caller.id;
        claims = copiedClaims(caller.claims, mint.claims);
      }
      // Optional: anyone it did not verify gets an anonymous token. ⇄ Rust.
      else if (!required) uid = `${ANONYMOUS_PREFIX}${randomUUID()}`;
      else if (caller === 'unavailable') return send(res, 503, { 'content-type': 'application/json' }, json('Service unavailable'));
      else return send(res, 401, { 'content-type': 'application/json' }, json('Unauthorized'));
      const iat = Math.floor(Date.now() / 1000);
      const exp = iat + mint.ttlSeconds;
      const input = sessionSigningInput(mint.keyId, mint.audience, uid, iat, exp, claims);
      let signature: Buffer;
      try {
        signature = Buffer.from(await mint.sign(Buffer.from(input)));
      } catch (err) {
        // A signer that could not sign (a KMS call, say): never a short token. ⇄ Rust.
        logError(`session: signing failed: ${err instanceof Error ? err.message : String(err)}`);
        return send(res, 503, { 'content-type': 'application/json' }, json('Service unavailable'));
      }
      const token = sessionAssemble(input, signature);
      if (token.length > MAX_SESSION_TOKEN_BYTES) {
        logError(`session: a ${token.length}-byte token would exceed the cookie limit (${MAX_SESSION_TOKEN_BYTES}); copy fewer claims (session.mint.claims)`);
        return send(res, 500, { 'content-type': 'application/json' }, json('Session token too large'));
      }
      return send(res, 200, { 'content-type': 'application/json' }, sessionMintBody(token, exp));
    }
    default: {
      const accept = session.accept!;
      if (!sessionOriginAllowed(origin, accept.origins)) return send(res, 403, { 'content-type': 'application/json' }, json('Forbidden'));
      const cors = Object.fromEntries(sessionCorsHeaders(origin, route.kind === 'preflight'));
      if (route.kind === 'preflight') return send(res, 204, cors);
      if (route.kind === 'clear') return send(res, 204, { ...cors, 'set-cookie': sessionClearCookie(accept.cookieName) });
      const type = String(req.headers['content-type'] ?? '').split(';')[0].trim().toLowerCase();
      if (type !== 'application/json') return send(res, 415, { ...cors, 'content-type': 'application/json' }, json('Unsupported media type'));
      const body = await readBody(req, MAX_SESSION_BODY_BYTES);
      if (body === 'too-large') {
        recordRefusal('body_too_large');
        return send(res, 413, { ...cors, 'content-type': 'application/json' }, json('Payload too large'));
      }
      const token = sessionTokenFromBody(body);
      if (!token) return send(res, 401, { ...cors, 'content-type': 'application/json' }, json('Unauthorized'));
      const now = Math.floor(Date.now() / 1000);
      const verdict = await verifySignedAny(token, accept.jwks.keys, {
        audience: accept.audience,
        maxLifetimeSec: accept.maxLifetimeSec ?? DEFAULT_SESSION_TTL_SECONDS,
        leewaySec: accept.leewaySec ?? 60,
        userClaim: 'uid',
      }, now);
      if (!verdict.ok) {
        const status = verdict.reason === 'unexpected audience' ? 403 : 401;
        return send(res, status, { ...cors, 'content-type': 'application/json' }, json(status === 403 ? 'Forbidden' : 'Unauthorized'));
      }
      const exp = (JSON.parse(Buffer.from(token.split('.')[1], 'base64url').toString()) as { exp: number }).exp;
      return send(res, 204, { ...cors, 'set-cookie': sessionSetCookie(accept.cookieName, token, Math.max(0, exp - now)) });
    }
  }
}
