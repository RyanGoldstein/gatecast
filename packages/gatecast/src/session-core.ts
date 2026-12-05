/**
 * Session handoff (`docs/SESSION.md`): the pure part — which request is which,
 * the token's exact bytes, the cookie and CORS headers, and removing the
 * cookie from what is forwarded. The signing and the verification are the
 * caller's (a signer callback; `verifySigned`).
 *
 * ⚠ The SAME functions as Rust's `gatecast_core::session`, held to the shared
 * corpus `test/fixtures/session.json`.
 */

/** Default cookie name: `__Host-` makes the browser enforce host-only, `Secure` and `Path=/`. */
export const DEFAULT_SESSION_COOKIE = '__Host-gatecast-session';
/** Default token lifetime. */
export const DEFAULT_SESSION_TTL_SECONDS = 900;
/** The largest accepted `PUT` body. */
export const MAX_SESSION_BODY_BYTES = 4096;

export type SessionRoute =
  | { kind: 'mint' | 'accept' | 'clear' | 'preflight' | 'not-served' }
  | { kind: 'method-not-allowed'; allow: string };

/** A host pattern: exact, or `*.` followed by a suffix (one label or more). */
export function hostMatches(pattern: string, host: string): boolean {
  const h = host.split(':')[0].toLowerCase();
  const p = pattern.toLowerCase();
  if (p.startsWith('*.')) {
    const suffix = p.slice(2);
    return h.length > suffix.length + 1 && h.endsWith(`.${suffix}`);
  }
  return h === p;
}

/** Route a request by host and method. Mint hosts win when a host is on both lists. */
export function sessionRoute(method: string, host: string, mintHosts: readonly string[], acceptHosts: readonly string[]): SessionRoute {
  if (mintHosts.some((p) => hostMatches(p, host))) {
    return method === 'POST' ? { kind: 'mint' } : { kind: 'method-not-allowed', allow: 'POST' };
  }
  if (acceptHosts.some((p) => hostMatches(p, host))) {
    switch (method) {
      case 'PUT': return { kind: 'accept' };
      case 'DELETE': return { kind: 'clear' };
      case 'OPTIONS': return { kind: 'preflight' };
      default: return { kind: 'method-not-allowed', allow: 'PUT, DELETE, OPTIONS' };
    }
  }
  return { kind: 'not-served' };
}

/**
 * A route's session (the route already matched the request): POST mints when
 * it mints; PUT, DELETE and OPTIONS are the accept side's when it accepts.
 * Anything else is 405 with the methods it serves. ⇄ Rust `route_by_method`.
 */
export function sessionRouteByMethod(method: string, mints: boolean, accepts: boolean): SessionRoute {
  if (mints && method === 'POST') return { kind: 'mint' };
  if (accepts) {
    switch (method) {
      case 'PUT': return { kind: 'accept' };
      case 'DELETE': return { kind: 'clear' };
      case 'OPTIONS': return { kind: 'preflight' };
    }
  }
  const allow = [...(mints ? ['POST'] : []), ...(accepts ? ['PUT', 'DELETE', 'OPTIONS'] : [])].join(', ');
  return allow === '' ? { kind: 'not-served' } : { kind: 'method-not-allowed', allow };
}

/** No `Origin` (not a cross-site browser call), or one on the list exactly. */
export function sessionOriginAllowed(origin: string | undefined, allowed: readonly string[]): boolean {
  return origin === undefined || allowed.includes(origin);
}

/** CORS response headers for an allowed `origin` (none without one). */
export function sessionCorsHeaders(origin: string | undefined, preflight: boolean): [string, string][] {
  if (origin === undefined) return [];
  const out: [string, string][] = [
    ['access-control-allow-origin', origin],
    ['access-control-allow-credentials', 'true'],
    ['vary', 'Origin'],
  ];
  if (preflight) {
    out.push(['access-control-allow-methods', 'PUT, DELETE'], ['access-control-allow-headers', 'content-type'], ['access-control-max-age', '600']);
  }
  return out;
}

const b64url = (bytes: Buffer | string) => Buffer.from(bytes).toString('base64url');

/** The JWS signing input (`header.payload`): the bytes a signer signs. Keys in a fixed order. */
export function sessionSigningInput(kid: string | undefined, audience: readonly string[], uid: string, iat: number, exp: number, claims?: Record<string, unknown>): string {
  const header = JSON.stringify({ alg: 'EdDSA', typ: 'JWT', ...(kid !== undefined ? { kid } : {}) });
  // Copied claims first: the session's own aud, uid, iat and exp always win.
  const payload = JSON.stringify({ ...claims, aud: audience.length === 1 ? audience[0] : [...audience], uid, iat, exp });
  return `${b64url(header)}.${b64url(payload)}`;
}

/** The token: the signing input and its signature. */
export function sessionAssemble(signingInput: string, signature: Buffer): string {
  return `${signingInput}.${b64url(signature)}`;
}

/** The mint response body. */
export function sessionMintBody(token: string, exp: number): string {
  return `{"token":${JSON.stringify(token)},"expiresAt":${exp * 1000}}`;
}

export function sessionSetCookie(name: string, token: string, maxAge: number): string {
  return `${name}=${token}; Path=/; HttpOnly; Secure; SameSite=Strict; Max-Age=${maxAge}`;
}

export function sessionClearCookie(name: string): string {
  return `${name}=; Path=/; HttpOnly; Secure; SameSite=Strict; Max-Age=0`;
}

/** The token in a `PUT` body `{"token": "…"}`, or undefined. */
export function sessionTokenFromBody(body: Buffer): string | undefined {
  let value: unknown;
  try {
    value = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(body));
  } catch {
    return undefined;
  }
  if (!value || typeof value !== 'object' || Array.isArray(value)) return undefined;
  const token = (value as Record<string, unknown>).token;
  return typeof token === 'string' && token !== '' ? token : undefined;
}

/** The value of cookie `name` in a `Cookie` header. */
export function cookieValue(header: string, name: string): string | undefined {
  for (const raw of header.split(';')) {
    const pair = raw.trim();
    const at = pair.indexOf('=');
    if (at >= 0 && pair.slice(0, at) === name) return pair.slice(at + 1);
  }
  return undefined;
}

/** A `Cookie` header without cookie `name`; undefined when nothing is left. */
export function stripCookie(header: string, name: string): string | undefined {
  const kept = header.split(';').map((p) => p.trim()).filter((pair) => {
    if (pair === '') return false;
    const at = pair.indexOf('=');
    return (at < 0 ? pair : pair.slice(0, at)) !== name;
  });
  return kept.length > 0 ? kept.join('; ') : undefined;
}
