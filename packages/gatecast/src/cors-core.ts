/**
 * A route's `cors` option (`docs/CORS.md`): which origins may call it from a
 * browser, and the headers that say so. gatecast answers a CORS preflight
 * itself, before authentication (a preflight never carries credentials), and
 * adds the response headers for an allowed origin. ⇄ Rust
 * `gatecast_core::cors`, held to `test/fixtures/cors.json` for hostname lists;
 * RegExp and custom checks are TypeScript's.
 */
import type { IncomingMessage } from 'node:http';
import { hostMatches } from './session-core.js';

/** The methods a preflight allows when `methods` is not set. ⇄ Rust `DEFAULT_METHODS`. */
export const DEFAULT_CORS_METHODS: readonly string[] = ['GET', 'HEAD', 'POST', 'PUT', 'PATCH', 'DELETE'];

export type CorsOriginCheck = (origin: string, req: IncomingMessage) => boolean | Promise<boolean>;

/** `cors` on a route. */
export interface CorsOption {
  /**
   * Who may call: hostnames (exact, or `*.suffix`) an `https://` origin may
   * have, and RegExps tested against the whole origin — or a function that
   * decides.
   */
  origins: readonly (string | RegExp)[] | CorsOriginCheck;
  /** Methods a preflight allows. Default GET, HEAD, POST, PUT, PATCH, DELETE. */
  methods?: readonly string[];
  /** Request headers a preflight allows. Default: those it asks for. */
  headers?: readonly string[];
  /** Response headers a page may read. */
  exposeHeaders?: readonly string[];
  /** Allow cookies (`Access-Control-Allow-Credentials`). Default false. */
  credentials?: boolean;
  /** How long a browser may cache a preflight, in seconds. */
  maxAge?: number;
}

export interface CorsPolicy {
  hostnames: readonly string[];
  patterns: readonly RegExp[];
  check?: CorsOriginCheck;
  methods: readonly string[];
  headers?: readonly string[];
  exposeHeaders: readonly string[];
  credentials: boolean;
  maxAge?: number;
}

const CORS_FIELDS = new Set(['origins', 'methods', 'headers', 'exposeHeaders', 'credentials', 'maxAge']);

/** Every hostname one or `*.suffix`. ⚠ `*` alone is refused: it would allow every site. ⇄ Rust `check_hostnames`. */
export function checkCorsHostnames(hostnames: readonly string[]): void {
  for (const origin of hostnames) {
    const host = origin.startsWith('*.') ? origin.slice(2) : origin;
    const valid = host !== '' && host.split('.').every((label) => /^[A-Za-z0-9-]+$/.test(label));
    if (!valid) throw new Error(`cors.origins: ${JSON.stringify(origin)} is not a hostname or *.suffix`);
  }
}

/** Checked. */
export function resolveCors(option: CorsOption): CorsPolicy {
  for (const field of Object.keys(option)) if (!CORS_FIELDS.has(field)) throw new Error(`cors: unknown field ${JSON.stringify(field)}`);
  const strings = (v: unknown, field: string): string[] | undefined => {
    if (v === undefined) return undefined;
    if (!Array.isArray(v) || !v.every((s) => typeof s === 'string')) throw new Error(`cors.${field} must be a list of strings`);
    return [...v];
  };
  let hostnames: string[] = [];
  let patterns: RegExp[] = [];
  let check: CorsOriginCheck | undefined;
  if (typeof option.origins === 'function') check = option.origins;
  else if (Array.isArray(option.origins)) {
    hostnames = option.origins.filter((o): o is string => typeof o === 'string');
    patterns = option.origins.filter((o): o is RegExp => o instanceof RegExp);
    if (hostnames.length + patterns.length !== option.origins.length) throw new Error('cors.origins: each entry is a hostname or a RegExp');
    checkCorsHostnames(hostnames);
  } else throw new Error('cors.origins is required');
  if (option.credentials !== undefined && typeof option.credentials !== 'boolean') throw new Error('cors.credentials must be true or false');
  if (option.maxAge !== undefined && (!Number.isInteger(option.maxAge) || option.maxAge < 0)) throw new Error('cors.maxAge must be whole seconds');
  return {
    hostnames, patterns, check,
    methods: (strings(option.methods, 'methods') ?? [...DEFAULT_CORS_METHODS]).map((m) => m.toUpperCase()),
    headers: strings(option.headers, 'headers'),
    exposeHeaders: strings(option.exposeHeaders, 'exposeHeaders') ?? [],
    credentials: option.credentials ?? false,
    maxAge: option.maxAge,
  };
}

/** Whether `origin` is `https://` on one of `hostnames`. ⇄ Rust `origin_allowed`. */
export function corsOriginAllowed(origin: string, hostnames: readonly string[]): boolean {
  if (!origin.startsWith('https://')) return false;
  const rest = origin.slice('https://'.length);
  if (/[/?#@]/.test(rest)) return false;
  const host = rest.split(':')[0];
  return host !== '' && hostnames.some((pattern) => hostMatches(pattern, host));
}

/** Whether the policy allows `origin`: a hostname, a pattern, or the check. */
export async function corsAllows(policy: CorsPolicy, origin: string, req: IncomingMessage): Promise<boolean> {
  if (corsOriginAllowed(origin, policy.hostnames)) return true;
  if (policy.patterns.some((p) => { p.lastIndex = 0; return p.test(origin); })) return true;
  return policy.check ? Boolean(await policy.check(origin, req)) : false;
}

/** A CORS preflight: OPTIONS, with an `Origin` and the method it asks about. */
export function isCorsPreflight(method: string, origin: string | undefined, requestMethod: string | undefined): boolean {
  return method === 'OPTIONS' && origin !== undefined && requestMethod !== undefined;
}

/** The preflight answer's headers for an ALLOWED origin. ⇄ Rust `preflight_headers`. */
export function corsPreflightHeaders(policy: Pick<CorsPolicy, 'methods' | 'headers' | 'credentials' | 'maxAge'>, origin: string, requestedHeaders: string | undefined): [string, string][] {
  const out: [string, string][] = [
    ['access-control-allow-origin', origin],
    ['vary', 'Origin'],
    ['access-control-allow-methods', policy.methods.join(', ')],
  ];
  const headers = policy.headers !== undefined
    ? (policy.headers.length > 0 ? policy.headers.join(', ') : undefined)
    : (requestedHeaders?.trim() || undefined);
  if (headers !== undefined) out.push(['access-control-allow-headers', headers]);
  if (policy.credentials) out.push(['access-control-allow-credentials', 'true']);
  if (policy.maxAge !== undefined) out.push(['access-control-max-age', String(policy.maxAge)]);
  return out;
}

/** An ordinary response's headers for an ALLOWED origin. ⇄ Rust `response_headers`. */
export function corsResponseHeaders(policy: Pick<CorsPolicy, 'credentials' | 'exposeHeaders'>, origin: string): [string, string][] {
  const out: [string, string][] = [['access-control-allow-origin', origin], ['vary', 'Origin']];
  if (policy.credentials) out.push(['access-control-allow-credentials', 'true']);
  if (policy.exposeHeaders.length > 0) out.push(['access-control-expose-headers', policy.exposeHeaders.join(', ')]);
  return out;
}
