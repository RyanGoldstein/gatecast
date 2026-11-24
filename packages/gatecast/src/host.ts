/**
 * Host matching, with the same semantics as `gatecast_core::host::HostPattern`.
 *
 * ## ⚠ Why this exists rather than a RegExp
 *
 * On 2026-09-22 a production authentication bypass was reported. The cause was
 * one missing `^`:
 *
 * ```ts
 * shouldHandle: { host: /apm\.(\w+\.)?example\.com/ }   // auth: false
 * ```
 *
 * Unanchored, so any Host *containing* the string matched —
 * `apm.example.com.evil.com`, `evilapm.example.com`. Those
 * routes carried `auth: false`, so the gate was bypassed.
 *
 * A host pattern is **anchored by construction**, **label-aware** (`*` stops at
 * `.`), **port-tolerant** and **case-insensitive**. There is no unanchored
 * spelling to forget.
 *
 * ## ⚠ Why it must match the Rust byte for byte
 *
 * The same route configuration is read by both pipelines. If TypeScript strips a
 * port and Rust does not — or either is case-sensitive — then a request routes
 * one way under `ENGINE_LISTENER=js` and another under `native`, which is a
 * routing bypass that appears only when somebody changes an engine setting.
 * `test/conformance/host.conformance.test.ts` compares the two over a corpus for
 * exactly that reason.
 */
import { globMatch } from './glob.js';
import { activeEngine } from './engine.js';
import { nativeBindings } from './native.js';

/**
 * Strip the port and lowercase.
 *
 * ⚠ An IPv6 literal is bracketed and full of colons, so the port can only be
 * looked for after the closing bracket. Splitting on the first colon truncates
 * every IPv6 host to `[`.
 */
export function normaliseHost(host: string): string {
  const trimmed = host.trim().toLowerCase();

  if (trimmed.startsWith('[')) {
    const close = trimmed.indexOf(']');
    return close === -1 ? trimmed.slice(1) : trimmed.slice(1, close);
  }

  const colon = trimmed.indexOf(':');
  return colon === -1 ? trimmed : trimmed.slice(0, colon);
}

/**
 * Does `host` match `pattern`?
 *
 * `*` matches one label (any run without a `.`), `**` matches any number.
 * Everything else is literal.
 */
export function hostMatches(pattern: string, host: string): boolean {
  // ⚠ Dispatches on the ROUTER stage, because host matching IS routing. The
  // addon exports `hostMatches` with these exact semantics, so this is a real
  // dispatch rather than a reimplementation — and the conformance suite
  // compares the two over a corpus.
  if (activeEngine().router === 'native') {
    const native = nativeBindings();
    if (native) return native.hostMatches(pattern, host);
  }
  // Lowercased at COMPILE time as well as match time: hostnames are
  // case-insensitive per RFC 4343, and a pattern written `APM.example.com`
  // that silently matched nothing would be a very quiet outage.
  return globMatch(pattern.toLowerCase(), normaliseHost(host), '.');
}

/**
 * Does `host` match ANY of these patterns?
 *
 * ⚠ The form a real route needs. A host regex admitting "zero to two labels"
 * has no single equivalent — `*` is exactly one label, `**` is one or more AND
 * unbounded — so the honest translation is the patterns that say precisely that:
 *
 * ```ts
 * shouldHandle: { host: [
 *   'apm.example.com',
 *   'apm.*.example.com',
 *   'apm.*.*.example.com',
 * ] }
 * ```
 *
 * Each stays anchored and label-aware, so a list widens what can be EXPRESSED
 * without widening what any one pattern matches.
 */
export function hostMatchesAny(patterns: readonly string[], host: string): boolean {
  return patterns.some((pattern) => hostMatches(pattern, host));
}
