/**
 * The header that tells a backend who the proxy decided the caller is.
 *
 * # ⚠ Two rules, and the second is what makes the first safe
 *
 *  1. **Insert** the verified principal, so a backend need not repeat the
 *     authentication the proxy already did.
 *  2. **Strip any inbound value first**, unconditionally, on every request —
 *     authenticated or not, from any source.
 *
 * Without (2), (1) is worse than useless: a caller sets the header, the proxy
 * forwards it untouched, and the backend reads an identity the caller chose.
 * An UNAUTHENTICATED request is the dangerous case, because there is no
 * verified value to overwrite the forged one.
 *
 * ⚠ The Rust forwarder did both of these and the TypeScript one did NEITHER —
 * it stripped only `host` and `connection` and forwarded everything else. The
 * `internal` auth plugin's own comment names the resulting hazard: *"do not put
 * it behind a proxy that forwards arbitrary client headers."* This is that
 * proxy. Two engines disagreeing about a security boundary is the kind of
 * divergence that survives because each half looks correct on its own.
 *
 * # The name
 *
 * No `X-` prefix. RFC 6648 deprecated that convention in 2012 — the prefix
 * promised a header would stay unofficial, which is a promise nobody kept, and
 * the migration cost fell on everyone who had special-cased it.
 *
 * Configurable, because a deployment may already have a convention and this
 * header's meaning depends entirely on trusting the hop that set it.
 */

/**
 * ⚠ Namespaced rather than a bare `principal-id`. RFC 6648 says to drop `X-`,
 * not to claim short generic names: an unprefixed one collides with whatever
 * the IETF registers later, and the collision would be silent and remote.
 */
export const DEFAULT_PRINCIPAL_HEADER = 'proxy-principal-id';

export interface PrincipalHeaderOptions {
  /** Header carrying the principal id. Defaults to {@link DEFAULT_PRINCIPAL_HEADER}. */
  name?: string;
  /**
   * Also send the verified claims, as JSON.
   *
   * ⚠ Off by default. Claims can carry personal data, and a header is written
   * to every access log between here and the backend.
   */
  claimsName?: string;
}

/**
 * Remove any caller-supplied principal headers, then add the verified one.
 *
 * ⚠ Mutates `headers` in place and ALWAYS strips, even when there is no
 * principal to add. "No identity" must reach the backend as an absent header,
 * never as whatever the caller wrote.
 */
export function applyPrincipalHeader(
  headers: Record<string, string | string[] | undefined>,
  principal: { id: string; claims?: Record<string, unknown> } | undefined,
  options: PrincipalHeaderOptions = {},
): void {
  const name = (options.name ?? DEFAULT_PRINCIPAL_HEADER).toLowerCase();
  const claimsName = options.claimsName?.toLowerCase();

  // ⚠ Unconditional, and before anything else. Node lower-cases incoming
  // header names, so one delete covers every casing a caller might send.
  delete headers[name];
  if (claimsName !== undefined) delete headers[claimsName];

  if (principal === undefined) return;

  // ⚠ A header value cannot contain CR or LF. A principal id derived from a
  // token claim is attacker-influenced, so one that smuggled a newline could
  // inject an entire header — or a second request — into the upstream
  // connection. Refuse rather than sanitise: an id we had to rewrite is not
  // the id that was verified, and forwarding a different one is its own bug.
  if (/[\r\n]/.test(principal.id)) return;
  headers[name] = principal.id;

  if (claimsName !== undefined && principal.claims !== undefined) {
    const encoded = JSON.stringify(principal.claims);
    if (!/[\r\n]/.test(encoded)) headers[claimsName] = encoded;
  }
}
