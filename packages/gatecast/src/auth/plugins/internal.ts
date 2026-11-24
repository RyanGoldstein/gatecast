import type { IncomingMessage } from 'node:http';
import type { AuthPlugin, AuthPluginContext, AuthResult, SurfaceName } from '../types.js';
import { matchesAny, parseRules, PRIVATE_RANGES } from '../net.js';

/**
 * Configuration for the `InternalAuthConfig` consumer.
 *
 * Provenance-based auth for a trusted surface — identity from a header, trust from the connection.
 */
export interface InternalAuthConfig {
  /** Peer networks treated as internal. `private` expands to loopback + RFC1918; `*` trusts anything (tests only). (was `INTERNAL_CIDRS`) */
  cidrs?: string;
  /** Header carrying the acting principal id. (was `INTERNAL_PRINCIPAL_HEADER`) */
  principalHeader?: string;
  /** Header carrying JSON claims. (was `INTERNAL_CLAIMS_HEADER`) */
  claimsHeader?: string;
}


/**
 * Provenance authentication — trusts *where a request came from* rather than a
 * credential it carries.
 *
 * This is what makes an internal-only endpoint safe to expose. A backend inside
 * the VPC publishing to the proxy has no user token to present and should not
 * need one; what identifies it is that it reached a listener, or came from a
 * network, that the outside world cannot.
 *
 * The principal it returns is marked `internal: true`, which is the flag
 * endpoints gate on — notably connectionless publish.
 *
 * Configuration:
 *   INTERNAL_CIDRS     — peer networks considered internal. `private` expands to
 *                        loopback + RFC1918; `*` trusts anything (test only).
 *                        Default: empty.
 *   INTERNAL_PRINCIPAL_HEADER — header naming the user the internal caller is
 *                        acting for (default: `x-internal-principal`).
 *   INTERNAL_CLAIMS_HEADER — header carrying JSON claims to attach
 *                        (default: `x-internal-claims`).
 *
 * Trust comes from the SURFACE the request arrived through — a surface declares
 * `trusted: true` when it is bound somewhere the public cannot reach — or from the
 * peer address matching `INTERNAL_CIDRS`. Nothing is trusted by default, so
 * installing this plugin on a single-surface deployment grants nothing until a
 * surface is deliberately declared trusted.
 */

const DEFAULT_PRINCIPAL_HEADER = 'x-internal-principal';
const DEFAULT_CLAIMS_HEADER = 'x-internal-claims';

/** Read a single-valued header. */
function header(req: IncomingMessage, name: string): string | undefined {
  const value = req.headers[name.toLowerCase()];
  const single = Array.isArray(value) ? value[0] : value;
  return typeof single === 'string' && single.length > 0 ? single.trim() : undefined;
}

function configuredCidrs(ctx: AuthPluginContext<InternalAuthConfig>): string[] {
  const rules = parseRules(ctx.config.cidrs);
  // `private` is a shorthand for the ranges everyone means by "inside".
  return rules.flatMap((rule) => (rule === 'private' ? [...PRIVATE_RANGES] : [rule]));
}

const plugin: AuthPlugin<InternalAuthConfig> = {
  name: 'internal',
  description: 'Trusts requests by listener and peer network rather than by credential',
  priority: 5,

  canActivate(): boolean {
    // Configuration is optional — the defaults are already a meaningful policy.
    return true;
  },

  authenticate(req: IncomingMessage, ctx: AuthPluginContext<InternalAuthConfig>): AuthResult {
    const { connection } = ctx;
    const cidrs = configuredCidrs(ctx);

    const bySurface = connection.trusted;
    const byNetwork = cidrs.length > 0 && matchesAny(connection.remoteAddress, cidrs);

    // Provenance is decided FIRST and decides everything. Nothing below reads a
    // header until this has passed.
    if (!bySurface && !byNetwork) return null;

    const matchedBy = bySurface ? 'surface' : 'network';

    // An internal caller may act for a user — a backend pushing to someone's
    // topic knows whose it is, and forcing it to mint a JWT to say so would be
    // ceremony. The header is trusted ONLY because the request already proved it
    // came from inside; on any other path this plugin has already returned null,
    // so the header is unreachable and cannot be spoofed from outside.
    //
    // The corollary is the thing to keep true: whatever can reach an internal
    // listener can assert any identity. Terminate that listener somewhere the
    // public cannot reach, and do not put it behind a proxy that forwards
    // arbitrary client headers.
    const declared = header(req, ctx.config.principalHeader ?? DEFAULT_PRINCIPAL_HEADER);

    let declaredClaims: Record<string, unknown> | undefined;
    const rawClaims = header(req, ctx.config.claimsHeader ?? DEFAULT_CLAIMS_HEADER);
    if (rawClaims) {
      try {
        const parsed: unknown = JSON.parse(rawClaims);
        if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
          declaredClaims = parsed as Record<string, unknown>;
        } else {
          ctx.log.warn('ignoring non-object claims header');
        }
      } catch {
        // Malformed claims do not invalidate the request — provenance already
        // authenticated it — but they must not be silently treated as absent.
        ctx.log.warn('ignoring unparseable claims header');
      }
    }

    return {
      // The service identity when acting for itself; the user's when acting for
      // them, so downstream authorization compares against the right subject.
      id: declared ?? `internal:${connection.surface}`,
      internal: true,
      claims: {
        ...declaredClaims,
        surface: connection.surface,
        remoteAddress: connection.remoteAddress,
        matchedBy,
        // Present only when the caller asserted an identity, so a consumer can
        // tell "the backend itself" from "the backend acting for alice".
        ...(declared ? { onBehalfOf: declared } : {}),
      },
    };
  },
};

export default plugin;
