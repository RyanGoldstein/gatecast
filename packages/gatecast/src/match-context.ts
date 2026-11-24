import type { IncomingMessage } from 'node:http';
import type { ConnectionMetadata, Principal } from './auth/types.js';
import type { AuthSelector } from './auth/registry.js';

/**
 * Matching a route on WHO is asking, in two phases.
 *
 * The obvious approach is circular: `shouldHandle` picks the route, the route
 * declares how it authenticates, and authenticating is what produces the
 * identity. Splitting the match removes the cycle rather than working around it:
 *
 *   1. **`shouldHandle`** matches on what the request carries in itself — host,
 *      path, headers. No identity, no cost, and it may match several routes.
 *   2. **`matchPrincipal`** runs only for those candidates, each authenticated with
 *      **its own** `auth` scheme, and the first whose condition holds wins.
 *
 * Phase 2 needs no deployment-wide notion of identity, which is what an earlier
 * design required: two routes on the same path may name different identity
 * providers and both work, because each is asked using the scheme it declared.
 *
 * Cost is proportional to ambiguity. One candidate with no `matchPrincipal` — the
 * overwhelming case — resolves in phase 1 and authenticates nothing.
 */
export interface PrincipalMatchContext {
  /**
   * The verified caller, or `undefined` when the credential was absent or
   * rejected.
   *
   * `Principal` is the library's own abstraction and every auth scheme produces
   * one — an OIDC token's claims, an mTLS certificate's subject, a trusted
   * surface's asserted identity. Conditions are written against it rather than
   * against anything JWT-shaped, so a route can match on
   * `principal?.claims?.tier`, on `principal?.via`, or on `principal?.internal`
   * with equal footing.
   */
  principal: Principal | undefined;

  /**
   * How the request arrived — surface, trust, peer address, TLS.
   *
   * Present so a condition can combine identity with provenance ("this route
   * only for an internal caller on the trusted surface") without reaching for
   * the raw socket.
   */
  connection: ConnectionMetadata;

  /** The request, for conditions that need something neither of the above carries. */
  req: IncomingMessage;
}

/**
 * A route's condition on the caller. Sync or async; a throw is treated as
 * "no match", never as an error.
 *
 * The context is an object precisely so it can gain fields without breaking
 * every condition written against it.
 */
export type MatchPrincipal = (ctx: PrincipalMatchContext) => boolean | Promise<boolean>;

/**
 * Authenticates a request against one scheme, without side effects.
 *
 * Deliberately NOT the auth gate: the gate records the principal on the request,
 * and a speculative attempt against a candidate that loses must not leave its
 * principal behind for the winner to inherit. The gate runs later, normally, for
 * whichever route is actually chosen.
 */
export type PrincipalResolver = (
  req: IncomingMessage,
  auth: AuthSelector,
  authConfig: Readonly<Record<string, object>> | undefined,
) => Promise<{ principal: Principal | undefined; connection: ConnectionMetadata }>;

/**
 * Resolve each candidate's caller, once per distinct question.
 *
 * The memo lives on the REQUEST (`auth/memo.ts`) rather than here, so the auth
 * gate shares it: a route resolved by condition is authenticated once in total,
 * not once for routing and again for admission.
 */
export function createPrincipalLookup(
  req: IncomingMessage,
  resolve: PrincipalResolver | undefined,
): (auth: AuthSelector, authConfig: Readonly<Record<string, object>> | undefined)
  => Promise<PrincipalMatchContext> {
  return async (auth, authConfig): Promise<PrincipalMatchContext> => {
    if (!resolve) {
      throw new Error('a route conditions on the principal but no resolver was supplied');
    }
    // A rejected credential or an unreachable provider is "not this route",
    // never an error: the request must stay free to match a public route.
    const { principal, connection } = await resolve(req, auth, authConfig)
      .catch(() => ({ principal: undefined, connection: undefined as unknown as ConnectionMetadata }));
    return { principal, connection, req };
  };
}
