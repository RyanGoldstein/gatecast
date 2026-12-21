import type { IncomingMessage } from 'node:http';
import type { ResolvedRoute } from '../proxy.js';
import { methodsOf, type AuthRuntime } from './registry.js';
import type { RequestKind, SurfaceName } from './types.js';
import type { AuthPathPolicy } from '../paths.js';
import { connectionMetadata } from './connection.js';
import { setAuthFailure, setAuthRefusal, setPrincipal } from './principal.js';
import { authKey, rememberAuth } from './memo.js';

/**
 * The single authorization gate every entry point goes through — proxied HTTP
 * requests, SSE connections and WebSocket upgrades alike.
 *
 * Returns `true` to allow the request, `false` to refuse it. Why it was refused is
 * recorded on the request (`getAuthFailure`): the HTTP path answers 401 or 503
 * for an authentication failure, 403 for a route's own `onAuthorize` saying no.
 */
export type RequestAuthorizer = (
  req: IncomingMessage,
  route: ResolvedRoute,
  /** What kind of request this is — lets a plugin treat a publish differently
   *  from a page load. Default: 'http'. */
  kind?: RequestKind,
  /** Which surface it arrived through. Default: 'main'. */
  surface?: SurfaceName,
  /** Whether that surface is declared unreachable from the public internet. */
  trusted?: boolean,
) => Promise<boolean>;

/**
 * The gate when no auth plugin layer is configured: the route's own hook decides,
 * exactly as before plugins existed.
 */
export const defaultAuthorizer: RequestAuthorizer = (req, route) =>
  Promise.resolve(route.onAuthorize(req)).then(Boolean);

/**
 * Build the gate for a configured auth runtime.
 *
 * The plugin runs *first* and records the principal on the request, so a route's
 * own `onAuthorize` can read it via `getPrincipal(req)` and apply
 * application-specific rules on top of a verified identity. The hook keeps the
 * final say: a plugin can only ever admit a caller the hook may still turn away.
 */
export function createAuthorizer(
  auth: AuthRuntime,
  authPaths?: AuthPathPolicy,
): RequestAuthorizer {
  return async (req, route, kind = 'http', surface = 'main', trusted = false) => {
    // A path rule is a property of the deployment; a route's `auth` is a property
    // of the route. Where they disagree, the deployment wins — that is the whole
    // point of being able to change it without a release.
    let selector = route.auth;
    switch (authPaths?.decide(req.url ?? '/', route.name)) {
      case 'require': {
        // Overrides `auth: false`. Falls back to the server default when the
        // route names no scheme of its own; `assertAuthPathsResolvable` has
        // already established at startup that one exists.
        //
        // KEEP the route's methods and force only the requirement. The path rule
        // overrides *whether* an identity is demanded, not *how* one is proved —
        // a surface configured `{ methods: ['mtls', 'oidc'], required: false }`
        // must still accept either method on a required path. Replacing the
        // selector outright would silently narrow it to the server default and
        // reject the client certificate the surface was built to accept.
        //
        // Forcing `required` is the whole point: without it, that same optional
        // selector passes through AUTH_PATHS untouched and the path admits
        // anonymous callers while appearing to be protected.
        const methods = methodsOf(selector);
        selector = methods.length > 0 ? { methods, required: true } : auth.defaultPlugin;
        break;
      }
      case 'public':
        selector = false;
        break;
    }

    // Once per request per question. The router may already have asked this
    // exact one while resolving which route applies; if it did, this is a map
    // lookup rather than a second signature check. If it asked a DIFFERENT
    // question — another scheme, another audience, another surface — the key
    // differs and this authenticates normally.
    const connection = connectionMetadata(req, surface, kind, trusted);
    const outcome = await rememberAuth(
      req,
      authKey(selector, route.authConfig, connection),
      () => auth.authenticate(req, selector, connection, route.authConfig),
    );
    if (!outcome.ok) {
      setAuthFailure(req, outcome.unavailable ? 'unavailable' : 'unauthenticated');
      setAuthRefusal(req, outcome.refusal ?? { reason: outcome.unavailable ? 'auth_unavailable' : 'credential_rejected' });
      return false;
    }
    if (outcome.principal) setPrincipal(req, outcome.principal);
    const allowed = Boolean(await route.onAuthorize(req));
    if (!allowed) setAuthRefusal(req, { reason: 'authorize_denied' });
    return allowed;
  };
}

/**
 * Refuse to start when `AUTH_PATHS` names paths that must authenticate but no
 * scheme exists to authenticate them with.
 *
 * The alternatives are both bad: allowing the traffic silently ignores an
 * explicit instruction to protect it, and rejecting it turns a typo into a total
 * outage discovered in production. A startup failure is neither, and it is
 * visible the moment it happens.
 */
export function assertAuthPathsResolvable(auth: AuthRuntime, authPaths: AuthPathPolicy): void {
  if (authPaths.requireRules.length === 0) return;
  if (auth.defaultPlugin) return;
  if (auth.discovered.length === 0) {
    throw new Error(
      `AUTH_PATHS requires authentication on [${authPaths.requireRules.join(', ')}] but no auth ` +
        `plugins were discovered. Add an auth plugin, or clear AUTH_PATHS.`,
    );
  }
  throw new Error(
    `AUTH_PATHS requires authentication on [${authPaths.requireRules.join(', ')}] but no ` +
      `server-wide auth plugin is set, so a matching route that names none has nothing to ` +
      `authenticate with. Set the \`auth\` option (available: ` +
      `${auth.discovered.map((entry) => entry.name).join(', ')}), or clear AUTH_PATHS.`,
  );
}
