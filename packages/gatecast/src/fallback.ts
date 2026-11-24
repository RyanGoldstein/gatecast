import { respond } from './hooks.js';
import type { RouteHandler } from './hooks.js';

/**
 * The route used when no handler matches.
 *
 * Until 3.0.0 there was none: an unmatched request fell through to a bare hook
 * set carrying no `backend`, which the proxy resolved to the backend literally
 * named `default`. So a deployment with such a backend silently forwarded
 * everything unmatched to it, and one without answered
 * **502 "Unknown backend: default"** — a gateway error, blaming an upstream, for
 * a request that simply had no route. Neither is what a reader of the route list
 * expects, and the 502 sent people looking at the wrong system.
 *
 * It is a real `RouteHandler` rather than a special case in the server so that
 * it appears in the startup policy summary, obeys the same auth and path rules
 * as every other route, and can be replaced by configuration.
 */
export const notFoundRoute: RouteHandler = {
  // Never consulted — the router reaches this only after every other handler has
  // declined — but a handler without one is not a handler.
  shouldHandle: '/**',

  // Unmatched traffic has no upstream to be public on, and nothing to
  // authenticate against. Answering 404 before any credential check also means a
  // scan cannot use the difference between 401/403 and 404 to map which routes
  // exist.
  auth: false,
  messaging: false,

  onRequest: () =>
    respond(404, Buffer.from(JSON.stringify({ error: 'Not found' })), {
      'content-type': 'application/json',
    }),
};

/**
 * Resolve the fallback from configuration.
 *
 * `false` restores the pre-3.0.0 behaviour — fall through to the `default`
 * backend — which is what a deployment using this as a catch-all proxy in front
 * of one upstream actually wants.
 */
export function resolveFallback(
  fallback: RouteHandler | false | undefined,
): RouteHandler | undefined {
  if (fallback === false) return undefined;
  return fallback ?? notFoundRoute;
}
