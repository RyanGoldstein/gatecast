import type { IncomingMessage } from 'node:http';
import type { EmptyConfig } from '../pubsub/types.js';
import type { PluginLogger } from '../plugins/types.js';
import type { RejectionReason } from '../rejection-log.js';

export type { PluginLogger };

/**
 * Authentication plugins.
 *
 * The proxy's own authorization hook (`RouteHandler.onAuthorize`) answers a yes/no
 * question and nothing more, which is why every consumer that needed the caller's
 * *identity* had to smuggle it out of the hook through a side map. An auth plugin
 * answers the same question but returns the verified principal with it, and the
 * proxy carries that principal through to the request context, the connection, and
 * both connection lifecycle hooks.
 */

/** A verified caller — a person, or a service trusted by where it connected from. */
export interface Principal {
  /** Stable subject identifier — whatever claim the deployment treats as the user. */
  id: string;
  /** The verified claims the credential carried. */
  claims?: Record<string, unknown>;
  /** The raw credential, when a consumer needs to forward it upstream. */
  token?: string;
  /** Name of the plugin that authenticated this principal. */
  via?: string;
  /**
   * True when this principal was established by provenance (an internal listener
   * or a trusted network) rather than by a credential the caller presented.
   * Endpoints that are safe only for in-cluster callers gate on this.
   */
  internal?: boolean;
}

/**
 * The result of an authentication attempt: the principal when the credential is
 * valid, or `null` to reject the request with 403.
 */
export type AuthResult = Principal | null;

/**
 * Which surface a request arrived through.
 *
 * A free-form name rather than a fixed set: surfaces are configured, and the
 * whole point is that a deployment can describe its own ways in. See
 * `surfaces.ts`.
 */
export type SurfaceName = string;

/** What kind of request is being authenticated. */
export type RequestKind = 'http' | 'sse' | 'ws' | 'message' | 'publish' | 'callback';

/**
 * The raw connection a request arrived on.
 *
 * Deliberately the *socket's* view, not the forwarded one: `remoteAddress` is the
 * immediate peer, so a plugin deciding whether traffic is internal is looking at
 * who actually connected rather than at an `X-Forwarded-For` header any client
 * can write.
 */
export interface ConnectionMetadata {
  /** Immediate peer address. Never taken from X-Forwarded-For. */
  remoteAddress?: string;
  remotePort?: number;
  /** Local address and port the request landed on. */
  localAddress?: string;
  localPort?: number;
  /** Whether the socket itself is TLS (false behind a terminating load balancer). */
  encrypted: boolean;
  /** Name of the surface this arrived through. */
  surface: SurfaceName;
  /**
   * Whether that surface is declared unreachable from the public internet.
   *
   * Declared, not inferred: a surface sharing a port with a public one is
   * reachable by anyone whatever it is named, so trust has to be stated
   * explicitly and is warned about when the topology contradicts it.
   */
  trusted: boolean;
  /** What kind of request it is. */
  kind: RequestKind;
}

/** A plugin of unknown config type — see `AnyPubSubPlugin` for why `never`. */
export type AnyAuthPlugin = AuthPlugin<never>;

/** Everything an auth plugin is allowed to reach. See `PubSubPluginContext` for
 *  why capabilities are injected rather than imported. */
export interface AuthPluginContext<C = EmptyConfig> {
  /**
   * This plugin's configuration, supplied by the host application. See
   * `PubSubPluginContext.config` for why this is not an environment lookup.
   */
  config: C;
  /** Logger scoped to this plugin. */
  log: PluginLogger;
  /**
   * The raw connection this request arrived on. Rebuilt per request, so a plugin
   * can authenticate by provenance — listener, peer address, TLS — rather than by
   * a credential the caller supplied.
   */
  connection: ConnectionMetadata;
  /**
   * Say why this method is refusing the request, before returning `null`: the
   * reason code the rejection line names (`docs/REJECTIONS.md`). A method that
   * returns `null` without saying is logged as `credential_rejected`. Never
   * pass a credential or a claim value — the code is all that is logged.
   * Optional so a hand-built context (a test) need not supply it.
   */
  noteRefusal?(reason: RejectionReason, detail?: { expiredSecondsAgo?: number }): void;
}

/** An authentication scheme. */
export interface AuthPlugin<C = EmptyConfig> {
  /**
   * Stable identifier, referenced by `RouteHandler.auth` and the server-wide
   * `auth` option. Defaults to the filename without its extension.
   */
  name?: string;

  /** Human-readable summary, surfaced in startup logs. */
  description?: string;

  /** Ordering hint for tooling that lists plugins. Default: 100. */
  priority?: number;

  /** Whether this plugin has the configuration it needs to run. */
  canActivate?(ctx: AuthPluginContext<C>): boolean | Promise<boolean>;

  /** Called once at startup for plugins that are in use. */
  start?(ctx: AuthPluginContext<C>): void | Promise<void>;

  /** Called once on shutdown. */
  stop?(ctx: AuthPluginContext<C>): void | Promise<void>;

  /**
   * Verify the request's credential.
   * Return a `Principal` to allow, or `null` to reject with 403. Throwing is
   * treated as a rejection, not a server error — a malformed token must never
   * become a 500.
   */
  authenticate(
    req: IncomingMessage,
    ctx: AuthPluginContext<C>,
  ): AuthResult | Promise<AuthResult>;
}
