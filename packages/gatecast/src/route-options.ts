/**
 * A route's own security options, compiled ONCE at start-up per handler
 * (`resolveRoute` runs per request, and connection counters must persist):
 * its IP lists, rate limits and caps (`docs/LIMITS.md`), and its session
 * handoff (`docs/SESSION.md`). ⇄ Rust: the route's JSON (`gatecast-server`,
 * the native route plan) and `RouteHandler::limits`/`session`.
 */
import { resolveIpList, type IpList } from './ip-list.js';
import { resolveCors, type CorsOption, type CorsPolicy } from './cors-core.js';
import { ConnectionCaps, resolveRateLimit, type ConnectionCapsOption, type RateLimit, type RateLimitOption } from './rate-limit-core.js';
import { resolveRouteSession, type ResolvedSession, type SessionAcceptOptions, type SessionMintOptions } from './session.js';
import { compileUpstreamLog, type UpstreamLog, type UpstreamLogSetting } from './upstream-log.js';
import { byReferenceRule, type ByReferenceRule } from './by-reference-rules.js';
import { routeAllow, type RouteAllow } from './paths.js';
import { registryRule, type RegistryRule } from './registry.js';

/** `signAws` on a route, checked. ⇄ Rust `gatecast_core::route::SignAws`. */
export interface SignAwsRule {
  service: string;
  region?: string;
}

const AWS_TOKEN = /^[a-z0-9-]+$/;

/** ⇄ Rust `SignAws::from_json`. */
export function signAwsRule(value: unknown): SignAwsRule | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'object' || value === null || Array.isArray(value)) throw new Error('signAws must be { service, region? }');
  const o = value as Record<string, unknown>;
  const unknown = Object.keys(o).find((k) => k !== 'service' && k !== 'region');
  if (unknown !== undefined) throw new Error(`signAws: unknown field ${JSON.stringify(unknown)}`);
  if (typeof o.service !== 'string' || !AWS_TOKEN.test(o.service)) throw new Error('signAws.service must be an AWS service name (execute-api, lambda, …)');
  if (o.region !== undefined && (typeof o.region !== 'string' || !AWS_TOKEN.test(o.region))) throw new Error('signAws.region must be an AWS region name');
  return { service: o.service, ...(o.region !== undefined ? { region: o.region as string } : {}) };
}

/** `limits` on a route: what applies to requests and connections on it. */
export interface RouteLimitsOption {
  /** Rate limits scoped to this route (no `routes` field: it is this one). */
  rate?: readonly Omit<RateLimitOption, 'routes'>[];
  /** Connections open on this route: `total` (503) and `perKey` (429). */
  connections?: ConnectionCapsOption;
  /** Subscriptions per connection opened on this route (instead of the server's). */
  subscriptionsPerConnection?: number;
}

/** `session` on a route: this route's hosts mint, accept, or both (by method). */
export interface RouteSessionOption {
  mint?: Omit<SessionMintOptions, 'hosts'>;
  accept?: Omit<SessionAcceptOptions, 'hosts'>;
}

export interface CompiledRouteOptions {
  ipList?: IpList;
  /** Its rate limits, scoped (`routes: [name]`) and named `<route>/<limit>`. */
  rate: RateLimit[];
  /** The same, as options (for the native listener, which compiles its own). */
  rateOptions: RateLimitOption[];
  caps?: ConnectionCaps;
  session?: ResolvedSession;
  cors?: CorsPolicy;
  /** `logUpstream`, checked. */
  upstreamLog?: UpstreamLog;
  /** `messaging.byReference`, checked (docs/BY-REFERENCE.md). */
  byReference?: ByReferenceRule;
  /** `allowPaths` / `allowMethods`, checked. */
  allow?: RouteAllow;
  /** `signAws`, checked. */
  signAws?: SignAwsRule;
  /** `connectionRegistry`, checked. */
  registry?: RegistryRule;
}

const compiled = new WeakMap<object, CompiledRouteOptions>();

export interface RouteOptionFields {
  allowCidrs?: readonly string[];
  denyCidrs?: readonly string[];
  limits?: RouteLimitsOption;
  session?: RouteSessionOption | string;
  cors?: CorsOption;
  logUpstream?: UpstreamLogSetting;
  messaging?: unknown;
  allowPaths?: readonly string[];
  allowMethods?: readonly string[];
  signAws?: unknown;
  connectionRegistry?: unknown;
}

function sessionObject(session: unknown): RouteSessionOption {
  // A name (`'accept'`) is a reference to the server's session, replaced by
  // `expandRoutePresets` before this runs; one left here had no server session.
  if (typeof session === 'string') throw new Error(`session ${JSON.stringify(session)} names the server's session, and it has none`);
  return session as RouteSessionOption;
}

/** Check and compile a handler's options at start-up, naming the route if one is wrong. */
export function compileRouteOptions(routeName: string, handler: RouteOptionFields): CompiledRouteOptions {
  const existing = compiled.get(handler);
  if (existing) return existing;
  const where = `route ${JSON.stringify(routeName)}`;
  try {
    const limits = handler.limits;
    if (limits !== undefined) {
      for (const field of Object.keys(limits)) {
        if (!['rate', 'connections', 'subscriptionsPerConnection'].includes(field)) throw new Error(`limits: unknown field ${JSON.stringify(field)}`);
      }
    }
    const rateOptions = (limits?.rate ?? []).map((limit) => {
      if ('routes' in limit) throw new Error('limits.rate: a route\'s limit applies to that route; it takes no `routes`');
      return { ...limit, name: `${routeName}/${limit.name}`, routes: [routeName] } as RateLimitOption;
    });
    const rate = rateOptions.map(resolveRateLimit);
    const caps = limits?.connections !== undefined || limits?.subscriptionsPerConnection !== undefined
      ? new ConnectionCaps(limits.connections, limits.subscriptionsPerConnection)
      : undefined;
    const result: CompiledRouteOptions = {
      ipList: resolveIpList(handler.allowCidrs, handler.denyCidrs, where),
      rate,
      rateOptions,
      caps,
      session: handler.session === undefined ? undefined : resolveRouteSession(sessionObject(handler.session)),
      cors: handler.cors === undefined ? undefined : resolveCors(handler.cors),
      upstreamLog: handler.logUpstream === undefined ? undefined : compileUpstreamLog(handler.logUpstream),
      byReference: byReferenceRule(handler.messaging),
      allow: routeAllow(handler.allowPaths, handler.allowMethods),
      signAws: signAwsRule(handler.signAws),
      registry: registryRule(handler.connectionRegistry),
    };
    compiled.set(handler, result);
    return result;
  } catch (err) {
    throw new Error(`${where}: ${err instanceof Error ? err.message.replace(/^route "[^"]*": /, '') : String(err)}`);
  }
}

/** What `compileRouteOptions` made of this handler (none when it was not compiled). */
export function routeOptions(handler: object): CompiledRouteOptions | undefined {
  return compiled.get(handler);
}
