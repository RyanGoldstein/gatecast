/**
 * The cluster's pure rules (docs/CLUSTER.md): instance tags, the reserved
 * topic, the cluster message format, the registry of instances, and where a
 * pod-addressed (routed) control URL goes.
 *
 * Nothing here does I/O; `cluster.ts` runs it. Held to
 * `test/fixtures/cluster.json`, which the Rust twin
 * (`gatecast_core::cluster`) reads too.
 */

/** Topics under this prefix are gatecast's own: no client may subscribe or publish. ⇄ Rust `RESERVED_TOPIC_PREFIX`. */
export const RESERVED_TOPIC_PREFIX = '$gatecast.';

/** The topic instances exchange cluster messages on. ⇄ Rust `CLUSTER_TOPIC`. */
export const CLUSTER_TOPIC = '$gatecast.cluster';

/** How often an instance announces itself (`hello`) and renews its Redis lease. ⇄ Rust `HELLO_INTERVAL_MS`. */
export const HELLO_INTERVAL_MS = 5_000;

/** An instance not heard from for this long is dropped from the registry; its Redis lease expires after the same. ⇄ Rust `LEASE_MS`. */
export const LEASE_MS = 15_000;

/** The header a forwarding instance adds; a request carrying it is never forwarded again. ⇄ Rust `HOP_HEADER`. */
export const HOP_HEADER = 'gatecast-hop';

/** The endpoints a routed URL may name. ⇄ Rust `ROUTABLE_ENDPOINTS`. */
export const ROUTABLE_ENDPOINTS: readonly string[] = ['callback', 'message'];

/**
 * The server's `cluster` option: `true` on, `false` off, `'auto'` (the
 * default) on only when a route uses a feature that needs it. ⇄ Rust
 * `ClusterSetting`.
 */
export type ClusterSetting = boolean | 'auto';

/**
 * Whether any route uses a feature that needs the cluster: topic leadership
 * (`leadership`, docs/LEADERSHIP.md), presence (`presence`, docs/PRESENCE.md)
 * or messages fetched by reference (`messaging.byReference`,
 * docs/BY-REFERENCE.md). ⇄ Rust `cluster_needed`.
 */
export function clusterNeeded(routes: readonly object[]): boolean {
  return routes.some((route) => {
    const { leadership, presence, messaging } = route as { leadership?: unknown; presence?: unknown; messaging?: unknown };
    if (leadership !== undefined || (presence !== undefined && presence !== null && presence !== false)) return true;
    return typeof messaging === 'object' && messaging !== null && (messaging as { byReference?: unknown }).byReference !== undefined;
  });
}

/**
 * Whether the selected transports need the cluster under `'auto'`: the peer
 * transport does (docs/PEER-TRANSPORT.md). Its instances are already connected
 * to each other, so the cluster's messages cost no broker traffic, and its
 * `hello`s add dial targets and let replay ask the other instances.
 * ⇄ Rust `transport_needs_cluster`.
 */
export function transportNeedsCluster(transports: readonly string[] = []): boolean {
  return transports.includes('peer');
}

/**
 * Whether the cluster runs, given the `cluster` option, the routes and the
 * selected transports' names. `true` and `false` always win; `'auto'` (the
 * default) runs it when a route or the transport needs it.
 * ⇄ Rust `cluster_enabled_with`.
 */
export function clusterEnabled(setting: ClusterSetting | undefined, routes: readonly object[], transports: readonly string[] = []): boolean {
  if (setting === true || setting === false) return setting;
  if (setting === undefined || setting === 'auto') return clusterNeeded(routes) || transportNeedsCluster(transports);
  throw new Error(`cluster must be true, false or 'auto', not ${JSON.stringify(setting)}`);
}

/** True for a topic (or pattern) under `$gatecast.`. ⇄ Rust `is_reserved_topic`. */
export function isReservedTopic(topic: string): boolean {
  return topic.startsWith(RESERVED_TOPIC_PREFIX);
}

/**
 * An instance's routing tag: its id, lower case, letters and digits only. Not
 * replay's 6-character tag — routing needs it unique. ⇄ Rust `instance_tag`.
 */
export function instanceTag(instanceId: string): string {
  return instanceId.toLowerCase().replace(/[^a-z0-9]/g, '');
}

const TAG = /^[a-z0-9]+$/;

/** A routed control path, `{prefix}/i/{tag}{rest}`. */
export interface RoutedPath {
  tag: string;
  /** Everything after the tag, starting with `/`, query included. */
  rest: string;
}

/**
 * Parse `{prefix}/i/{tag}/{rest}`, or undefined when `url` is not one. `rest`
 * must name something (`/callback/…`), not be empty. ⇄ Rust `parse_routed_path`.
 */
export function parseRoutedPath(url: string, prefix: string): RoutedPath | undefined {
  const head = `${prefix}/i/`;
  if (!url.startsWith(head)) return undefined;
  const tail = url.slice(head.length);
  const slash = tail.indexOf('/');
  if (slash <= 0) return undefined;
  const tag = tail.slice(0, slash);
  const rest = tail.slice(slash);
  if (!TAG.test(tag) || rest.length < 2 || rest[1] === '/' || rest[1] === '?') return undefined;
  return { tag, rest };
}

/** The endpoint a routed path's rest names (its first segment). ⇄ Rust `routed_endpoint`. */
export function routedEndpoint(rest: string): string {
  return rest.slice(1).split(/[/?]/)[0];
}

/** The routed form of a URL: `{base}{prefix}/i/{tag}{rest}`. ⇄ Rust `routed_url`. */
export function routedUrl(base: string, prefix: string, tag: string, rest: string): string {
  return `${base.replace(/\/$/, '')}${prefix}/i/${tag}${rest}`;
}

/** What to do with a request, given the registry. ⇄ Rust `RouteDecision`. */
export type RouteDecision =
  /** Not a routed path, or one naming an endpoint this surface does not serve: not ours. */
  | { kind: 'none' }
  /** This instance's own: serve `path` here. */
  | { kind: 'local'; path: string }
  /** Another instance's: forward to `url`. */
  | { kind: 'forward'; url: string }
  /** Another instance's, but it already took a hop: 508. */
  | { kind: 'loop' }
  /** An instance this one does not know: 404. */
  | { kind: 'unknown' };

export interface RouteInput {
  url: string;
  prefix: string;
  ownTag: string;
  /** The request already carries `Gatecast-Hop`. */
  hopped: boolean;
  /** The endpoints the receiving surface hosts. */
  hosted: readonly string[];
  /** A registered instance's base URL, by tag. */
  baseOf: (tag: string) => string | undefined;
}

/**
 * Where a routed control URL goes. Only to registered instances, never to an
 * address taken from the URL; only endpoints the receiving surface itself
 * serves, so a public surface cannot reach another pod's internal one.
 * ⇄ Rust `route_decision`.
 */
export function routeDecision(input: RouteInput): RouteDecision {
  const routed = parseRoutedPath(input.url, input.prefix);
  if (!routed) return { kind: 'none' };
  const endpoint = routedEndpoint(routed.rest);
  if (!ROUTABLE_ENDPOINTS.includes(endpoint) || !input.hosted.includes(endpoint)) return { kind: 'none' };
  if (routed.tag === input.ownTag) return { kind: 'local', path: `${input.prefix}${routed.rest}` };
  if (input.hopped) return { kind: 'loop' };
  const base = input.baseOf(routed.tag);
  if (base === undefined) return { kind: 'unknown' };
  return { kind: 'forward', url: routedUrl(base, input.prefix, routed.tag, routed.rest) };
}

// ── Cluster messages ─────────────────────────────────────────────────────

/** A message on `$gatecast.cluster`. `op` says what it is; unknown ops are ignored by the receiver, not refused. */
export interface ClusterMessage {
  op: string;
  /** The sender's instance tag. */
  from: string;
  [key: string]: unknown;
}

/** An instance announcing itself and where it is reached. */
export interface HelloMessage extends ClusterMessage {
  op: 'hello';
  /** Its `callbackBaseUrl`, when it has one. */
  base?: string;
}

/** A cluster message as sent, or undefined when it is not one. ⇄ Rust `decode_cluster`. */
export function decodeCluster(value: unknown): ClusterMessage | undefined {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return undefined;
  const { op, from } = value as Record<string, unknown>;
  if (typeof op !== 'string' || op.length === 0 || typeof from !== 'string' || !TAG.test(from)) return undefined;
  if (op === 'hello') {
    const { base } = value as Record<string, unknown>;
    if (base !== undefined && (typeof base !== 'string' || !/^https?:\/\/[^/]+/.test(base))) return undefined;
  }
  return value as ClusterMessage;
}

/** A `hello`. ⇄ Rust `hello_message`. */
export function helloMessage(from: string, base: string | undefined): HelloMessage {
  return base === undefined ? { op: 'hello', from } : { op: 'hello', from, base: base.replace(/\/$/, '') };
}

// ── The registry ─────────────────────────────────────────────────────────

/**
 * Instance tag → base URL, from `hello`s. An instance not heard from for
 * `LEASE_MS` is gone; one that never said where it is reached is known but
 * not routable. ⇄ Rust `ClusterRegistry`.
 */
export class ClusterRegistry {
  private readonly heardAt = new Map<string, { base?: string; at: number }>();
  readonly ownTag: string;
  private readonly ownBase: string | undefined;
  private readonly leaseMs: number;

  /** `leaseMs`: how long an instance stays without a `hello` (default `LEASE_MS`). */
  constructor(ownTag: string, ownBase?: string, leaseMs: number = LEASE_MS) {
    this.ownTag = ownTag;
    this.ownBase = ownBase;
    this.leaseMs = leaseMs;
  }

  /** A `hello` from `tag` at `now`. */
  heard(tag: string, base: string | undefined, now: number): void {
    if (tag === this.ownTag) return;
    this.heardAt.set(tag, { base, at: now });
  }

  /** Drop `tag` at once: gossip found it dead, or it left (docs/GOSSIP.md). ⇄ Rust `ClusterRegistry::forget`. */
  forget(tag: string): void {
    this.heardAt.delete(tag);
  }

  /** Drop instances not heard from within the lease of `now`. */
  expire(now: number): void {
    for (const [tag, seen] of this.heardAt) if (now - seen.at >= this.leaseMs) this.heardAt.delete(tag);
  }

  /** The base URL `tag` is reached at, at `now`. */
  baseOf(tag: string, now: number): string | undefined {
    if (tag === this.ownTag) return this.ownBase;
    const seen = this.heardAt.get(tag);
    if (!seen || now - seen.at >= this.leaseMs) return undefined;
    return seen.base;
  }

  /** Every live instance other than this one, sorted. */
  others(now: number): string[] {
    return [...this.heardAt].filter(([, seen]) => now - seen.at < this.leaseMs).map(([tag]) => tag).sort();
  }
}
