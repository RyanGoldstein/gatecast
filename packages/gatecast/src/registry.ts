/**
 * The connection registry (`docs/REGISTRY.md`): per principal, the set of
 * callback URLs of their live connections, in Redis, so a backend can push
 * to one user's connections without a topic.
 *
 *   connect     SADD <key> <callbackUrl>; EXPIRE <key> <ttl>
 *   disconnect  SREM <key> <callbackUrl>; SCARD <key>; DEL <key> when 0
 *   lookup      SMEMBERS <key>
 *
 * `<key>` is `<base>:<principal id>`, `<base>` being `redisKeyBase` of the
 * key prefix — the pub-sub Redis's unless the route names its own. Best
 * effort: a Redis failure is logged and the connection is served anyway.
 * ⇄ Rust `gatecast_core::registry` + `gatecast_proxy::registry`.
 */
import { redisKeyBase } from './pubsub/plugins/redis.js';
import { logError, logPrefix } from './log.js';

/** A set's lifetime when the route names none: a day. ⇄ Rust `DEFAULT_TTL_SECS`. */
export const REGISTRY_DEFAULT_TTL_SECONDS = 86_400;

/** `connectionRegistry` as an object. */
export interface ConnectionRegistryOption {
  /** Default: the pub-sub Redis's `keyPrefix`, else `proxy:connections`. */
  keyPrefix?: string;
  /** Default 86400 (a day), renewed on every connect. */
  ttlSeconds?: number;
  /** Default: the pub-sub Redis's `url`. */
  url?: string;
}

/** The setting, checked. ⇄ Rust `RegistryRule`. */
export interface RegistryRule {
  keyPrefix?: string;
  ttlSeconds: number;
  url?: string;
}

/** `true`, `false`/absent, or the object. ⇄ Rust `RegistryRule::from_json`. */
export function registryRule(value: unknown): RegistryRule | undefined {
  if (value === undefined || value === null || value === false) return undefined;
  if (value === true) return { ttlSeconds: REGISTRY_DEFAULT_TTL_SECONDS };
  if (typeof value !== 'object' || Array.isArray(value)) throw new Error('connectionRegistry must be true or an object');
  const o = value as Record<string, unknown>;
  const unknown = Object.keys(o).find((k) => !['keyPrefix', 'ttlSeconds', 'url'].includes(k));
  if (unknown !== undefined) throw new Error(`connectionRegistry: unknown field ${JSON.stringify(unknown)}`);
  for (const name of ['keyPrefix', 'url'] as const) {
    if (o[name] !== undefined && (typeof o[name] !== 'string' || o[name] === '')) throw new Error(`connectionRegistry.${name} must be a non-empty string`);
  }
  const ttl = o.ttlSeconds ?? REGISTRY_DEFAULT_TTL_SECONDS;
  if (typeof ttl !== 'number' || !Number.isInteger(ttl) || ttl <= 0) throw new Error('connectionRegistry.ttlSeconds must be a positive whole number');
  return { keyPrefix: o.keyPrefix as string | undefined, ttlSeconds: ttl, url: o.url as string | undefined };
}

/** One principal's set. ⇄ Rust `registry_key`. */
export function registryKey(prefix: string | undefined, principalId: string): string {
  return `${redisKeyBase(prefix)}:${principalId}`;
}

/** The Redis calls the registry makes (node-redis v4+ names). */
export interface RegistryRedis {
  sAdd(key: string, member: string): Promise<unknown>;
  expire(key: string, seconds: number): Promise<unknown>;
  sRem(key: string, member: string): Promise<unknown>;
  sCard(key: string): Promise<number>;
  del(key: string): Promise<unknown>;
  sMembers(key: string): Promise<string[]>;
  connect?(): Promise<unknown>;
  on?(event: 'error', listener: (err: unknown) => void): unknown;
  quit?(): Promise<unknown>;
}

/**
 * A registry over one Redis. `client` is a connected client, or a factory
 * that makes one (the default connects to `url` with `redis`, an optional
 * dependency, on first use).
 */
export class ConnectionRegistry {
  private clientPromise: Promise<RegistryRedis> | undefined;

  constructor(
    readonly rule: RegistryRule & { url: string },
    private readonly makeClient: () => Promise<RegistryRedis> = () => connectRedis(rule.url),
  ) {}

  private client(): Promise<RegistryRedis> {
    this.clientPromise ??= this.makeClient().catch((err) => {
      this.clientPromise = undefined;
      throw err;
    });
    return this.clientPromise;
  }

  key(principalId: string): string {
    return registryKey(this.rule.keyPrefix, principalId);
  }

  /** A connection opened. */
  async connected(principalId: string, callbackUrl: string): Promise<void> {
    const client = await this.client();
    const key = this.key(principalId);
    await client.sAdd(key, callbackUrl);
    await client.expire(key, this.rule.ttlSeconds);
  }

  /** A connection closed (after the route's `disconnectDelay`). */
  async disconnected(principalId: string, callbackUrl: string): Promise<void> {
    const client = await this.client();
    const key = this.key(principalId);
    await client.sRem(key, callbackUrl);
    if ((await client.sCard(key)) === 0) await client.del(key);
  }

  /** The callback URLs of a principal's live connections (any instance). */
  async lookup(principalId: string): Promise<string[]> {
    return (await this.client()).sMembers(this.key(principalId));
  }

  async close(): Promise<void> {
    const pending = this.clientPromise;
    this.clientPromise = undefined;
    if (pending) await (await pending.catch(() => undefined))?.quit?.().catch(() => {});
  }
}

async function connectRedis(url: string): Promise<RegistryRedis> {
  const { createClient } = (await import('redis')) as unknown as { createClient(o: { url: string }): RegistryRedis };
  const client = createClient({ url });
  client.on?.('error', (err) => logError(`${logPrefix()}: connection registry Redis:`, err));
  await client.connect?.();
  return client;
}

/**
 * Lifecycle hooks that keep `registry` current: wrap a route's own
 * `onConnected` / `onDisconnected`. A connection without a principal is not
 * registered (there is no one to find it by); a Redis failure is logged.
 */
export function withRegistry<T extends { onConnected?: (info: RegistryConnection, ctx: never) => void | Promise<void>; onDisconnected?: (info: RegistryConnection, ctx: never) => void | Promise<void> }>(route: T, registry: ConnectionRegistry, routeName: string): T {
  const guarded = async (what: string, info: RegistryConnection, call: (id: string) => Promise<void>) => {
    const id = info.principal?.id;
    if (!id) return;
    try {
      await call(id);
    } catch (err) {
      logError(`${logPrefix()}: connection registry (${routeName}) ${what} failed:`, err);
    }
  };
  return {
    ...route,
    async onConnected(info: RegistryConnection, ctx: never) {
      await guarded('connect', info, (id) => registry.connected(id, info.callbackUrl));
      await route.onConnected?.(info, ctx);
    },
    async onDisconnected(info: RegistryConnection, ctx: never) {
      try {
        await route.onDisconnected?.(info, ctx);
      } finally {
        await guarded('disconnect', info, (id) => registry.disconnected(id, info.callbackUrl));
      }
    },
  };
}

/** What the registry reads from a connection. */
export interface RegistryConnection {
  callbackUrl: string;
  principal?: { id: string };
}
