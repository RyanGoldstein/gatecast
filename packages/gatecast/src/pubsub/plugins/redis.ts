import type { PubSubPlugin, PubSubPluginContext } from '../types.js';

/**
 * Configuration for the `RedisPubSubConfig` consumer.
 *
 * Redis pub/sub — broadcast delivery over a channel per topic.
 */
export interface RedisPubSubConfig {
  /** Connection URL. **Activates the plugin.** (was `REDIS_URL`) */
  url?: string;
  /** Channel/key prefix. Default: `proxy:`. (was `REDIS_KEY_PREFIX`) */
  keyPrefix?: string;
}


/**
 * Redis pub/sub transport.
 *
 * Cross-instance delivery over Redis pub/sub channels: this instance pattern-
 * subscribes to `{prefix}:pubsub:*`, publishes local messages onto the channel for
 * their topic, and drops the echo of its own publishes.
 *
 * Unlike SNS this needs no inbound HTTP, so there is no `decode` — messages arrive
 * on the subscriber connection rather than through the publish endpoint.
 *
 * Requires `redis`, declared as an optional peer dependency and imported lazily.
 *
 * Configuration:
 *   REDIS_URL         — connection URL (required)
 *   REDIS_KEY_PREFIX  — channel namespace (default: `proxy:connections`)
 */

/** Minimal shape of the redis client we use, so the lazy import stays typed. */
interface RedisClient {
  connect(): Promise<unknown>;
  disconnect(): Promise<unknown>;
  on(event: 'error', listener: (err: Error) => void): unknown;
  publish(channel: string, message: string): Promise<unknown>;
  pSubscribe(
    pattern: string,
    listener: (message: string, channel: string) => void,
  ): Promise<unknown>;
}

interface RedisModule {
  createClient(options: { url: string }): RedisClient;
}

const DEFAULT_KEY_PREFIX = 'proxy:connections';

let subscriber: RedisClient | null = null;
let publisher: RedisClient | null = null;

/**
 * The Redis key base (⇄ `gatecast_core::broadcast::redis_key_base`): the
 * configured prefix — unset or empty means the default — with exactly ONE
 * trailing `:` removed. Prefix values conventionally carry their trailing
 * delimiter (`app:env:`) and the channel adds its own; without this the channel
 * is `app:env::pubsub:…`.
 */
export function redisKeyBase(prefix: string | undefined): string {
  const base = prefix ? prefix : DEFAULT_KEY_PREFIX;
  return base.endsWith(':') ? base.slice(0, -1) : base;
}

/** The channel a topic travels on (⇄ `gatecast_core::broadcast::redis_channel`). */
export function redisChannel(prefix: string | undefined, topic: string): string {
  return `${redisKeyBase(prefix)}:pubsub:${topic}`;
}

function channelFor(ctx: PubSubPluginContext<RedisPubSubConfig>, topic: string): string {
  return redisChannel(ctx.config.keyPrefix, topic);
}

const plugin: PubSubPlugin<RedisPubSubConfig> = {
  name: 'redis',
  description: 'Cross-instance pub-sub over Redis pub/sub channels',
  // Behind sns: chosen automatically only when SNS is not configured.
  priority: 20,

  canActivate(ctx: PubSubPluginContext<RedisPubSubConfig>): boolean {
    return Boolean(ctx.config.url);
  },

  async start(ctx: PubSubPluginContext<RedisPubSubConfig>): Promise<void> {
    const url = ctx.config.url;
    if (!url) {
      ctx.log.error('REDIS_URL is required');
      return;
    }

    const { createClient } = (await import('redis')) as unknown as RedisModule;

    // Redis requires a dedicated connection for subscriber mode — a client in
    // subscriber mode cannot issue ordinary commands, so publishing needs its own.
    subscriber = createClient({ url });
    subscriber.on('error', (err) => ctx.log.error('subscriber error:', err));
    await subscriber.connect();

    publisher = createClient({ url });
    publisher.on('error', (err) => ctx.log.error('publisher error:', err));
    await publisher.connect();

    const prefix = redisChannel(ctx.config.keyPrefix, '');

    await subscriber.pSubscribe(`${prefix}*`, (message, channel) => {
      const topic = channel.slice(prefix.length);

      let parsed: Record<string, unknown>;
      try {
        parsed = JSON.parse(message) as Record<string, unknown>;
      } catch {
        ctx.log.error('received invalid JSON on', channel);
        return;
      }

      // Redis delivers a publisher its own messages. Local fan-out already
      // happened before publish() was called, so re-delivering would duplicate.
      if (parsed._source === ctx.instanceId) return;

      const { _source: _ignored, ...payload } = parsed;
      ctx.deliver(topic, payload);
    });

    ctx.log.info('connected');
  },

  async stop(ctx: PubSubPluginContext<RedisPubSubConfig>): Promise<void> {
    const clients = [subscriber, publisher].filter((c): c is RedisClient => c !== null);
    subscriber = null;
    publisher = null;

    for (const client of clients) {
      try {
        await client.disconnect();
      } catch (err) {
        ctx.log.error('disconnect failed:', err);
      }
    }

    if (clients.length > 0) ctx.log.info('disconnected');
  },

  async publish(
    topic: string,
    message: Record<string, unknown>,
    ctx: PubSubPluginContext<RedisPubSubConfig>,
  ): Promise<void> {
    if (!publisher) return;
    try {
      // `_source` tags the message so this instance drops its own echo above.
      const payload = JSON.stringify({ ...message, _source: ctx.instanceId });
      await publisher.publish(channelFor(ctx, topic), payload);
    } catch (err) {
      ctx.log.error('publish failed:', err);
    }
  },
};

export default plugin;
