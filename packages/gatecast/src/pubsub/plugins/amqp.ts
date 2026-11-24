import type { PubSubPlugin, PubSubPluginContext } from '../types.js';
import { optionalImport } from './_optional.js';
import type { BroadcastConfig } from './_broadcast.js';
import { deliverBroadcast, encodeBroadcast, subjectPrefix } from './_broadcast.js';

/**
 * Configuration for the `AmqpConfig` consumer.
 *
 * AMQP 0-9-1 (RabbitMQ) — a fanout exchange.
 */
export interface AmqpConfig extends BroadcastConfig {
  /** Broker URL. **Activates the plugin.** (was `AMQP_URL`) */
  url?: string;
  /** Fanout exchange name. Default: `proxy.pubsub`. (was `AMQP_EXCHANGE`) */
  exchange?: string;
}


/**
 * RabbitMQ / AMQP 0-9-1 transport.
 *
 * Broadcast via a `topic` exchange. The important detail is the queue: each
 * instance declares its OWN exclusive, auto-delete queue bound to `#`. A shared
 * queue would load-balance — one instance would get each message and the
 * subscribers on the others would hear nothing.
 *
 * Requires the optional peer dependency `amqplib`.
 *
 * Configuration:
 *   AMQP_URL              — broker URL, e.g. `amqp://guest:guest@rabbit:5672` (required)
 *   AMQP_EXCHANGE         — exchange name (default: `proxy.pubsub`)
 *   PUBSUB_SUBJECT_PREFIX — routing-key namespace (default: `proxy.pubsub`)
 */

interface AmqpChannel {
  assertExchange(name: string, type: string, opts: Record<string, unknown>): Promise<unknown>;
  assertQueue(name: string, opts: Record<string, unknown>): Promise<{ queue: string }>;
  bindQueue(queue: string, exchange: string, pattern: string): Promise<unknown>;
  consume(queue: string, cb: (msg: { content: Buffer; fields: { routingKey: string } } | null) => void, opts: Record<string, unknown>): Promise<unknown>;
  publish(exchange: string, routingKey: string, content: Buffer): boolean;
  close(): Promise<void>;
}
interface AmqpConnection {
  createChannel(): Promise<AmqpChannel>;
  close(): Promise<void>;
  on(event: 'error' | 'close', cb: (err?: unknown) => void): void;
}
interface AmqpModule {
  connect(url: string): Promise<AmqpConnection>;
}

let connection: AmqpConnection | null = null;
let channel: AmqpChannel | null = null;

function exchangeName(ctx: PubSubPluginContext<AmqpConfig>): string {
  return ctx.config.exchange ?? 'proxy.pubsub';
}

/** AMQP routing keys are dot-delimited; `*` and `#` are wildcards. */
export function routingKey(prefix: string, topic: string): string {
  return `${prefix}.${topic.replace(/[*#\s]/g, '_')}`;
}

const plugin: PubSubPlugin<AmqpConfig> = {
  name: 'amqp',
  description: 'Cross-instance pub-sub over a RabbitMQ topic exchange',
  priority: 60,

  canActivate: (ctx) => Boolean(ctx.config.url),

  async start(ctx: PubSubPluginContext<AmqpConfig>): Promise<void> {
    const url = ctx.config.url;
    if (!url) {
      ctx.log.error('AMQP_URL is required');
      return;
    }

    const amqp = await optionalImport<AmqpModule>('amqplib', 'amqp');
    connection = await amqp.connect(url);
    connection.on('error', (err) => ctx.log.error('connection error:', err));
    channel = await connection.createChannel();

    const exchange = exchangeName(ctx);
    await channel.assertExchange(exchange, 'topic', { durable: false });

    // Exclusive + auto-delete: private to this instance and reclaimed the moment
    // the pod goes away, so a rolling deploy leaves no orphaned queues behind.
    const { queue } = await channel.assertQueue('', { exclusive: true, autoDelete: true });
    await channel.bindQueue(queue, exchange, '#');

    const prefix = subjectPrefix(ctx);
    await channel.consume(
      queue,
      (msg) => {
        if (!msg) return;
        const key = msg.fields.routingKey;
        const fallback = key.startsWith(`${prefix}.`) ? key.slice(prefix.length + 1) : undefined;
        deliverBroadcast(msg.content, ctx, fallback);
      },
      // noAck: this is live fan-out, not a work queue — a message that arrives
      // after its subscriber has gone is worthless, so redelivery buys nothing.
      { noAck: true },
    );

    ctx.log.info(`connected, consuming ${exchange} on an exclusive queue`);
  },

  async stop(ctx: PubSubPluginContext<AmqpConfig>): Promise<void> {
    try {
      await channel?.close();
      await connection?.close();
      ctx.log.info('disconnected');
    } catch (err) {
      ctx.log.error('disconnect failed:', err);
    } finally {
      channel = null;
      connection = null;
    }
  },

  publish(topic, message, ctx): void {
    if (!channel) return;
    channel.publish(
      exchangeName(ctx),
      routingKey(subjectPrefix(ctx), topic),
      Buffer.from(encodeBroadcast(topic, message, ctx.instanceId)),
    );
  },
};

export default plugin;
