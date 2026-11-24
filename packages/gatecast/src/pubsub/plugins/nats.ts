import type { PubSubPlugin, PubSubPluginContext } from '../types.js';
import { optionalImport } from './_optional.js';
import type { BroadcastConfig } from './_broadcast.js';
import { deliverBroadcast, encodeBroadcast, subjectPrefix } from './_broadcast.js';

/**
 * Configuration for the `NatsConfig` consumer.
 *
 * NATS — subject-per-topic broadcast.
 */
export interface NatsConfig extends BroadcastConfig {
  /** Comma-separated server URLs. **Activates the plugin.** (was `NATS_SERVERS`) */
  servers?: string;
  /** Token auth. (was `NATS_TOKEN`) */
  token?: string;
  /** Username auth (with `pass`). (was `NATS_USER`) */
  user?: string;
  /** Password auth (with `user`). (was `NATS_PASS`) */
  pass?: string;
}


/**
 * NATS transport.
 *
 * Broadcast: this instance subscribes to `<prefix>.>` and receives every message
 * published by every instance, then filters locally against its own subscribers.
 * NATS's subject hierarchy does the coarse filtering, `ctx.deliver` the fine.
 *
 * Requires the optional peer dependency `nats`.
 *
 * Configuration:
 *   NATS_SERVERS          — comma-separated server URLs (required)
 *   NATS_TOKEN            — auth token, if the cluster requires one
 *   NATS_USER/NATS_PASS   — user credentials, if the cluster requires them
 *   PUBSUB_SUBJECT_PREFIX — subject namespace (default: `proxy.pubsub`)
 */

interface NatsSubscription { unsubscribe(): void }
interface NatsConnection {
  publish(subject: string, payload: Uint8Array): void;
  subscribe(subject: string, opts: { callback: (err: unknown, msg: { subject: string; data: Uint8Array }) => void }): NatsSubscription;
  drain(): Promise<void>;
  close(): Promise<void>;
}
interface NatsModule {
  connect(opts: Record<string, unknown>): Promise<NatsConnection>;
}

let connection: NatsConnection | null = null;
let subscription: NatsSubscription | null = null;

/**
 * NATS subjects are dot-delimited and `.` is the level separator, so a topic that
 * contains dots (`user.42`) already maps onto the hierarchy. Characters NATS
 * reserves (space, `*`, `>`) are escaped so a topic can never widen a wildcard.
 */
export function toSubject(prefix: string, topic: string): string {
  return `${prefix}.${topic.replace(/[ *>]/g, '_')}`;
}

const plugin: PubSubPlugin<NatsConfig> = {
  name: 'nats',
  description: 'Cross-instance pub-sub over NATS subjects',
  priority: 30,

  canActivate: (ctx) => Boolean(ctx.config.servers),

  async start(ctx: PubSubPluginContext<NatsConfig>): Promise<void> {
    const servers = ctx.config.servers;
    if (!servers) {
      ctx.log.error('NATS_SERVERS is required');
      return;
    }

    const { connect } = await optionalImport<NatsModule>('nats', 'nats');
    const options: Record<string, unknown> = { servers: servers.split(',').map((s) => s.trim()) };
    const token = ctx.config.token;
    const user = ctx.config.user;
    const pass = ctx.config.pass;
    if (token) options.token = token;
    if (user && pass) { options.user = user; options.pass = pass; }

    connection = await connect(options);

    const prefix = subjectPrefix(ctx);
    subscription = connection.subscribe(`${prefix}.>`, {
      callback: (err, msg) => {
        if (err) {
          ctx.log.error('subscription error:', err);
          return;
        }
        // The subject is a fallback only; the authoritative topic is in the
        // envelope, because escaping above is not reversible.
        const fallback = msg.subject.startsWith(`${prefix}.`)
          ? msg.subject.slice(prefix.length + 1)
          : undefined;
        deliverBroadcast(Buffer.from(msg.data), ctx, fallback);
      },
    });

    ctx.log.info(`connected, subscribed to ${prefix}.>`);
  },

  async stop(ctx: PubSubPluginContext<NatsConfig>): Promise<void> {
    subscription?.unsubscribe();
    subscription = null;
    if (connection) {
      // drain() flushes in-flight publishes before the socket goes away.
      try { await connection.drain(); } catch { await connection.close(); }
      connection = null;
      ctx.log.info('disconnected');
    }
  },

  publish(topic, message, ctx): void {
    if (!connection) return;
    const payload = encodeBroadcast(topic, message, ctx.instanceId);
    connection.publish(toSubject(subjectPrefix(ctx), topic), Buffer.from(payload));
  },
};

export default plugin;
