import type { PubSubPlugin, PubSubPluginContext } from '../types.js';
import { optionalImport } from './_optional.js';
import type { BroadcastConfig } from './_broadcast.js';
import { deliverBroadcast, encodeBroadcast } from './_broadcast.js';

/**
 * Configuration for the `GcpPubSubConfig` consumer.
 *
 * Google Cloud Pub/Sub.
 */
export interface GcpPubSubConfig extends BroadcastConfig {
  /** Topic name. **Activates the plugin.** (was `GCP_PUBSUB_TOPIC`) */
  topic?: string;
  /** GCP project id; falls back to ADC. (was `GCP_PROJECT_ID`) */
  projectId?: string;
  /** Per-instance subscription prefix. Default: `gatecast`. (was `GCP_PUBSUB_SUBSCRIPTION_PREFIX`) */
  subscriptionPrefix?: string;
}


/**
 * Google Cloud Pub/Sub transport.
 *
 * Broadcast, filtered locally. As with Kafka, the subscription is the detail that
 * matters: each instance creates its OWN subscription to the topic, because GCP
 * load-balances across the subscribers of a single subscription — sharing one
 * would deliver each message to exactly one replica.
 *
 * Instance subscriptions are created with an expiration policy so a pod that dies
 * without cleaning up does not leave a subscription accruing backlog forever.
 *
 * Requires the optional peer dependency `@google-cloud/pubsub`.
 *
 * Configuration:
 *   GCP_PUBSUB_TOPIC          — topic name (required)
 *   GCP_PROJECT_ID            — project (falls back to SDK resolution)
 *   GCP_PUBSUB_SUBSCRIPTION_PREFIX — subscription prefix (default: `gatecast`)
 */

interface GcpSubscription {
  on(event: 'message', cb: (msg: { data: Buffer; ack(): void }) => void): void;
  on(event: 'error', cb: (err: unknown) => void): void;
  close(): Promise<void>;
  delete(): Promise<unknown>;
}
interface GcpTopic {
  createSubscription(name: string, opts: Record<string, unknown>): Promise<[GcpSubscription]>;
  subscription(name: string): GcpSubscription;
  publishMessage(msg: { data: Buffer; attributes?: Record<string, string> }): Promise<string>;
}
interface GcpPubSubClient {
  topic(name: string): GcpTopic;
}
interface GcpModule {
  PubSub: new (opts: Record<string, unknown>) => GcpPubSubClient;
}

let subscription: GcpSubscription | null = null;

/** This instance's own subscription. GCP ids allow letters, digits and -_.~+% only. */
export function subscriptionName(prefix: string | undefined, instanceId: string): string {
  return `${prefix ?? 'gatecast'}-${instanceId}`.replace(/[^A-Za-z0-9\-_.~+%]/g, '-').slice(0, 255);
}
let topic: GcpTopic | null = null;

const plugin: PubSubPlugin<GcpPubSubConfig> = {
  name: 'gcp-pubsub',
  description: 'Cross-instance pub-sub over Google Cloud Pub/Sub',
  priority: 70,

  canActivate: (ctx) => Boolean(ctx.config.topic),

  async start(ctx: PubSubPluginContext<GcpPubSubConfig>): Promise<void> {
    const topicName = ctx.config.topic;
    if (!topicName) {
      ctx.log.error('GCP_PUBSUB_TOPIC is required');
      return;
    }

    const { PubSub } = await optionalImport<GcpModule>('@google-cloud/pubsub', 'gcp-pubsub');
    const projectId = ctx.config.projectId;
    const client = new PubSub(projectId ? { projectId } : {});
    topic = client.topic(topicName);

    const name = subscriptionName(ctx.config.subscriptionPrefix, ctx.instanceId);

    try {
      const [created] = await topic.createSubscription(name, {
        // Reclaimed automatically if this pod dies without cleaning up.
        expirationPolicy: { ttl: { seconds: 86400 } },
        messageRetentionDuration: { seconds: 600 },
      });
      subscription = created;
    } catch (err) {
      // Already exists (a restart reusing the same instanceId) — attach to it.
      ctx.log.warn('reusing existing subscription:', err);
      subscription = topic.subscription(name);
    }

    subscription.on('error', (err) => ctx.log.error('subscription error:', err));
    subscription.on('message', (msg) => {
      // Acked immediately: this is live fan-out, so redelivery of a message whose
      // subscriber has gone is pure cost.
      msg.ack();
      deliverBroadcast(msg.data, ctx);
    });

    ctx.log.info(`connected, subscribed to ${topicName} as ${name}`);
  },

  async stop(ctx: PubSubPluginContext<GcpPubSubConfig>): Promise<void> {
    if (!subscription) return;
    try {
      await subscription.close();
      // Delete rather than leak: instance subscriptions are disposable, and a
      // stranded one accrues backlog and cost.
      await subscription.delete();
      ctx.log.info('subscription deleted');
    } catch (err) {
      ctx.log.error('cleanup failed (expiration policy will reclaim it):', err);
    } finally {
      subscription = null;
      topic = null;
    }
  },

  async publish(pubTopic, message, ctx): Promise<void> {
    if (!topic) return;
    await topic.publishMessage({
      data: Buffer.from(encodeBroadcast(pubTopic, message, ctx.instanceId)),
      attributes: { topic: pubTopic, source: ctx.instanceId },
    });
  },
};

export default plugin;
