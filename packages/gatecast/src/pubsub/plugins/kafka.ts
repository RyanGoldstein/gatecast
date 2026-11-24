import type { PubSubPlugin, PubSubPluginContext } from '../types.js';
import { optionalImport } from './_optional.js';
import type { BroadcastConfig } from './_broadcast.js';
import { deliverBroadcast, encodeBroadcast } from './_broadcast.js';

/**
 * Configuration for the `KafkaConfig` consumer.
 *
 * Kafka — one topic, consumer group per instance.
 */
export interface KafkaConfig extends BroadcastConfig {
  /** Comma-separated broker list. **Activates the plugin.** (was `KAFKA_BROKERS`) */
  brokers?: string;
  /** Topic name. Default: `proxy.pubsub`. (was `KAFKA_TOPIC`) */
  topic?: string;
  /** Connect over TLS. (was `KAFKA_SSL`) */
  ssl?: boolean;
  /** SASL mechanism, e.g. `scram-sha-512`. (was `KAFKA_SASL_MECHANISM`) */
  saslMechanism?: string;
  /** SASL username. (was `KAFKA_SASL_USERNAME`) */
  saslUsername?: string;
  /** SASL password. (was `KAFKA_SASL_PASSWORD`) */
  saslPassword?: string;
  /** Consumer-group prefix; the instance id is appended. Default: `gatecast`. (was `KAFKA_GROUP_PREFIX`) */
  groupPrefix?: string;
}


/**
 * Kafka transport.
 *
 * Broadcast over a single topic, filtered locally. The detail that matters is the
 * consumer group: **each instance gets its own**, derived from `instanceId`.
 * Kafka delivers a partition to exactly one consumer per group, so instances
 * sharing a group would each see only a slice of the messages and subscribers on
 * the others would silently miss theirs. A group per instance turns Kafka's
 * queue semantics into the fan-out this needs.
 *
 * The corollary: these groups are disposable. Set `KAFKA_GROUP_PREFIX` somewhere
 * you are happy to accumulate short-lived consumer groups, and expect offsets to
 * be meaningless across restarts — the transport reads from the latest offset
 * because a message delivered after its subscriber disconnected is worthless.
 *
 * Requires the optional peer dependency `kafkajs`.
 *
 * Configuration:
 *   KAFKA_BROKERS      — comma-separated broker list (required)
 *   KAFKA_TOPIC        — topic to use (default: `proxy.pubsub`)
 *   KAFKA_GROUP_PREFIX — consumer group prefix (default: `gatecast`)
 *   KAFKA_SSL          — `true` to enable TLS
 *   KAFKA_SASL_MECHANISM / KAFKA_SASL_USERNAME / KAFKA_SASL_PASSWORD
 */

interface KafkaConsumer {
  connect(): Promise<void>;
  disconnect(): Promise<void>;
  subscribe(opts: { topic: string; fromBeginning: boolean }): Promise<void>;
  run(opts: { eachMessage: (p: { message: { value: Buffer | null } }) => Promise<void> }): Promise<void>;
}
interface KafkaProducer {
  connect(): Promise<void>;
  disconnect(): Promise<void>;
  send(opts: { topic: string; messages: Array<{ key?: string; value: string }> }): Promise<unknown>;
}
interface KafkaAdmin {
  connect(): Promise<void>;
  disconnect(): Promise<void>;
  createTopics(opts: { topics: Array<{ topic: string }>; waitForLeaders?: boolean }): Promise<boolean>;
}
interface KafkaClient {
  consumer(opts: { groupId: string }): KafkaConsumer;
  producer(): KafkaProducer;
  admin(): KafkaAdmin;
}
interface KafkaModule {
  Kafka: new (opts: Record<string, unknown>) => KafkaClient;
}

let consumer: KafkaConsumer | null = null;

/** This instance's own consumer group. */
export function consumerGroup(prefix: string | undefined, instanceId: string): string {
  return `${prefix ?? 'gatecast'}-${instanceId}`;
}
let producer: KafkaProducer | null = null;

function topicName(ctx: PubSubPluginContext<KafkaConfig>): string {
  return ctx.config.topic ?? 'proxy.pubsub';
}

const plugin: PubSubPlugin<KafkaConfig> = {
  name: 'kafka',
  description: 'Cross-instance pub-sub over a Kafka topic',
  priority: 40,

  canActivate: (ctx) => Boolean(ctx.config.brokers),

  async start(ctx: PubSubPluginContext<KafkaConfig>): Promise<void> {
    const brokers = ctx.config.brokers;
    if (!brokers) {
      ctx.log.error('KAFKA_BROKERS is required');
      return;
    }

    const { Kafka } = await optionalImport<KafkaModule>('kafkajs', 'kafka');

    const config: Record<string, unknown> = {
      clientId: `gatecast-${ctx.instanceId}`,
      brokers: brokers.split(',').map((b) => b.trim()),
    };
    if (ctx.config.ssl === true) config.ssl = true;
    const mechanism = ctx.config.saslMechanism;
    if (mechanism) {
      config.sasl = {
        mechanism,
        username: ctx.config.saslUsername,
        password: ctx.config.saslPassword,
      };
    }

    const kafka = new Kafka(config);
    const topic = topicName(ctx);

    // Create the topic when it does not exist, with the BROKER's defaults for
    // partitions and replication (⇄ Rust's `ensure_topic`). Without it a fresh
    // deployment depends on the broker's auto.create.topics.enable, and a broker
    // that disables it drops every message. Already existing returns false, not
    // an error; any other failure is logged and startup continues.
    const admin = kafka.admin();
    try {
      await admin.connect();
      if (await admin.createTopics({ topics: [{ topic }], waitForLeaders: true })) ctx.log.info(`created topic ${topic}`);
    } catch (err) {
      ctx.log.error(`cannot create topic ${topic}:`, err);
    } finally {
      await admin.disconnect().catch(() => {});
    }

    producer = kafka.producer();
    await producer.connect();

    // One group per instance — see the note above; sharing one silently drops
    // messages for every instance that did not win the partition.
    const groupId = consumerGroup(ctx.config.groupPrefix, ctx.instanceId);
    consumer = kafka.consumer({ groupId });
    await consumer.connect();
    // fromBeginning: false — replaying history to a freshly-started pod would
    // deliver messages whose subscribers disconnected long ago.
    await consumer.subscribe({ topic, fromBeginning: false });

    await consumer.run({
      eachMessage: async ({ message }) => {
        if (message.value) deliverBroadcast(message.value, ctx);
      },
    });

    ctx.log.info(`connected, consuming ${topic} as ${groupId}`);
  },

  async stop(ctx: PubSubPluginContext<KafkaConfig>): Promise<void> {
    try {
      await consumer?.disconnect();
      await producer?.disconnect();
      ctx.log.info('disconnected');
    } catch (err) {
      ctx.log.error('disconnect failed:', err);
    } finally {
      consumer = null;
      producer = null;
    }
  },

  async publish(topic, message, ctx): Promise<void> {
    if (!producer) return;
    await producer.send({
      topic: topicName(ctx),
      // Keying by pub-sub topic keeps one topic's messages on one partition, so
      // they stay in order relative to each other.
      messages: [{ key: topic, value: encodeBroadcast(topic, message, ctx.instanceId) }],
    });
  },
};

export default plugin;
