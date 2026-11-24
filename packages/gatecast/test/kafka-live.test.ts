import { describe, it, expect } from 'vitest';
import { startServer } from '../src/server.js';

/**
 * The Kafka transport creates its topic when it does not exist (⇄ Rust's
 * `ensure_topic`). Without that, a fresh deployment depends on the broker's
 * auto.create.topics.enable and, where it is off, drops every message.
 *
 * LIVE: skipped unless KAFKA_TEST_BROKERS is set and `kafkajs` is installed.
 */
const brokers = process.env.KAFKA_TEST_BROKERS;

describe.runIf(Boolean(brokers))('kafka (LIVE broker)', () => {
  it('creates a topic that does not exist yet', async () => {
    const { Kafka } = (await import('kafkajs')) as unknown as {
      Kafka: new (o: object) => { admin(): { connect(): Promise<void>; listTopics(): Promise<string[]>; disconnect(): Promise<void> } };
    };
    const topic = `gatecast-create-${Date.now().toString(36)}`;
    const server = await startServer({
      port: 0,
      logPrefix: 'kafka-live',
      handlersDir: false,
      hooks: { messaging: true },
      backends: { default: 'http://127.0.0.1:9' },
      pubsub: 'kafka',
      pubsubConfig: { kafka: { brokers: brokers!, topic } },
    });
    try {
      // startServer starts pub-sub in the background once it is listening, so
      // wait for the topic rather than expecting it on return.
      const admin = new Kafka({ brokers: brokers!.split(','), logLevel: 0 }).admin();
      await admin.connect();
      let topics: string[] = [];
      for (let i = 0; i < 50 && !topics.includes(topic); i++) {
        await new Promise((r) => setTimeout(r, 200));
        topics = await admin.listTopics();
      }
      await admin.disconnect();
      expect(topics).toContain(topic);
    } finally {
      await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    }
  }, 30_000);
});
