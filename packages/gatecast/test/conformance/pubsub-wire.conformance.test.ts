/**
 * The broadcast transports' wire format, TypeScript (each plugin's own
 * helpers, `_broadcast.ts`, `_sns-signature.ts`) against Rust
 * (`gatecast_core::broadcast`). A fleet mixing the two runtimes on one NATS, MQTT,
 * AMQP, Kafka, GCP, Kinesis, Postgres or multicast group interoperates only if
 * these agree: the envelope, which subject a topic travels on, which instance
 * owns a subscription, what a signature covers.
 */
import { describe, expect, it } from 'vitest';
import { createRequire } from 'node:module';

import { deliverBroadcast, encodeBroadcast } from '../../src/pubsub/plugins/_broadcast.js';
import { toSubject } from '../../src/pubsub/plugins/nats.js';
import { toMqttTopic } from '../../src/pubsub/plugins/mqtt.js';
import { routingKey } from '../../src/pubsub/plugins/amqp.js';
import { postgresChannel } from '../../src/pubsub/plugins/postgres.js';
import { redisChannel } from '../../src/pubsub/plugins/redis.js';
import { subscriptionName } from '../../src/pubsub/plugins/gcp-pubsub.js';
import { consumerGroup } from '../../src/pubsub/plugins/kafka.js';
import { sign, verify } from '../../src/pubsub/plugins/multicast.js';
import { stringToSign, DEFAULT_CERT_HOST } from '../../src/pubsub/plugins/_sns-signature.js';
import type { PubSubPluginContext } from '../../src/pubsub/types.js';
import { nativeAvailable } from '../../src/native.js';

const native = () =>
  createRequire(import.meta.url)('@gatecast/native') as { pubsubWireReplay(script: string): string };

/** `deliverBroadcast`, reporting what it did rather than doing it. */
function tsDecode(raw: string, instance: string, fallback?: string): unknown {
  let delivered: unknown = null;
  let logged = '';
  const ctx = {
    instanceId: instance,
    config: {},
    log: { info() {}, warn() {}, error: (m: string) => { logged = m; } },
    deliver: (topic: string, message: Record<string, unknown>) => { delivered = { topic, message }; return 1; },
  } as unknown as PubSubPluginContext<Record<string, never>>;
  deliverBroadcast(raw, ctx, fallback);
  if (delivered) return delivered;
  if (/no topic/.test(logged)) return 'no-topic';
  if (logged) return 'invalid';
  return 'echo';
}

const TOPICS = ['doc.1', 'a b*c>d', 'room+1#x', 'x　y\tz', 'ü/😀', ''];
const SNS = [
  { Type: 'Notification', Message: 'm', MessageId: '1', Timestamp: 't', TopicArn: 'arn', Subject: null },
  { Type: 'Notification', Message: 'm', MessageId: 2, Subject: 'hi', Timestamp: 't', TopicArn: 'arn' },
  { Type: 'SubscriptionConfirmation', Message: 'm', MessageId: '1', SubscribeURL: 'u', Timestamp: 't', Token: 'k', TopicArn: 'a' },
  { Type: 'UnsubscribeConfirmation', Message: ['a', null, 1], MessageId: '1', SubscribeURL: 'u', Timestamp: 't', Token: 'k', TopicArn: 'a' },
  { Type: 'Other' }, {},
];

type Step = Record<string, unknown> & { op: string };
const SCRIPT: Step[] = [
  ...TOPICS.map((topic) => ({ op: 'encode', topic, message: { a: 1, nested: { b: [true, null] } }, instance: 'pod-a' })),
  ...[
    [encodeBroadcast('doc.1', { a: 1 }, 'pod-a'), 'pod-b', undefined],
    [encodeBroadcast('doc.1', { a: 1 }, 'pod-a'), 'pod-a', undefined],
    ['{"x":1}', 'p', 't'], ['{"x":1}', 'p', undefined], ['{"topic":5,"x":1}', 'p', 'fb'],
    ['{"topic":"t","message":[1]}', 'p', undefined], ['{"topic":"t","message":null}', 'p', undefined],
    ['not json', 'p', 't'], ['[1,2]', 'p', 't'], ['5', 'p', 't'], ['{"_source":"p","topic":"t"}', 'p', undefined],
  ].map(([raw, instance, fallback]) => ({ op: 'decode', raw, instance, fallback })),
  ...TOPICS.map((topic) => ({ op: 'nats', prefix: 'proxy.pubsub', topic })),
  ...TOPICS.map((topic) => ({ op: 'mqtt', prefix: 'proxy/pubsub', topic })),
  ...TOPICS.map((topic) => ({ op: 'amqp', prefix: 'proxy.pubsub', topic })),
  ...[undefined, 'my-channel', 'ok_1', 'ü😀', ''].map((channel) => ({ op: 'postgres', channel })),
  ...[undefined, '', 'app', 'app:', 'app::', ':', 'a:b:'].flatMap((prefix) => ['doc.1', '', '*'].map((topic) => ({ op: 'redis', prefix, topic }))),
  ...[[undefined, 'pod-1'], ['pre', 'a/b c😀'], ['x'.repeat(300), 'i'], ['', 'z']].map(([prefix, instance]) => ({ op: 'gcp', prefix, instance })),
  ...[[undefined, 'pod-1'], ['g', 'x']].map(([prefix, instance]) => ({ op: 'kafkaGroup', prefix, instance })),
  ...[['hello', 's3cret'], ['', 'k'], ['ü😀', 'üñí']].map(([payload, secret]) => ({ op: 'sign', payload, secret })),
  ...SNS.map((message) => ({ op: 'stringToSign', message })),
  ...['sns.us-east-1.amazonaws.com', 'sns.cn-north-1.amazonaws.com.cn', 'sns.us-east-1.amazonaws.com.evil.io', 'sns..amazonaws.com',
    'SNS.us-east-1.amazonaws.com', 'evil.com', 'sns.a_b.amazonaws.com'].map((host) => ({ op: 'certHost', host })),
];

function tsStep(s: Step): unknown {
  switch (s.op) {
    case 'encode': return encodeBroadcast(s.topic as string, s.message as Record<string, unknown>, s.instance as string);
    case 'decode': return tsDecode(s.raw as string, s.instance as string, s.fallback as string | undefined);
    case 'nats': return toSubject(s.prefix as string, s.topic as string);
    case 'mqtt': return toMqttTopic(s.prefix as string, s.topic as string);
    case 'amqp': return routingKey(s.prefix as string, s.topic as string);
    case 'postgres': return postgresChannel(s.channel as string | undefined);
    case 'redis': return redisChannel(s.prefix as string | undefined, s.topic as string);
    case 'gcp': return subscriptionName(s.prefix as string | undefined, s.instance as string);
    case 'kafkaGroup': return consumerGroup(s.prefix as string | undefined, s.instance as string);
    case 'sign': return sign(s.payload as string, s.secret as string).toString('base64');
    case 'stringToSign': try { return { ok: stringToSign(s.message as Record<string, unknown>) }; } catch (e) { return { error: (e as Error).message }; }
    case 'certHost': return DEFAULT_CERT_HOST.test(s.host as string);
    default: throw new Error(s.op);
  }
}

describe.runIf(nativeAvailable())('pub-sub wire format — TypeScript vs Rust', () => {
  it('⚠ the same envelope, subjects, names, signatures and signed strings', () => {
    const rust = JSON.parse(native().pubsubWireReplay(JSON.stringify(SCRIPT))) as unknown[];
    SCRIPT.forEach((step, i) => {
      const ts = tsStep(step);
      // The envelope is compared as JSON: key order is not part of the format.
      const [a, b] = step.op === 'encode' ? [JSON.parse(rust[i] as string), JSON.parse(ts as string)] : [rust[i], ts];
      expect(a, JSON.stringify(step)).toEqual(b);
    });
  });

  it('a datagram signed by one runtime verifies in the other, and nothing else does', () => {
    const fromRust = (JSON.parse(native().pubsubWireReplay(JSON.stringify([{ op: 'sign', payload: '{"a":1}', secret: 'k' }]))) as string[])[0]!;
    expect(verify(Buffer.from(fromRust, 'base64'), 'k')).toBe('{"a":1}');
    const fromTs = sign('{"a":1}', 'k').toString('base64');
    const [ok, wrong, short] = JSON.parse(native().pubsubWireReplay(JSON.stringify([
      { op: 'verify', datagram: fromTs, secret: 'k' },
      { op: 'verify', datagram: fromTs, secret: 'x' },
      { op: 'verify', datagram: Buffer.from(fromTs, 'base64').subarray(0, 32).toString('base64'), secret: 'k' },
    ]))) as (string | null)[];
    expect([ok, wrong, short]).toEqual(['{"a":1}', null, null]);
  });
});
