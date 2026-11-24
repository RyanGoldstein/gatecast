import type { PubSubPluginContext } from '../types.js';

/**
 * Configuration for the `BroadcastConfig` consumer.
 *
 * Shared by the broadcast transports (nats, kafka, mqtt, amqp, gcp, kinesis, postgres).
 */
export interface BroadcastConfig {
  /** Prefix for broker subjects/topics. Default: `proxy.pubsub`. (was `PUBSUB_SUBJECT_PREFIX`) */
  subjectPrefix?: string;
}


/**
 * Envelope shared by the broadcast transports.
 *
 * These brokers deliver every message to every instance, including the one that
 * published it — and local fan-out has already happened by the time `publish` is
 * called, so re-delivering the echo would show every subscriber the message twice.
 * Tagging with the publishing instance is what makes the echo recognisable.
 *
 * The topic travels inside the payload rather than only in the broker's own
 * subject, so a transport with no subject hierarchy (Kafka, Kinesis) works the
 * same way as one that has it (NATS, MQTT).
 */
export interface BroadcastEnvelope {
  topic: string;
  message: Record<string, unknown>;
  /** Instance that published it. */
  _source: string;
}

/** Wrap a message for the wire. */
export function encodeBroadcast(
  topic: string,
  message: Record<string, unknown>,
  instanceId: string,
): string {
  return JSON.stringify({ topic, message, _source: instanceId } satisfies BroadcastEnvelope);
}

/**
 * Unwrap a message received from the broker and hand it to local subscribers.
 *
 * Returns the recipient count, or `null` when the message was this instance's own
 * echo or could not be parsed. Malformed input is logged and dropped: one bad
 * message on a shared topic must not stall the consumer loop.
 */
export function deliverBroadcast(
  raw: string | Buffer,
  ctx: PubSubPluginContext<BroadcastConfig>,
  fallbackTopic?: string,
): number | null {
  let parsed: Partial<BroadcastEnvelope> & Record<string, unknown>;
  try {
    parsed = JSON.parse(typeof raw === 'string' ? raw : raw.toString('utf8'));
  } catch {
    ctx.log.error('received invalid JSON, dropping');
    return null;
  }

  // Only an OBJECT is a message. A bare number or array used to be handed to
  // subscribers as one; the Rust runtime drops it, and so does this.
  if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
    ctx.log.error('received non-object JSON, dropping');
    return null;
  }

  if (parsed._source === ctx.instanceId) return null;

  const topic = typeof parsed.topic === 'string' ? parsed.topic : fallbackTopic;
  if (!topic) {
    ctx.log.error('received message with no topic, dropping');
    return null;
  }

  // Accept a bare payload too, so a message published by something that does not
  // speak this envelope still reaches subscribers.
  const message =
    parsed.message && typeof parsed.message === 'object' && !Array.isArray(parsed.message)
      ? (parsed.message as Record<string, unknown>)
      : (parsed as Record<string, unknown>);

  return ctx.deliver(topic, message);
}

/** Broker subject/topic namespace, e.g. `proxy.pubsub`. */
export function subjectPrefix(ctx: PubSubPluginContext<BroadcastConfig>, fallback = 'proxy.pubsub'): string {
  return ctx.config.subjectPrefix ?? fallback;
}
