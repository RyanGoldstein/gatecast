import type { PubSubPlugin } from '../types.js';
import type { DecodedPublish, PubSubPluginContext } from '../types.js';
import { verifySnsSignature } from './_sns-signature.js';

/**
 * Configuration for the `SnsConfig` consumer.
 *
 * AWS SNS — fan-out by HTTP POST back to each instance.
 */
export interface SnsConfig {
  /** Topic ARN. **Activates the plugin** (with `endpointUrl`). (was `SNS_TOPIC_ARN`) */
  topicArn?: string;
  /** Publicly reachable base URL SNS delivers to. **Activates the plugin** (with `topicArn`). (was `SNS_ENDPOINT_URL`) */
  endpointUrl?: string;
  /** Verify the SNS signature on every delivery. Default: **true** — turn it off only against a local mock, because an unverified delivery is an unauthenticated publish. (was `SNS_VERIFY_SIGNATURES`) */
  verifySignatures?: boolean;
}


/**
 * AWS SNS pub-sub transport.
 *
 * Cross-instance delivery over an SNS topic: this instance subscribes its own
 * publish endpoint as an HTTPS subscriber, publishes local messages to the topic,
 * and unwraps the SNS envelope on the way back in.
 *
 * Requires `@aws-sdk/client-sns`, declared as an optional peer dependency and
 * imported lazily so consumers that use a different transport never pay for it.
 *
 * Configuration:
 *   SNS_TOPIC_ARN     — topic to publish to and subscribe against (required)
 *   SNS_ENDPOINT_URL  — public base URL this instance is reachable at (required)
 *   SNS_VERIFY_SIGNATURES — set to `false` to skip signature verification.
 *                     On by default: the publish endpoint must be publicly
 *                     reachable for SNS to deliver at all, so the signature is
 *                     the only thing separating a real delivery from anyone who
 *                     guessed the URL.
 */

/** Minimal shape of the SNS client we use, so the lazy import stays typed. */
interface SnsClient {
  send(command: unknown): Promise<{ SubscriptionArn?: string }>;
}

interface SnsModule {
  SNSClient: new (config: Record<string, unknown>) => SnsClient;
  SubscribeCommand: new (input: Record<string, unknown>) => unknown;
  UnsubscribeCommand: new (input: Record<string, unknown>) => unknown;
  PublishCommand: new (input: Record<string, unknown>) => unknown;
}

let sdk: SnsModule | undefined;
let client: SnsClient | undefined;
let subscriptionArn: string | undefined;

async function loadSdk(): Promise<SnsModule> {
  if (!sdk) {
    sdk = (await import('@aws-sdk/client-sns')) as unknown as SnsModule;
  }
  return sdk;
}

async function getClient(): Promise<SnsClient> {
  const mod = await loadSdk();
  if (!client) client = new mod.SNSClient({});
  return client;
}

const plugin: PubSubPlugin<SnsConfig> = {
  name: 'sns',
  description: 'Cross-instance pub-sub over an AWS SNS topic',
  // Ahead of redis: where both are configured, SNS is the deliberate choice and
  // Redis is the fallback. This preserves the host application's original precedence.
  priority: 10,

  canActivate(ctx: PubSubPluginContext<SnsConfig>): boolean {
    return Boolean(ctx.config.topicArn && ctx.config.endpointUrl);
  },

  async start(ctx: PubSubPluginContext<SnsConfig>): Promise<void> {
    const topicArn = ctx.config.topicArn;
    const endpointBase = ctx.config.endpointUrl;
    if (!topicArn || !endpointBase) {
      ctx.log.error('SNS_TOPIC_ARN and SNS_ENDPOINT_URL are both required');
      return;
    }

    // The `/sns` suffix is the URL topic segment; the real topic is read from the
    // envelope in decode(), so this only has to be a non-empty path segment.
    const endpoint = `${endpointBase}${ctx.publishPath}/sns`;

    try {
      const mod = await loadSdk();
      const sns = await getClient();
      const result = await sns.send(
        new mod.SubscribeCommand({
          TopicArn: topicArn,
          Protocol: 'https',
          Endpoint: endpoint,
        }),
      );
      subscriptionArn = result.SubscriptionArn;
      ctx.log.info(`subscription requested: ${subscriptionArn}`);
    } catch (err) {
      ctx.log.error('subscription failed:', err);
    }
  },

  async stop(ctx: PubSubPluginContext<SnsConfig>): Promise<void> {
    // 'pending confirmation' is SNS's placeholder ARN before the handshake
    // completes — there is nothing to unsubscribe yet.
    if (!subscriptionArn || subscriptionArn === 'pending confirmation') return;

    try {
      const mod = await loadSdk();
      const sns = await getClient();
      await sns.send(new mod.UnsubscribeCommand({ SubscriptionArn: subscriptionArn }));
      ctx.log.info(`unsubscribed: ${subscriptionArn}`);
    } catch (err) {
      ctx.log.error('unsubscribe failed:', err);
    } finally {
      subscriptionArn = undefined;
    }
  },

  async publish(
    _topic: string,
    message: Record<string, unknown>,
    ctx: PubSubPluginContext<SnsConfig>,
  ): Promise<void> {
    const topicArn = ctx.config.topicArn;
    if (!topicArn) return;

    try {
      const mod = await loadSdk();
      const sns = await getClient();
      // The topic travels inside the message body, not the SNS subject — decode()
      // reads it back out on receipt.
      await sns.send(
        new mod.PublishCommand({ TopicArn: topicArn, Message: JSON.stringify(message) }),
      );
    } catch (err) {
      ctx.log.error('publish failed:', err);
    }
  },

  async decode(
    body: Buffer,
    headers: Record<string, string | string[] | undefined>,
    urlTopic: string,
    ctx: PubSubPluginContext<SnsConfig>,
  ): Promise<DecodedPublish | null> {
    const snsType = headers['x-amz-sns-message-type'];

    // Not an SNS envelope — a direct POST to the publish endpoint. Passed through
    // so the endpoint keeps working for curl and for in-cluster callers; what
    // guards THAT path is `publishAuth`, not this signature.
    if (typeof snsType !== 'string') {
      return { topic: urlTopic, message: JSON.parse(body.toString()) as Record<string, unknown> };
    }

    const envelope = JSON.parse(body.toString()) as Record<string, unknown>;

    // Verify before acting on ANY field of the envelope — in particular before
    // fetching SubscribeURL, which would otherwise let a stranger point this
    // process at a URL of their choosing.
    // Defaults to ON: an unverified delivery is an unauthenticated publish, so
    // the insecure setting has to be asked for explicitly.
    if (ctx.config.verifySignatures !== false) {
      const topicArn = ctx.config.topicArn;
      const result = await verifySnsSignature(envelope, topicArn ? { topicArn } : {});
      if (!result.valid) {
        ctx.log.error(`rejected unverified SNS message: ${result.reason}`);
        throw new Error('SNS signature verification failed');
      }
    } else {
      ctx.log.warn('SNS signature verification is DISABLED');
    }

    if (snsType === 'SubscriptionConfirmation') {
      if (typeof envelope.SubscribeURL !== 'string') throw new Error('Missing SubscribeURL');
      await fetch(envelope.SubscribeURL);
      ctx.log.info('subscription confirmed');
      return null;
    }

    if (snsType === 'UnsubscribeConfirmation') {
      ctx.log.info('unsubscribe confirmation received');
      return null;
    }

    if (snsType === 'Notification') {
      if (typeof envelope.Message !== 'string') throw new Error('Missing SNS Message field');
      const inner = JSON.parse(envelope.Message) as Record<string, unknown>;
      const topic = typeof inner.topic === 'string' ? inner.topic : urlTopic;
      return { topic, message: inner };
    }

    ctx.log.warn(`ignoring unknown SNS message type: ${snsType}`);
    return null;
  },
};

export default plugin;
