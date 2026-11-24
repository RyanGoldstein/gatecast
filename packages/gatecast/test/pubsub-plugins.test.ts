import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import type { PubSubPlugin, PubSubPluginContext } from '../src/pubsub/types.js';

// ── Test doubles for the optional peer dependencies ──────────────────

const snsSend = vi.fn();

vi.mock('@aws-sdk/client-sns', () => ({
  SNSClient: class {
    send = snsSend;
  },
  SubscribeCommand: class {
    constructor(public input: Record<string, unknown>) {}
  },
  UnsubscribeCommand: class {
    constructor(public input: Record<string, unknown>) {}
  },
  PublishCommand: class {
    constructor(public input: Record<string, unknown>) {}
  },
}));

interface FakeRedis {
  url: string;
  connected: boolean;
  published: Array<{ channel: string; message: string }>;
  patterns: Array<{ pattern: string; listener: (message: string, channel: string) => void }>;
}

const redisClients: FakeRedis[] = [];

vi.mock('redis', () => ({
  createClient: ({ url }: { url: string }) => {
    const client: FakeRedis = { url, connected: false, published: [], patterns: [] };
    redisClients.push(client);
    return {
      connect: async () => {
        client.connected = true;
      },
      disconnect: async () => {
        client.connected = false;
      },
      on: () => {},
      publish: async (channel: string, message: string) => {
        client.published.push({ channel, message });
      },
      pSubscribe: async (
        pattern: string,
        listener: (message: string, channel: string) => void,
      ) => {
        client.patterns.push({ pattern, listener });
      },
    };
  },
}));

// ── Helpers ──────────────────────────────────────────────────────────

const delivered: Array<{ topic: string; message: Record<string, unknown> }> = [];

function makeContext(
  config: Record<string, unknown> = {},
  overrides: Partial<PubSubPluginContext<never>> = {},
): PubSubPluginContext<never> {
  return {
    deliver: (topic, message) => {
      delivered.push({ topic, message });
      return 1;
    },
    publishPath: '/_proxy/publish',
    instanceId: 'instance-1',
    config: config as never,
    log: { info: () => {}, warn: () => {}, error: () => {} },
    ...overrides,
  };
}

/** Re-import a plugin with its module-level state reset. */
async function freshPlugin(path: string): Promise<PubSubPlugin> {
  vi.resetModules();
  const mod = (await import(path)) as { default: PubSubPlugin };
  return mod.default;
}

beforeEach(() => {
  snsSend.mockReset();
  redisClients.length = 0;
  delivered.length = 0;
});

// ── SNS ──────────────────────────────────────────────────────────────

describe('sns plugin — activation', () => {
  it('activates only when both the topic ARN and endpoint URL are set', async () => {
    const sns = await freshPlugin('../src/pubsub/plugins/sns.js');
    expect(
      sns.canActivate?.(
        makeContext({ topicArn: 'arn:x', endpointUrl: 'https://p.example' }),
      ),
    ).toBe(true);
    expect(sns.canActivate?.(makeContext({ topicArn: 'arn:x' }))).toBe(false);
    expect(sns.canActivate?.(makeContext({}))).toBe(false);
  });

  it('ranks ahead of redis so it wins automatic selection', async () => {
    const sns = await freshPlugin('../src/pubsub/plugins/sns.js');
    const redis = await freshPlugin('../src/pubsub/plugins/redis.js');
    expect(sns.priority ?? 100).toBeLessThan(redis.priority ?? 100);
  });
});

describe('sns plugin — subscription lifecycle', () => {
  it('subscribes its own publish endpoint as an HTTPS subscriber', async () => {
    const sns = await freshPlugin('../src/pubsub/plugins/sns.js');
    snsSend.mockResolvedValue({ SubscriptionArn: 'arn:sub:1' });

    await sns.start?.(
      makeContext({
        topicArn: 'arn:aws:sns:us-east-1:1:topic',
        endpointUrl: 'https://proxy.example.com',
      }),
    );

    expect(snsSend).toHaveBeenCalledTimes(1);
    expect(snsSend.mock.calls[0][0].input).toEqual({
      TopicArn: 'arn:aws:sns:us-east-1:1:topic',
      Protocol: 'https',
      Endpoint: 'https://proxy.example.com/_proxy/publish/sns',
    });
  });

  it('unsubscribes on stop using the ARN it was given', async () => {
    const sns = await freshPlugin('../src/pubsub/plugins/sns.js');
    const ctx = makeContext({
      topicArn: 'arn:topic',
      endpointUrl: 'https://proxy.example.com',
    });
    snsSend.mockResolvedValue({ SubscriptionArn: 'arn:sub:9' });
    await sns.start?.(ctx);

    snsSend.mockClear();
    await sns.stop?.(ctx);

    expect(snsSend).toHaveBeenCalledTimes(1);
    expect(snsSend.mock.calls[0][0].input).toEqual({ SubscriptionArn: 'arn:sub:9' });
  });

  it('does not attempt to unsubscribe an unconfirmed subscription', async () => {
    const sns = await freshPlugin('../src/pubsub/plugins/sns.js');
    const ctx = makeContext({
      topicArn: 'arn:topic',
      endpointUrl: 'https://proxy.example.com',
    });
    snsSend.mockResolvedValue({ SubscriptionArn: 'pending confirmation' });
    await sns.start?.(ctx);

    snsSend.mockClear();
    await sns.stop?.(ctx);
    expect(snsSend).not.toHaveBeenCalled();
  });

  it('survives a failed subscription without throwing', async () => {
    const sns = await freshPlugin('../src/pubsub/plugins/sns.js');
    snsSend.mockRejectedValue(new Error('network down'));
    await expect(
      sns.start?.(
        makeContext({ topicArn: 'arn:t', endpointUrl: 'https://p.example' }),
      ),
    ).resolves.toBeUndefined();
  });
});

describe('sns plugin — publish', () => {
  it('publishes the message to the topic as a JSON string', async () => {
    const sns = await freshPlugin('../src/pubsub/plugins/sns.js');
    snsSend.mockResolvedValue({});

    await sns.publish?.(
      'user.42',
      { topic: 'user.42', event: 'saved' },
      makeContext({ topicArn: 'arn:topic' }),
    );

    expect(snsSend.mock.calls[0][0].input).toEqual({
      TopicArn: 'arn:topic',
      Message: JSON.stringify({ topic: 'user.42', event: 'saved' }),
    });
  });

  it('does nothing when no topic ARN is configured', async () => {
    const sns = await freshPlugin('../src/pubsub/plugins/sns.js');
    await sns.publish?.('t', {}, makeContext({}));
    expect(snsSend).not.toHaveBeenCalled();
  });
});

describe('sns plugin — decode', () => {
  let fetchSpy: ReturnType<typeof vi.spyOn>;

  /** Envelope handling in isolation — signature verification has its own suite. */
  const unverified = (config: Record<string, unknown> = {}) =>
    makeContext({ verifySignatures: false, ...config });

  beforeEach(() => {
    fetchSpy = vi
      .spyOn(globalThis, 'fetch')
      .mockResolvedValue(new Response('ok')) as ReturnType<typeof vi.spyOn>;
  });

  afterEach(() => {
    fetchSpy.mockRestore();
  });

  it('confirms a SubscriptionConfirmation and suppresses fan-out', async () => {
    const sns = await freshPlugin('../src/pubsub/plugins/sns.js');
    const body = Buffer.from(
      JSON.stringify({ SubscribeURL: 'https://sns.example/confirm?token=abc' }),
    );

    const result = await sns.decode?.(
      body,
      { 'x-amz-sns-message-type': 'SubscriptionConfirmation' },
      'sns',
      unverified(),
    );

    expect(result).toBeNull();
    expect(fetchSpy).toHaveBeenCalledWith('https://sns.example/confirm?token=abc');
  });

  it('rejects a SubscriptionConfirmation with no SubscribeURL', async () => {
    const sns = await freshPlugin('../src/pubsub/plugins/sns.js');
    await expect(
      sns.decode?.(
        Buffer.from('{}'),
        { 'x-amz-sns-message-type': 'SubscriptionConfirmation' },
        'sns',
        unverified(),
      ),
    ).rejects.toThrow('Missing SubscribeURL');
  });

  it('suppresses fan-out for an UnsubscribeConfirmation', async () => {
    const sns = await freshPlugin('../src/pubsub/plugins/sns.js');
    const result = await sns.decode?.(
      Buffer.from('{}'),
      { 'x-amz-sns-message-type': 'UnsubscribeConfirmation' },
      'sns',
      unverified(),
    );
    expect(result).toBeNull();
  });

  it('unwraps a Notification envelope and takes the topic from the inner message', async () => {
    const sns = await freshPlugin('../src/pubsub/plugins/sns.js');
    const body = Buffer.from(
      JSON.stringify({ Message: JSON.stringify({ topic: 'user.7', event: 'ping' }) }),
    );

    const result = await sns.decode?.(
      body,
      { 'x-amz-sns-message-type': 'Notification' },
      'sns',
      unverified(),
    );

    expect(result).toEqual({ topic: 'user.7', message: { topic: 'user.7', event: 'ping' } });
  });

  it('falls back to the URL topic when the inner message carries none', async () => {
    const sns = await freshPlugin('../src/pubsub/plugins/sns.js');
    const body = Buffer.from(JSON.stringify({ Message: JSON.stringify({ event: 'ping' }) }));

    const result = await sns.decode?.(
      body,
      { 'x-amz-sns-message-type': 'Notification' },
      'from-url',
      unverified(),
    );

    expect(result).toEqual({ topic: 'from-url', message: { event: 'ping' } });
  });

  it('rejects a Notification with no Message field', async () => {
    const sns = await freshPlugin('../src/pubsub/plugins/sns.js');
    await expect(
      sns.decode?.(
        Buffer.from('{}'),
        { 'x-amz-sns-message-type': 'Notification' },
        'sns',
        unverified(),
      ),
    ).rejects.toThrow('Missing SNS Message field');
  });

  it('passes a plain JSON POST through unchanged', async () => {
    const sns = await freshPlugin('../src/pubsub/plugins/sns.js');
    const result = await sns.decode?.(
      Buffer.from(JSON.stringify({ event: 'direct' })),
      {},
      'script.42',
      unverified(),
    );
    expect(result).toEqual({ topic: 'script.42', message: { event: 'direct' } });
  });
});

// ── Redis ────────────────────────────────────────────────────────────

describe('redis plugin', () => {
  it('activates only when REDIS_URL is set', async () => {
    const redis = await freshPlugin('../src/pubsub/plugins/redis.js');
    expect(redis.canActivate?.(makeContext({ url: 'redis://x' }))).toBe(true);
    expect(redis.canActivate?.(makeContext({}))).toBe(false);
  });

  it('opens separate subscriber and publisher connections', async () => {
    // Redis forbids ordinary commands on a client in subscriber mode.
    const redis = await freshPlugin('../src/pubsub/plugins/redis.js');
    await redis.start?.(makeContext({ url: 'redis://localhost:6379' }));

    expect(redisClients).toHaveLength(2);
    expect(redisClients.every((client) => client.connected)).toBe(true);
  });

  it('pattern-subscribes to every topic channel under the key prefix', async () => {
    const redis = await freshPlugin('../src/pubsub/plugins/redis.js');
    await redis.start?.(
      makeContext({ url: 'redis://x', keyPrefix: 'fd:conns' }),
    );
    expect(redisClients[0].patterns[0].pattern).toBe('fd:conns:pubsub:*');
  });

  it('a prefix carrying its own trailing ":" is not doubled (app:env: → app:env:pubsub:*)', async () => {
    const redis = await freshPlugin('../src/pubsub/plugins/redis.js');
    await redis.start?.(makeContext({ url: 'redis://x', keyPrefix: 'app:env:' }));
    expect(redisClients[0].patterns[0].pattern).toBe('app:env:pubsub:*');
  });

  it('an EMPTY key prefix means the default, as in Rust', async () => {
    const redis = await freshPlugin('../src/pubsub/plugins/redis.js');
    await redis.start?.(makeContext({ url: 'redis://x', keyPrefix: '' }));
    expect(redisClients[0].patterns[0].pattern).toBe('proxy:connections:pubsub:*');
  });

  it('defaults the key prefix when none is configured', async () => {
    const redis = await freshPlugin('../src/pubsub/plugins/redis.js');
    await redis.start?.(makeContext({ url: 'redis://x' }));
    expect(redisClients[0].patterns[0].pattern).toBe('proxy:connections:pubsub:*');
  });

  it('delivers a message from another instance, stripping the source tag', async () => {
    const redis = await freshPlugin('../src/pubsub/plugins/redis.js');
    const ctx = makeContext({ url: 'redis://x' });
    await redis.start?.(ctx);

    const { listener } = redisClients[0].patterns[0];
    listener(
      JSON.stringify({ _source: 'instance-2', event: 'saved' }),
      'proxy:connections:pubsub:user.42',
    );

    expect(delivered).toEqual([{ topic: 'user.42', message: { event: 'saved' } }]);
  });

  it('drops the echo of its own publish', async () => {
    const redis = await freshPlugin('../src/pubsub/plugins/redis.js');
    const ctx = makeContext({ url: 'redis://x' });
    await redis.start?.(ctx);

    const { listener } = redisClients[0].patterns[0];
    // Local fan-out already happened before publish() ran; re-delivering would double up.
    listener(
      JSON.stringify({ _source: 'instance-1', event: 'saved' }),
      'proxy:connections:pubsub:user.42',
    );

    expect(delivered).toEqual([]);
  });

  it('ignores a malformed payload without throwing', async () => {
    const redis = await freshPlugin('../src/pubsub/plugins/redis.js');
    await redis.start?.(makeContext({ url: 'redis://x' }));

    const { listener } = redisClients[0].patterns[0];
    expect(() => listener('not json', 'proxy:connections:pubsub:t')).not.toThrow();
    expect(delivered).toEqual([]);
  });

  it('publishes onto the topic channel, tagged with the instance id', async () => {
    const redis = await freshPlugin('../src/pubsub/plugins/redis.js');
    const ctx = makeContext({ url: 'redis://x' });
    await redis.start?.(ctx);

    await redis.publish?.('user.42', { event: 'saved' }, ctx);

    const publisher = redisClients[1];
    expect(publisher.published).toEqual([
      {
        channel: 'proxy:connections:pubsub:user.42',
        message: JSON.stringify({ event: 'saved', _source: 'instance-1' }),
      },
    ]);
  });

  it('does not publish before start has opened a connection', async () => {
    const redis = await freshPlugin('../src/pubsub/plugins/redis.js');
    await redis.publish?.('t', {}, makeContext({ url: 'redis://x' }));
    expect(redisClients).toHaveLength(0);
  });

  it('disconnects both clients on stop', async () => {
    const redis = await freshPlugin('../src/pubsub/plugins/redis.js');
    const ctx = makeContext({ url: 'redis://x' });
    await redis.start?.(ctx);
    await redis.stop?.(ctx);
    expect(redisClients.every((client) => !client.connected)).toBe(true);
  });

  it('has no decoder — messages arrive on the subscriber connection', async () => {
    const redis = await freshPlugin('../src/pubsub/plugins/redis.js');
    expect(redis.decode).toBeUndefined();
  });
});

describe('local fan-out and transport delivery do not overlap', () => {
  /**
   * The invariant behind tying `publish` to a transport: local delivery is the
   * optimisation that skips a network hop for subscribers on this pod, so every
   * transport must exclude them. Without that, a publish would reach a
   * co-located subscriber twice — once locally, once back through the broker.
   */
  it('tags an outbound message with the originating instance', async () => {
    const { encodeBroadcast } = await import('../src/pubsub/plugins/_broadcast.js');
    expect(JSON.parse(encodeBroadcast('t', { body: 1 }, 'pod-A'))._source).toBe('pod-A');
  });

  it('drops a message this instance sent, and delivers one from elsewhere', async () => {
    const { encodeBroadcast, deliverBroadcast } = await import('../src/pubsub/plugins/_broadcast.js');
    const ctx = makeContext();
    delivered.length = 0;

    // This instance's own echo: already fanned out locally before publish() ran.
    expect(deliverBroadcast(encodeBroadcast('t', { body: 1 }, ctx.instanceId), ctx, 't')).toBeNull();
    expect(delivered).toHaveLength(0);

    // Another pod's publish: this is the half local fan-out could not reach.
    expect(deliverBroadcast(encodeBroadcast('t', { body: 2 }, 'other-pod'), ctx, 't')).toBe(1);
    expect(delivered).toHaveLength(1);
    // `_source` is bookkeeping, not payload — it must not reach subscribers.
    expect(JSON.stringify(delivered[0])).not.toContain('_source');
  });
});
