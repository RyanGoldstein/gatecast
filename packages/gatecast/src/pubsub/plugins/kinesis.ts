import type { PubSubPlugin, PubSubPluginContext } from '../types.js';
import { optionalImport } from './_optional.js';
import type { BroadcastConfig } from './_broadcast.js';
import { deliverBroadcast, encodeBroadcast } from './_broadcast.js';

/**
 * Configuration for the `KinesisConfig` consumer.
 *
 * AWS Kinesis — polled shard iteration.
 */
export interface KinesisConfig extends BroadcastConfig {
  /** Stream name. **Activates the plugin.** (was `KINESIS_STREAM_NAME`) */
  streamName?: string;
  /** Shard poll interval. Default: 1000. (was `KINESIS_POLL_INTERVAL_MS`) */
  pollIntervalMs?: number;
  /** Shard-list refresh interval. Default: 60000. (was `KINESIS_SHARD_REFRESH_MS`) */
  shardRefreshMs?: number;
}


/**
 * AWS Kinesis Data Streams transport.
 *
 * Broadcast, filtered locally — but Kinesis is a *log*, not a bus, so every
 * instance polls every shard from LATEST with its own iterators. There is no
 * consumer group to coordinate and no server push; this is a polling loop, and
 * that shows in the latency.
 *
 * Honest trade-offs, because Kinesis is the least natural fit of the transports
 * here:
 *   - Latency is bounded below by the poll interval (default 1s), not by the
 *     broker. SNS or NATS deliver in milliseconds.
 *   - `GetRecords` is billed per call and rate-limited to 5/s per shard, so the
 *     poll interval cannot be driven down far, and every instance consumes from
 *     that same shard budget. Ten replicas polling twice a second exhausts it.
 *   - Resharding is picked up only on the next shard refresh.
 * Choose it when a Kinesis stream already exists and adding a broker is the
 * bigger cost — not for latency-sensitive fan-out.
 *
 * Requires the optional peer dependency `@aws-sdk/client-kinesis`.
 *
 * Configuration:
 *   KINESIS_STREAM_NAME     — stream to use (required)
 *   KINESIS_POLL_INTERVAL_MS — poll interval (default: 1000)
 *   KINESIS_SHARD_REFRESH_MS — how often to re-list shards (default: 60000)
 *   AWS_REGION              — standard SDK region resolution applies
 */

interface KinesisClient {
  send(command: unknown): Promise<Record<string, unknown>>;
}
interface KinesisModule {
  KinesisClient: new (config: Record<string, unknown>) => KinesisClient;
  ListShardsCommand: new (input: Record<string, unknown>) => unknown;
  GetShardIteratorCommand: new (input: Record<string, unknown>) => unknown;
  GetRecordsCommand: new (input: Record<string, unknown>) => unknown;
  PutRecordCommand: new (input: Record<string, unknown>) => unknown;
}

let sdk: KinesisModule | null = null;
let client: KinesisClient | null = null;
let polling = false;
let timer: ReturnType<typeof setTimeout> | null = null;
/** shardId → next iterator. */
const iterators = new Map<string, string>();

function streamName(ctx: PubSubPluginContext<KinesisConfig>): string | undefined {
  return ctx.config.streamName;
}

/** Discover shards and start each at LATEST — history is not wanted. */
async function refreshShards(ctx: PubSubPluginContext<KinesisConfig>): Promise<void> {
  if (!sdk || !client) return;
  const StreamName = streamName(ctx);
  if (!StreamName) return;

  const listed = await client.send(new sdk.ListShardsCommand({ StreamName }));
  const shards = (listed.Shards ?? []) as Array<{ ShardId?: string }>;

  for (const shard of shards) {
    const shardId = shard.ShardId;
    if (!shardId || iterators.has(shardId)) continue;
    const result = await client.send(
      new sdk.GetShardIteratorCommand({
        StreamName,
        ShardId: shardId,
        ShardIteratorType: 'LATEST',
      }),
    );
    if (typeof result.ShardIterator === 'string') iterators.set(shardId, result.ShardIterator);
  }
}

/** Read once from every shard we hold an iterator for. */
async function pollOnce(ctx: PubSubPluginContext<KinesisConfig>): Promise<void> {
  if (!sdk || !client) return;

  for (const [shardId, iterator] of Array.from(iterators.entries())) {
    try {
      const result = await client.send(new sdk.GetRecordsCommand({ ShardIterator: iterator, Limit: 500 }));
      const records = (result.Records ?? []) as Array<{ Data?: Uint8Array }>;
      for (const record of records) {
        if (record.Data) deliverBroadcast(Buffer.from(record.Data), ctx);
      }
      if (typeof result.NextShardIterator === 'string') {
        iterators.set(shardId, result.NextShardIterator);
      } else {
        // Shard closed (a reshard). Drop it; the refresh picks up its children.
        iterators.delete(shardId);
      }
    } catch (err) {
      ctx.log.error(`shard ${shardId} read failed:`, err);
      // Drop the iterator so the next refresh re-establishes it — an expired
      // iterator never recovers on its own.
      iterators.delete(shardId);
    }
  }
}

const plugin: PubSubPlugin<KinesisConfig> = {
  name: 'kinesis',
  description: 'Cross-instance pub-sub over a Kinesis stream (polling)',
  priority: 80,

  canActivate: (ctx) => Boolean(ctx.config.streamName),

  async start(ctx: PubSubPluginContext<KinesisConfig>): Promise<void> {
    if (!streamName(ctx)) {
      ctx.log.error('KINESIS_STREAM_NAME is required');
      return;
    }

    sdk = await optionalImport<KinesisModule>('@aws-sdk/client-kinesis', 'kinesis');
    client = new sdk.KinesisClient({});

    const pollMs = Number(ctx.config.pollIntervalMs ?? '1000');
    const refreshMs = Number(ctx.config.shardRefreshMs ?? '60000');
    let sinceRefresh = refreshMs;

    polling = true;
    const loop = async (): Promise<void> => {
      if (!polling) return;
      try {
        if (sinceRefresh >= refreshMs) {
          await refreshShards(ctx);
          sinceRefresh = 0;
        }
        await pollOnce(ctx);
      } catch (err) {
        ctx.log.error('poll failed:', err);
      }
      sinceRefresh += pollMs;
      if (!polling) return;
      timer = setTimeout(() => void loop(), pollMs);
      // Never hold the process open for a poll.
      timer.unref?.();
    };

    void loop();
    ctx.log.info(`polling ${streamName(ctx)} every ${pollMs}ms`);
  },

  stop(ctx: PubSubPluginContext<KinesisConfig>): void {
    polling = false;
    if (timer) clearTimeout(timer);
    timer = null;
    iterators.clear();
    client = null;
    ctx.log.info('stopped polling');
  },

  async publish(topic, message, ctx): Promise<void> {
    if (!sdk || !client) return;
    const StreamName = streamName(ctx);
    if (!StreamName) return;
    await client.send(
      new sdk.PutRecordCommand({
        StreamName,
        // Partition by topic so one topic's messages land on one shard and stay
        // ordered relative to each other.
        PartitionKey: topic,
        Data: Buffer.from(encodeBroadcast(topic, message, ctx.instanceId)),
      }),
    );
  },
};

export default plugin;
