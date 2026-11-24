import type { PubSubPlugin, PubSubPluginContext } from '../types.js';
import { optionalImport } from './_optional.js';
import type { BroadcastConfig } from './_broadcast.js';
import { deliverBroadcast, encodeBroadcast } from './_broadcast.js';

/**
 * Configuration for the `PostgresPubSubConfig` consumer.
 *
 * PostgreSQL LISTEN/NOTIFY.
 */
export interface PostgresPubSubConfig extends BroadcastConfig {
  /** Connection string. **Activates the plugin.** (was `POSTGRES_PUBSUB_URL`) */
  url?: string;
  /** NOTIFY channel; non-identifier characters are replaced. Default: `proxy_pubsub`. (was `POSTGRES_PUBSUB_CHANNEL`) */
  channel?: string;
}


/**
 * PostgreSQL LISTEN/NOTIFY transport.
 *
 * Broadcast, filtered locally. Worth having because it needs no new
 * infrastructure at all: a deployment that already runs Postgres gets
 * cross-instance fan-out without adding a broker.
 *
 * The constraint to know: a NOTIFY payload is capped at **8000 bytes**, and
 * exceeding it makes the whole statement fail. Oversized messages are dropped
 * with an error rather than silently truncated — a half-message would be worse
 * than none. If messages routinely approach that, use a real broker.
 *
 * Requires the optional peer dependency `pg`.
 *
 * Configuration:
 *   POSTGRES_PUBSUB_URL     — connection URL (required; separate from any app pool)
 *   POSTGRES_PUBSUB_CHANNEL — channel name (default: `proxy_pubsub`)
 */

interface PgClient {
  connect(): Promise<void>;
  end(): Promise<void>;
  query(sql: string, values?: unknown[]): Promise<unknown>;
  on(event: 'notification', cb: (msg: { channel: string; payload?: string }) => void): void;
  on(event: 'error', cb: (err: unknown) => void): void;
}
interface PgModule {
  Client: new (config: { connectionString: string }) => PgClient;
}

/** NOTIFY's hard payload limit. */
const MAX_PAYLOAD = 8000;

let listener: PgClient | null = null;
let notifier: PgClient | null = null;

function channelName(ctx: PubSubPluginContext<PostgresPubSubConfig>): string {
  return postgresChannel(ctx.config.channel);
}

/** Channel names are identifiers; keep to a safe character set. */
export function postgresChannel(channel: string | undefined): string {
  return (channel ?? 'proxy_pubsub').replace(/[^A-Za-z0-9_]/g, '_');
}

const plugin: PubSubPlugin<PostgresPubSubConfig> = {
  name: 'postgres',
  description: 'Cross-instance pub-sub over PostgreSQL LISTEN/NOTIFY',
  priority: 90,

  canActivate: (ctx) => Boolean(ctx.config.url),

  async start(ctx: PubSubPluginContext<PostgresPubSubConfig>): Promise<void> {
    const connectionString = ctx.config.url;
    if (!connectionString) {
      ctx.log.error('POSTGRES_PUBSUB_URL is required');
      return;
    }

    const { Client } = await optionalImport<PgModule>('pg', 'postgres');
    const channel = channelName(ctx);

    // A listening connection is occupied for the life of the process, so it must
    // be its own client and must never come from a shared application pool.
    listener = new Client({ connectionString });
    listener.on('error', (err) => ctx.log.error('listener error:', err));
    await listener.connect();
    listener.on('notification', (msg) => {
      if (msg.channel !== channel || !msg.payload) return;
      deliverBroadcast(msg.payload, ctx);
    });
    await listener.query(`LISTEN ${channel}`);

    notifier = new Client({ connectionString });
    notifier.on('error', (err) => ctx.log.error('notifier error:', err));
    await notifier.connect();

    ctx.log.info(`connected, listening on ${channel}`);
  },

  async stop(ctx: PubSubPluginContext<PostgresPubSubConfig>): Promise<void> {
    for (const client of [listener, notifier]) {
      try { await client?.end(); } catch (err) { ctx.log.error('disconnect failed:', err); }
    }
    listener = null;
    notifier = null;
    ctx.log.info('disconnected');
  },

  async publish(topic, message, ctx): Promise<void> {
    if (!notifier) return;
    const payload = encodeBroadcast(topic, message, ctx.instanceId);

    if (Buffer.byteLength(payload, 'utf8') > MAX_PAYLOAD) {
      // Truncating would deliver a corrupt message; the statement would fail
      // anyway. Say so loudly — this is a sizing problem, not a transient error.
      ctx.log.error(
        `message for "${topic}" exceeds the ${MAX_PAYLOAD}-byte NOTIFY limit and was dropped`,
      );
      return;
    }

    // Parameterised: a topic or payload containing a quote would otherwise be a
    // SQL injection through the notification channel.
    await notifier.query('SELECT pg_notify($1, $2)', [channelName(ctx), payload]);
  },
};

export default plugin;
