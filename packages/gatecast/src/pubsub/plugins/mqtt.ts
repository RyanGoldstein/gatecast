import type { PubSubPlugin, PubSubPluginContext } from '../types.js';
import { optionalImport } from './_optional.js';
import type { BroadcastConfig } from './_broadcast.js';
import { deliverBroadcast, encodeBroadcast, subjectPrefix } from './_broadcast.js';
import { readPem } from '../../tls.js';

/**
 * Configuration for the `MqttConfig` consumer.
 *
 * MQTT — topic-per-subject broadcast.
 */
export interface MqttConfig extends BroadcastConfig {
  /** Broker URL. **Activates the plugin.** (was `MQTT_URL`) */
  url?: string;
  /** Username. (was `MQTT_USERNAME`) */
  username?: string;
  /** Password. (was `MQTT_PASSWORD`) */
  password?: string;
  /** Quality of service. Default: 0. (was `MQTT_QOS`) ⚠ AWS IoT Core takes 0 or 1 only. */
  qos?: 0 | 1 | 2;
  /**
   * TLS beyond `mqtts://` with the default roots, each value inline PEM or a
   * file path: `ca` REPLACES the default roots; `cert` and `key` (together)
   * are the client certificate — what AWS IoT Core and any broker requiring
   * mutual TLS ask for. Needs an `mqtts://` url. Rust: `MqttConfig::tls`.
   */
  tls?: { ca?: string; cert?: string; key?: string };
  /**
   * The client id's prefix; the instance id is appended, since two replicas
   * sharing an id evict each other. Default `gatecast`. AWS IoT Core: what the
   * policy's `iot:Connect` resource allows (`client/<prefix>-*`).
   */
  clientIdPrefix?: string;
}

/**
 * The connect options for `config` — checked, every refusal naming its field,
 * as the Rust transport refuses the same (`MqttTransport::new`).
 */
export function mqttConnectOptions(config: MqttConfig, instanceId: string): Record<string, unknown> {
  const url = config.url ?? '';
  const secure = /^(mqtts|ssl):\/\//.test(url);
  if (config.clientIdPrefix === '') throw new Error('mqtt clientIdPrefix: empty');
  const options: Record<string, unknown> = {
    // A stable-but-unique client id: a duplicate id makes brokers evict the
    // older session, so two replicas sharing one would disconnect each other.
    clientId: `${config.clientIdPrefix ?? 'gatecast'}-${instanceId}`,
    clean: true,
  };
  if (config.username) { options.username = config.username; options.password = config.password; }
  const tls = config.tls;
  if (tls) {
    if (!secure) throw new Error('mqtt tls needs an mqtts:// url');
    if ((tls.cert === undefined) !== (tls.key === undefined)) throw new Error('mqtt tls: cert and key go together');
    const pem = (field: 'ca' | 'cert' | 'key', value: string): string => {
      try { return readPem(value); } catch (err) { throw new Error(`mqtt tls.${field}: ${err instanceof Error ? err.message : String(err)}`); }
    };
    if (tls.ca !== undefined) options.ca = pem('ca', tls.ca);
    if (tls.cert !== undefined) { options.cert = pem('cert', tls.cert); options.key = pem('key', tls.key!); }
  }
  return options;
}


/**
 * MQTT transport.
 *
 * Broadcast: subscribes to `<prefix>/#` and filters locally. Suits deployments
 * that already run a broker (Mosquitto, EMQX, AWS IoT) for other reasons.
 *
 * Requires the optional peer dependency `mqtt`.
 *
 * Configuration:
 *   MQTT_URL              — broker URL, e.g. `mqtt://broker:1883` (required)
 *   MQTT_USERNAME/MQTT_PASSWORD — credentials, if the broker requires them
 *   MQTT_QOS              — 0, 1 or 2 (default: 0)
 *   tls { ca, cert, key } — a CA replacing the roots, and a client certificate
 *                           (AWS IoT Core, mutual TLS); `mqtts://` only
 *   clientIdPrefix        — default `gatecast`; `-<instance id>` is appended
 *   PUBSUB_SUBJECT_PREFIX — topic namespace (default: `proxy/pubsub`)
 */

interface MqttClient {
  on(event: 'message', cb: (topic: string, payload: Buffer) => void): void;
  on(event: 'error' | 'connect', cb: (arg?: unknown) => void): void;
  subscribeAsync(topic: string, opts: { qos: number }): Promise<unknown>;
  publishAsync(topic: string, payload: string, opts: { qos: number }): Promise<unknown>;
  endAsync(force?: boolean): Promise<void>;
}
interface MqttModule {
  connectAsync(url: string, opts: Record<string, unknown>): Promise<MqttClient>;
}

let client: MqttClient | null = null;

/** MQTT levels are `/`-delimited; `+` and `#` are wildcards and must not leak in. */
export function toMqttTopic(prefix: string, topic: string): string {
  return `${prefix}/${topic.replace(/[+#]/g, '_')}`;
}

function qos(ctx: PubSubPluginContext<MqttConfig>): number {
  const raw = Number(ctx.config.qos ?? '0');
  return raw === 1 || raw === 2 ? raw : 0;
}

const plugin: PubSubPlugin<MqttConfig> = {
  name: 'mqtt',
  description: 'Cross-instance pub-sub over an MQTT broker',
  priority: 50,

  canActivate: (ctx) => Boolean(ctx.config.url),

  async start(ctx: PubSubPluginContext<MqttConfig>): Promise<void> {
    const url = ctx.config.url;
    if (!url) {
      ctx.log.error('MQTT_URL is required');
      return;
    }

    // Checked before the client loads: a misconfiguration fails the start.
    const options = mqttConnectOptions(ctx.config, ctx.instanceId);
    const mqtt = await optionalImport<MqttModule>('mqtt', 'mqtt');

    client = await mqtt.connectAsync(url, options);
    client.on('error', (err) => ctx.log.error('client error:', err));

    const prefix = subjectPrefix(ctx, 'proxy/pubsub');
    client.on('message', (mqttTopic, payload) => {
      const fallback = mqttTopic.startsWith(`${prefix}/`)
        ? mqttTopic.slice(prefix.length + 1)
        : undefined;
      deliverBroadcast(payload, ctx, fallback);
    });

    await client.subscribeAsync(`${prefix}/#`, { qos: qos(ctx) });
    ctx.log.info(`connected, subscribed to ${prefix}/#`);
  },

  async stop(ctx: PubSubPluginContext<MqttConfig>): Promise<void> {
    if (!client) return;
    try { await client.endAsync(); } catch (err) { ctx.log.error('disconnect failed:', err); }
    client = null;
    ctx.log.info('disconnected');
  },

  async publish(topic, message, ctx): Promise<void> {
    if (!client) return;
    await client.publishAsync(
      toMqttTopic(subjectPrefix(ctx, 'proxy/pubsub'), topic),
      encodeBroadcast(topic, message, ctx.instanceId),
      { qos: qos(ctx) },
    );
  },
};

export default plugin;
