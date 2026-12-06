import type { HttpHeaders } from '../http.js';
import type { PluginLogger } from '../plugins/types.js';

export type { PluginLogger };

/**
 * Pub-sub transport plugins.
 *
 * The proxy's pub-sub *core* — the topic registry, client subscribe/unsubscribe,
 * local fan-out and the `{prefix}/publish/{topic}` ingress — is built in and always
 * present. A plugin supplies only the piece that reaches *other instances*: how a
 * locally-published message gets to an external broker, how a message arriving from
 * that broker is decoded, and how this instance subscribes to and unsubscribes from
 * it. That is the whole contract.
 */

/**
 * A subscriber, as a transport sees it.
 *
 * `callbackUrl` is the point of this type. It addresses the specific process
 * holding the connection — HMAC secrets and connection state are per-instance, so
 * a load-balanced URL would reach the wrong replica. A *directed* transport
 * records it and delivers straight there, skipping the fan-out-to-everyone that a
 * broadcast transport needs.
 */
export interface SubscriberRef {
  connectionId: string;
  /** Absolute URL that delivers a message to this connection. */
  callbackUrl: string;
  /** Verified identity of the subscriber, when the route authenticated it. */
  principalId?: string;
  /** Instance that owns the connection, so a transport can skip its own. */
  instanceId: string;
}

/** A message decoded from an inbound publish request, ready for local fan-out. */
export interface DecodedPublish {
  topic: string;
  message: Record<string, unknown>;
}

/**
 * Everything a pub-sub plugin is allowed to reach.
 *
 * Capabilities arrive here rather than being imported from the package directly,
 * and that is deliberate. A plugin may be loaded from the *installed* copy of
 * gatecast while the server it serves was esbuild-bundled into a consumer's
 * output — importing `publishToSubscribers` from within a plugin would then reach a
 * second, empty copy of the connection registry and silently deliver nothing.
 * Injection makes the plugin indifferent to how the host was built.
 */
/** A plugin that needs no configuration of its own. */
export type EmptyConfig = Record<string, never>;

/**
 * A plugin of unknown config type, for holding a heterogeneous collection.
 *
 * `never` rather than `unknown`: config reaches a plugin through a parameter
 * (`ctx`), so the assignability runs backwards — a `PubSubPlugin<RedisConfig>`
 * is assignable to `PubSubPlugin<never>` and not to `PubSubPlugin<unknown>`.
 * Only the registry's storage is widened this way; the plugin author and the
 * host application both keep their real types.
 */
export type AnyPubSubPlugin = PubSubPlugin<never>;

export interface PubSubPluginContext<C = EmptyConfig> {
  /**
   * Fan a message received from the external broker out to matching local
   * subscribers and in-process topic handlers. Returns the recipient count.
   */
  deliver(topic: string, message: Record<string, unknown>): number;

  /**
   * The publish endpoint path on this proxy, e.g. `/_/publish`.
   * Available from `start()` onwards. Topics may be appended as path segments.
   */
  publishPath: string;

  /**
   * Absolute URL of the publish endpoint, when the server knows its own address
   * (i.e. `callbackBaseUrl` is set). Undefined otherwise — a plugin that needs a
   * reachable callback URL should read its own endpoint config instead.
   */
  publishUrl?: string;

  /**
   * Identifier unique to this proxy process. Brokers that echo a publisher's own
   * messages back to it use this to drop them instead of double-delivering.
   */
  instanceId: string;

  /**
   * This plugin's configuration, supplied by the host application.
   *
   * This library reads no environment of its own. Turning an environment into
   * configuration is the consumer's job — it knows which deployment it is, and
   * which of its values are secret — so config arrives here already parsed and
   * typed. Before 3.0.0 this was `env(name: string)`, which made every plugin's
   * requirements invisible to its consumer and unenforceable by the compiler.
   */
  config: C;

  /** Logger scoped to this plugin. */
  log: PluginLogger;
}

/**
 * A pub-sub transport.
 *
 * Every member is optional except that a plugin doing nothing is useless: a
 * transport typically implements `publish` (outbound) plus either `start`/`stop`
 * (to hold a broker subscription) or `decode` (to unwrap what the broker POSTs
 * back), and usually both.
 */
export interface PubSubPlugin<C = EmptyConfig> {
  /**
   * Stable identifier used to select this plugin by name.
   * Defaults to the filename without its extension.
   */
  name?: string;

  /** Human-readable summary, surfaced in startup logs. */
  description?: string;

  /**
   * Selection order when no plugin is named explicitly — lower runs first.
   * Default: 100.
   */
  priority?: number;

  /**
   * Whether this plugin has the configuration it needs to run.
   * Used only for automatic selection; a plugin named explicitly is activated
   * regardless, so that a misconfigured deployment fails loudly instead of
   * silently falling back to a different transport.
   */
  canActivate?(ctx: PubSubPluginContext<C>): boolean | Promise<boolean>;

  /**
   * Called once, after the server is listening. Open broker connections and
   * register this instance's publish endpoint here.
   */
  start?(ctx: PubSubPluginContext<C>): void | Promise<void>;

  /** Called once on shutdown. Close broker connections and unsubscribe. */
  stop?(ctx: PubSubPluginContext<C>): void | Promise<void>;

  /**
   * Forward a message published on this instance to the external broker, so that
   * subscribers connected to *other* instances receive it. Local fan-out has
   * already happened by the time this is called.
   */
  publish?(
    topic: string,
    message: Record<string, unknown>,
    ctx: PubSubPluginContext<C>,
  ): void | Promise<void>;

  /**
   * A *directed* transport: an instance receives only what its own clients
   * subscribed to. Replay reads it (`docs/REPLAY.md`): such an instance's
   * memory cannot vouch for a topic it never heard of. Omitted: directed when
   * `onSubscribe` is defined.
   */
  directed?: boolean;

  /**
   * Called when a local client subscribes to a topic.
   *
   * Only a *directed* transport needs this — one that keeps a registry of who
   * wants what so a publish can be delivered straight to them. A broadcast
   * transport (SNS, Kafka, NATS) ignores it: every instance receives everything
   * and `deliver` filters locally against its own subscribers.
   */
  onSubscribe?(
    topic: string,
    subscriber: SubscriberRef,
    ctx: PubSubPluginContext<C>,
  ): void | Promise<void>;

  /** Called when a local client unsubscribes from a topic. */
  onUnsubscribe?(
    topic: string,
    subscriber: SubscriberRef,
    ctx: PubSubPluginContext<C>,
  ): void | Promise<void>;

  /**
   * Called when a connection closes, whatever it was subscribed to.
   *
   * A directed transport must drop the registry entries here or it will keep
   * delivering to a dead connection — and, once the pod is replaced, to whatever
   * later answers on that address.
   */
  onConnectionClosed?(
    subscriber: SubscriberRef,
    ctx: PubSubPluginContext<C>,
  ): void | Promise<void>;

  /**
   * Decode a POST to the publish endpoint before fan-out — typically unwrapping a
   * broker envelope. Return `null` to acknowledge the request without fanning
   * anything out (a subscription handshake, say). Throwing rejects it as a 400.
   */
  decode?(
    body: Buffer,
    headers: HttpHeaders,
    urlTopic: string,
    ctx: PubSubPluginContext<C>,
  ): DecodedPublish | null | Promise<DecodedPublish | null>;
}
