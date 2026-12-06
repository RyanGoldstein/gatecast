import { nativePubSubAvailable, withNativeTransport } from './native-plugin.js';
import type { HttpHeaders } from '../http.js';
import { publishToSubscribers } from '../publish.js';
import { logPrefix } from '../log.js';
import { debug } from '../debug.js';
import {
  loadPluginDirs,
  resolveBuiltinPluginDir,
  type LoadedPlugin,
} from '../plugins/loader.js';
import type {
  DecodedPublish,
  PluginLogger,
  AnyPubSubPlugin,
  PubSubPluginContext,
  SubscriberRef,
} from './types.js';

/** Default selection order for a plugin that does not declare one. */
const DEFAULT_PRIORITY = 100;

/**
 * Reject anything in a pub-sub plugin directory that is not a plugin.
 * A plugin must be an object, and must do at least one of the three things a
 * transport exists to do — otherwise it is dead weight and almost certainly a
 * mistake (a helper file that forgot the `_` prefix, say).
 */
function validatePubSubPlugin(candidate: unknown): string | null {
  if (candidate === null || typeof candidate !== 'object') {
    return 'no default export object';
  }
  const plugin = candidate as AnyPubSubPlugin;
  const acts =
    typeof plugin.publish === 'function' ||
    typeof plugin.decode === 'function' ||
    typeof plugin.start === 'function' ||
    typeof plugin.onSubscribe === 'function';
  if (!acts) {
    return 'defines none of publish(), decode(), start() or onSubscribe()';
  }
  return null;
}

/** Build a logger that attributes every line to the proxy and the plugin. */
function pluginLogger(name: string): PluginLogger {
  const tag = () => `${logPrefix()} [pubsub:${name}]:`;
  return {
    info: (message, ...args) => console.log(tag(), message, ...args),
    warn: (message, ...args) => console.warn(tag(), message, ...args),
    error: (message, ...args) => console.error(tag(), message, ...args),
  };
}

export interface PubSubRuntimeOptions {
  /**
   * Which plugin(s) to activate.
   * - a name or list of names: activate exactly those, erroring if one is unknown
   * - `false`: activate none
   * - omitted: activate the first plugin, in priority order, whose `canActivate()`
   *   returns true
   */
  select?: string | string[] | false;

  /**
   * Extra directories to load plugins from, in addition to the built-ins.
   * Later directories win by name, so a consumer can override a built-in.
   */
  dirs?: string | string[];

  /** Skip the built-in plugin directory entirely. */
  builtins?: boolean;

  /**
   * Plugins supplied in code rather than loaded from disk. Merged after every
   * directory, so they win by name — which is what makes an inline plugin a
   * usable escape hatch for logic too consumer-specific to warrant a file.
   */
  inline?: readonly AnyPubSubPlugin[];

  /** Identifier unique to this proxy process. */
  instanceId: string;

  /**
   * The `pubsub` stage's engine. `native`: the transports the native addon
   * carries run their broker work in Rust (`native-plugin.ts`); the others stay
   * JavaScript. Default `js`.
   */
  engine?: 'js' | 'native';

  /** Publish endpoint path, e.g. `/_/publish`. */
  publishPath: string;

  /** Absolute publish endpoint URL, when the server knows its own address. */
  publishUrl?: string;

  /**
   * Per-plugin configuration, keyed by plugin name.
   *
   * This library reads no environment. The host application turns its
   * environment into configuration — it knows which deployment it is and which
   * values are secret — and hands each plugin an already-parsed object. Import
   * the config interface a plugin exports (e.g. `ElasticsearchConfig`) to have
   * the compiler check the literal.
   *
   * A plugin with no entry gets `{}` and, if it needs configuration to run, is
   * simply never activated by `canActivate`.
   */
  config?: Readonly<Record<string, object>>;
}

/**
 * The pub-sub plugin layer, as the server consumes it.
 * Every method is safe to call when no plugin is active.
 */
export interface PubSubRuntime {
  /** Every plugin discovered on disk, whether active or not. */
  readonly discovered: readonly LoadedPlugin<AnyPubSubPlugin>[];
  /** The plugins actually selected. */
  readonly active: readonly LoadedPlugin<AnyPubSubPlugin>[];
  /** True when at least one active plugin can decode inbound publish bodies. */
  readonly hasDecoder: boolean;
  /** True when an active transport is directed (`PubSubPlugin.directed`). */
  readonly directed: boolean;
  /** Open broker connections. Called once the server is listening. */
  start(): Promise<void>;
  /** Close broker connections. Called on shutdown. */
  stop(): Promise<void>;
  /** Forward a locally-published message to the broker. */
  publish(topic: string, message: Record<string, unknown>): Promise<void>;
  /** Tell directed transports that a local client subscribed. */
  subscribed(topic: string, subscriber: SubscriberRef): Promise<void>;
  /** Tell directed transports that a local client unsubscribed. */
  unsubscribed(topic: string, subscriber: SubscriberRef): Promise<void>;
  /** Tell directed transports that a connection is gone. */
  connectionClosed(subscriber: SubscriberRef): Promise<void>;
  /** Decode an inbound publish body. Returns `undefined` when no plugin decodes. */
  decode(
    body: Buffer,
    headers: HttpHeaders,
    urlTopic: string,
  ): Promise<DecodedPublish | null | undefined>;
}

/** Normalise a `string | string[] | undefined` option into an array. */
function toList(value: string | string[] | undefined): string[] {
  if (value === undefined) return [];
  return Array.isArray(value) ? value : [value];
}

/**
 * Discover pub-sub plugins and decide which are active.
 *
 * Selection is eager so that a bad `select` name fails at startup rather than on
 * the first publish, and so the startup log states plainly which transport is
 * carrying cross-instance traffic.
 */
export async function createPubSubRuntime(
  options: PubSubRuntimeOptions,
): Promise<PubSubRuntime> {
  const pfx = logPrefix();
  const config = options.config ?? {};

  const dirs: string[] = [];
  if (options.builtins !== false) {
    const builtin = resolveBuiltinPluginDir(import.meta.url, 'pubsub');
    if (builtin) dirs.push(builtin);
  }
  dirs.push(...toList(options.dirs));

  const discovered = await loadPluginDirs<AnyPubSubPlugin>(dirs, {
    kind: 'pubsub',
    validate: validatePubSubPlugin,
  });

  for (const [index, plugin] of (options.inline ?? []).entries()) {
    const reason = validatePubSubPlugin(plugin);
    if (reason !== null) throw new Error(`Inline pub-sub plugin #${index} is invalid — ${reason}.`);
    const name = plugin.name ?? `inline-${index}`;
    const existing = discovered.findIndex((entry) => entry.name === name);
    const loaded = { name, file: '(inline)', plugin };
    if (existing >= 0) discovered[existing] = loaded;
    else discovered.push(loaded);
  }

  if (options.engine === 'native') {
    for (const entry of discovered) {
      if (nativePubSubAvailable(entry.name)) entry.plugin = withNativeTransport(entry.plugin, entry.name);
    }
  }

  const contexts = new Map<string, PubSubPluginContext<never>>();
  const contextFor = (name: string): PubSubPluginContext<never> => {
    let ctx = contexts.get(name);
    if (!ctx) {
      ctx = {
        deliver: publishToSubscribers,
        publishPath: options.publishPath,
        publishUrl: options.publishUrl,
        instanceId: options.instanceId,
        // Widened to the storage type; the plugin declares what it really wants
        // and reads it back at its own type. See `AnyPubSubPlugin`.
        config: (config[name] ?? {}) as never,
        log: pluginLogger(name),
      };
      contexts.set(name, ctx);
    }
    return ctx;
  };

  const active = await selectPlugins(discovered, options.select, contextFor);

  if (active.length > 0) {
    console.log(
      `${pfx}: pub-sub transport: ${active.map((entry) => entry.name).join(', ')}`,
    );
  } else if (discovered.length > 0) {
    debug(
      '[pubsub] no transport active (%d discovered: %s)',
      discovered.length,
      discovered.map((entry) => entry.name).join(', '),
    );
  }

  const hasDecoder = active.some((entry) => typeof entry.plugin.decode === 'function');

  /**
   * Run one lifecycle callback across the active plugins.
   * Errors are logged, never thrown: a transport failing to record a subscription
   * must not fail the client's subscribe — the client is still subscribed
   * locally, and the transport is degraded rather than the connection broken.
   */
  const notify = async (
    label: string,
    call: (plugin: AnyPubSubPlugin, ctx: PubSubPluginContext<never>) => void | Promise<void> | undefined,
  ): Promise<void> => {
    for (const entry of active) {
      try {
        await call(entry.plugin, contextFor(entry.name));
      } catch (err) {
        console.error(`${pfx}: pub-sub plugin "${entry.name}" ${label} failed:`, err);
      }
    }
  };

  return {
    discovered,
    active,
    hasDecoder,
    directed: active.some((entry) => entry.plugin.directed ?? typeof entry.plugin.onSubscribe === 'function'),

    async start(): Promise<void> {
      for (const entry of active) {
        if (!entry.plugin.start) continue;
        try {
          await entry.plugin.start(contextFor(entry.name));
        } catch (err) {
          // A transport that cannot start leaves the proxy serving local
          // subscribers correctly but silently single-instance. Loud, not fatal.
          console.error(`${pfx}: pub-sub plugin "${entry.name}" failed to start:`, err);
        }
      }
    },

    async stop(): Promise<void> {
      for (const entry of active) {
        if (!entry.plugin.stop) continue;
        try {
          await entry.plugin.stop(contextFor(entry.name));
        } catch (err) {
          console.error(`${pfx}: pub-sub plugin "${entry.name}" failed to stop:`, err);
        }
      }
    },

    async publish(topic: string, message: Record<string, unknown>): Promise<void> {
      for (const entry of active) {
        if (!entry.plugin.publish) continue;
        try {
          await entry.plugin.publish(topic, message, contextFor(entry.name));
        } catch (err) {
          console.error(`${pfx}: pub-sub plugin "${entry.name}" publish failed:`, err);
        }
      }
    },

    async subscribed(topic: string, subscriber: SubscriberRef): Promise<void> {
      await notify('onSubscribe', (plugin, ctx) => plugin.onSubscribe?.(topic, subscriber, ctx));
    },

    async unsubscribed(topic: string, subscriber: SubscriberRef): Promise<void> {
      await notify('onUnsubscribe', (plugin, ctx) => plugin.onUnsubscribe?.(topic, subscriber, ctx));
    },

    async connectionClosed(subscriber: SubscriberRef): Promise<void> {
      await notify('onConnectionClosed', (plugin, ctx) => plugin.onConnectionClosed?.(subscriber, ctx));
    },

    async decode(
      body: Buffer,
      headers: HttpHeaders,
      urlTopic: string,
    ): Promise<DecodedPublish | null | undefined> {
      for (const entry of active) {
        if (!entry.plugin.decode) continue;
        // First decoder wins — a decode is an envelope unwrap, and two transports
        // claiming the same body would mean the deployment is misconfigured.
        return entry.plugin.decode(body, headers, urlTopic, contextFor(entry.name));
      }
      return undefined;
    },
  };
}

/**
 * Resolve the `select` option against the discovered plugins.
 *
 * Named selection is exact and strict. Automatic selection walks the plugins in
 * priority order and takes the *first* whose configuration is present — one
 * transport, not several, because two live transports would deliver every
 * cross-instance message twice.
 */
async function selectPlugins(
  discovered: readonly LoadedPlugin<AnyPubSubPlugin>[],
  select: string | string[] | false | undefined,
  contextFor: (name: string) => PubSubPluginContext<never>,
): Promise<LoadedPlugin<AnyPubSubPlugin>[]> {
  if (select === false) return [];

  // An empty string is a rendered config value nobody set, not an instruction to
  // select nothing. Reading it literally disabled cross-instance delivery with no
  // error and no log line. `false` remains the way to say "none".
  if (select === '') select = undefined;

  if (select !== undefined) {
    const wanted = toList(select).filter((name) => name.length > 0);
    if (wanted.length === 0) return [];

    return wanted.map((name) => {
      const found = discovered.find((entry) => entry.name === name);
      if (!found) {
        const available = discovered.map((entry) => entry.name).join(', ') || 'none';
        throw new Error(
          `Unknown pub-sub plugin "${name}". Available: ${available}.`,
        );
      }
      return found;
    });
  }

  const byPriority = [...discovered].sort(
    (a, b) =>
      (a.plugin.priority ?? DEFAULT_PRIORITY) - (b.plugin.priority ?? DEFAULT_PRIORITY),
  );

  for (const entry of byPriority) {
    if (!entry.plugin.canActivate) continue;
    if (await entry.plugin.canActivate(contextFor(entry.name))) {
      return [entry];
    }
  }

  return [];
}
