/**
 * The `pubsub` stage in Rust: a JavaScript transport plugin with its broker work
 * done by the same `gatecast_proxy` transport gatecast-server runs (napi
 * `NativePubSub`). Everything else is the JavaScript plugin's own — name,
 * priority, `canActivate`, `decode` — so selection and configuration are
 * unchanged; only `start`, `stop`, `publish` and the subscription notices cross.
 *
 * Available for the transports the main addon carries (redis, elasticsearch)
 * and for any whose own optional package is installed — each broker client
 * ships as `@gatecast/native-<transport>` (Ryan, 2026-11-27: option C), so the
 * main addon never grows by one.
 */
import { createRequire } from 'node:module';
import { nativeBindings, type NativeBindings } from '../native.js';
import type { AnyPubSubPlugin, PubSubPluginContext, SubscriberRef } from './types.js';

/** Transports the main native addon (`@gatecast/native`) carries. */
export const NATIVE_PUBSUB_TRANSPORTS: readonly string[] = ['redis', 'elasticsearch'];

/** The `NativePubSub` interface this file is written against (`gatecast_napi_pubsub::PUBSUB_ABI`). */
export const PUBSUB_ABI = 1;

type NativePubSubClass = NonNullable<NativeBindings['NativePubSub']>;
interface TransportAddon { NativePubSub?: NativePubSubClass; transports?(): string[]; pubsubAbi?(): number }

const requireHere = createRequire(import.meta.url);
const addons = new Map<string, NativePubSubClass | null>();

/**
 * The `NativePubSub` that carries `name`: the main addon's for the transports it
 * carries, otherwise the transport's own optional package
 * (`@gatecast/native-<transport>`, one per broker client) when installed. Null
 * when neither is there, or the addon was built against another interface.
 */
function nativeClassFor(name: string): NativePubSubClass | null {
  if (addons.has(name)) return addons.get(name)!;
  let found: NativePubSubClass | null = null;
  if (NATIVE_PUBSUB_TRANSPORTS.includes(name)) {
    const main = nativeBindings() as (NativeBindings & TransportAddon) | null;
    if (main?.NativePubSub && main.pubsubAbi?.() === PUBSUB_ABI) found = main.NativePubSub;
  } else {
    try {
      const addon = requireHere(`@gatecast/native-${name}`) as TransportAddon;
      if (addon.NativePubSub && addon.transports?.().includes(name) && addon.pubsubAbi?.() === PUBSUB_ABI) found = addon.NativePubSub;
    } catch {
      // Not installed: the transport stays JavaScript.
    }
  }
  addons.set(name, found);
  return found;
}

/** True when `name` can run natively in this process. */
export function nativePubSubAvailable(name: string): boolean {
  return nativeClassFor(name) !== null;
}

/** `plugin`, with its broker work moved into Rust. */
export function withNativeTransport(plugin: AnyPubSubPlugin, name: string): AnyPubSubPlugin {
  const Native = nativeClassFor(name);
  if (!Native) throw new Error(`pubsub: ${name} native requested, but no native addon carries it (install @gatecast/native-${name})`);
  let native: InstanceType<typeof Native> | undefined;
  const running = (): InstanceType<typeof Native> => {
    if (!native) throw new Error(`pubsub: ${name} (native) used before start`);
    return native;
  };
  const ref = (s: SubscriberRef): string => JSON.stringify(s);
  return {
    ...plugin,
    description: `${plugin.description ?? name} (native)`,
    // Every native plugin forwards onSubscribe; directed only if the transport is.
    directed: plugin.directed === true,
    async start(ctx: PubSubPluginContext<never>) {
      native = new Native(name, JSON.stringify({ [name]: ctx.config ?? {} }), ctx.instanceId, ctx.publishPath, (topic, message) => {
        ctx.deliver(topic, JSON.parse(message) as Record<string, unknown>);
      });
      await native.start();
    },
    async stop() {
      await native?.stop();
      native = undefined;
    },
    async publish(topic, message) {
      await running().publish(topic, JSON.stringify(message));
    },
    async onSubscribe(topic, subscriber) {
      await running().onSubscribe(topic, ref(subscriber));
    },
    async onUnsubscribe(topic, subscriber) {
      await running().onUnsubscribe(topic, ref(subscriber));
    },
    async onConnectionClosed(subscriber) {
      await running().onConnectionClosed(ref(subscriber));
    },
  };
}
