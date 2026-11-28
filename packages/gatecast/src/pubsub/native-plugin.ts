/**
 * The `pubsub` stage in Rust: a JavaScript transport plugin with its broker work
 * done by the same `gatecast_proxy` transport gatecast-server runs (napi
 * `NativePubSub`). Everything else is the JavaScript plugin's own — name,
 * priority, `canActivate`, `decode` — so selection and configuration are
 * unchanged; only `start`, `stop`, `publish` and the subscription notices cross.
 *
 * Available for the transports compiled into the native addon. Broker clients
 * ship as their own optional addon packages (Ryan, 2026-11-27: option C), so
 * the main addon never grows by one.
 */
import { nativeBindings } from '../native.js';
import type { AnyPubSubPlugin, PubSubPluginContext, SubscriberRef } from './types.js';

/** Transports the main native addon carries. */
export const NATIVE_PUBSUB_TRANSPORTS: readonly string[] = ['redis', 'elasticsearch'];

/** True when `name` can run natively in this process. */
export function nativePubSubAvailable(name: string): boolean {
  return NATIVE_PUBSUB_TRANSPORTS.includes(name) && Boolean(nativeBindings()?.NativePubSub);
}

/** `plugin`, with its broker work moved into Rust. */
export function withNativeTransport(plugin: AnyPubSubPlugin, name: string): AnyPubSubPlugin {
  const Native = nativeBindings()?.NativePubSub;
  if (!Native) throw new Error(`pubsub: ${name} native requested, but the native addon has no NativePubSub`);
  let native: InstanceType<typeof Native> | undefined;
  const running = (): InstanceType<typeof Native> => {
    if (!native) throw new Error(`pubsub: ${name} (native) used before start`);
    return native;
  };
  const ref = (s: SubscriberRef): string => JSON.stringify(s);
  return {
    ...plugin,
    description: `${plugin.description ?? name} (native)`,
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
