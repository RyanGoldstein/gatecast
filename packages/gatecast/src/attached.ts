/**
 * `gatecast/attached` — reach the gateway `attachGateway` attached in this
 * process, from code a framework bundles apart from the custom server (a
 * Next.js server action or route handler). Imports nothing from the gateway,
 * so bundling it costs nothing; the gateway is found through a global the
 * attaching code set.
 *
 * @example
 *   'use server';
 *   import { attachedGateway } from 'gatecast/attached';
 *   export async function announce(text: string) {
 *     await attachedGateway()?.publish('room', { text });
 *   }
 */

/** What server code may do with the attached gateway. */
export interface AttachedGatewayHandle {
  /** Whether a request URL belongs to the gateway. */
  owns(url: string): boolean;
  /**
   * Publish from the server side: to this process's subscribers, and through
   * the active pub-sub transport to other instances'. Resolves with the local
   * recipient count. `ephemeral`: delivered but never recorded for replay
   * (docs/REPLAY.md).
   */
  publish(topic: string, data: unknown, options?: { ephemeral?: boolean }): Promise<number>;
}

/** The global the attaching code sets (`Symbol.for`, so any copy of the library finds it). */
export const ATTACHED_GATEWAY = Symbol.for('gatecast.attachedGateway');

/** The gateway attached in this process, if any. */
export function attachedGateway(): AttachedGatewayHandle | undefined {
  return (globalThis as Record<symbol, AttachedGatewayHandle | undefined>)[ATTACHED_GATEWAY];
}
