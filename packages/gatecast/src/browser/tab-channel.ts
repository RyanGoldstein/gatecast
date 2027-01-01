/**
 * Fast delivery between the tabs of one browser that do NOT share a
 * connection (per-tab mode, or the shared connection unavailable): a tab's
 * publish is also posted to its sibling tabs over a BroadcastChannel, so a
 * sibling subscribed to the topic delivers it at once (`via: 'tab'`) and drops
 * the gateway's copy by its `mid` (`dedupe.ts`). docs/SHARED-CONNECTION.md,
 * "Tabs without a shared connection".
 *
 * ⚠ Trust: a BroadcastChannel reaches only pages of the SAME origin (and
 * storage partition), and all tabs of one origin are one trust domain — they
 * share its credentials, so any of them could open a connection and publish
 * as the user. The client still never lets a tab deliver to its siblings what
 * the gateway would refuse from it: a tab posts a copy only on a topic where
 * a publish of its own connection was already accepted (the writer rule, in
 * `MessageClient`), and a sibling delivers one only on a topic it is
 * subscribed to. A copy carries no `sender` and no replay `id` (the gateway
 * vouches for those; its own copy, dropped as a duplicate, brings the id to
 * `on('duplicate')`).
 *
 * The building block, for an app's own use:
 *
 *   const tabs = createTabChannel('my-app:' + gatewayUrl);
 *   tabs.on((copy) => deliver(copy.topic, copy.message));
 *   tabs.post('doc.42', { topic: 'doc.42', data, mid });
 */

/** One tab's copy of its publish. */
export interface TabCopy {
  /** The format: 1. */
  v: 1;
  /** The posting tab (a random id per channel). */
  tab: string;
  topic: string;
  /** The message as published: `topic`, `data` or `bytes`, metadata, `mid`, `ephemeral`. */
  message: Record<string, unknown>;
}

export interface TabChannel {
  /** This tab's id on the channel. */
  readonly tabId: string;
  /** Post a publish to the sibling tabs (never to this one). */
  post(topic: string, message: Record<string, unknown>): void;
  /** A sibling's copy. Returns the stop. */
  on(handler: (copy: TabCopy) => void): () => void;
  close(): void;
}

/** The channel name for one gateway connection (origin, prefix and path: `_connectionKey`). */
export function tabChannelName(connectionKey: string): string {
  return `gatecast:tabs:${connectionKey}`;
}

const randomId = (): string => {
  const c = (globalThis as { crypto?: { randomUUID?: () => string } }).crypto;
  return c?.randomUUID ? c.randomUUID() : `t${Date.now().toString(36)}${Math.random().toString(36).slice(2)}`;
};

/**
 * A tab channel on `name`, or undefined where there is no BroadcastChannel.
 * Only structured-clonable values travel (plain objects, strings, numbers,
 * `Uint8Array`).
 */
export function createTabChannel(name: string, options: { BroadcastChannel?: typeof BroadcastChannel } = {}): TabChannel | undefined {
  const Ctor = options.BroadcastChannel ?? (typeof BroadcastChannel !== 'undefined' ? BroadcastChannel : undefined);
  if (!Ctor) return undefined;
  const bc = new Ctor(name);
  const tabId = randomId();
  const handlers: ((copy: TabCopy) => void)[] = [];
  let closed = false;
  bc.onmessage = (event: MessageEvent) => {
    const copy = event.data as TabCopy | undefined;
    if (!copy || copy.v !== 1 || typeof copy.topic !== 'string' || typeof copy.tab !== 'string' || copy.tab === tabId
      || !copy.message || typeof copy.message !== 'object' || Array.isArray(copy.message)) return;
    for (const handler of [...handlers]) {
      try { handler(copy); } catch (err) { console.error('[MessageClient] tab channel handler', err); }
    }
  };
  return {
    tabId,
    post(topic, message) {
      if (closed) return;
      try { bc.postMessage({ v: 1, tab: tabId, topic, message } satisfies TabCopy); } catch { /* not clonable: the gateway's copy still comes */ }
    },
    on(handler) {
      handlers.push(handler);
      return () => { const i = handlers.indexOf(handler); if (i >= 0) handlers.splice(i, 1); };
    },
    close() {
      if (closed) return;
      closed = true;
      handlers.length = 0;
      bc.close();
    },
  };
}
