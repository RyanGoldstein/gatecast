/**
 * How a tab and the hub exchange messages, and how the hub learns a tab is
 * gone (docs/SHARED-CONNECTION.md, "As an SDK"). Each is an interface with
 * built-in implementations; an app may supply its own.
 */
import type { HubMessage } from './protocol';

/** One side of a tab ⇄ hub channel. The same shape on both sides. */
export interface HubLink {
  post(message: HubMessage): void;
  /** Answers a function that stops listening. */
  onMessage(handler: (message: HubMessage) => void): () => void;
  close(): void;
}

/** A SharedWorker's (or any) MessagePort. */
export function messagePortLink(port: MessagePort): HubLink {
  return {
    post: (message) => port.postMessage(message),
    onMessage(handler) {
      const listener = (e: MessageEvent) => handler(e.data as HubMessage);
      port.addEventListener('message', listener);
      port.start();
      return () => port.removeEventListener('message', listener);
    },
    close: () => port.close(),
  };
}

/**
 * A BroadcastChannel: every tab of the origin hears every message, and each
 * keeps those naming it (or no tab). A channel never hears its own posts, so
 * the leader's own tab reaches its hub through `localLinkPair` instead.
 */
export function broadcastLink(channel: BroadcastChannel): HubLink {
  return {
    post: (message) => channel.postMessage(message),
    onMessage(handler) {
      const listener = (e: MessageEvent) => handler(e.data as HubMessage);
      channel.addEventListener('message', listener);
      return () => channel.removeEventListener('message', listener);
    },
    close: () => channel.close(),
  };
}

/**
 * Two in-memory ends joined to each other: the leader tab's own client and
 * its hub, or a test. Delivery is asynchronous (a microtask), as a real
 * channel's is, and messages are copied with `structuredClone`, so neither
 * side can share an object with the other.
 */
export function localLinkPair(): [HubLink, HubLink] {
  const handlers: [Set<(m: HubMessage) => void>, Set<(m: HubMessage) => void>] = [new Set(), new Set()];
  let closed = false;
  const end = (mine: 0 | 1): HubLink => ({
    post(message) {
      if (closed) return;
      const copy = structuredClone(message);
      queueMicrotask(() => { if (!closed) for (const h of handlers[mine === 0 ? 1 : 0]) h(copy); });
    },
    onMessage(handler) {
      handlers[mine].add(handler);
      return () => handlers[mine].delete(handler);
    },
    close() { closed = true; },
  });
  return [end(0), end(1)];
}

/**
 * A link whose port arrives later (the frame hands over its worker's port):
 * posts are queued, and handlers attached, until `connect(port)`.
 */
export function deferredLink(): { link: HubLink; connect(port: MessagePort): void } {
  const queue: HubMessage[] = [];
  const handlers = new Set<(m: HubMessage) => void>();
  let inner: HubLink | null = null;
  const offs = new Map<(m: HubMessage) => void, () => void>();
  return {
    link: {
      post(message) { if (inner) inner.post(message); else queue.push(message); },
      onMessage(handler) {
        handlers.add(handler);
        if (inner) offs.set(handler, inner.onMessage(handler));
        return () => { handlers.delete(handler); offs.get(handler)?.(); offs.delete(handler); };
      },
      close() { inner?.close(); },
    },
    connect(port) {
      if (inner) return;
      inner = messagePortLink(port);
      for (const handler of handlers) offs.set(handler, inner.onMessage(handler));
      for (const message of queue.splice(0)) inner.post(message);
    },
  };
}

/** The part of the Web Locks API the shared connection uses (`navigator.locks`). */
export interface LockProvider {
  request(name: string, options: { ifAvailable?: boolean; steal?: boolean; signal?: AbortSignal }, callback: (lock: unknown) => Promise<unknown>): Promise<unknown>;
  query(): Promise<{ held?: { name?: string }[]; pending?: { name?: string }[] }>;
}

/** `navigator.locks`, where the browser (or worker) has it. */
export function browserLocks(): LockProvider | undefined {
  const nav = (globalThis as { navigator?: { locks?: LockProvider } }).navigator;
  return nav?.locks && typeof nav.locks.request === 'function' ? nav.locks : undefined;
}

const TAB_LOCK_PREFIX = 'gatecast-tab:';

/**
 * Tab liveness by Web Locks: a tab holds `gatecast-tab:<id>` for its life, and
 * the browser frees it when the tab closes, crashes or is discarded — no timer,
 * so a throttled background tab is never taken for dead.
 */
export const tabLiveness = {
  /** The tab's side: hold the lock until `release` is called (or the tab ends). */
  hold(locks: LockProvider, tab: string): () => void {
    let release!: () => void;
    const held = new Promise<void>((resolve) => { release = resolve; });
    void locks.request(TAB_LOCK_PREFIX + tab, {}, () => held).catch(() => { /* the browser refused: the tab is only found gone by its bye */ });
    return release;
  },
  /** The hub's side: the tabs whose lock is held. */
  async alive(locks: LockProvider): Promise<Set<string>> {
    const { held = [] } = await locks.query();
    const tabs = new Set<string>();
    for (const lock of held) if (lock.name?.startsWith(TAB_LOCK_PREFIX)) tabs.add(lock.name.slice(TAB_LOCK_PREFIX.length));
    return tabs;
  },
};
