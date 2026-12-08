/**
 * The ways a tab shares the browser's one connection, and how one is chosen
 * (docs/SHARED-CONNECTION.md, "The choice"). Each is a `SharedStrategy`; an app
 * may pass its own as `shared`, or call `connectShared` with its own list.
 */
import { MessageClient, _connectionKey, _workerUrl, type ConnectionLike, type MessageClientOptions, type SharedStrategy } from '../client';
import { createHub, type Hub } from './hub';
import { broadcastLink, browserLocks, localLinkPair, messagePortLink } from './links';
import { SharedClient } from './shared-client';

const sameOrigin = (url: string): boolean =>
  typeof location !== 'undefined' && new URL(url, location.href).origin === location.origin;

/** A SharedWorker on the page's origin holds the socket. */
export const workerStrategy: SharedStrategy = {
  name: 'worker',
  available: (options) => typeof SharedWorker !== 'undefined' && sameOrigin(_workerUrl(options)),
  open(options) {
    const worker = new SharedWorker(_workerUrl(options), { name: 'gatecast' });
    const client = new SharedClient(messagePortLink(worker.port), 'worker', { ...options, locks: browserLocks() });
    worker.addEventListener('error', () => client.fail(new Error(`the shared worker ${_workerUrl(options)} did not start`)));
    return client as unknown as ConnectionLike;
  },
};

/**
 * One tab, elected with Web Locks, holds the socket; the others reach it over
 * a BroadcastChannel. When the leader ends, the browser frees its lock and the
 * next tab takes over; a leader whose tab is frozen steps down first.
 */
export const leaderStrategy: SharedStrategy = {
  name: 'leader',
  available: () => browserLocks() !== undefined && typeof BroadcastChannel !== 'undefined',
  open(options) {
    const locks = browserLocks()!;
    const key = `gatecast-hub:${_connectionKey(options)}`;
    const followChannel = new BroadcastChannel(key);
    const followLink = broadcastLink(followChannel);
    let hub: Hub | null = null;
    let hubChannel: BroadcastChannel | null = null;
    let stepDown: (() => void) | null = null;
    let closed = false;

    const client = new SharedClient(followLink, 'leader', {
      ...options,
      locks,
      onClose() {
        closed = true;
        resign();
        followChannel.close();
        if (typeof removeEventListener !== 'undefined') {
          removeEventListener('freeze', onFreeze);
          removeEventListener('resume', onResume);
        }
      },
    });

    function lead(): Promise<void> {
      return new Promise<void>((resolve) => {
        if (closed) { resolve(); return; }
        stepDown = resolve;
        hub = createHub({ mode: 'leader', locks });
        hubChannel = new BroadcastChannel(key);
        hub.attach(broadcastLink(hubChannel));
        const [tabEnd, hubEnd] = localLinkPair();
        hub.attach(hubEnd);
        client.isLeader = true;
        client.rejoin(tabEnd);
        // Every other tab announces itself to the new hub.
        hubChannel.postMessage({ t: 'event', tab: null, name: 'hub' });
      });
    }

    function resign(): void {
      if (!hub) return;
      hub.close();
      hubChannel?.close();
      hub = null;
      hubChannel = null;
      client.isLeader = false;
      const release = stepDown;
      stepDown = null;
      release?.();
    }

    const campaign = () => { void locks.request(key, {}, () => lead()).catch(() => { /* refused: stay a follower */ }); };
    // A frozen leader cannot serve the others: hand over, and stand again on resume.
    const onFreeze = () => { if (client.isLeader) { resign(); client.rejoin(followLink); } };
    const onResume = () => { if (!client.isLeader && !closed) campaign(); };
    if (typeof addEventListener !== 'undefined') {
      addEventListener('freeze', onFreeze);
      addEventListener('resume', onResume);
    }
    campaign();
    return client as unknown as ConnectionLike;
  },
};

/** One socket of its own: today's behaviour, and the last resort. */
export const tabStrategy: SharedStrategy = {
  name: 'tab',
  available: () => true,
  open: (options) => new MessageClient(options),
};

/** The built-in strategies, in the order `'auto'` tries them. */
export const defaultStrategies: readonly SharedStrategy[] = [workerStrategy, leaderStrategy];

/**
 * The page-wide override, for tests: `window.gatecastShared` or
 * `localStorage['gatecast.shared']` — a strategy's name, `'auto'`, or `'off'` /
 * `'false'` / `'tab'` for one socket per tab.
 */
export function sharedOverride(): string | undefined {
  const g = globalThis as { gatecastShared?: unknown; localStorage?: Storage };
  if (typeof g.gatecastShared === 'string') return g.gatecastShared;
  if (g.gatecastShared === false) return 'off';
  try {
    const stored = g.localStorage?.getItem('gatecast.shared');
    if (stored) return stored;
  } catch { /* storage refused (a private window, a sandbox): no override */ }
  return undefined;
}

/**
 * The page's client, shared the way the override, then `options.shared`, then
 * `'auto'` says. A named strategy that cannot run here falls back to one
 * socket per tab, with a warning; `diagnose()` and `client.sharedMode` say
 * which ran.
 */
export function connectShared(options: MessageClientOptions = {}, strategies: readonly SharedStrategy[] = defaultStrategies): ConnectionLike {
  const override = sharedOverride();
  const requested: MessageClientOptions['shared'] | string = override ?? options.shared ?? 'auto';
  if (requested === false || requested === 'off' || requested === 'false' || requested === 'tab') return tabStrategy.open(options);
  if (typeof requested === 'object') {
    if (requested.available(options)) return requested.open(options);
    console.warn(`[MessageClient] shared strategy "${requested.name}" cannot run here; one connection per tab`);
    return tabStrategy.open(options);
  }
  if (requested !== 'auto') {
    const strategy = strategies.find((s) => s.name === requested);
    if (strategy?.available(options)) return strategy.open(options);
    console.warn(`[MessageClient] shared mode "${requested}" cannot run here; one connection per tab`);
    return tabStrategy.open(options);
  }
  for (const strategy of strategies) if (strategy.available(options)) return strategy.open(options);
  return tabStrategy.open(options);
}

/**
 * `MessageClient.SharedConnection`: `SharedConnection.create(options)` is
 * `connectShared`; `new SharedConnection(options)` is a SharedWorker
 * connection, as before 0.4.0.
 */
export class SharedConnection extends SharedClient {
  static create = connectShared;
  constructor(options: MessageClientOptions = {}) {
    super(messagePortLink(new SharedWorker(_workerUrl(options), { name: 'gatecast' }).port), 'worker', { ...options, locks: browserLocks() });
  }
}
