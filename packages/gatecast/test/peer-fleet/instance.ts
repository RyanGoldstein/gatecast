/**
 * One gateway of a peer fleet, in its own process (startServer keeps one
 * cluster, one replay store and one connection registry per process): run by
 * peer-fleet.test.ts and cross-runtime/peer.parity.test.ts through vite-node,
 * with its settings as JSON in argv[2]. Prints `listening` once started;
 * SIGTERM stops it in order (the peers hear `bye`), SIGKILL is a crash.
 */
import { startServer } from '../../src/server.js';

interface Settings {
  name: string;
  port: number;
  urls: string[];
  secret: string;
  replay?: object;
  leadership?: object;
  redis?: string;
  /** Gossip (docs/GOSSIP.md): `{ port, seeds }`; the peer transport then needs no `urls`. */
  gossip?: object;
}

const settings = JSON.parse(process.argv[2]) as Settings;
const server = await startServer({
  port: settings.port,
  logPrefix: settings.name,
  handlersDir: false,
  builtinPlugins: false,
  auth: false,
  backends: { default: 'http://127.0.0.1:9' },
  hooks: {
    name: 'all',
    shouldHandle: '/',
    auth: false,
    messaging: true,
    onTopicAuth: () => true,
    ...(settings.replay ? { replay: settings.replay } : {}),
    ...(settings.leadership ? { leadership: settings.leadership } : {}),
  } as never,
  pubsub: 'peer',
  pubsubConfig: {
    peer: { urls: settings.urls, secret: settings.secret },
    ...(settings.redis ? { redis: { url: settings.redis } } : {}),
  },
  authConfig: { internal: { cidrs: '127.0.0.0/8,::1' } },
  callbackBaseUrl: `http://127.0.0.1:${settings.port}`,
  // No `cluster`: the peer transport turns it on under the default 'auto' (docs/CLUSTER.md).
  clusterTiming: { intervalMs: 100, leaseMs: 1000 },
  ...(settings.gossip ? { gossip: { intervalMs: 100, ...settings.gossip } } : {}),
});
console.log('listening');
process.on('SIGTERM', () => {
  void server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }).finally(() => process.exit(0));
});
