/**
 * `attachGateway` — the gateway inside an app's own Node HTTP server (one
 * process: a Next.js or Express custom server), instead of on a port of its own.
 *
 * The gateway runs exactly as `startServer` runs it — routes, auth, messaging
 * (SSE and WebSocket), control endpoints, telemetry — on an internal server
 * that never listens. The app's server hands it the requests and upgrades
 * under the paths the gateway owns; everything else reaches the app's own
 * listeners untouched, including ones added later (Next.js adds its
 * hot-reload WebSocket handler lazily).
 *
 * The paths the gateway owns: its control prefix(es) (`/_`) and its
 * connection path (`/_` by default — where the browser client connects),
 * or exactly `paths` when given. TLS and HTTP/2 are the host server's.
 *
 * `startServer` is unchanged: nothing here runs unless this is called.
 *
 * @example
 *   const server = createServer((req, res) => nextHandler(req, res));
 *   const gateway = await attachGateway(server, { hooks: { messaging: true } });
 *   server.listen(3000);
 */
import type { Duplex } from 'node:stream';
import type { IncomingMessage, Server } from 'node:http';
import { ATTACH_TARGET, startServer, type ServerOptions, type StartServerResult } from './server.js';
import type { DrainOptions } from './drain.js';
import { recordForReplay } from './replay.js';
import { publishToSubscribers } from './publish.js';
import { webhookIntake } from './webhooks.js';
import { ATTACHED_GATEWAY, type AttachedGatewayHandle } from './attached.js';

export const DEFAULT_ATTACH_CONNECTION_PATH = '/_';

export interface AttachOptions extends Omit<ServerOptions, 'port' | 'tls' | 'listener'> {
  /**
   * Path prefixes the gateway owns; everything else goes to the app. Default:
   * the control prefix(es), `connectionPath` and `webhooks.path`.
   */
  paths?: readonly string[];
}

export interface AttachedGateway extends AttachedGatewayHandle {
  /** The gateway: topics, revoke, auth, telemetry … as `startServer` returns them. */
  readonly gateway: StartServerResult;
  /** Stop routing requests to the gateway, and stop it (drains its connections). */
  stop(options?: Partial<DrainOptions>): Promise<void>;
}

/** `url` is `prefix` or below it (`/_`, `/_/x`, `/_?x`) — not `/_next`. */
function under(url: string, prefix: string): boolean {
  const base = prefix.replace(/\/+$/, '') || '/';
  if (base === '/') return true;
  return url === base || url.startsWith(base + '/') || url.startsWith(base + '?');
}

/** See `gatecast/attached` (attached.ts): the accessor framework-bundled code imports. */
export { attachedGateway } from './attached.js';
const CURRENT = ATTACHED_GATEWAY;

export async function attachGateway(target: Server, options: AttachOptions = {}): Promise<AttachedGateway> {
  const connectionPath = options.connectionPath ?? DEFAULT_ATTACH_CONNECTION_PATH;
  // A gateway attached for messaging alone proxies nothing: no backends needed.
  const backends = options.backends ?? (options.rawBackends === undefined ? {} : undefined);
  const gateway = await startServer({ ...options, backends, connectionPath, [ATTACH_TARGET]: target } as ServerOptions);
  const owned = options.paths ?? [...new Set([
    ...gateway.surfaces.map((surface) => surface.prefix),
    connectionPath,
    ...(options.webhooks ? [webhookIntake(options.webhooks).prefix] : []),
  ])];
  const owns = (url: string): boolean => owned.some((prefix) => under(url.split('#')[0], prefix));

  // ⚠ At `emit`, not as a listener: a listener cannot stop the app's own
  // listeners from answering the same request, and listeners the app adds
  // later would race the gateway for every upgrade.
  type Emit = (this: Server, event: string | symbol, ...args: unknown[]) => boolean;
  const emit = target.emit as Emit;
  target.emit = function (this: Server, event: string | symbol, ...args: unknown[]): boolean {
    if ((event === 'request' || event === 'upgrade') && owns((args[0] as IncomingMessage).url ?? '/')) {
      return (gateway.server.emit as Emit).call(gateway.server, event, ...args);
    }
    return emit.call(this, event, ...args);
  } as Server['emit'];

  // ⚠ Node hands an upgrade to `upgrade` listeners only when the server HAS
  // one; with none it is emitted as an ordinary `request`, which the gateway
  // cannot complete (it was proxied: 502). An app server with no upgrade
  // listener of its own (plain Node, Express) never connected. This listener
  // makes Node route every upgrade through `emit`; the gateway's paths never
  // reach it. An upgrade to the app's own paths, when the app listens for none,
  // is refused here (before: the app's request handler got a handshake it
  // could not complete either).
  const unclaimedUpgrade = (_req: IncomingMessage, socket: Duplex): void => {
    if (target.listenerCount('upgrade') > 1) return; // the app's own listener answers
    // Node took its own 'error' handler off before 'upgrade': a reset must not end the process.
    socket.on('error', () => socket.destroy());
    socket.end('HTTP/1.1 404 Not Found\r\nConnection: close\r\nContent-Length: 0\r\n\r\n');
  };
  target.on('upgrade', unclaimedUpgrade);

  let stopping: Promise<void> | undefined;
  const attached: AttachedGateway = {
    gateway,
    owns,
    async publish(topic, data, options) {
      // Recorded first, so the transport carries the same replay id (an
      // ephemeral message is never recorded, and has none).
      const message = recordForReplay(topic, options?.ephemeral === true ? { data, topic, ephemeral: true } : { data, topic });
      const recipients = publishToSubscribers(topic, message);
      if (gateway.pubsub.active.length > 0) await gateway.pubsub.publish(topic, message);
      return recipients;
    },
    stop(stopOptions) {
      stopping ??= (async () => {
        // The gateway keeps its paths through its drain, then gives them back.
        await gateway.stop(stopOptions);
        target.emit = emit as Server['emit'];
        target.off('upgrade', unclaimedUpgrade);
        const global = globalThis as Record<symbol, AttachedGateway | undefined>;
        if (global[CURRENT] === attached) delete global[CURRENT];
      })();
      return stopping;
    },
  };
  (globalThis as Record<symbol, AttachedGateway | undefined>)[CURRENT] = attached;
  return attached;
}
