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
 * The paths the gateway owns: its control prefix(es) (`/_proxy`) and its
 * connection path (`/_gatecast` by default — where the browser client connects),
 * or exactly `paths` when given. TLS and HTTP/2 are the host server's.
 *
 * `startServer` is unchanged: nothing here runs unless this is called.
 *
 * @example
 *   const server = createServer((req, res) => nextHandler(req, res));
 *   const gateway = await attachGateway(server, { hooks: { messaging: true } });
 *   server.listen(3000);
 */
import type { IncomingMessage, Server } from 'node:http';
import { ATTACH_TARGET, startServer, type ServerOptions, type StartServerResult } from './server.js';
import type { DrainOptions } from './drain.js';

export const DEFAULT_ATTACH_CONNECTION_PATH = '/_gatecast';

export interface AttachOptions extends Omit<ServerOptions, 'port' | 'tls' | 'listener'> {
  /**
   * Path prefixes the gateway owns; everything else goes to the app. Default:
   * the control prefix(es) and `connectionPath`.
   */
  paths?: readonly string[];
}

export interface AttachedGateway {
  /** The gateway: topics, revoke, auth, telemetry … as `startServer` returns them. */
  readonly gateway: StartServerResult;
  /** Whether a request URL belongs to the gateway. */
  owns(url: string): boolean;
  /** Stop routing requests to the gateway, and stop it (drains its connections). */
  stop(options?: Partial<DrainOptions>): Promise<void>;
}

/** `url` is `prefix` or below it (`/_proxy`, `/_proxy/x`, `/_proxy?x`) — not `/_proxyx`. */
function under(url: string, prefix: string): boolean {
  const base = prefix.replace(/\/+$/, '') || '/';
  if (base === '/') return true;
  return url === base || url.startsWith(base + '/') || url.startsWith(base + '?');
}

export async function attachGateway(target: Server, options: AttachOptions = {}): Promise<AttachedGateway> {
  const connectionPath = options.connectionPath ?? DEFAULT_ATTACH_CONNECTION_PATH;
  const gateway = await startServer({ ...options, connectionPath, [ATTACH_TARGET]: target } as ServerOptions);
  const owned = options.paths ?? [...new Set([...gateway.surfaces.map((surface) => surface.prefix), connectionPath])];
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

  let stopping: Promise<void> | undefined;
  return {
    gateway,
    owns,
    stop(stopOptions) {
      stopping ??= (async () => {
        // The gateway keeps its paths through its drain, then gives them back.
        await gateway.stop(stopOptions);
        target.emit = emit as Server['emit'];
      })();
      return stopping;
    },
  };
}
