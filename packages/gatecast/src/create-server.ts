/**
 * `createServer`: a Node HTTP server with gatecast inside — drop it into any
 * project in place of `http.createServer`.
 *
 * It IS a Node `http.Server` (`https.Server` with `https` options): every
 * request and upgrade gatecast does not own (its control prefix and connection
 * path) reaches the app through Node's own `request` and `upgrade` events, so
 * Express, Next.js or a plain handler run on it unchanged. gatecast's own
 * events and methods are on `server.gatecast` — not on the server's events,
 * which Node already uses (`connection`, `close`, `error`, `request`).
 *
 *   const server = await createServer({ hooks: { messaging: true } }, app);
 *   server.gatecast.on('subscribe', (topic, info) => …);
 *   await server.gatecast.publish('news', { headline: 'hi' });
 *   server.listen(3000);
 *
 * `ports` serves several ports, and HTTP/2 and HTTP/3 beside HTTP/1.1
 * (`server-ports.ts`): `listen()` then binds them all.
 *
 *   const server = await createServer({ https: { key, cert }, ports: { 443: ['1.1', '2', '3'] } }, app);
 *   server.listen(() => logInfo(server.gatecast.addresses()));
 *
 * `attachGateway` underneath; use it directly to add gatecast to a server you
 * create yourself.
 */
import { logError, logInfo } from './log.js';
import { createServer as createHttpServer, type RequestListener, type Server } from 'node:http';
import { createServer as createHttpsServer, type ServerOptions as HttpsServerOptions } from 'node:https';
import { attachGateway, type AttachOptions } from './attach.js';
import type { StartServerResult } from './server.js';
import type { ConnectionInfo } from './hooks.js';
import type { PubSubMessage } from './pubsub-message.js';
import type { RevokeOptions } from './topics.js';
import type { TopicHandler } from './topic-handlers.js';
import type { DrainOptions } from './drain.js';
import type { Webhook } from './webhooks.js';
import type { LeaderChange, TopicLeader, TopicStateValue } from './leadership.js';
import type { PresenceMember } from './presence-rules.js';
import { resolvePorts, servePorts, type ListenerAddress, type PortsOption } from './server-ports.js';

export interface CreateServerOptions extends AttachOptions {
  /** Serve HTTPS: Node's `https.createServer` options (`key`, `cert`, …). */
  https?: HttpsServerOptions;
  /**
   * Which HTTP versions each port serves: `{ 443: ['1.1', '2', '3'] }`, or
   * `[{ port, versions, tls?, host?, advertise? }]`. `1.1` and `2` share a TCP
   * listener; `3` is a UDP (QUIC) listener, which needs `https` and gatecast's
   * native addon — `createServer` fails without them. With `ports`, call
   * `listen()` with no port: it binds them all. Without it, the server is
   * Node's own, HTTP/1.1 on whatever `listen` is given. See `server-ports.ts`.
   */
  ports?: PortsOption;
}

/** gatecast's events, and what each listener receives. */
export interface GatecastEvents {
  /** A realtime connection (WebSocket or SSE) opened. */
  connect: [info: ConnectionInfo];
  /** A realtime connection closed. */
  disconnect: [info: ConnectionInfo];
  /** A client subscribed to a topic (after `onTopicAuth` allowed it). */
  subscribe: [topic: string, info: ConnectionInfo];
  /** A client unsubscribed from a topic. */
  unsubscribe: [topic: string, info: ConnectionInfo];
  /** A client published (after `onTopicAuth` allowed it). */
  publish: [message: PubSubMessage, info: ConnectionInfo];
  /** A webhook arrived under `webhooks.path` (already answered 202), body byte for byte. */
  webhook: [webhook: Webhook];
  /** A topic's leader changed, as this instance sees it (docs/LEADERSHIP.md). */
  leader: [change: LeaderChange];
}

export type GatecastListener<E extends keyof GatecastEvents> = (...args: GatecastEvents[E]) => void | Promise<void>;

/** `server.gatecast`. */
export interface Gatecast {
  /** Listen for a gatecast event; returns a function that stops listening. */
  on<E extends keyof GatecastEvents>(event: E, listener: GatecastListener<E>): () => void;
  /** Every message on a topic — published by clients, by this server, or by other instances. */
  on(event: 'topic', handler: TopicHandler): () => void;
  on(event: 'topic', pattern: string | RegExp, handler: TopicHandler): () => void;
  /**
   * Publish to a topic's subscribers here and, through the pub-sub transport,
   * on every instance. Resolves to the local recipient count. `ephemeral`:
   * delivered but never recorded for replay, so without an id (docs/REPLAY.md).
   */
  publish(topic: string, data: unknown, options?: { ephemeral?: boolean }): Promise<number>;
  /** Remove subscriptions from matching connections, and tell them (`revoked`). Returns how many were removed. */
  revoke(options: RevokeOptions): number;
  /** Who leads `topic` (docs/LEADERSHIP.md), or null. */
  leader(topic: string): Promise<TopicLeader | null>;
  /** The leader-held state of `topic` (docs/LEADERSHIP.md), or null. */
  topicState(topic: string): Promise<TopicStateValue | null>;
  /** Who is present on `topic` (docs/PRESENCE.md), in order of joining; empty when the topic has no presence. */
  presence(topic: string): Promise<PresenceMember[]>;
  /** The gateway itself: surfaces, auth, pub-sub, telemetry, as `startServer` returns them. */
  readonly gateway: StartServerResult;
  /** Stop the gateway (drains its connections) and give its paths back to the app. The server keeps running. */
  stop(options?: Partial<DrainOptions>): Promise<void>;
  /** Every listener `ports` bound — TCP and UDP, each with its versions. Empty without `ports`, or before `listen`. */
  addresses(): ListenerAddress[];
}

export type GatecastServer = Server & { readonly gatecast: Gatecast };

/** Listeners, each called on its own: one that throws or rejects is logged and never reaches the connection. */
class Listeners {
  private readonly byEvent = new Map<keyof GatecastEvents, Set<(...args: never[]) => unknown>>();

  constructor(private readonly logPrefix: string) {}

  add<E extends keyof GatecastEvents>(event: E, listener: GatecastListener<E>): () => void {
    let set = this.byEvent.get(event);
    if (!set) { set = new Set(); this.byEvent.set(event, set); }
    const entry = listener as (...args: never[]) => unknown;
    set.add(entry);
    return () => { set.delete(entry); };
  }

  emit<E extends keyof GatecastEvents>(event: E, ...args: GatecastEvents[E]): void {
    for (const listener of this.byEvent.get(event) ?? []) {
      try {
        Promise.resolve((listener as GatecastListener<E>)(...args)).catch((err) => this.failed(event, err));
      } catch (err) {
        this.failed(event, err);
      }
    }
  }

  private failed(event: string, err: unknown): void {
    logError(`${this.logPrefix}: gatecast '${event}' listener failed (ignored):`, err);
  }
}

export async function createServer(options: CreateServerOptions = {}, requestListener?: RequestListener): Promise<GatecastServer> {
  const { https, ports, ...attachOptions } = options;
  // With `ports`, TLS is the listeners' in front (`server-ports.ts`): this
  // server only ever serves sockets handed to it.
  const specs = ports === undefined ? undefined : resolvePorts(ports, https);
  const server: Server = https && !specs ? createHttpsServer(https, requestListener) : createHttpServer(requestListener);
  const listeners = new Listeners(options.logPrefix ?? 'gatecast');

  // The events run after the app's own option callbacks, which keep working.
  const attached = await attachGateway(server, {
    ...attachOptions,
    onClientConnect: async (info) => {
      await options.onClientConnect?.(info);
      listeners.emit('connect', info);
    },
    onClientDisconnect: async (info) => {
      await options.onClientDisconnect?.(info);
      listeners.emit('disconnect', info);
    },
    onClientSubscribe: async (topic, info) => {
      await options.onClientSubscribe?.(topic, info);
      listeners.emit('subscribe', topic, info);
    },
    onClientUnsubscribe: async (topic, info) => {
      await options.onClientUnsubscribe?.(topic, info);
      listeners.emit('unsubscribe', topic, info);
    },
    onClientPublish: async (message, info) => {
      await options.onClientPublish?.(message, info);
      listeners.emit('publish', message, info);
    },
    onWebhook: async (webhook) => {
      await options.onWebhook?.(webhook);
      listeners.emit('webhook', webhook);
    },
  });

  const gatecast: Gatecast = {
    on(event: keyof GatecastEvents | 'topic', ...args: unknown[]): () => void {
      if (event === 'topic') {
        return args.length === 1
          ? attached.gateway.on('topic', args[0] as TopicHandler)
          : attached.gateway.on('topic', args[0] as string | RegExp, args[1] as TopicHandler);
      }
      // Leader changes come from the gateway itself, not from an option callback.
      if (event === 'leader') return attached.gateway.on('leader', args[0] as (change: LeaderChange) => void);
      return listeners.add(event, args[0] as GatecastListener<typeof event>);
    },
    leader: (topic) => attached.gateway.leader(topic),
    topicState: (topic) => attached.gateway.topicState(topic),
    presence: (topic) => attached.gateway.presence(topic),
    publish: (topic, data, options) => attached.publish(topic, data, options),
    revoke: (revokeOptions) => attached.gateway.revoke(revokeOptions),
    gateway: attached.gateway,
    stop: (stopOptions) => attached.stop(stopOptions),
    addresses: () => fronts?.addresses() ?? [],
  } as Gatecast;

  const fronts = specs ? servePorts(server, specs, https) : undefined;
  if (fronts) {
    // `listen`, `close`, `address` and `listening` are the fronts': this
    // server never binds a socket of its own.
    let bound = false;
    server.on('listening', () => { bound = true; });
    server.on('close', () => { bound = false; });
    server.listen = ((...args: unknown[]) => {
      const callback = args.find((a) => typeof a === 'function') as (() => void) | undefined;
      if (args.some((a) => typeof a !== 'function' && a !== undefined)) {
        throw new Error('createServer: with `ports`, call listen() without a port — it binds every port in `ports`');
      }
      fronts.listen(callback);
      return server;
    }) as typeof server.listen;
    server.close = ((callback?: (err?: Error) => void) => {
      fronts.close(callback);
      return server;
    }) as typeof server.close;
    server.closeAllConnections = () => fronts.closeAllConnections();
    server.address = () => {
      const first = fronts.addresses().find((a) => a.transport === 'tcp');
      return first ? { address: first.host ?? '::', family: first.host?.includes(':') === false ? 'IPv4' : 'IPv6', port: first.port } : null;
    };
    Object.defineProperty(server, 'listening', { get: () => bound, configurable: true });
  }

  Object.defineProperty(server, 'gatecast', { value: gatecast, enumerable: false, writable: false });
  return server as GatecastServer;
}
