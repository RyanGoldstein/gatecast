/**
 * The cluster (docs/CLUSTER.md): instances announcing themselves over the
 * pub-sub transport, a registry of where each is reached, and forwarding a
 * pod-addressed control URL to the instance it names.
 *
 * The rules are in `cluster-route.ts`; this runs them. ⇄ Rust
 * `gatecast_proxy::cluster`.
 */
import { request as httpRequest, type IncomingMessage, type ServerResponse } from 'node:http';
import { request as httpsRequest } from 'node:https';

import {
  CLUSTER_TOPIC, ClusterRegistry, HELLO_INTERVAL_MS, HOP_HEADER, LEASE_MS,
  decodeCluster, helloMessage, instanceTag, type ClusterMessage,
} from './cluster-route.js';
import { buildCallbackUrl } from './connections.js';
import { debug } from './debug.js';
import { Gossip, type GossipPeer } from './gossip.js';
import type { GossipSettings } from './gossip-rules.js';
import { logError, logPrefix, logWarn } from './log.js';
import type { PubSubRuntime } from './pubsub/registry.js';
import type { SubscriberRef } from './pubsub/types.js';

/** The longest a Redis step may take. */
const REDIS_TIMEOUT_MS = 1_000;
/** How long Redis is left alone after a failure. */
const REDIS_RETRY_MS = 30_000;

interface RedisLike {
  connect(): Promise<unknown>;
  set(key: string, value: string, options: { PX: number }): Promise<unknown>;
  get(key: string): Promise<string | null>;
  del(key: string): Promise<unknown>;
  quit?(): Promise<unknown>;
  on?(event: 'error', listener: (err: unknown) => void): unknown;
}

function bounded<T>(promise: Promise<T>): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  return Promise.race([
    promise,
    new Promise<T>((_, reject) => { timer = setTimeout(() => reject(new Error('redis: timed out')), REDIS_TIMEOUT_MS); }),
  ]).finally(() => clearTimeout(timer));
}

/** The Redis key an instance's lease is kept at. ⇄ Rust `lease_key`. */
export function leaseKey(keyBase: string, tag: string): string {
  return `${keyBase}:inst:${tag}`;
}

export interface ClusterOptions {
  instanceId: string;
  /**
   * Where other instances reach this one (`callbackBaseUrl`, with the callback
   * surface's own port when it has one). Undefined: known to the others, but
   * not routable.
   */
  base?: string;
  /** The prefix of the surface hosting `callback`. */
  callbackPrefix: string;
  /** The pub-sub transport carrying cluster messages, when one is active. */
  pubsub?: PubSubRuntime;
  /** The app's Redis, for leases. */
  redis?: { url: string; keyBase: string };
  /** How often to announce and renew the lease (default `HELLO_INTERVAL_MS`); shorter in tests. */
  intervalMs?: number;
  /** How long an instance lasts unheard, and its lease (default `LEASE_MS`). */
  leaseMs?: number;
  /**
   * Gossip (docs/GOSSIP.md), checked: membership by SWIM over UDP instead of
   * the transport's `hello`. The Redis lease stays.
   */
  gossip?: GossipSettings;
  /** The peer transport, when it runs: gossip tells it members and interest digests. */
  peer?: GossipPeer;
}

/** Handlers for cluster messages other than `hello` (later steps add them). */
export type ClusterListener = (message: ClusterMessage) => void;

export class Cluster {
  readonly tag: string;
  /** The pseudo-connection a directed transport delivers cluster messages to. */
  readonly connectionId: string;
  readonly registry: ClusterRegistry;
  private timer: NodeJS.Timeout | undefined;
  private redis: RedisLike | undefined;
  private connecting: Promise<RedisLike | undefined> | undefined;
  private redisDownUntil = 0;
  private readonly listeners: ClusterListener[] = [];
  /** Gossip (docs/GOSSIP.md), when configured. */
  readonly gossip: Gossip | undefined;

  constructor(private readonly options: ClusterOptions) {
    this.tag = instanceTag(options.instanceId);
    this.connectionId = `cluster:${options.instanceId}`;
    this.registry = new ClusterRegistry(this.tag, options.base, this.leaseMs);
    this.gossip = options.gossip
      ? new Gossip({ tag: this.tag, base: options.base, settings: options.gossip, registry: this.registry, peer: options.peer })
      : undefined;
  }

  /** How often this instance announces itself. */
  get intervalMs(): number {
    return this.options.intervalMs ?? HELLO_INTERVAL_MS;
  }

  /** How long an instance lasts unheard. */
  get leaseMs(): number {
    return this.options.leaseMs ?? LEASE_MS;
  }

  /**
   * Of `tags`, the instances whose Redis lease is gone; undefined when that
   * cannot be known (no Redis, or it failed) — then nobody is gone.
   */
  async goneByLease(tags: readonly string[]): Promise<string[] | undefined> {
    if (!this.options.redis) return undefined;
    const client = await this.client();
    if (!client) return undefined;
    try {
      const gone: string[] = [];
      for (const tag of tags) {
        if (tag === this.tag) continue;
        if ((await bounded(client.get(leaseKey(this.options.redis.keyBase, tag)))) === null) gone.push(tag);
      }
      return gone;
    } catch {
      this.down();
      return undefined;
    }
  }

  /** The transport is active: messages cross instances. */
  get active(): boolean {
    return (this.options.pubsub?.active.length ?? 0) > 0;
  }

  /** Where other instances reach this one. */
  get base(): string | undefined {
    return this.options.base;
  }

  /**
   * Where another instance answers this one directly (docs/LEADERSHIP.md, a
   * state transfer): its cluster callback URL, pod-addressed. Undefined
   * without a base — nobody can reach it.
   */
  get replyUrl(): string | undefined {
    if (!this.options.base) return undefined;
    return buildCallbackUrl({}, this.connectionId, { controlPrefix: this.options.callbackPrefix, baseUrl: this.options.base, instanceTag: this.tag });
  }

  /** As a directed transport sees this instance's cluster subscription. */
  private subscriberRef(): SubscriberRef | undefined {
    if (!this.options.base) return undefined;
    return {
      connectionId: this.connectionId,
      callbackUrl: buildCallbackUrl({}, this.connectionId, { controlPrefix: this.options.callbackPrefix, baseUrl: this.options.base }),
      instanceId: this.options.instanceId,
    };
  }

  /** Bind gossip's socket, before `start` (so a port in use fails startup). */
  async bindGossip(): Promise<void> {
    await this.gossip?.bind();
  }

  /**
   * Other instances hear of this one: over the transport (`hello`), or by
   * gossip — then with no transport at all.
   */
  get announced(): boolean {
    return this.gossip !== undefined || this.active;
  }

  /** Called once the transport has started. */
  async start(): Promise<void> {
    const pubsub = this.options.pubsub;
    if (this.active && pubsub?.directed) {
      const ref = this.subscriberRef();
      if (ref) await pubsub.subscribed(CLUSTER_TOPIC, ref);
      else logWarn(`${logPrefix()}: cluster: a directed transport needs callbackBaseUrl to reach this instance; other instances will not hear from it`);
    }
    await this.gossip?.start();
    await this.announce();
    this.timer = setInterval(() => { void this.announce(); }, this.intervalMs);
    this.timer.unref?.();
  }

  async stop(): Promise<void> {
    if (this.timer) clearInterval(this.timer);
    this.timer = undefined;
    await this.gossip?.stop();
    const ref = this.subscriberRef();
    if (this.active && this.options.pubsub?.directed && ref) await this.options.pubsub.unsubscribed(CLUSTER_TOPIC, ref).catch(() => {});
    const client = this.redis;
    if (client && this.options.redis) await bounded(client.del(leaseKey(this.options.redis.keyBase, this.tag))).catch(() => {});
    this.redis = undefined;
    await client?.quit?.().catch(() => {});
  }

  /** Send a cluster message to every other instance. */
  async send(message: ClusterMessage): Promise<void> {
    if (!this.active) return;
    try {
      await this.options.pubsub!.publish(CLUSTER_TOPIC, { ...message });
    } catch (err) {
      logError(`${logPrefix()}: cluster ${message.op} failed:`, err);
    }
  }

  /** Observe cluster messages from other instances. */
  onMessage(listener: ClusterListener): () => void {
    this.listeners.push(listener);
    return () => {
      const i = this.listeners.indexOf(listener);
      if (i >= 0) this.listeners.splice(i, 1);
    };
  }

  /** A message on `$gatecast.cluster`, from the transport or a directed callback. */
  receive(value: unknown): void {
    const message = decodeCluster(value);
    if (!message) {
      debug('[cluster] dropped a malformed cluster message');
      return;
    }
    if (message.from === this.tag) return;
    if (message.op === 'hello') {
      this.registry.heard(message.from, message.base as string | undefined, Date.now());
      return;
    }
    for (const listener of this.listeners) {
      try {
        listener(message);
      } catch (err) {
        logError(`${logPrefix()}: cluster listener failed:`, err);
      }
    }
  }

  /** Where `tag` is reached: the registry, then its Redis lease. */
  async baseOf(tag: string): Promise<string | undefined> {
    const now = Date.now();
    const known = this.registry.baseOf(tag, now);
    if (known !== undefined || !this.options.redis) return known;
    const client = await this.client();
    if (!client) return undefined;
    try {
      const value = await bounded(client.get(leaseKey(this.options.redis.keyBase, tag)));
      return value || undefined;
    } catch {
      this.down();
      return undefined;
    }
  }

  /** `hello` (not with gossip, which announces instead), the lease, and forgetting the silent. */
  private async announce(): Promise<void> {
    this.registry.expire(Date.now());
    if (!this.gossip) await this.send(helloMessage(this.tag, this.options.base));
    // Every instance keeps a lease, with its address or none: leadership
    // reaps the members of an instance whose lease is gone.
    if (this.options.redis) {
      const client = await this.client();
      if (!client) return;
      try {
        await bounded(client.set(leaseKey(this.options.redis.keyBase, this.tag), this.options.base ?? '', { PX: this.leaseMs }));
      } catch {
        this.down();
      }
    }
  }

  private async client(): Promise<RedisLike | undefined> {
    if (!this.options.redis || Date.now() < this.redisDownUntil) return undefined;
    if (this.redis) return this.redis;
    this.connecting ??= this.connect().finally(() => { this.connecting = undefined; });
    return this.connecting;
  }

  private async connect(): Promise<RedisLike | undefined> {
    try {
      const { createClient } = (await import('redis')) as unknown as {
        createClient(o: { url: string; socket?: { reconnectStrategy?: false; connectTimeout?: number } }): RedisLike;
      };
      const client = createClient({ url: this.options.redis!.url, socket: { reconnectStrategy: false, connectTimeout: REDIS_TIMEOUT_MS } });
      client.on?.('error', () => this.down());
      await bounded(client.connect());
      this.redis = client;
      return client;
    } catch {
      this.down();
      return undefined;
    }
  }

  private down(): void {
    this.redisDownUntil = Date.now() + REDIS_RETRY_MS;
    const client = this.redis;
    this.redis = undefined;
    void client?.quit?.().catch(() => {});
  }
}

// ── The process's cluster ────────────────────────────────────────────────

let current: Cluster | undefined;

/** Install (or clear) the process's cluster. */
export function setCluster(cluster: Cluster | undefined): void {
  current = cluster;
}

/** The process's cluster, when one runs. */
export function getCluster(): Cluster | undefined {
  return current;
}

/** Hand a `$gatecast.cluster` message to the cluster; never to subscribers. */
export function receiveClusterMessage(message: unknown): void {
  current?.receive(message);
}

// ── Forwarding ───────────────────────────────────────────────────────────

/** Hop-by-hop headers, never forwarded. */
const HOP_BY_HOP = new Set(['connection', 'keep-alive', 'proxy-connection', 'transfer-encoding', 'te', 'trailer', 'upgrade', 'host']);

/**
 * Forward `req` to `url` (another instance), streaming both ways, marked as
 * one hop. An unreachable instance answers 502.
 */
export function forwardRouted(req: IncomingMessage, res: ServerResponse, url: string): Promise<void> {
  return new Promise((resolve) => {
    const target = new URL(url);
    const headers: Record<string, string | string[]> = {};
    for (const [name, value] of Object.entries(req.headers)) {
      if (value === undefined || HOP_BY_HOP.has(name)) continue;
      headers[name] = value;
    }
    headers[HOP_HEADER] = '1';
    const send = target.protocol === 'https:' ? httpsRequest : httpRequest;
    debug('[cluster] forwarding %s %s', req.method, target.pathname);
    const out = send(target, { method: req.method, headers }, (answer) => {
      const back: Record<string, string | string[]> = {};
      for (const [name, value] of Object.entries(answer.headers)) {
        if (value === undefined || HOP_BY_HOP.has(name)) continue;
        back[name] = value;
      }
      res.writeHead(answer.statusCode ?? 502, back);
      answer.pipe(res);
      answer.on('end', () => resolve());
      answer.on('error', () => { res.destroy(); resolve(); });
    });
    out.on('error', (err) => {
      debug('[cluster] forward failed: %s', err.message);
      if (!res.headersSent) {
        res.writeHead(502, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: 'Instance unreachable' }));
      } else {
        res.destroy();
      }
      resolve();
    });
    req.pipe(out);
  });
}
