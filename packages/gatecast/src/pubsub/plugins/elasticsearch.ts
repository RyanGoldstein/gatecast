import type { PubSubPlugin, PubSubPluginContext, SubscriberRef } from '../types.js';

/**
 * Configuration for the `ElasticsearchConfig` consumer.
 *
 * Elasticsearch/OpenSearch — a DIRECTED transport: subscriptions are documents, and each publish searches for matching subscribers and POSTs to each one.
 */
export interface ElasticsearchConfig {
  /** Base URL. **Activates the plugin.** (was `ES_PUBSUB_URL`) */
  url?: string;
  /** Index holding subscription documents. Default: `proxy-subscriptions`. (was `ES_PUBSUB_INDEX`) */
  index?: string;
  /** Sent as `Authorization: ApiKey <value>`. Preferred over basic auth — it scopes to one index and revokes independently. (was `ES_PUBSUB_API_KEY`) */
  apiKey?: string;
  /** Basic-auth username (with `password`); ignored when `apiKey` is set. (was `ES_PUBSUB_USERNAME`) */
  username?: string;
  /** Basic-auth password (with `username`). (was `ES_PUBSUB_PASSWORD`) */
  password?: string;
  /** Subscription document lifetime. Default: 86400. (was `ES_PUBSUB_TTL_SECONDS`) */
  ttlSeconds?: number;
  /** Cap on subscribers fanned out to per publish. Default: 1000. (was `ES_PUBSUB_MAX_SUBSCRIBERS`) */
  maxSubscribers?: number;
  /** Headers attached to every delivery POST. Needed when the `callback` endpoint sits behind auth — without them delivery fails silently. Previously a JSON string; now a real object. (was `ES_PUBSUB_CALLBACK_HEADERS`) */
  callbackHeaders?: Record<string, string>;
}


/**
 * ElasticSearch subscription registry — a *directed* pub-sub transport.
 *
 * Requires no client library: it speaks four HTTP APIs (index, delete, search,
 * delete-by-query) over `fetch`, so it adds no dependency to a package most consumers will
 * never point at ElasticSearch.
 *
 * Every other transport here is a broadcast: publish once, every instance
 * receives it, each filters against its own subscribers. That is simple and it
 * scales badly in one specific direction — the message crosses the network once
 * per instance regardless of whether anyone there wants it, so a fleet of N pods
 * does N times the work to deliver to one subscriber.
 *
 * This one inverts that. A subscription is a document: topic → the connection's
 * `callbackUrl`, which addresses the exact pod holding it. Publishing is a search
 * for that topic's subscribers followed by a direct POST to each. A message
 * reaches precisely the pods that have a subscriber, and no others.
 *
 * What it buys and what it costs:
 *   + Delivery cost scales with subscribers, not with fleet size.
 *   + The registry is queryable — "who is listening to this?" is a search, which
 *     the broadcast transports cannot answer at all.
 *   - A publish is a search plus N HTTP requests, so per-message latency is
 *     higher than a broker's push.
 *   - ES is near-real-time: a document is not searchable until the index
 *     refreshes. Subscribes are written with `refresh: 'wait_for'` so a
 *     subscription is visible before the client is told it succeeded — without
 *     that, a message published immediately after a subscribe misses it.
 *   - The registry can outlive the connections it describes. Every document
 *     carries a TTL and is swept, and delivery failures prune eagerly.
 *
 * Configuration:
 *   ES_PUBSUB_URL       — ElasticSearch base URL (required)
 *   ES_PUBSUB_INDEX     — index name (default: `proxy-subscriptions`)
 *   ES_PUBSUB_API_KEY   — `Authorization: ApiKey <value>`
 *   ES_PUBSUB_USERNAME / ES_PUBSUB_PASSWORD — basic auth alternative
 *   ES_PUBSUB_TTL_SECONDS — subscription lifetime (default: 86400)
 *   ES_PUBSUB_MAX_SUBSCRIBERS — cap per publish (default: 1000)
 *   ES_PUBSUB_CALLBACK_HEADERS — JSON object of headers to send with each
 *                     delivery. Needed when the callback endpoint itself
 *                     authenticates — a surface with `auth` set will reject an
 *                     unadorned POST, and the symptom is silent non-delivery.
 *
 * Works against OpenSearch unchanged: the four APIs used here (index, delete,
 * search, delete-by-query) are identical, and the mapping uses no Elastic-only types.
 */

const DEFAULT_INDEX = 'proxy-subscriptions';
const DEFAULT_TTL_SECONDS = 86_400;
const DEFAULT_MAX_SUBSCRIBERS = 1000;

/** One subscription, as stored. */
interface SubscriptionDoc {
  topic: string;
  /** Literal topic when the pattern has no wildcard; used for the fast exact query. */
  exact: string | null;
  connectionId: string;
  callbackUrl: string;
  principalId?: string;
  instanceId: string;
  createdAt: string;
  expiresAt: string;
}

interface SearchHit {
  _id: string;
  _source: SubscriptionDoc;
}

let indexReady = false;

// ── ElasticSearch access ─────────────────────────────────────────────
// Plain fetch rather than @elastic/elasticsearch: this uses four endpoints, and
// the official client is a large dependency to carry into every proxy pod for
// index/delete/search/delete-by-query.

function baseUrl(ctx: PubSubPluginContext<ElasticsearchConfig>): string {
  return (ctx.config.url ?? '').replace(/\/$/, '');
}

function indexName(ctx: PubSubPluginContext<ElasticsearchConfig>): string {
  return ctx.config.index ?? DEFAULT_INDEX;
}

function authHeaders(ctx: PubSubPluginContext<ElasticsearchConfig>): Record<string, string> {
  const apiKey = ctx.config.apiKey;
  if (apiKey) return { authorization: `ApiKey ${apiKey}` };

  const username = ctx.config.username;
  const password = ctx.config.password;
  if (username && password) {
    return { authorization: `Basic ${Buffer.from(`${username}:${password}`).toString('base64')}` };
  }
  return {};
}

/** Headers to attach to each delivery POST. */
function callbackHeaders(ctx: PubSubPluginContext<ElasticsearchConfig>): Record<string, string> {
  return ctx.config.callbackHeaders ?? {};
}

async function esRequest(
  ctx: PubSubPluginContext<ElasticsearchConfig>,
  method: string,
  path: string,
  body?: unknown,
): Promise<Record<string, unknown>> {
  const response = await fetch(`${baseUrl(ctx)}${path}`, {
    method,
    headers: { 'content-type': 'application/json', ...authHeaders(ctx) },
    body: body === undefined ? undefined : JSON.stringify(body),
  });

  if (!response.ok) {
    const detail = await response.text().catch(() => '');
    throw new Error(`ES ${method} ${path} failed: HTTP ${response.status} ${detail.slice(0, 300)}`);
  }
  return (await response.json()) as Record<string, unknown>;
}

/**
 * `_delete_by_query`, answering how many documents went.
 *
 * `conflicts=proceed`: without it, one document written while the query runs
 * (a re-subscribe, another pod pruning the same connection) fails the whole
 * call with 409 and deletes nothing more. A 200 can still carry per-document
 * `failures` (a shard refusing, a missing privilege), so those throw too,
 * with Elasticsearch's reason.
 */
async function deleteByQuery(
  ctx: PubSubPluginContext<ElasticsearchConfig>,
  query: Record<string, unknown>,
): Promise<number> {
  const result = await esRequest(ctx, 'POST', `/${indexName(ctx)}/_delete_by_query?refresh=true&conflicts=proceed`, { query });
  const failures = Array.isArray(result.failures) ? result.failures : [];
  if (failures.length > 0) {
    throw new Error(`ES _delete_by_query: ${failures.length} document(s) not deleted: ${JSON.stringify(failures[0]).slice(0, 300)}`);
  }
  return Number(result.deleted ?? 0);
}

/**
 * Create the index if absent.
 *
 * The mapping is deliberate: `topic` and `exact` are `keyword`, not `text`. A
 * `text` field would be analysed — lowercased and split on punctuation — so
 * `user.Alice` and `user.alice` would collide and `script.42` would match
 * `script`. Subscription matching has to be exact.
 */
async function ensureIndex(ctx: PubSubPluginContext<ElasticsearchConfig>): Promise<void> {
  if (indexReady) return;
  const index = indexName(ctx);

  try {
    await esRequest(ctx, 'PUT', `/${index}`, {
      settings: { number_of_shards: 1, 'index.refresh_interval': '1s' },
      mappings: {
        properties: {
          topic: { type: 'keyword' },
          exact: { type: 'keyword' },
          connectionId: { type: 'keyword' },
          callbackUrl: { type: 'keyword', index: false },
          principalId: { type: 'keyword' },
          instanceId: { type: 'keyword' },
          createdAt: { type: 'date' },
          expiresAt: { type: 'date' },
        },
      },
    });
    ctx.log.info(`created index ${index}`);
  } catch (err) {
    // resource_already_exists_exception is the normal path on every pod but the
    // first, and two pods can race here — both outcomes are fine.
    const message = err instanceof Error ? err.message : String(err);
    if (!message.includes('resource_already_exists')) throw err;
  }
  indexReady = true;
}

/** Document id — one per (connection, topic), so re-subscribing is idempotent. */
function docId(subscriber: SubscriberRef, topic: string): string {
  return `${subscriber.connectionId}:${encodeURIComponent(topic)}`;
}

/** A pattern (`user.*`) cannot be matched by an exact term query. */
function isPattern(topic: string): boolean {
  return topic.includes('*');
}

// ── Delivery ─────────────────────────────────────────────────────────

/** Convert a stored glob to a RegExp, mirroring the proxy's own matcher. */
function globToRegExp(pattern: string): RegExp {
  let out = '';
  let i = 0;
  while (i < pattern.length) {
    const ch = pattern[i];
    if (ch === '*') {
      if (pattern[i + 1] === '*') { out += '.*'; i += 2; } else { out += '[^/]*'; i += 1; }
    } else if ('.+?^${}()|[]\\'.includes(ch)) {
      out += '\\' + ch; i += 1;
    } else {
      out += ch; i += 1;
    }
  }
  return new RegExp(`^${out}$`);
}

const plugin: PubSubPlugin<ElasticsearchConfig> = {
  name: 'elasticsearch',
  directed: true,
  description: 'Directed pub-sub: subscriptions stored in ElasticSearch, delivered per subscriber',
  priority: 25,

  canActivate: (ctx) => Boolean(ctx.config.url),

  async start(ctx: PubSubPluginContext<ElasticsearchConfig>): Promise<void> {
    if (!baseUrl(ctx)) {
      ctx.log.error('ES_PUBSUB_URL is required');
      return;
    }
    await ensureIndex(ctx);

    // A pod that was SIGKILLed left its subscriptions behind. They would keep
    // attracting deliveries to an address that now belongs to something else.
    await sweepExpired(ctx);
    ctx.log.info(`registry ready at ${baseUrl(ctx)}/${indexName(ctx)}`);
  },

  async stop(ctx: PubSubPluginContext<ElasticsearchConfig>): Promise<void> {
    // Drop everything this instance owned. The TTL is the backstop for a crash;
    // this is the clean path, and it keeps the index small in normal operation.
    try {
      const deleted = await deleteByQuery(ctx, { term: { instanceId: ctx.instanceId } });
      ctx.log.info(`removed this instance’s ${deleted} subscription(s)`);
    } catch (err) {
      ctx.log.error('shutdown cleanup failed (TTL sweep will reclaim):', err);
    }
    indexReady = false;
  },

  /** Record a subscription so other instances can find this subscriber. */
  async onSubscribe(topic, subscriber, ctx): Promise<void> {
    await ensureIndex(ctx);

    const ttl = Number(ctx.config.ttlSeconds ?? DEFAULT_TTL_SECONDS);
    const now = new Date();
    const doc: SubscriptionDoc = {
      topic,
      exact: isPattern(topic) ? null : topic,
      connectionId: subscriber.connectionId,
      callbackUrl: subscriber.callbackUrl,
      principalId: subscriber.principalId,
      instanceId: subscriber.instanceId,
      createdAt: now.toISOString(),
      expiresAt: new Date(now.getTime() + ttl * 1000).toISOString(),
    };

    // refresh=wait_for, not the default: ES is near-real-time, so without this a
    // message published in the moment after a subscribe would not find it. The
    // client is told the subscribe succeeded only once it is actually visible.
    await esRequest(
      ctx,
      'PUT',
      `/${indexName(ctx)}/_doc/${encodeURIComponent(docId(subscriber, topic))}?refresh=wait_for`,
      doc,
    );
  },

  async onUnsubscribe(topic, subscriber, ctx): Promise<void> {
    try {
      await esRequest(
        ctx,
        'DELETE',
        `/${indexName(ctx)}/_doc/${encodeURIComponent(docId(subscriber, topic))}?refresh=true`,
      );
    } catch (err) {
      // A 404 means it was already gone, which is the desired state.
      const message = err instanceof Error ? err.message : String(err);
      if (!message.includes('HTTP 404')) throw err;
    }
  },

  /** Drop every subscription belonging to a closed connection. */
  async onConnectionClosed(subscriber, ctx): Promise<void> {
    await deleteByQuery(ctx, { term: { connectionId: subscriber.connectionId } });
  },

  /**
   * Deliver to each remote subscriber directly.
   *
   * Local subscribers already received the message through in-process fan-out
   * before this ran, so documents owned by this instance are skipped — including
   * them would deliver twice.
   */
  async publish(topic, message, ctx): Promise<void> {
    const max = Number(ctx.config.maxSubscribers ?? DEFAULT_MAX_SUBSCRIBERS);

    let hits: SearchHit[];
    try {
      hits = await findSubscribers(ctx, topic, max);
    } catch (err) {
      ctx.log.error(`subscriber lookup failed for "${topic}":`, err);
      return;
    }

    const remote = hits.filter((hit) => hit._source.instanceId !== ctx.instanceId);
    if (remote.length === 0) return;

    const payload = JSON.stringify({ ...message, topic });
    const headers = { 'content-type': 'application/json', ...callbackHeaders(ctx) };
    // Connections, not documents: a pod that no longer knows a connection, or
    // is gone, holds none of its subscriptions, on any topic.
    const stale = new Set<string>();

    // Concurrent: a slow pod must not hold up delivery to the others.
    await Promise.all(
      remote.map(async (hit) => {
        try {
          const response = await fetch(hit._source.callbackUrl, {
            method: 'POST',
            headers,
            body: payload,
          });
          // 404 means the owning pod no longer knows this connection — the
          // registry is stale, so prune rather than retry forever.
          if (response.status === 404 || response.status === 410) {
            stale.add(hit._source.connectionId);
          } else if (!response.ok) {
            ctx.log.error(`delivery to ${hit._source.connectionId} failed: HTTP ${response.status}`);
          }
        } catch (err) {
          // The pod is unreachable — most likely gone. Prune it.
          ctx.log.error(`delivery to ${hit._source.connectionId} failed:`, err);
          stale.add(hit._source.connectionId);
        }
      }),
    );

    if (stale.size > 0) await pruneConnections(ctx, [...stale]);
  },
};

/**
 * Find every subscription matching a concrete topic.
 *
 * Two shapes have to be matched, and only one is a plain lookup:
 *   - exact subscriptions — a `terms` query on the `exact` keyword, cheap.
 *   - pattern subscriptions (`user.*`) — the stored value is the *pattern*, and
 *     the query value is the concrete topic, so the comparison runs backwards
 *     from what a search engine does. There is no term query for "stored pattern
 *     matches this string", so patterns are fetched and matched in process.
 *
 * That second half is bounded by how many pattern subscriptions exist, not by how
 * many subscriptions there are overall — patterns are rare in practice. If they
 * ever stop being rare, ES's `percolate` query is the built-for-purpose answer.
 */
async function findSubscribers(
  ctx: PubSubPluginContext<ElasticsearchConfig>,
  topic: string,
  max: number,
): Promise<SearchHit[]> {
  const nowIso = new Date().toISOString();

  const result = await esRequest(ctx, 'POST', `/${indexName(ctx)}/_search`, {
    size: max,
    query: {
      bool: {
        filter: [{ range: { expiresAt: { gt: nowIso } } }],
        minimum_should_match: 1,
        should: [
          { term: { exact: topic } },
          // Every pattern subscription; narrowed in process below.
          { bool: { must_not: [{ exists: { field: 'exact' } }] } },
        ],
      },
    },
  });

  const hits = ((result.hits as { hits?: SearchHit[] } | undefined)?.hits ?? []) as SearchHit[];

  return hits.filter((hit) => {
    const stored = hit._source.topic;
    if (hit._source.exact !== null && hit._source.exact !== undefined) return stored === topic;
    return globToRegExp(stored).test(topic);
  });
}

/**
 * Remove every subscription of connections that proved undeliverable. Reports
 * what Elasticsearch actually did: a refusal is an error with its reason, never
 * a "pruned".
 */
async function pruneConnections(ctx: PubSubPluginContext<ElasticsearchConfig>, connectionIds: string[]): Promise<void> {
  try {
    const deleted = await deleteByQuery(ctx, { terms: { connectionId: connectionIds } });
    ctx.log.info(`pruned ${deleted} subscription(s) of ${connectionIds.length} undeliverable connection(s): ${connectionIds.join(', ')}`);
  } catch (err) {
    ctx.log.error(`prune of ${connectionIds.join(', ')} failed:`, err);
  }
}

/** Delete subscriptions past their TTL — the backstop for pods that died hard. */
async function sweepExpired(ctx: PubSubPluginContext<ElasticsearchConfig>): Promise<void> {
  try {
    const deleted = await deleteByQuery(ctx, { range: { expiresAt: { lte: new Date().toISOString() } } });
    if (deleted > 0) ctx.log.info(`swept ${deleted} expired subscription(s)`);
  } catch (err) {
    ctx.log.error('expiry sweep failed:', err);
  }
}

export default plugin;
