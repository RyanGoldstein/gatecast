import { describe, it, expect, beforeEach, afterAll, vi } from 'vitest';
import { createServer, type Server, type IncomingMessage } from 'node:http';
import type { PubSubPluginContext, SubscriberRef } from '../src/pubsub/types.js';
import type { ElasticsearchConfig } from '../src/pubsub/plugins/elasticsearch.js';
import plugin from '../src/pubsub/plugins/elasticsearch.js';

/**
 * Driven against a stub ElasticSearch and stub callback endpoints over real HTTP,
 * so request shapes, refresh parameters and delivery targets are asserted as they
 * go over the wire rather than through a mocked client.
 */

interface EsCall { method: string; path: string; body: unknown }

const esCalls: EsCall[] = [];
let storedHits: Array<{ _id: string; _source: Record<string, unknown> }> = [];
const delivered: Array<{ path: string; body: unknown }> = [];
const callbackStatus = new Map<string, number>();

function readBody(req: IncomingMessage): Promise<string> {
  return new Promise((resolve) => {
    const chunks: Buffer[] = [];
    req.on('data', (c: Buffer) => chunks.push(c));
    req.on('end', () => resolve(Buffer.concat(chunks).toString()));
  });
}

const es: Server = createServer(async (req, res) => {
  const raw = await readBody(req);
  const path = req.url ?? '';
  let body: unknown;
  try { body = raw ? JSON.parse(raw) : undefined; } catch { body = raw; }
  esCalls.push({ method: req.method ?? '', path, body });
  res.setHeader('content-type', 'application/json');
  if (path.includes('_search')) { res.end(JSON.stringify({ hits: { hits: storedHits } })); return; }
  if (path.includes('_delete_by_query')) { res.end(JSON.stringify({ deleted: 0 })); return; }
  res.end(JSON.stringify({ result: 'ok' }));
});

const callbacks: Server = createServer(async (req, res) => {
  const path = req.url ?? '';
  const raw = await readBody(req);
  const status = callbackStatus.get(path) ?? 202;
  if (status < 400) delivered.push({ path, body: JSON.parse(raw) });
  res.writeHead(status).end('{}');
});

const esPort = await new Promise<number>((r) =>
  es.listen(0, '127.0.0.1', () => r((es.address() as { port: number }).port)));
const cbPort = await new Promise<number>((r) =>
  callbacks.listen(0, '127.0.0.1', () => r((callbacks.address() as { port: number }).port)));

afterAll(() => { es.close(); callbacks.close(); });

const logged: string[] = [];

function context(overrides: Record<string, unknown> = {}): PubSubPluginContext<never> {
  const config: ElasticsearchConfig = {
    url: `http://127.0.0.1:${esPort}`,
    index: 'subs-test',
    ...overrides,
  };
  return {
    deliver: () => 0,
    publishPath: '/_proxy/publish',
    instanceId: 'instance-A',
    config: config as never,
    log: {
      info: (m) => logged.push(String(m)),
      warn: (m) => logged.push(String(m)),
      error: (m) => logged.push(String(m)),
    },
  };
}

function subscriber(overrides: Partial<SubscriberRef> = {}): SubscriberRef {
  return {
    connectionId: 'conn-1',
    callbackUrl: `http://127.0.0.1:${cbPort}/cb/conn-1`,
    principalId: 'alice',
    instanceId: 'instance-A',
    ...overrides,
  };
}

function doc(id: string, source: Partial<Record<string, unknown>>) {
  return {
    _id: id,
    _source: {
      topic: 'user.alice',
      exact: 'user.alice',
      connectionId: id,
      callbackUrl: `http://127.0.0.1:${cbPort}/cb/${id}`,
      instanceId: 'instance-B',
      expiresAt: new Date(Date.now() + 3_600_000).toISOString(),
      ...source,
    },
  };
}

beforeEach(() => {
  esCalls.length = 0;
  delivered.length = 0;
  storedHits = [];
  callbackStatus.clear();
  logged.length = 0;
});

const find = (fragment: string) => esCalls.find((c) => c.path.includes(fragment));

describe('elasticsearch plugin — recording subscriptions', () => {
  it('activates only when an ES URL is configured', () => {
    expect(plugin.canActivate?.(context())).toBe(true);
    expect(plugin.canActivate?.(context({ url: '' }))).toBe(false);
  });

  it('stores the subscription keyed by connection and topic', async () => {
    await plugin.onSubscribe!('user.alice', subscriber(), context());
    const put = esCalls.find((c) => c.method === 'PUT' && c.path.includes('_doc'));
    expect(put).toBeDefined();
    expect(put!.path).toContain('conn-1');
    expect(put!.body).toMatchObject({
      topic: 'user.alice', exact: 'user.alice',
      connectionId: 'conn-1', principalId: 'alice', instanceId: 'instance-A',
    });
  });

  it('stores the callback URL, which is what makes delivery direct', async () => {
    await plugin.onSubscribe!('user.alice', subscriber(), context());
    const put = esCalls.find((c) => c.method === 'PUT' && c.path.includes('_doc'))!;
    expect((put.body as Record<string, unknown>).callbackUrl)
      .toBe(`http://127.0.0.1:${cbPort}/cb/conn-1`);
  });

  it('waits for the index refresh so the subscription is immediately findable', async () => {
    await plugin.onSubscribe!('user.alice', subscriber(), context());
    const put = esCalls.find((c) => c.method === 'PUT' && c.path.includes('_doc'))!;
    expect(put.path).toContain('refresh=wait_for');
  });

  it('marks a wildcard subscription as having no exact value', async () => {
    await plugin.onSubscribe!('user.*', subscriber(), context());
    const put = esCalls.find((c) => c.method === 'PUT' && c.path.includes('_doc'))!;
    expect((put.body as Record<string, unknown>).exact).toBeNull();
  });

  it('gives the subscription an expiry', async () => {
    await plugin.onSubscribe!('user.alice', subscriber(), context({ ttlSeconds: '60' }));
    const put = esCalls.find((c) => c.method === 'PUT' && c.path.includes('_doc'))!;
    const { createdAt, expiresAt } = put.body as Record<string, string>;
    expect(Date.parse(expiresAt) - Date.parse(createdAt)).toBe(60_000);
  });

  it('uses a stable document id so re-subscribing does not duplicate', async () => {
    await plugin.onSubscribe!('user.alice', subscriber(), context());
    const first = esCalls.find((c) => c.method === 'PUT')!.path;
    esCalls.length = 0;
    await plugin.onSubscribe!('user.alice', subscriber(), context());
    expect(esCalls.find((c) => c.method === 'PUT')!.path).toBe(first);
  });

  it('deletes the document on unsubscribe', async () => {
    await plugin.onUnsubscribe!('user.alice', subscriber(), context());
    const del = esCalls.find((c) => c.method === 'DELETE');
    expect(del?.path).toContain('conn-1');
    expect(del?.path).toContain('refresh=true');
  });

  it('drops every subscription for a closed connection', async () => {
    await plugin.onConnectionClosed!(subscriber(), context());
    expect(find('_delete_by_query')?.body)
      .toMatchObject({ query: { term: { connectionId: 'conn-1' } } });
  });
});

describe('elasticsearch plugin — directed delivery', () => {
  it('delivers straight to a remote subscriber’s callback URL', async () => {
    storedHits = [doc('conn-remote', {})];
    await plugin.publish!('user.alice', { event: 'saved' }, context());
    expect(delivered).toEqual([
      { path: '/cb/conn-remote', body: { event: 'saved', topic: 'user.alice' } },
    ]);
  });

  it('skips subscribers owned by this instance, which already got it locally', async () => {
    storedHits = [doc('conn-local', { instanceId: 'instance-A' })];
    await plugin.publish!('user.alice', { event: 'saved' }, context());
    expect(delivered).toEqual([]);
  });

  it('delivers to several remote subscribers concurrently', async () => {
    storedHits = [doc('conn-1', {}), doc('conn-2', {}), doc('conn-3', {})];
    await plugin.publish!('user.alice', { n: 1 }, context());
    expect(delivered.map((d) => d.path).sort()).toEqual(['/cb/conn-1', '/cb/conn-2', '/cb/conn-3']);
  });

  it('filters expired subscriptions in the query', async () => {
    await plugin.publish!('user.alice', {}, context());
    expect(JSON.stringify(find('_search')!.body)).toContain('expiresAt');
  });

  it('matches a stored wildcard subscription against the concrete topic', async () => {
    storedHits = [doc('conn-pattern', { topic: 'user.*', exact: null })];
    await plugin.publish!('user.alice', { event: 'x' }, context());
    expect(delivered.map((d) => d.path)).toEqual(['/cb/conn-pattern']);
  });

  it('does not deliver when a stored pattern does not match', async () => {
    storedHits = [doc('conn-pattern', { topic: 'script.*', exact: null })];
    await plugin.publish!('user.alice', { event: 'x' }, context());
    expect(delivered).toEqual([]);
  });

  it('does not let a stored exact topic match a different topic', async () => {
    storedHits = [doc('conn-other', { topic: 'user.bob', exact: 'user.bob' })];
    await plugin.publish!('user.alice', {}, context());
    expect(delivered).toEqual([]);
  });

  it('prunes a subscription whose owning pod reports the connection is gone', async () => {
    storedHits = [doc('conn-dead', {})];
    callbackStatus.set('/cb/conn-dead', 404);
    await plugin.publish!('user.alice', {}, context());
    expect(JSON.stringify(esCalls.find((c) => c.path.includes('_bulk'))?.body)).toContain('conn-dead');
  });

  it('prunes a subscription whose pod is unreachable', async () => {
    storedHits = [doc('conn-gone', { callbackUrl: 'http://127.0.0.1:1/cb/gone' })];
    await plugin.publish!('user.alice', {}, context());
    expect(JSON.stringify(esCalls.find((c) => c.path.includes('_bulk'))?.body)).toContain('conn-gone');
  });

  it('one failing subscriber does not stop the others', async () => {
    storedHits = [doc('conn-ok', {}), doc('conn-bad', { callbackUrl: 'http://127.0.0.1:1/x' })];
    await plugin.publish!('user.alice', {}, context());
    expect(delivered.map((d) => d.path)).toEqual(['/cb/conn-ok']);
  });

  it('does not take the publish down when ElasticSearch is unreachable', async () => {
    const ctx = context({ url: 'http://127.0.0.1:1' });
    await expect(plugin.publish!('user.alice', {}, ctx)).resolves.toBeUndefined();
    expect(logged.join(' ')).toContain('subscriber lookup failed');
  });

  it('caps how many subscribers one publish fans out to', async () => {
    await plugin.publish!('user.alice', {}, context({ maxSubscribers: '5' }));
    expect((find('_search')!.body as { size: number }).size).toBe(5);
  });
});

describe('elasticsearch plugin — lifecycle', () => {
  /** The plugin creates its index once per process, so reload it per test. */
  async function freshPlugin(): Promise<typeof plugin> {
    vi.resetModules();
    return (await import('../src/pubsub/plugins/elasticsearch.js')).default;
  }

  it('creates the index with keyword mappings, not analysed text', async () => {
    const fresh = await freshPlugin();
    await fresh.start!(context());
    const create = esCalls.find((c) => c.method === 'PUT' && !c.path.includes('_doc'));
    const mappings = (create?.body as { mappings: { properties: Record<string, { type: string }> } }).mappings;
    expect(mappings.properties.topic.type).toBe('keyword');
    expect(mappings.properties.exact.type).toBe('keyword');
  });

  it('sweeps expired subscriptions at startup', async () => {
    await plugin.start!(context());
    const sweeps = esCalls.filter((c) => c.path.includes('_delete_by_query'));
    expect(JSON.stringify(sweeps.map((s) => s.body))).toContain('expiresAt');
  });

  it('removes this instance’s subscriptions on shutdown', async () => {
    await plugin.stop!(context());
    expect(find('_delete_by_query')?.body)
      .toMatchObject({ query: { term: { instanceId: 'instance-A' } } });
  });
});

describe('local subscribers are never delivered to twice', () => {
  /**
   * The directed counterpart of the broadcast `_source` check, and the invariant
   * that justifies tying `publish` to a transport at all: local fan-out has
   * already reached the subscribers on THIS instance by the time `publish()`
   * runs, so the transport must deliver only to the others.
   *
   * Getting this wrong is invisible in a single-pod dev environment and
   * duplicates every message in production.
   */
  it('POSTs only to subscribers on other instances', async () => {
    delivered.length = 0;
    // Same topic, three subscribers: two on this instance, one elsewhere.
    storedHits = [
      doc('conn-local-1', { instanceId: 'instance-A' }),
      doc('conn-remote', { instanceId: 'instance-B' }),
      doc('conn-local-2', { instanceId: 'instance-A' }),
    ];
    // `context()` is instance-A, so the two local ones are ours.
    await plugin.publish!('user.alice', { body: 'hello' }, context());
    expect(delivered.map((d) => d.path)).toEqual(['/cb/conn-remote']);
  });

  it('does nothing at all when every subscriber is local', async () => {
    delivered.length = 0;
    storedHits = [doc('conn-local', { instanceId: 'instance-A' })];
    await plugin.publish!('user.alice', { body: 'hello' }, context());
    expect(delivered).toHaveLength(0);
  });
});
