/**
 * The cluster (docs/CLUSTER.md): the rules held to `fixtures/cluster.json`
 * (the Rust twin reads the same file), and a server announcing itself over its
 * transport, serving and forwarding pod-addressed callbacks, and refusing
 * gatecast's own topics to clients.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { readFileSync } from 'node:fs';
import { createServer as createHttpServer, type IncomingMessage, type Server as HttpServer } from 'node:http';
import { createServer as createNetServer } from 'node:net';

import {
  CLUSTER_TOPIC, ClusterRegistry, clusterEnabled, clusterNeeded, decodeCluster, helloMessage, instanceTag,
  isReservedTopic, parseRoutedPath, routeDecision, routedUrl, transportNeedsCluster,
} from '../src/cluster-route.js';
import { getCluster } from '../src/cluster.js';
import { buildCallbackUrl, buildMessageUrl } from '../src/connections.js';
import { publishToSubscribers } from '../src/publish.js';
import { startServer, type StartServerResult } from '../src/server.js';
import type { PubSubPlugin, SubscriberRef } from '../src/pubsub/types.js';

const fixture = JSON.parse(readFileSync(new URL('./fixtures/cluster.json', import.meta.url), 'utf8')) as {
  tags: { id: string; tag: string }[];
  reserved: { topic: string; reserved: boolean }[];
  routedPaths: { url: string; prefix: string; parsed: unknown }[];
  routes: { url: string; prefix: string; ownTag: string; hopped: boolean; hosted: string[]; registered: Record<string, string>; decision: unknown }[];
  routedUrls: { base: string; prefix: string; tag: string; rest: string; url: string }[];
  decode: { value: unknown; valid: boolean }[];
  hello: { from: string; base: string | null; message: unknown }[];
  registry: { ownTag: string; ownBase: string | null; steps: Record<string, unknown>[] }[];
  transports: { setting: 'auto' | 'on' | 'off'; transport: string | null; enabled: boolean }[];
};

describe('the cluster rules (fixtures/cluster.json)', () => {
  it('instance tags', () => {
    for (const c of fixture.tags) expect(instanceTag(c.id), c.id).toBe(c.tag);
  });

  it('reserved topics', () => {
    for (const c of fixture.reserved) expect(isReservedTopic(c.topic), c.topic).toBe(c.reserved);
  });

  it('routed paths', () => {
    for (const c of fixture.routedPaths) expect(parseRoutedPath(c.url, c.prefix) ?? null, c.url).toEqual(c.parsed);
  });

  it('⚠ where a routed URL goes: only to registered instances, only for endpoints the surface serves', () => {
    for (const c of fixture.routes) {
      expect(routeDecision({ ...c, baseOf: (tag) => c.registered[tag] }), `${c.url} hopped=${c.hopped}`).toEqual(c.decision);
    }
  });

  it('⚠ the peer transport turns the cluster on under auto; true and false always win', () => {
    const setting = { auto: 'auto', on: true, off: false } as const;
    expect(fixture.transports.length).toBeGreaterThan(0);
    for (const c of fixture.transports) {
      const transports = c.transport === null ? [] : [c.transport];
      expect(clusterEnabled(setting[c.setting], [], transports), JSON.stringify(c)).toBe(c.enabled);
      if (c.setting === 'auto') expect(transportNeedsCluster(transports), JSON.stringify(c)).toBe(c.enabled);
    }
    expect(clusterEnabled(undefined, [], ['peer'])).toBe(true);
  });

  it('routed URLs', () => {
    for (const c of fixture.routedUrls) expect(routedUrl(c.base, c.prefix, c.tag, c.rest)).toBe(c.url);
  });

  it('⚠ connection URLs: pod-addressed with an instance tag, plain without; a configured base is kept', () => {
    const headers = { host: 'app.example', 'x-forwarded-proto': 'https' };
    expect(buildMessageUrl(headers, 'c1', { controlPrefix: '/_' })).toBe('https://app.example/_/message/c1');
    expect(buildMessageUrl(headers, 'c1', { controlPrefix: '/_', instanceTag: 'pod7' })).toBe('https://app.example/_/i/pod7/message/c1');
    expect(buildMessageUrl(headers, 'c1', { controlPrefix: '/_', baseUrl: 'http://ctl:4000', instanceTag: 'pod7' })).toBe('http://ctl:4000/_/i/pod7/message/c1');
    expect(buildCallbackUrl(headers, 'c1', { controlPrefix: '/_', instanceTag: 'pod7' })).toMatch(/^https:\/\/app\.example\/_\/i\/pod7\/callback\/c1\//);
  });

  it('cluster messages', () => {
    for (const c of fixture.decode) expect(decodeCluster(c.value) !== undefined, JSON.stringify(c.value)).toBe(c.valid);
    for (const c of fixture.hello) expect(helloMessage(c.from, c.base ?? undefined)).toEqual(c.message);
  });

  it('the registry', () => {
    for (const scenario of fixture.registry) {
      const registry = new ClusterRegistry(scenario.ownTag, scenario.ownBase ?? undefined);
      for (const step of scenario.steps) {
        if (step.heard) {
          const [tag, base, at] = step.heard as [string, string | null, number];
          registry.heard(tag, base ?? undefined, at);
        } else if (step.expire !== undefined) {
          registry.expire(step.expire as number);
        } else if (step.baseOf) {
          const [tag, at] = step.baseOf as [string, number];
          expect(registry.baseOf(tag, at) ?? null, `baseOf ${tag} at ${at}`).toEqual(step.expect);
        } else {
          expect(registry.others(step.others as number), `others at ${String(step.others)}`).toEqual(step.expect);
        }
      }
    }
  });
});

describe('the cluster option', () => {
  it('⚠ runs only when something needs it: \'auto\' (the default) is off while no route feature needs it', () => {
    const routes = [{ messaging: true, pubsub: 'redis' }];
    expect(clusterNeeded(routes)).toBe(false);
    expect(clusterEnabled(undefined, routes)).toBe(false);
    expect(clusterEnabled('auto', routes)).toBe(false);
    expect(clusterEnabled(true, [])).toBe(true);
    expect(clusterEnabled(false, routes)).toBe(false);
    expect(() => clusterEnabled('yes' as never, routes)).toThrow(/cluster must be/);
  });

  it('⚠ is on by default for a route fetching large frames by reference (messaging.byReference)', () => {
    const routes = [{ messaging: { byReference: { minBytes: 1024 } } }];
    expect(clusterNeeded(routes)).toBe(true);
    expect(clusterEnabled(undefined, routes)).toBe(true);
    expect(clusterEnabled(false, routes)).toBe(false);
    expect(clusterNeeded([{ messaging: {} }])).toBe(false);
  });
});

// ── A server ─────────────────────────────────────────────────────────────

async function freePort(): Promise<number> {
  const s = createNetServer();
  await new Promise<void>((resolve) => s.listen(0, '127.0.0.1', () => resolve()));
  const port = (s.address() as { port: number }).port;
  await new Promise((r) => s.close(r));
  return port;
}

async function until(check: () => boolean, what = 'condition'): Promise<void> {
  for (let i = 0; i < 300 && !check(); i++) await new Promise((r) => setTimeout(r, 10));
  if (!check()) throw new Error(`timed out waiting for ${what}`);
}

type Frame = Record<string, unknown>;
async function socket(url: string): Promise<{ id: string; callbackUrl: string; messageUrl: string; send(f: Frame): void; frames: Frame[]; close(): void }> {
  const ws = new WebSocket(url, 'gatecast.json.v1');
  const frames: Frame[] = [];
  ws.onmessage = (e) => frames.push(JSON.parse(String(e.data)) as Frame);
  await new Promise<void>((resolve, reject) => { ws.onopen = () => resolve(); ws.onerror = () => reject(new Error(url)); });
  await until(() => frames.length > 0, 'greeting');
  const hello = frames.shift()!;
  return { id: hello.connectionId as string, callbackUrl: hello.callbackUrl as string, messageUrl: hello.messageUrl as string, send: (f) => ws.send(JSON.stringify(f)), frames, close: () => ws.close() };
}

describe('a server in a cluster (broadcast transport)', () => {
  const published: [string, Record<string, unknown>][] = [];
  const broadcast: PubSubPlugin = {
    name: 'broadcast-test',
    canActivate: () => true,
    publish: (topic, message) => { published.push([topic, message]); },
  };
  let server: StartServerResult;
  let port: number;
  let peer: HttpServer;
  let peerPort: number;
  const peerSeen: { url: string; hop: string | undefined; body: string }[] = [];

  beforeAll(async () => {
    port = await freePort();
    server = await startServer({
      port,
      logPrefix: 'cluster-test',
      handlersDir: false,
      hooks: { messaging: true },
      builtinPlugins: false,
      backends: { default: 'http://127.0.0.1:9' },
      pubsubPlugins: [broadcast],
      pubsub: 'broadcast-test',
      callbackBaseUrl: `http://127.0.0.1:${port}`,
      cluster: true,
    });
    peer = createHttpServer((req: IncomingMessage, res) => {
      let body = '';
      req.on('data', (c: Buffer) => { body += c.toString(); });
      req.on('end', () => {
        peerSeen.push({ url: req.url ?? '', hop: req.headers['gatecast-hop'] as string | undefined, body });
        res.writeHead(202, { 'content-type': 'application/json', 'x-peer': 'yes' });
        res.end('{"ok":true,"from":"peer"}');
      });
    });
    await new Promise<void>((resolve) => peer.listen(0, '127.0.0.1', () => resolve()));
    peerPort = (peer.address() as { port: number }).port;
  });
  afterAll(async () => {
    await server?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    peer?.close();
  });

  it('announces itself on the cluster topic, with where it is reached', async () => {
    await until(() => published.some(([topic]) => topic === CLUSTER_TOPIC), 'hello');
    const [, hello] = published.find(([topic]) => topic === CLUSTER_TOPIC)!;
    expect(hello).toEqual({ op: 'hello', from: getCluster()!.tag, base: `http://127.0.0.1:${port}` });
  });

  it('⚠ hands out pod-addressed callback URLs, and serves its own', async () => {
    const client = await socket(`ws://127.0.0.1:${port}/`);
    const tag = getCluster()!.tag;
    expect(client.callbackUrl).toBe(`http://127.0.0.1:${port}/_/i/${tag}/callback/${client.id}/${client.callbackUrl.split('/').pop()}`);
    const answer = await fetch(client.callbackUrl, { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{"hi":1}' });
    expect(answer.status).toBe(202);
    await until(() => client.frames.length > 0, 'callback delivered');
    expect(client.frames[0]).toEqual({ hi: 1 });
    // The old form still works.
    const plain = client.callbackUrl.replace(`/i/${tag}`, '');
    expect((await fetch(plain, { method: 'POST', body: '{"hi":2}', headers: { 'content-type': 'application/json' } })).status).toBe(202);
    client.close();
  });

  it('⚠ hands out a pod-addressed message URL, and serves it (the plain form too)', async () => {
    const client = await socket(`ws://127.0.0.1:${port}/`);
    const tag = getCluster()!.tag;
    expect(client.messageUrl).toBe(`http://127.0.0.1:${port}/_/i/${tag}/message/${client.id}`);
    const post = (url: string, ref: string) => fetch(url, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ topic: 'room', action: 'subscribe', _ref: ref }) });
    const routed = await post(client.messageUrl, 'r1');
    expect([routed.status, await routed.json()]).toEqual([200, { topic: 'room', action: 'subscribed', _ref: 'r1' }]);
    const plain = await post(client.messageUrl.replace(`/i/${tag}`, ''), 'r2');
    expect(plain.status).toBe(200);
    client.close();
  });

  it('⚠ forwards another instance\'s URL to it, as one hop, and streams the answer back', async () => {
    publishToSubscribers(CLUSTER_TOPIC, { op: 'hello', from: 'peer1', base: `http://127.0.0.1:${peerPort}` });
    const answer = await fetch(`http://127.0.0.1:${port}/_/i/peer1/callback/c1/sig?x=1`, { method: 'POST', body: 'payload' });
    expect(answer.status).toBe(202);
    expect(answer.headers.get('x-peer')).toBe('yes');
    expect(await answer.json()).toEqual({ ok: true, from: 'peer' });
    expect(peerSeen).toEqual([{ url: '/_/i/peer1/callback/c1/sig?x=1', hop: '1', body: 'payload' }]);
  });

  it('refuses an instance it does not know (404), a second hop (508), and a dead one (502)', async () => {
    expect((await fetch(`http://127.0.0.1:${port}/_/i/stranger/callback/c1/sig`, { method: 'POST', body: '{}' })).status).toBe(404);
    expect((await fetch(`http://127.0.0.1:${port}/_/i/peer1/callback/c1/sig`, { method: 'POST', body: '{}', headers: { 'gatecast-hop': '1' } })).status).toBe(508);
    publishToSubscribers(CLUSTER_TOPIC, { op: 'hello', from: 'gone', base: `http://127.0.0.1:${await freePort()}` });
    expect((await fetch(`http://127.0.0.1:${port}/_/i/gone/callback/c1/sig`, { method: 'POST', body: '{}' })).status).toBe(502);
  });

  it('never delivers a cluster message to a subscriber, and ignores its own', () => {
    expect(publishToSubscribers(CLUSTER_TOPIC, { op: 'hello', from: getCluster()!.tag, base: 'http://elsewhere:1' })).toBe(0);
    expect(getCluster()!.registry.baseOf(getCluster()!.tag, Date.now())).toBe(`http://127.0.0.1:${port}`);
    expect(publishToSubscribers(CLUSTER_TOPIC, { op: 'nonsense' })).toBe(0);
  });

  it('⚠ refuses gatecast\'s own topics to clients and to the publish endpoint', async () => {
    const client = await socket(`ws://127.0.0.1:${port}/`);
    client.send({ topic: CLUSTER_TOPIC, action: 'subscribe', _ref: 's' });
    client.send({ topic: '$gatecast.anything', data: { op: 'hello', from: 'evil' }, _ref: 'p' });
    await until(() => client.frames.length >= 2, 'refusals');
    for (const frame of client.frames) expect(frame.action).toBe('error');
    const publish = await fetch(`http://127.0.0.1:${port}/_/publish/${encodeURIComponent(CLUSTER_TOPIC)}`, {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ op: 'hello', from: 'evil', base: 'http://evil:1' }),
    });
    expect(publish.status).toBe(403);
    expect(getCluster()!.registry.baseOf('evil', Date.now())).toBeUndefined();
    client.close();
  });
});

describe('a server in a cluster (directed transport)', () => {
  const subscribed: [string, SubscriberRef][] = [];
  const directed: PubSubPlugin = {
    name: 'directed-cluster-test',
    canActivate: () => true,
    publish: () => {},
    onSubscribe: (topic, subscriber) => { subscribed.push([topic, subscriber]); },
  };
  let server: StartServerResult;
  let port: number;

  beforeAll(async () => {
    port = await freePort();
    server = await startServer({
      port,
      logPrefix: 'cluster-directed-test',
      handlersDir: false,
      hooks: { messaging: true },
      builtinPlugins: false,
      backends: { default: 'http://127.0.0.1:9' },
      pubsubPlugins: [directed],
      pubsub: 'directed-cluster-test',
      callbackBaseUrl: `http://127.0.0.1:${port}`,
      cluster: true,
    });
  });
  afterAll(async () => { await server?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }); });

  it('⚠ subscribes itself to the cluster topic, and takes cluster messages on that callback', async () => {
    await until(() => subscribed.some(([topic]) => topic === CLUSTER_TOPIC), 'cluster subscription');
    const [, ref] = subscribed.find(([topic]) => topic === CLUSTER_TOPIC)!;
    expect(ref.connectionId).toBe(getCluster()!.connectionId);
    expect(ref.callbackUrl).toMatch(new RegExp(`^http://127\\.0\\.0\\.1:${port}/_/callback/cluster:`));

    // As a directed transport delivers: the message with its topic, to the callback.
    const answer = await fetch(ref.callbackUrl, {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ op: 'hello', from: 'peerd', base: 'http://10.0.0.7:4000', topic: CLUSTER_TOPIC }),
    });
    expect(answer.status).toBe(202);
    expect(getCluster()!.registry.baseOf('peerd', Date.now())).toBe('http://10.0.0.7:4000');

    // Signed like any callback.
    const forged = ref.callbackUrl.replace(/\/[^/]+$/, '/forged');
    expect((await fetch(forged, { method: 'POST', body: '{}' })).status).toBe(403);
  });
});

describe('a server with the cluster off (the default)', () => {
  const published: string[] = [];
  const broadcast: PubSubPlugin = {
    name: 'broadcast-off-test',
    canActivate: () => true,
    publish: (topic) => { published.push(topic); },
  };
  let server: StartServerResult;
  let port: number;

  beforeAll(async () => {
    port = await freePort();
    server = await startServer({
      port,
      logPrefix: 'cluster-off-test',
      handlersDir: false,
      hooks: { messaging: true },
      builtinPlugins: false,
      backends: { default: 'http://127.0.0.1:9' },
      pubsubPlugins: [broadcast],
      pubsub: 'broadcast-off-test',
      callbackBaseUrl: `http://127.0.0.1:${port}`,
      instanceId: 'off-test-1',
    });
  });
  afterAll(async () => { await server?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }); });

  it('⚠ sends nothing on the cluster topic, and hands out plain callback URLs', async () => {
    const client = await socket(`ws://127.0.0.1:${port}/`);
    expect(client.callbackUrl).toMatch(new RegExp(`^http://127\\.0\\.0\\.1:${port}/_/callback/`));
    expect(client.messageUrl).toBe(`http://127.0.0.1:${port}/_/message/${client.id}`);
    await new Promise((r) => setTimeout(r, 50));
    expect(published).not.toContain(CLUSTER_TOPIC);
    client.close();
  });

  it('serves a pod-addressed URL naming itself, and knows no other instance (404)', async () => {
    const client = await socket(`ws://127.0.0.1:${port}/`);
    const routed = client.callbackUrl.replace('/_/callback/', '/_/i/offtest1/callback/');
    const answer = await fetch(routed, { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{"hi":1}' });
    expect(answer.status).toBe(202);
    await until(() => client.frames.length > 0, 'callback delivered');
    expect(client.frames[0]).toEqual({ hi: 1 });
    const elsewhere = client.callbackUrl.replace('/_/callback/', '/_/i/other1/callback/');
    expect((await fetch(elsewhere, { method: 'POST', body: '{}' })).status).toBe(404);
    client.close();
  });
});
