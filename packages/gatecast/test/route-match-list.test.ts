/**
 * A `shouldHandle` list (`RouteMatch[]`): any entry admits the request; an
 * entry may combine host and path and strip its own prefix, so one route is
 * reachable on its own host and under a path on another. The router directly,
 * then a messaging route end to end through both forms.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { IncomingMessage } from 'node:http';
import type { AddressInfo } from 'node:net';
import { createRouter, ORIGINAL_URL, matchRequestDetail } from '../src/router.js';
import { describeShouldHandle } from '../src/policy-summary.js';
import type { RouteHandler, ShouldHandle } from '../src/hooks.js';
import { startServer, type StartServerResult } from '../src/server.js';
import { MessageClient } from '../src/browser/index';

const req = (host: string, url: string) => ({ url, headers: { host } }) as unknown as IncomingMessage;

const messages: ShouldHandle = [
  { host: 'messages.example.com' },
  { host: 'example.com', path: '/_/messages', stripPrefix: '/_/messages' },
];

describe('a list of ways into a route', () => {
  const routes: RouteHandler[] = [
    { name: 'messages', shouldHandle: messages },
    { name: 'site', shouldHandle: { host: 'example.com' } },
  ];
  const route = createRouter(routes);

  it('its own host, unchanged', async () => {
    const r = req('messages.example.com', '/socket?x=1');
    expect((await route(r)).name).toBe('messages');
    expect(r.url).toBe('/socket?x=1');
  });

  it('a path on another host, with the prefix taken off and the original kept', async () => {
    const r = req('example.com:443', '/_/messages/socket?x=1');
    expect((await route(r)).name).toBe('messages');
    expect(r.url).toBe('/socket?x=1');
    expect((r as unknown as Record<symbol, string>)[ORIGINAL_URL]).toBe('/_/messages/socket?x=1');
  });

  it('the prefix alone, or with only a query, becomes the root', async () => {
    const a = req('example.com', '/_/messages');
    await route(a);
    expect(a.url).toBe('/');
    const b = req('example.com', '/_/messages?x=1');
    await route(b);
    expect(b.url).toBe('/?x=1');
  });

  it('strips only at a segment boundary', async () => {
    const r = req('example.com', '/_/messagesx');
    // The path prefix still matches, but nothing is stripped from another segment.
    expect((await route(r)).name).toBe('messages');
    expect(r.url).toBe('/_/messagesx');
  });

  it('the same host without the path is another route', async () => {
    const r = req('example.com', '/docs');
    expect((await route(r)).name).toBe('site');
    expect(r.url).toBe('/docs');
  });

  it('a request is routed once: asked again after the strip, it gets the same route', async () => {
    const r = req('example.com', '/_/messages/x');
    const first = await route(r);
    expect(r.url).toBe('/x');
    expect(await route(r)).toBe(first);
    expect(r.url).toBe('/x');
  });

  it('an entry that names nothing matches nothing', async () => {
    expect(await matchRequestDetail([{}], req('example.com', '/'))).toBeNull();
  });

  it('headers in an entry must all match too', async () => {
    const list: ShouldHandle = [{ path: '/api', headers: { 'x-tenant': 'a*' } }];
    expect(await matchRequestDetail(list, { url: '/api/1', headers: { host: 'h', 'x-tenant': 'acme' } } as unknown as IncomingMessage)).toEqual({});
    expect(await matchRequestDetail(list, { url: '/api/1', headers: { host: 'h', 'x-tenant': 'zed' } } as unknown as IncomingMessage)).toBeNull();
  });

  it('the startup summary names every way in', () => {
    expect(describeShouldHandle(messages)).toBe('host=messages.example.com | host=example.com path /_/messages (strips /_/messages)');
  });
});

describe('a messaging route reached both ways, end to end', () => {
  let server: StartServerResult;
  let port: number;

  beforeAll(async () => {
    server = await startServer({
      port: 0, logPrefix: 'route-list', handlersDir: false, auth: false,
      backends: { default: 'http://127.0.0.1:9' },
      hooks: {
        name: 'rooms', auth: false, messaging: true, onTopicAuth: () => true,
        shouldHandle: [{ host: 'rooms.invalid' }, { host: '127.0.0.1', path: '/via', stripPrefix: '/via' }],
      },
    });
    port = (server.server.address() as AddressInfo).port;
  });
  afterAll(async () => { await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }); });

  const open = async () => {
    const client = new MessageClient({ baseUrl: `http://127.0.0.1:${port}/via`, reconnect: false });
    await new Promise<void>((resolve, reject) => {
      client.on('connect', () => resolve());
      client.on('error', (e: unknown) => reject(e));
      client.connect();
    });
    return client;
  };

  it('sockets opened under the prefix connect, subscribe and deliver', async () => {
    const a = await open();
    const b = await open();
    try {
      const got: unknown[] = [];
      a.on('topic', 'room.1', (m: { data: unknown }) => got.push(m.data));
      await a.subscribe('room.1');
      await b.publish('room.1', { hi: 1 });
      const end = Date.now() + 2000;
      while (got.length === 0 && Date.now() < end) await new Promise((r) => setTimeout(r, 20));
      expect(got).toEqual([{ hi: 1 }]);
    } finally {
      a.disconnect();
      b.disconnect();
    }
  });
});
