import { describe, it, expect, beforeAll, afterAll, vi } from 'vitest';
import { lazyBody } from '../src/hooks.js';
import { request as httpReq, IncomingMessage, Server } from 'node:http';
import { startServer } from '../src/server.js';
import { addSubscription } from '../src/topics.js';
import { createConnection, removeConnection } from '../src/connections.js';
import { defaultHooks } from '../src/hooks.js';
import type { ResolvedRoute } from '../src/proxy.js';
import type { Context } from '../src/hooks.js';

function getBody(res: IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    res.on('data', (chunk: Buffer) => chunks.push(chunk));
    res.on('end', () => resolve(Buffer.concat(chunks).toString('utf-8')));
    res.on('error', reject);
  });
}

function post(
  port: number,
  path: string,
  body: string,
  headers: Record<string, string> = {},
): Promise<{ statusCode: number; body: string }> {
  return new Promise((resolve, reject) => {
    const req = httpReq(
      {
        hostname: '127.0.0.1',
        port,
        path,
        method: 'POST',
        headers: { 'content-type': 'application/json', ...headers },
      },
      async (res) => {
        const text = await getBody(res);
        resolve({ statusCode: res.statusCode ?? 0, body: text });
      },
    );
    req.on('error', reject);
    req.write(body);
    req.end();
  });
}

const mockRoute: ResolvedRoute = {
  ...defaultHooks,
  backend: 'default',
};

const mockReqCtx: Context = {
  method: 'GET',
  path: '/test',
  headers: {},
  backend: 'default',
  ...lazyBody(async () => Buffer.alloc(0)),
};

describe('decodePublishMessage hook', () => {
  let server: Server;
  let port: number;

  const decodePublishMessage = vi.fn();

  beforeAll(async () => {
    const result = await startServer({
      port: 0,
      backends: { default: 'http://127.0.0.1:19999' },
      logPrefix: 'decode-test',
      handlersDir: false,
      pubsubPlugins: [{ name: 'stub', canActivate: () => true, publish: () => {} }],
      // Control endpoints now exist only where a route needs them, so a suite
      // that drives them declares the capability the way a consumer would.
      hooks: { messaging: true, pubsub: 'stub' },
      decodePublishMessage,
    });
    server = result.server;
    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('Failed to get server address');
    port = addr.port;
  });

  afterAll(() => {
    server.close();
  });

  it('calls decoder with body, headers, and URL topic', async () => {
    decodePublishMessage.mockResolvedValueOnce({
      topic: 'decoded.topic',
      message: { hello: 'world' },
    });

    const res = await post(port, '/_proxy/publish/url-topic', JSON.stringify({ data: 'test' }));

    expect(res.statusCode).toBe(202);
    expect(decodePublishMessage).toHaveBeenCalledOnce();

    const [body, headers, urlTopic] = decodePublishMessage.mock.calls[0];
    expect(body).toBeInstanceOf(Buffer);
    expect(JSON.parse(body.toString())).toEqual({ data: 'test' });
    expect(headers).toHaveProperty('content-type', 'application/json');
    expect(urlTopic).toBe('url-topic');

    decodePublishMessage.mockReset();
  });

  it('fans out using decoder result topic and message', async () => {
    const pushed: string[] = [];
    const entry = createConnection(mockRoute, mockReqCtx, (data) => pushed.push(data), 'sse');
    addSubscription(entry.connectionId, 'decoded.*');

    decodePublishMessage.mockResolvedValueOnce({
      topic: 'decoded.123',
      message: { event: 'saved' },
    });

    const res = await post(port, '/_proxy/publish/url-topic', JSON.stringify({}));

    expect(res.statusCode).toBe(202);
    const result = JSON.parse(res.body);
    expect(result.recipients).toBe(1);

    expect(pushed).toHaveLength(1);
    const pushedMsg = JSON.parse(pushed[0]);
    expect(pushedMsg.topic).toBe('decoded.123');
    expect(pushedMsg.event).toBe('saved');

    removeConnection(entry.connectionId);
    decodePublishMessage.mockReset();
  });

  it('returns 200 and skips fan-out when decoder returns null', async () => {
    const pushed: string[] = [];
    const entry = createConnection(mockRoute, mockReqCtx, (data) => pushed.push(data), 'sse');
    addSubscription(entry.connectionId, 'anything.*');

    decodePublishMessage.mockResolvedValueOnce(null);

    const res = await post(port, '/_proxy/publish/anything', JSON.stringify({}));

    expect(res.statusCode).toBe(200);
    expect(JSON.parse(res.body)).toEqual({ ok: true });
    expect(pushed).toHaveLength(0);

    removeConnection(entry.connectionId);
    decodePublishMessage.mockReset();
  });

  it('returns 400 when decoder throws an error', async () => {
    decodePublishMessage.mockRejectedValueOnce(new Error('Invalid SNS envelope'));

    const res = await post(port, '/_proxy/publish/test', JSON.stringify({}));

    expect(res.statusCode).toBe(400);
    expect(JSON.parse(res.body)).toEqual({ error: 'Invalid SNS envelope' });

    decodePublishMessage.mockReset();
  });

  it('returns 400 with generic message when decoder throws non-Error', async () => {
    decodePublishMessage.mockRejectedValueOnce('string error');

    const res = await post(port, '/_proxy/publish/test', JSON.stringify({}));

    expect(res.statusCode).toBe(400);
    expect(JSON.parse(res.body)).toEqual({ error: 'Decode failed' });

    decodePublishMessage.mockReset();
  });
});

describe('subscribe endpoint without decoder (default behavior)', () => {
  let server: Server;
  let port: number;

  beforeAll(async () => {
    const result = await startServer({
      port: 0,
      backends: { default: 'http://127.0.0.1:19999' },
      logPrefix: 'default-test',
      handlersDir: false,
      pubsubPlugins: [{ name: 'stub', canActivate: () => true, publish: () => {} }],
      // Control endpoints now exist only where a route needs them, so a suite
      // that drives them declares the capability the way a consumer would.
      hooks: { messaging: true, pubsub: 'stub' },
    });
    server = result.server;
    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('Failed to get server address');
    port = addr.port;
  });

  afterAll(() => {
    server.close();
  });

  it('parses plain JSON and uses URL topic', async () => {
    const pushed: string[] = [];
    const entry = createConnection(mockRoute, mockReqCtx, (data) => pushed.push(data), 'sse');
    addSubscription(entry.connectionId, 'doc.*');

    const res = await post(port, '/_proxy/publish/doc.42', JSON.stringify({ event: 'saved', userId: 'u1' }));

    expect(res.statusCode).toBe(202);
    const result = JSON.parse(res.body);
    expect(result.ok).toBe(true);
    expect(result.recipients).toBe(1);

    expect(pushed).toHaveLength(1);
    const msg = JSON.parse(pushed[0]);
    expect(msg.topic).toBe('doc.42');
    expect(msg.event).toBe('saved');
    expect(msg.userId).toBe('u1');

    removeConnection(entry.connectionId);
  });

  it('returns 400 for invalid JSON', async () => {
    const res = await post(port, '/_proxy/publish/doc.42', 'not-json');
    expect(res.statusCode).toBe(400);
    expect(JSON.parse(res.body)).toEqual({ error: 'Invalid JSON' });
  });

  it('returns 405 for non-POST methods', async () => {
    const res = await new Promise<{ statusCode: number; body: string }>((resolve, reject) => {
      const req = httpReq(
        {
          hostname: '127.0.0.1',
          port,
          path: '/_proxy/publish/doc.42',
          method: 'GET',
        },
        async (res) => {
          const text = await getBody(res);
          resolve({ statusCode: res.statusCode ?? 0, body: text });
        },
      );
      req.on('error', reject);
      req.end();
    });
    expect(res.statusCode).toBe(405);
  });
});

// ── 3.0.0: the two wrapping hooks receive `next` ─────────────────────
//
// Before 3.0.0 `decodePublishMessage` and `onPublish` DISPLACED the active
// transport's `decode` and `publish`. Nothing warned, so setting either on an
// `sns` deployment silently disabled signature verification, and setting
// `onPublish` silently ended cross-instance delivery. They now wrap instead.

describe('decodePublishMessage — wraps the transport decoder', () => {
  let server: Server;
  let port: number;
  const decode = vi.fn();
  const decodePublishMessage = vi.fn();

  beforeAll(async () => {
    const result = await startServer({
      port: 0,
      backends: { default: 'http://127.0.0.1:19999' },
      logPrefix: 'decode-next-test',
      handlersDir: false,
      pubsubPlugins: [{ name: 'stub', canActivate: () => true, publish: () => {} }],
      // Control endpoints now exist only where a route needs them, so a suite
      // that drives them declares the capability the way a consumer would.
      hooks: { messaging: true, pubsub: 'stub' },
      builtinPlugins: false,
      pubsub: 'stub',
      pubsubPlugins: [{ name: 'stub', decode }],
      decodePublishMessage,
    });
    server = result.server;
    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('no address');
    port = addr.port;
  });

  afterAll(() => server.close());

  it('hands the plugin decoder over as next(), and calling it runs the plugin', async () => {
    decode.mockResolvedValueOnce({ topic: 'from.plugin', message: { via: 'plugin' } });
    decodePublishMessage.mockImplementationOnce(
      async (_body: Buffer, _headers: unknown, _urlTopic: string, next: () => Promise<unknown>) =>
        next(),
    );

    const res = await post(port, '/_proxy/publish/url-topic', JSON.stringify({ a: 1 }));

    expect(res.statusCode).toBe(202);
    expect(decode).toHaveBeenCalledOnce();
    expect(decodePublishMessage).toHaveBeenCalledOnce();
    expect(decodePublishMessage.mock.calls[0][3]).toBeTypeOf('function');

    decode.mockReset();
    decodePublishMessage.mockReset();
  });

  it('can transform what next() returned', async () => {
    decode.mockResolvedValueOnce({ topic: 'from.plugin', message: { via: 'plugin' } });
    decodePublishMessage.mockImplementationOnce(
      async (
        _body: Buffer,
        _headers: unknown,
        _urlTopic: string,
        next: () => Promise<{ topic: string; message: Record<string, unknown> } | null | undefined>,
      ) => {
        const decoded = await next();
        return decoded ? { ...decoded, topic: `wrapped.${decoded.topic}` } : decoded;
      },
    );

    const res = await post(port, '/_proxy/publish/url-topic', JSON.stringify({ a: 1 }));

    expect(res.statusCode).toBe(202);
    expect(decode).toHaveBeenCalledOnce();

    decode.mockReset();
    decodePublishMessage.mockReset();
  });

  it('skips the plugin decoder entirely when next() is never called', async () => {
    decodePublishMessage.mockResolvedValueOnce({ topic: 'replaced', message: { via: 'hook' } });

    const res = await post(port, '/_proxy/publish/url-topic', JSON.stringify({ a: 1 }));

    expect(res.statusCode).toBe(202);
    expect(decode).not.toHaveBeenCalled();

    decode.mockReset();
    decodePublishMessage.mockReset();
  });
});

describe('onPublish — wraps the transport publish', () => {
  let server: Server;
  let port: number;
  const pluginPublish = vi.fn();
  const onPublish = vi.fn();

  beforeAll(async () => {
    const result = await startServer({
      port: 0,
      backends: { default: 'http://127.0.0.1:19999' },
      logPrefix: 'publish-next-test',
      handlersDir: false,
      pubsubPlugins: [{ name: 'stub', canActivate: () => true, publish: () => {} }],
      // Control endpoints now exist only where a route needs them, so a suite
      // that drives them declares the capability the way a consumer would.
      hooks: { messaging: true, pubsub: 'stub' },
      builtinPlugins: false,
      pubsub: 'stub',
      pubsubPlugins: [{ name: 'stub', publish: pluginPublish }],
      onPublish,
    });
    server = result.server;
    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('no address');
    port = addr.port;
  });

  afterAll(() => server.close());

  function publishViaConnection(): string {
    const entry = createConnection(mockRoute, mockReqCtx, () => {}, 'sse');
    addSubscription(entry.connectionId, 'doc.1');
    return entry.connectionId;
  }

  it('calls the transport when the hook calls next()', async () => {
    const id = publishViaConnection();
    onPublish.mockImplementationOnce(
      async (_topic: string, _message: unknown, next: () => Promise<void>) => next(),
    );

    await post(port, `/_proxy/message/${id}`, JSON.stringify({ topic: 'doc.1', data: { x: 1 } }));

    expect(onPublish).toHaveBeenCalledOnce();
    expect(onPublish.mock.calls[0][2]).toBeTypeOf('function');
    expect(pluginPublish).toHaveBeenCalledOnce();

    removeConnection(id);
    onPublish.mockReset();
    pluginPublish.mockReset();
  });

  it('leaves the transport unwritten when the hook does not call next()', async () => {
    const id = publishViaConnection();
    onPublish.mockImplementationOnce(async () => {});

    await post(port, `/_proxy/message/${id}`, JSON.stringify({ topic: 'doc.1', data: { x: 1 } }));

    expect(onPublish).toHaveBeenCalledOnce();
    expect(pluginPublish).not.toHaveBeenCalled();

    removeConnection(id);
    onPublish.mockReset();
    pluginPublish.mockReset();
  });
});
