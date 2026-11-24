import { describe, it, expect, beforeAll, afterAll, afterEach, vi } from 'vitest';
import { lazyBody } from '../src/hooks.js';
import {
  createServer,
  request as httpReq,
  IncomingMessage,
  ServerResponse,
  Server,
} from 'node:http';
import { parseBackendUrls, collectBody } from '../src/proxy.js';
import { defaultHooks, ProxyHooks, Context, ProxyResponseContext, ConnectionInfo } from '../src/hooks.js';
import type { ProxyConfig } from '../src/config.js';
import { parseProxyPath, parsePublishPath, getConnection, verifySignature, formatResponseForPush } from '../src/connections.js';
import { findSubscribers } from '../src/topics.js';
import { isSSERequest, establishSSE } from '../src/sse.js';
import { handleClientMessage } from '../src/message-handler.js';

function getBody(res: IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    res.on('data', (chunk: Buffer) => chunks.push(chunk));
    res.on('end', () => resolve(Buffer.concat(chunks).toString('utf-8')));
    res.on('error', reject);
  });
}

function listenOn(server: Server): Promise<number> {
  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => {
      const addr = server.address();
      if (!addr || typeof addr === 'string') throw new Error('Failed to get server address');
      resolve(addr.port);
    });
  });
}

/**
 * Create an SSE event collector that buffers events without destroying the stream.
 * Call `destroy()` when done to clean up.
 */
function createSSECollector(res: IncomingMessage) {
  const events: string[] = [];
  let buffer = '';
  const waiters: Array<{ count: number; resolve: (evts: string[]) => void }> = [];

  res.on('data', (chunk: Buffer) => {
    buffer += chunk.toString();
    const parts = buffer.split('\n\n');
    buffer = parts.pop()!;
    for (const part of parts) {
      const dataLine = part.split('\n').find((l) => l.startsWith('data: '));
      if (dataLine) {
        events.push(dataLine.slice(6));
        for (let i = waiters.length - 1; i >= 0; i--) {
          if (events.length >= waiters[i].count) {
            waiters[i].resolve(events.slice(0, waiters[i].count));
            waiters.splice(i, 1);
          }
        }
      }
    }
  });

  return {
    /** Wait until at least `count` events have been received. */
    waitFor(count: number, timeoutMs = 2000): Promise<string[]> {
      if (events.length >= count) return Promise.resolve(events.slice(0, count));
      return new Promise((resolve) => {
        const timer = setTimeout(() => {
          const idx = waiters.findIndex((w) => w.resolve === resolve);
          if (idx >= 0) waiters.splice(idx, 1);
          resolve(events.slice(0, count));
        }, timeoutMs);
        waiters.push({
          count,
          resolve: (evts) => {
            clearTimeout(timer);
            resolve(evts);
          },
        });
      });
    },
    /** Destroy the underlying response stream. */
    destroy() {
      res.destroy();
    },
  };
}

/** Open an SSE connection and return the collector + raw response. */
function openSSE(port: number, path: string): Promise<{
  collector: ReturnType<typeof createSSECollector>;
  res: IncomingMessage;
}> {
  return new Promise((resolve) => {
    httpReq(
      {
        hostname: '127.0.0.1',
        port,
        path,
        headers: { accept: 'text/event-stream' },
      },
      (res) => {
        resolve({ collector: createSSECollector(res), res });
      },
    ).end();
  });
}

describe('SSE', () => {
  let backend: Server;
  let proxy: Server;
  let proxyPort: number;
  let config: ProxyConfig;
  let backends: Map<string, URL>;

  let lastConnectionInfo: ConnectionInfo | null = null;

  const hooks: ProxyHooks = {
    ...defaultHooks,
    onConnected(info) {
      lastConnectionInfo = info;
    },
  };

  beforeAll(async () => {
    // Echo backend
    backend = createServer(async (req: IncomingMessage, res: ServerResponse) => {
      const body = await getBody(req);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ method: req.method, url: req.url, body: body || undefined }));
    });
    const backendPort = await listenOn(backend);

    config = {
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      stripPrefix: '',
    };
    backends = parseBackendUrls(config);

    proxy = createServer(async (req: IncomingMessage, res: ServerResponse) => {
      try {
        const url = req.url ?? '/';
        const proxyPath = parseProxyPath(url);

        if (proxyPath) {
          if (proxyPath.type === 'callback' && req.method === 'POST') {
            if (!verifySignature(proxyPath.connectionId, proxyPath.signature)) {
              res.writeHead(403, { 'Content-Type': 'application/json' });
              res.end(JSON.stringify({ error: 'Invalid signature' }));
              return;
            }
            const entry = getConnection(proxyPath.connectionId);
            if (!entry) {
              res.writeHead(404, { 'Content-Type': 'application/json' });
              res.end(JSON.stringify({ error: 'Connection not found' }));
              return;
            }
            const body = await collectBody(req);
            const resCtx = { statusCode: 200, headers: { ...req.headers }, body: async () => body };
            const resResult = await entry.route.onResponse(resCtx, entry.requestContext);
            const finalBody = resResult?.body ?? body;
            const finalCt = (resResult?.headers ?? resCtx.headers)['content-type'] as string | undefined;
            entry.push(formatResponseForPush(finalCt, finalBody));
            res.writeHead(202, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ ok: true }));
            return;
          }
          if (proxyPath.type === 'message' && req.method === 'POST') {
            const entry = getConnection(proxyPath.connectionId);
            if (!entry) {
              res.writeHead(404, { 'Content-Type': 'application/json' });
              res.end(JSON.stringify({ error: 'Connection not found' }));
              return;
            }
            const msgBody = await collectBody(req);
            await handleClientMessage(entry, msgBody, { ...req.headers }, config, backends);
            res.writeHead(202, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ ok: true }));
            return;
          }
          res.writeHead(404, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: 'Not found' }));
          return;
        }

        if (isSSERequest(req)) {
          const reqCtx: Context = {
            method: req.method ?? 'GET',
            path: req.url ?? '/',
            headers: { ...req.headers },
            backend: 'default',
            ...lazyBody(async () => Buffer.alloc(0)),
          };
          establishSSE(req, res, { ...hooks, backend: 'default' }, reqCtx);
          return;
        }

        res.writeHead(404);
        res.end();
      } catch (err) {
        if (!res.headersSent) {
          res.writeHead(500);
          res.end();
        }
      }
    });
    proxyPort = await listenOn(proxy);
  });

  afterAll(() => {
    proxy.close();
    backend.close();
  });

  afterEach(() => {
    lastConnectionInfo = null;
  });

  it('establishes an SSE connection with correct headers', async () => {
    const { collector, res } = await openSSE(proxyPort, '/events');

    expect(res.statusCode).toBe(200);
    expect(res.headers['content-type']).toBe('text/event-stream');
    expect(res.headers['cache-control']).toBe('no-cache');
    expect(res.headers['connection']).toBe('keep-alive');

    const events = await collector.waitFor(1);
    expect(events.length).toBeGreaterThanOrEqual(1);
    const firstEvent = JSON.parse(events[0]);
    expect(firstEvent.connectionId).toBeDefined();
    expect(firstEvent.callbackUrl).toContain('/_proxy/callback/');

    collector.destroy();
  });

  it('calls onConnected with connectionId and callbackUrl', async () => {
    const { collector } = await openSSE(proxyPort, '/test');

    const events = await collector.waitFor(1);
    const firstEvent = JSON.parse(events[0]);

    await new Promise((r) => setTimeout(r, 50));

    expect(lastConnectionInfo).not.toBeNull();
    expect(lastConnectionInfo!.connectionId).toBe(firstEvent.connectionId);
    expect(lastConnectionInfo!.callbackUrl).toBe(firstEvent.callbackUrl);

    collector.destroy();
  });

  it('pushes backend callback data as SSE event', async () => {
    const { collector } = await openSSE(proxyPort, '/stream');

    const initEvents = await collector.waitFor(1);
    const { callbackUrl } = JSON.parse(initEvents[0]);
    const callbackPath = new URL(callbackUrl).pathname;

    // POST to callback URL
    await new Promise<void>((resolve, reject) => {
      const req = httpReq(
        {
          hostname: '127.0.0.1',
          port: proxyPort,
          path: callbackPath,
          method: 'POST',
          headers: { 'content-type': 'application/json' },
        },
        (res) => {
          expect(res.statusCode).toBe(202);
          res.resume();
          resolve();
        },
      );
      req.on('error', reject);
      req.write(JSON.stringify({ message: 'hello from backend' }));
      req.end();
    });

    // Wait for the pushed SSE event (init + callback push)
    const allEvents = await collector.waitFor(2);
    expect(allEvents.length).toBe(2);
    const parsed = JSON.parse(allEvents[1]);
    expect(parsed.message).toBe('hello from backend');

    collector.destroy();
  });

  it('forwards client messages to backend and pushes response', async () => {
    const { collector } = await openSSE(proxyPort, '/api/data');

    const initEvents = await collector.waitFor(1);
    const { connectionId } = JSON.parse(initEvents[0]);

    // POST client message
    await new Promise<void>((resolve, reject) => {
      const req = httpReq(
        {
          hostname: '127.0.0.1',
          port: proxyPort,
          path: `/_proxy/message/${connectionId}`,
          method: 'POST',
          headers: { 'content-type': 'application/json' },
        },
        (res) => {
          expect(res.statusCode).toBe(202);
          res.resume();
          resolve();
        },
      );
      req.on('error', reject);
      req.write(JSON.stringify({ query: 'test' }));
      req.end();
    });

    // Wait for the pushed SSE event (init + backend response)
    const allEvents = await collector.waitFor(2);
    expect(allEvents.length).toBe(2);
    const parsed = JSON.parse(allEvents[1]);
    expect(parsed.method).toBe('POST');
    expect(parsed.url).toBe('/api/data');

    collector.destroy();
  });

  it('rejects callback with invalid signature', async () => {
    const { collector } = await openSSE(proxyPort, '/test');

    const initEvents = await collector.waitFor(1);
    const { connectionId } = JSON.parse(initEvents[0]);

    const res = await new Promise<IncomingMessage>((resolve) => {
      const req = httpReq(
        {
          hostname: '127.0.0.1',
          port: proxyPort,
          path: `/_proxy/callback/${connectionId}/invalidsignature`,
          method: 'POST',
          headers: { 'content-type': 'application/json' },
        },
        resolve,
      );
      req.write('{}');
      req.end();
    });

    expect(res.statusCode).toBe(403);
    res.resume();
    collector.destroy();
  });

  it('returns 404 for unknown connectionId', async () => {
    const res = await new Promise<IncomingMessage>((resolve) => {
      const req = httpReq(
        {
          hostname: '127.0.0.1',
          port: proxyPort,
          path: '/_proxy/message/nonexistent-id',
          method: 'POST',
          headers: { 'content-type': 'application/json' },
        },
        resolve,
      );
      req.write('{}');
      req.end();
    });

    expect(res.statusCode).toBe(404);
    res.resume();
  });

  it('base64-encodes non-JSON backend responses', async () => {
    // Create a backend that returns text/plain
    const textBackend = createServer((_req, res) => {
      res.writeHead(200, { 'Content-Type': 'text/plain' });
      res.end('Hello, plain text!');
    });
    const textPort = await listenOn(textBackend);

    const textConfig: ProxyConfig = {
      port: 0,
      backends: { default: `http://127.0.0.1:${textPort}` },
      stripPrefix: '',
    };
    const textBackends = parseBackendUrls(textConfig);

    const textProxy = createServer(async (req, res) => {
      const url = req.url ?? '/';
      const proxyPath = parseProxyPath(url);

      if (proxyPath?.type === 'message' && req.method === 'POST') {
        const entry = getConnection(proxyPath.connectionId);
        if (!entry) {
          res.writeHead(404);
          res.end();
          return;
        }
        const msgBody = await collectBody(req);
        await handleClientMessage(entry, msgBody, { ...req.headers }, textConfig, textBackends);
        res.writeHead(202);
        res.end();
        return;
      }

      if (isSSERequest(req)) {
        const reqCtx: Context = {
          method: 'GET',
          path: req.url ?? '/',
          headers: { ...req.headers },
          backend: 'default',
          ...lazyBody(async () => Buffer.alloc(0)),
        };
        establishSSE(req, res, { ...defaultHooks, backend: 'default' }, reqCtx);
        return;
      }

      res.writeHead(404);
      res.end();
    });
    const textProxyPort = await listenOn(textProxy);

    const { collector } = await openSSE(textProxyPort, '/test');
    const initEvents = await collector.waitFor(1);
    const { connectionId } = JSON.parse(initEvents[0]);

    // Send message
    await new Promise<void>((resolve, reject) => {
      const req = httpReq(
        {
          hostname: '127.0.0.1',
          port: textProxyPort,
          path: `/_proxy/message/${connectionId}`,
          method: 'POST',
          headers: { 'content-type': 'application/json' },
        },
        (res) => {
          res.resume();
          resolve();
        },
      );
      req.on('error', reject);
      req.write('{}');
      req.end();
    });

    const allEvents = await collector.waitFor(2);
    expect(allEvents.length).toBe(2);
    const parsed = JSON.parse(allEvents[1]);
    expect(parsed.contentType).toBe('text/plain');
    expect(Buffer.from(parsed.data, 'base64').toString()).toBe('Hello, plain text!');

    collector.destroy();
    textProxy.close();
    textBackend.close();
  });

  it('calls onDisconnected after SSE connection closes', async () => {
    const onDisconnected = vi.fn();
    const disconnectProxy = createServer(async (req, res) => {
      if (isSSERequest(req)) {
        const reqCtx: Context = {
          method: 'GET',
          path: req.url ?? '/',
          headers: { ...req.headers },
          backend: 'default',
          ...lazyBody(async () => Buffer.alloc(0)),
        };
        establishSSE(req, res, { ...defaultHooks, onDisconnected, backend: 'default' }, reqCtx);
        return;
      }
      res.writeHead(404);
      res.end();
    });
    const disconnectPort = await listenOn(disconnectProxy);

    const { collector } = await openSSE(disconnectPort, '/test');
    await collector.waitFor(1);

    expect(onDisconnected).not.toHaveBeenCalled();

    collector.destroy();
    await new Promise((r) => setTimeout(r, 50));

    expect(onDisconnected).toHaveBeenCalledOnce();
    const info = onDisconnected.mock.calls[0][0];
    expect(info.connectionId).toBeDefined();
    expect(info.callbackUrl).toContain('/_proxy/callback/');

    disconnectProxy.close();
  });
});

describe('SSE pub-sub', () => {
  let pubsubProxy: Server;
  let pubsubPort: number;

  beforeAll(async () => {
    pubsubProxy = createServer(async (req: IncomingMessage, res: ServerResponse) => {
      try {
        const url = req.url ?? '/';

        // Handle subscribe endpoint
        const subscribeTopic = parsePublishPath(url);
        if (subscribeTopic !== null) {
          if (req.method !== 'POST') {
            res.writeHead(405, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ error: 'Method not allowed' }));
            return;
          }
          const body = await collectBody(req);
          let parsed: Record<string, unknown>;
          try {
            parsed = JSON.parse(body.toString());
          } catch {
            res.writeHead(400, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ error: 'Invalid JSON' }));
            return;
          }
          const message = { ...parsed, topic: subscribeTopic };
          const messageBuffer = Buffer.from(JSON.stringify(message));
          const subscribers = findSubscribers(subscribeTopic);

          for (const entry of subscribers) {
            const resCtx: ProxyResponseContext = {
              statusCode: 200,
              headers: { ...req.headers },
              body: async () => messageBuffer,
            };
            const resResult = await entry.route.onResponse(resCtx, entry.requestContext);
            const finalBody = resResult?.body ?? messageBuffer;
            const contentType = (resResult?.headers ?? resCtx.headers)['content-type'] as string | undefined;
            entry.push(formatResponseForPush(contentType, finalBody));
          }

          res.writeHead(202, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ ok: true, recipients: subscribers.length }));
          return;
        }

        if (isSSERequest(req)) {
          const reqCtx: Context = {
            method: req.method ?? 'GET',
            path: req.url ?? '/',
            headers: { ...req.headers },
            backend: 'default',
            ...lazyBody(async () => Buffer.alloc(0)),
          };
          const hooks: ProxyHooks = {
            ...defaultHooks,
            onConnected(info) {
              info.subscribe('script.*');
            },
          };
          establishSSE(req, res, { ...hooks, backend: 'default' }, reqCtx);
          return;
        }

        res.writeHead(404);
        res.end();
      } catch {
        if (!res.headersSent) {
          res.writeHead(500);
          res.end();
        }
      }
    });
    pubsubPort = await listenOn(pubsubProxy);
  });

  afterAll(() => {
    pubsubProxy.close();
  });

  it('delivers topic messages to subscribed SSE clients', async () => {
    const { collector } = await openSSE(pubsubPort, '/events');

    // Wait for init event
    const initEvents = await collector.waitFor(1);
    expect(initEvents).toHaveLength(1);

    // Allow onConnected to fire and subscribe
    await new Promise((r) => setTimeout(r, 50));

    // POST a topic message
    const postRes = await new Promise<IncomingMessage>((resolve) => {
      const req = httpReq(
        {
          hostname: '127.0.0.1',
          port: pubsubPort,
          path: '/_proxy/publish/script.12345',
          method: 'POST',
          headers: { 'content-type': 'application/json' },
        },
        resolve,
      );
      req.write(JSON.stringify({ action: 'update', data: { text: 'hello' } }));
      req.end();
    });

    expect(postRes.statusCode).toBe(202);
    const postBody = await getBody(postRes);
    const postResult = JSON.parse(postBody);
    expect(postResult.ok).toBe(true);
    expect(postResult.recipients).toBe(1);

    // Wait for the topic message event (init + topic push)
    const allEvents = await collector.waitFor(2);
    expect(allEvents).toHaveLength(2);
    const topicMsg = JSON.parse(allEvents[1]);
    expect(topicMsg.topic).toBe('script.12345');
    expect(topicMsg.action).toBe('update');
    expect(topicMsg.data).toEqual({ text: 'hello' });

    collector.destroy();
  });

  it('does not deliver messages for non-matching topics', async () => {
    const { collector } = await openSSE(pubsubPort, '/events');
    await collector.waitFor(1);
    await new Promise((r) => setTimeout(r, 50));

    // POST to a topic that doesn't match 'script.*'
    const postRes = await new Promise<IncomingMessage>((resolve) => {
      const req = httpReq(
        {
          hostname: '127.0.0.1',
          port: pubsubPort,
          path: '/_proxy/publish/user.999',
          method: 'POST',
          headers: { 'content-type': 'application/json' },
        },
        resolve,
      );
      req.write(JSON.stringify({ data: 'should not arrive' }));
      req.end();
    });

    expect(postRes.statusCode).toBe(202);
    const postBody = await getBody(postRes);
    expect(JSON.parse(postBody).recipients).toBe(0);

    // Give time for any potential (incorrect) delivery
    await new Promise((r) => setTimeout(r, 100));

    // Should still have only the init event
    const events = await collector.waitFor(1);
    expect(events).toHaveLength(1);

    collector.destroy();
  });

  it('returns 405 for non-POST to subscribe endpoint', async () => {
    const res = await new Promise<IncomingMessage>((resolve) => {
      httpReq(
        {
          hostname: '127.0.0.1',
          port: pubsubPort,
          path: '/_proxy/publish/script.123',
          method: 'GET',
        },
        resolve,
      ).end();
    });

    expect(res.statusCode).toBe(405);
    res.resume();
  });
});
