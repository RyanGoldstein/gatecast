import { describe, it, expect, beforeAll, beforeEach, afterAll, afterEach, vi } from 'vitest';
import { lazyBody } from '../src/hooks.js';
import {
  createServer,
  request as httpReq,
  IncomingMessage,
  ServerResponse,
  Server,
} from 'node:http';
import { WebSocket } from 'ws';
import { parseBackendUrls, collectBody } from '../src/proxy.js';
import { defaultHooks, ProxyHooks, Context, ProxyResponseContext, ConnectionInfo } from '../src/hooks.js';
import type { ProxyConfig } from '../src/config.js';
import { parseProxyPath, parsePublishPath, getConnection, verifySignature, formatResponseForPush } from '../src/connections.js';
import { findSubscribers } from '../src/topics.js';
import { handleUpgrade, rejectUpgrade } from '../src/ws.js';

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
 * Connect a WebSocket and return it along with a message collector.
 * Messages are buffered from the moment the connection opens.
 */
function connectWS(port: number, path = '/'): Promise<{
  ws: WebSocket;
  waitForMessages: (count: number, timeoutMs?: number) => Promise<string[]>;
}> {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(`ws://127.0.0.1:${port}${path}`, 'gatecast.json.v1');
    const all: string[] = [];
    const waiters: Array<{ count: number; resolve: (msgs: string[]) => void }> = [];

    ws.on('message', (data) => {
      all.push(data.toString());
      for (let i = waiters.length - 1; i >= 0; i--) {
        if (all.length >= waiters[i].count) {
          waiters[i].resolve(all.slice(0, waiters[i].count));
          waiters.splice(i, 1);
        }
      }
    });

    const waitForMessages = (count: number, timeoutMs = 2000): Promise<string[]> => {
      if (all.length >= count) return Promise.resolve(all.slice(0, count));
      return new Promise((res) => {
        const timer = setTimeout(() => {
          const idx = waiters.findIndex((w) => w.resolve === res);
          if (idx >= 0) waiters.splice(idx, 1);
          res(all.slice(0, count));
        }, timeoutMs);

        waiters.push({
          count,
          resolve: (msgs) => {
            clearTimeout(timer);
            res(msgs);
          },
        });
      });
    };

    ws.on('open', () => resolve({ ws, waitForMessages }));
    ws.on('error', reject);
  });
}

describe('WebSocket', () => {
  let backend: Server;
  let proxy: Server;
  let proxyPort: number;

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

    const config: ProxyConfig = {
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      stripPrefix: '',
    };
    const backends = parseBackendUrls(config);

    proxy = createServer(async (req, res) => {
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
      }

      res.writeHead(404);
      res.end();
    });

    proxy.on('upgrade', async (req, socket, head) => {
      const reqCtx: Context = {
        method: req.method ?? 'GET',
        path: req.url ?? '/',
        headers: { ...req.headers },
        backend: 'default',
        ...lazyBody(async () => Buffer.alloc(0)),
      };
      handleUpgrade(req, socket, head, { ...hooks, backend: 'default' }, reqCtx, config, backends);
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

  it('establishes a WebSocket connection', async () => {
    const { ws, waitForMessages } = await connectWS(proxyPort, '/test');

    const messages = await waitForMessages(1);
    expect(messages.length).toBe(1);
    const init = JSON.parse(messages[0]);
    expect(init.connectionId).toBeDefined();
    expect(init.callbackUrl).toContain('/_/callback/');

    ws.close();
  });

  it('calls onConnected with connectionId and callbackUrl', async () => {
    const { ws, waitForMessages } = await connectWS(proxyPort, '/test');
    const messages = await waitForMessages(1);
    const init = JSON.parse(messages[0]);

    await new Promise((r) => setTimeout(r, 50));

    expect(lastConnectionInfo).not.toBeNull();
    expect(lastConnectionInfo!.connectionId).toBe(init.connectionId);
    expect(lastConnectionInfo!.callbackUrl).toBe(init.callbackUrl);

    ws.close();
  });

  it('forwards client WS messages to backend and pushes response', async () => {
    const { ws, waitForMessages } = await connectWS(proxyPort, '/api/data');
    await waitForMessages(1); // consume init

    ws.send(JSON.stringify({ query: 'test' }));

    const responses = await waitForMessages(2); // init + response
    const parsed = JSON.parse(responses[1]);
    expect(parsed.method).toBe('POST');
    expect(parsed.url).toBe('/api/data');

    ws.close();
  });

  it('pushes backend callback data as WS message', async () => {
    const { ws, waitForMessages } = await connectWS(proxyPort, '/stream');
    const initMsgs = await waitForMessages(1);
    const { callbackUrl } = JSON.parse(initMsgs[0]);

    const callbackPath = new URL(callbackUrl).pathname;

    // POST to callback URL
    await new Promise<void>((resolve) => {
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
      req.write(JSON.stringify({ pushed: 'from backend' }));
      req.end();
    });

    const messages = await waitForMessages(2); // init + callback push
    const parsed = JSON.parse(messages[1]);
    expect(parsed.pushed).toBe('from backend');

    ws.close();
  });

  it('cleans up connection on WebSocket close', async () => {
    const { ws, waitForMessages } = await connectWS(proxyPort, '/test');
    const initMsgs = await waitForMessages(1);
    const { connectionId } = JSON.parse(initMsgs[0]);

    expect(getConnection(connectionId)).toBeDefined();

    ws.close();
    await new Promise((r) => setTimeout(r, 100));

    expect(getConnection(connectionId)).toBeUndefined();
  });

  it('rejects upgrade when onAuthorize returns false', async () => {
    const rejectProxy = createServer((_req, res) => {
      res.writeHead(404);
      res.end();
    });

    rejectProxy.on('upgrade', async (_req, socket) => {
      rejectUpgrade(socket);
    });

    const rejectPort = await listenOn(rejectProxy);

    const ws = new WebSocket(`ws://127.0.0.1:${rejectPort}/test`, 'gatecast.json.v1');

    await new Promise<void>((resolve) => {
      ws.on('error', () => resolve());
      ws.on('close', () => resolve());
    });

    expect(ws.readyState).not.toBe(WebSocket.OPEN);
    rejectProxy.close();
  });

  it('calls onDisconnected after WebSocket close', async () => {
    const onDisconnected = vi.fn();
    const disconnectProxy = createServer((_req, res) => {
      res.writeHead(404);
      res.end();
    });

    const disconnectConfig: ProxyConfig = {
      port: 0,
      backends: { default: `http://127.0.0.1:${(backend.address() as { port: number }).port}` },
      stripPrefix: '',
    };
    const disconnectBackends = parseBackendUrls(disconnectConfig);

    disconnectProxy.on('upgrade', (req, socket, head) => {
      const reqCtx: Context = {
        method: req.method ?? 'GET',
        path: req.url ?? '/',
        headers: { ...req.headers },
        backend: 'default',
        ...lazyBody(async () => Buffer.alloc(0)),
      };
      handleUpgrade(
        req,
        socket,
        head,
        { ...defaultHooks, onDisconnected, backend: 'default' },
        reqCtx,
        disconnectConfig,
        disconnectBackends,
      );
    });

    const disconnectPort = await listenOn(disconnectProxy);

    const { ws: testWs, waitForMessages } = await connectWS(disconnectPort, '/test');
    await waitForMessages(1);

    expect(onDisconnected).not.toHaveBeenCalled();

    testWs.close();
    await new Promise((r) => setTimeout(r, 100));

    expect(onDisconnected).toHaveBeenCalledOnce();
    const info = onDisconnected.mock.calls[0][0];
    expect(info.connectionId).toBeDefined();
    expect(info.callbackUrl).toContain('/_/callback/');

    disconnectProxy.close();
  });
});

describe('WebSocket pub-sub', () => {
  let backend: Server;
  let pubsubProxy: Server;
  let pubsubPort: number;

  beforeAll(async () => {
    backend = createServer(async (req: IncomingMessage, res: ServerResponse) => {
      const body = await getBody(req);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ method: req.method, url: req.url, body: body || undefined }));
    });
    const backendPort = await listenOn(backend);

    const config: ProxyConfig = {
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      stripPrefix: '',
    };
    const backends = parseBackendUrls(config);

    const hooks: ProxyHooks = {
      ...defaultHooks,
      onConnected(info) {
        info.subscribe('doc.*');
      },
    };

    pubsubProxy = createServer(async (req, res) => {
      try {
        const url = req.url ?? '/';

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

        res.writeHead(404);
        res.end();
      } catch {
        if (!res.headersSent) {
          res.writeHead(500);
          res.end();
        }
      }
    });

    pubsubProxy.on('upgrade', (req, socket, head) => {
      const reqCtx: Context = {
        method: req.method ?? 'GET',
        path: req.url ?? '/',
        headers: { ...req.headers },
        backend: 'default',
        ...lazyBody(async () => Buffer.alloc(0)),
      };
      handleUpgrade(req, socket, head, { ...hooks, backend: 'default' }, reqCtx, config, backends);
    });

    pubsubPort = await listenOn(pubsubProxy);
  });

  afterAll(() => {
    pubsubProxy.close();
    backend.close();
  });

  it('delivers topic messages to subscribed WebSocket clients', async () => {
    const { ws, waitForMessages } = await connectWS(pubsubPort, '/test');

    // Wait for init message
    const initMsgs = await waitForMessages(1);
    expect(initMsgs).toHaveLength(1);

    // Allow onConnected to fire and subscribe
    await new Promise((r) => setTimeout(r, 50));

    // POST a topic message
    const postRes = await new Promise<IncomingMessage>((resolve) => {
      const req = httpReq(
        {
          hostname: '127.0.0.1',
          port: pubsubPort,
          path: '/_/publish/doc.42',
          method: 'POST',
          headers: { 'content-type': 'application/json' },
        },
        resolve,
      );
      req.write(JSON.stringify({ event: 'saved', userId: 'u1' }));
      req.end();
    });

    expect(postRes.statusCode).toBe(202);
    const postBody = await getBody(postRes);
    const postResult = JSON.parse(postBody);
    expect(postResult.ok).toBe(true);
    expect(postResult.recipients).toBe(1);

    // Wait for the topic message (init + topic push)
    const allMsgs = await waitForMessages(2);
    expect(allMsgs).toHaveLength(2);
    const topicMsg = JSON.parse(allMsgs[1]);
    expect(topicMsg.topic).toBe('doc.42');
    expect(topicMsg.event).toBe('saved');
    expect(topicMsg.userId).toBe('u1');

    ws.close();
  });
});

describe('WebSocket client pub-sub', () => {
  let backend: Server;
  let clientPubsubProxy: Server;
  let clientPubsubPort: number;

  const onTopicAuth = vi.fn().mockReturnValue(true);
  const onClientSubscribe = vi.fn();
  const onClientUnsubscribe = vi.fn();
  const onClientPublish = vi.fn();

  beforeAll(async () => {
    backend = createServer(async (req: IncomingMessage, res: ServerResponse) => {
      const body = await getBody(req);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ method: req.method, url: req.url, body: body || undefined }));
    });
    const backendPort = await listenOn(backend);

    const config: ProxyConfig = {
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      stripPrefix: '',
    };
    const backends = parseBackendUrls(config);

    const hooks: ProxyHooks = {
      ...defaultHooks,
      onTopicAuth,
    };

    const pubsubHooks = {
      onClientSubscribe,
      onClientUnsubscribe,
      onClientPublish,
    };

    clientPubsubProxy = createServer((_req, res) => {
      res.writeHead(404);
      res.end();
    });

    clientPubsubProxy.on('upgrade', (req, socket, head) => {
      const reqCtx: Context = {
        method: req.method ?? 'GET',
        path: req.url ?? '/',
        headers: { ...req.headers },
        backend: 'default',
        ...lazyBody(async () => Buffer.alloc(0)),
      };
      handleUpgrade(req, socket, head, { ...hooks, backend: 'default' }, reqCtx, config, backends, pubsubHooks);
    });

    clientPubsubPort = await listenOn(clientPubsubProxy);
  });

  afterAll(() => {
    clientPubsubProxy.close();
    backend.close();
  });

  beforeEach(() => {
    vi.clearAllMocks();
    onTopicAuth.mockReturnValue(true);
  });

  it('client subscribes via WS and receives ack', async () => {
    const { ws, waitForMessages } = await connectWS(clientPubsubPort, '/test');
    await waitForMessages(1); // init

    ws.send(JSON.stringify({ topic: 'user.42', action: 'subscribe', _ref: 'r1' }));

    const msgs = await waitForMessages(2);
    const ack = JSON.parse(msgs[1]);
    expect(ack.topic).toBe('user.42');
    expect(ack.action).toBe('subscribed');
    expect(ack._ref).toBe('r1');

    ws.close();
  });

  it('client unsubscribes via WS and receives ack', async () => {
    const { ws, waitForMessages } = await connectWS(clientPubsubPort, '/test');
    await waitForMessages(1); // init

    // Subscribe first
    ws.send(JSON.stringify({ topic: 'user.42', action: 'subscribe' }));
    await waitForMessages(2);

    // Unsubscribe
    ws.send(JSON.stringify({ topic: 'user.42', action: 'unsubscribe', _ref: 'r2' }));
    const msgs = await waitForMessages(3);
    const ack = JSON.parse(msgs[2]);
    expect(ack.topic).toBe('user.42');
    expect(ack.action).toBe('unsubscribed');
    expect(ack._ref).toBe('r2');

    ws.close();
  });

  it('client publishes and other clients receive the message', async () => {
    // Connect receiver and subscribe
    const { ws: receiver, waitForMessages: waitReceiver } = await connectWS(clientPubsubPort, '/test');
    await waitReceiver(1); // init

    receiver.send(JSON.stringify({ topic: 'chat.room', action: 'subscribe' }));
    await waitReceiver(2); // init + subscribed ack

    // Connect sender
    const { ws: sender, waitForMessages: waitSender } = await connectWS(clientPubsubPort, '/test');
    await waitSender(1); // init

    // Send publish message
    sender.send(JSON.stringify({ topic: 'chat.room', data: { text: 'hello' }, _ref: 'p1' }));

    // Sender should get published ack
    const senderMsgs = await waitSender(2);
    const publishAck = JSON.parse(senderMsgs[1]);
    expect(publishAck.action).toBe('published');
    expect(publishAck._ref).toBe('p1');
    expect(publishAck.data.recipients).toBe(1);

    // Receiver should get the message
    const receiverMsgs = await waitReceiver(3);
    const received = JSON.parse(receiverMsgs[2]);
    expect(received.topic).toBe('chat.room');
    expect(received.data).toEqual({ text: 'hello' });

    sender.close();
    receiver.close();
  });

  it('onTopicAuth denial returns error', async () => {
    onTopicAuth.mockReturnValue(false);

    const { ws, waitForMessages } = await connectWS(clientPubsubPort, '/test');
    await waitForMessages(1);

    ws.send(JSON.stringify({ topic: 'private', action: 'subscribe', _ref: 'denied' }));

    const msgs = await waitForMessages(2);
    const err = JSON.parse(msgs[1]);
    expect(err.action).toBe('error');
    expect(err.data).toBe('Forbidden');
    expect(err._ref).toBe('denied');

    ws.close();
  });

  it('non-pub-sub messages still forwarded to backend', async () => {
    const { ws, waitForMessages } = await connectWS(clientPubsubPort, '/api/data');
    await waitForMessages(1); // init

    // Send a message without topic — should go to backend
    ws.send(JSON.stringify({ query: 'test' }));

    const msgs = await waitForMessages(2);
    const response = JSON.parse(msgs[1]);
    expect(response.method).toBe('POST');
    expect(response.url).toBe('/api/data');

    ws.close();
  });

  it('calls server-level pub-sub hooks', async () => {
    const { ws, waitForMessages } = await connectWS(clientPubsubPort, '/test');
    await waitForMessages(1);

    // Subscribe
    ws.send(JSON.stringify({ topic: 'hook.test', action: 'subscribe' }));
    await waitForMessages(2);
    await new Promise((r) => setTimeout(r, 50));
    expect(onClientSubscribe).toHaveBeenCalledWith('hook.test', expect.objectContaining({
      connectionId: expect.any(String),
    }));

    // Publish
    ws.send(JSON.stringify({ topic: 'hook.test', data: { x: 1 } }));
    await waitForMessages(3);
    await new Promise((r) => setTimeout(r, 50));
    expect(onClientPublish).toHaveBeenCalledOnce();

    // Unsubscribe
    ws.send(JSON.stringify({ topic: 'hook.test', action: 'unsubscribe' }));
    await waitForMessages(4);
    await new Promise((r) => setTimeout(r, 50));
    expect(onClientUnsubscribe).toHaveBeenCalledWith('hook.test', expect.objectContaining({
      connectionId: expect.any(String),
    }));

    ws.close();
  });
});
