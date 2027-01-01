import { describe, it, expect, vi, beforeAll, afterAll } from 'vitest';
import { lazyBody } from '../src/hooks.js';
import { next } from '../src/hooks.js';
import {
  createServer,
  request as httpReq,
  IncomingMessage,
  ServerResponse,
  Server,
} from 'node:http';
import { startServer } from '../src/server.js';
import { createConnection, getConnection, removeConnection, generateSignature } from '../src/connections.js';
import { addSubscription, clearSubscriptions } from '../src/topics.js';
import { defaultHooks } from '../src/hooks.js';
import type { Context } from '../src/hooks.js';
import type { ResolvedRoute } from '../src/proxy.js';

// ── Helpers ──────────────────────────────────────────────────────────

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

function listenOn(server: Server): Promise<number> {
  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => {
      const addr = server.address();
      if (!addr || typeof addr === 'string') throw new Error('Failed to get server address');
      resolve(addr.port);
    });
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

// ── Tests ────────────────────────────────────────────────────────────

describe('onMessage hook', () => {
  let backend: Server;
  let backendPort: number;
  let lastBackendReq: { method: string; url: string; body: string; headers: Record<string, string | string[] | undefined> } | null = null;

  beforeAll(async () => {
    backend = createServer(async (req: IncomingMessage, res: ServerResponse) => {
      const body = await getBody(req);
      lastBackendReq = {
        method: req.method ?? 'GET',
        url: req.url ?? '/',
        body,
        headers: req.headers as Record<string, string | string[] | undefined>,
      };
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ method: req.method, url: req.url, body: body || undefined }));
    });
    backendPort = await listenOn(backend);
  });

  afterAll(() => {
    backend.close();
  });

  it('remaps id to connectionId', async () => {
    const pushed: string[] = [];
    const entry = createConnection(mockRoute, mockReqCtx, (data) => pushed.push(data), 'sse');
    entry.callbackUrl = `http://localhost/_/callback/${entry.connectionId}/sig`;

    const onMessage = vi.fn().mockReturnValue({
      connectionId: entry.connectionId,
    });

    const { server } = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      logPrefix: 'on-message-test',
      handlersDir: false,
      hooks: { messaging: true, onMessage },
    });

    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('no addr');
    const port = addr.port;

    // Post using a user-friendly ID (e.g. userId), onMessage remaps to connectionId
    const res = await post(port, `/_/message/user-42`, JSON.stringify({ query: 'test' }));

    expect(res.statusCode).toBe(202);
    expect(onMessage).toHaveBeenCalledOnce();
    expect(onMessage.mock.calls[0][0].id).toBe('user-42');
    expect(pushed.length).toBeGreaterThanOrEqual(1);

    removeConnection(entry.connectionId);
    server.close();
  });

  it('returns 404 when remapped connectionId does not exist', async () => {
    const onMessage = vi.fn().mockReturnValue({
      connectionId: 'nonexistent-conn-id',
    });

    const { server } = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      logPrefix: 'on-message-404',
      handlersDir: false,
      hooks: { messaging: true, onMessage },
    });

    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('no addr');
    const port = addr.port;

    const res = await post(port, `/_/message/user-99`, JSON.stringify({ data: 'x' }));

    expect(res.statusCode).toBe(404);
    expect(JSON.parse(res.body).error).toBe('Connection not found');

    server.close();
  });

  it('modifies body via onMessage', async () => {
    const pushed: string[] = [];
    const entry = createConnection(mockRoute, mockReqCtx, (data) => pushed.push(data), 'sse');
    entry.callbackUrl = `http://localhost/_/callback/${entry.connectionId}/sig`;

    const modifiedBody = JSON.stringify({ modified: true, extra: 'data' });
    const onMessage = vi.fn().mockReturnValue({
      body: Buffer.from(modifiedBody),
    });

    const { server } = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      logPrefix: 'on-message-body',
      handlersDir: false,
      hooks: { messaging: true, onMessage },
    });

    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('no addr');
    const port = addr.port;

    lastBackendReq = null;
    const res = await post(port, `/_/message/${entry.connectionId}`, JSON.stringify({ original: true }));

    expect(res.statusCode).toBe(202);
    // Backend should have received the modified body
    expect(lastBackendReq).not.toBeNull();
    expect(JSON.parse(lastBackendReq!.body)).toEqual({ modified: true, extra: 'data' });

    removeConnection(entry.connectionId);
    server.close();
  });

  it('overrides backend path for forwarding', async () => {
    const pushed: string[] = [];
    const entry = createConnection(mockRoute, { ...mockReqCtx, path: '/original-path' }, (data) => pushed.push(data), 'sse');
    entry.callbackUrl = `http://localhost/_/callback/${entry.connectionId}/sig`;

    const onMessage = vi.fn().mockReturnValue({
      path: '/custom/api/endpoint',
      method: 'PUT',
    });

    const { server } = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      logPrefix: 'on-message-path',
      handlersDir: false,
      hooks: { messaging: true, onMessage },
    });

    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('no addr');
    const port = addr.port;

    lastBackendReq = null;
    const res = await post(port, `/_/message/${entry.connectionId}`, JSON.stringify({ data: 'test' }));

    expect(res.statusCode).toBe(202);
    expect(lastBackendReq).not.toBeNull();
    expect(lastBackendReq!.url).toBe('/custom/api/endpoint');
    expect(lastBackendReq!.method).toBe('PUT');

    removeConnection(entry.connectionId);
    server.close();
  });

  it('passes through unchanged when onMessage returns void', async () => {
    const pushed: string[] = [];
    const entry = createConnection(mockRoute, { ...mockReqCtx, path: '/passthrough' }, (data) => pushed.push(data), 'sse');
    entry.callbackUrl = `http://localhost/_/callback/${entry.connectionId}/sig`;

    const onMessage = vi.fn(); // returns undefined

    const { server } = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      logPrefix: 'on-message-void',
      handlersDir: false,
      hooks: { messaging: true, onMessage },
    });

    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('no addr');
    const port = addr.port;

    lastBackendReq = null;
    const res = await post(port, `/_/message/${entry.connectionId}`, JSON.stringify({ original: 'value' }));

    expect(res.statusCode).toBe(202);
    expect(lastBackendReq).not.toBeNull();
    // Original body passed through
    expect(JSON.parse(lastBackendReq!.body)).toEqual({ original: 'value' });
    // Original path from connection context used
    expect(lastBackendReq!.url).toBe('/passthrough');

    removeConnection(entry.connectionId);
    server.close();
  });

  it('onRequest fires before onMessage', async () => {
    const pushed: string[] = [];
    const entry = createConnection(mockRoute, mockReqCtx, (data) => pushed.push(data), 'sse');
    entry.callbackUrl = `http://localhost/_/callback/${entry.connectionId}/sig`;

    const callOrder: string[] = [];
    const onRequest = vi.fn().mockImplementation(() => {
      callOrder.push('onRequest');
      return next;
    });
    const onMessage = vi.fn().mockImplementation(() => {
      callOrder.push('onMessage');
      return undefined;
    });

    const { server } = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      logPrefix: 'on-message-order',
      handlersDir: false,
      hooks: { messaging: true, onRequest, onMessage },
    });

    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('no addr');
    const port = addr.port;

    await post(port, `/_/message/${entry.connectionId}`, JSON.stringify({ test: true }));

    expect(callOrder).toEqual(['onRequest', 'onMessage']);
    expect(onRequest).toHaveBeenCalledOnce();
    expect(onMessage).toHaveBeenCalledOnce();

    removeConnection(entry.connectionId);
    server.close();
  });

  it('pub-sub works with onMessage id remapping', async () => {
    const pushed: string[] = [];
    const entry = createConnection(mockRoute, mockReqCtx, (data) => pushed.push(data), 'sse');
    entry.callbackUrl = `http://localhost/_/callback/${entry.connectionId}/sig`;
    addSubscription(entry.connectionId, 'chat.*');

    // Remap user-42 → connectionId
    const onMessage = vi.fn().mockReturnValue({
      connectionId: entry.connectionId,
    });

    const { server } = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      logPrefix: 'on-message-pubsub',
      handlersDir: false,
      hooks: { messaging: true, onMessage },
    });

    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('no addr');
    const port = addr.port;

    // Send subscribe message using user-friendly ID
    const res = await post(port, `/_/message/user-42`, JSON.stringify({
      topic: 'chat.room1',
      action: 'subscribe',
    }));

    expect(res.statusCode).toBe(200);
    const result = JSON.parse(res.body);
    expect(result.action).toBe('subscribed');
    expect(result.topic).toBe('chat.room1');

    clearSubscriptions(entry.connectionId);
    removeConnection(entry.connectionId);
    server.close();
  });
});

describe('handleCallback pipeline', () => {
  let backend: Server;
  let backendPort: number;

  beforeAll(async () => {
    backend = createServer(async (req: IncomingMessage, res: ServerResponse) => {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true }));
    });
    backendPort = await listenOn(backend);
  });

  afterAll(() => {
    backend.close();
  });

  // A callback runs the hooks of the connection's OWN route (the one it was
  // opened on), whatever the Host — so each connection here carries them.
  it('onRequest fires for callback POSTs', async () => {
    const pushed: string[] = [];
    const callOrder: string[] = [];
    const onRequest = vi.fn().mockImplementation(() => {
      callOrder.push('onRequest');
      return next;
    });
    const onMessage = vi.fn().mockImplementation(() => {
      callOrder.push('onMessage');
      return undefined;
    });
    const entry = createConnection({ ...mockRoute, onRequest, onMessage }, mockReqCtx, (data) => pushed.push(data), 'sse');
    const sig = generateSignature(entry.connectionId);

    const { server } = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      logPrefix: 'cb-onrequest',
      handlersDir: false,
      hooks: { messaging: true, onRequest, onMessage },
    });

    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('no addr');
    const port = addr.port;

    const res = await post(port, `/_/callback/${entry.connectionId}/${sig}`, JSON.stringify({ data: 'test' }));

    expect(res.statusCode).toBe(202);
    expect(callOrder).toEqual(['onRequest', 'onMessage']);
    expect(onRequest).toHaveBeenCalledOnce();
    expect(onMessage).toHaveBeenCalledOnce();

    removeConnection(entry.connectionId);
    server.close();
  });

  it('onMessage can modify callback body before push', async () => {
    const pushed: string[] = [];
    const modifiedBody = JSON.stringify({ modified: true, source: 'callback' });
    const onMessage = vi.fn().mockReturnValue({
      body: Buffer.from(modifiedBody),
    });
    const entry = createConnection({ ...mockRoute, onMessage }, mockReqCtx, (data) => pushed.push(data), 'sse');
    const sig = generateSignature(entry.connectionId);

    const { server } = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      logPrefix: 'cb-modify-body',
      handlersDir: false,
      hooks: { messaging: true, onMessage },
    });

    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('no addr');
    const port = addr.port;

    const res = await post(port, `/_/callback/${entry.connectionId}/${sig}`, JSON.stringify({ original: true }));

    expect(res.statusCode).toBe(202);
    expect(pushed.length).toBe(1);
    expect(JSON.parse(pushed[0])).toEqual({ modified: true, source: 'callback' });

    removeConnection(entry.connectionId);
    server.close();
  });

  it('onMessage can remap connectionId for callback recipient', async () => {
    const pushed: string[] = [];
    const target = createConnection(mockRoute, mockReqCtx, (data) => pushed.push(data), 'sse');
    const onMessage = vi.fn().mockReturnValue({
      connectionId: target.connectionId,
    });
    // Create a different connection whose ID is in the URL; its route remaps.
    const source = createConnection({ ...mockRoute, onMessage }, mockReqCtx, () => {}, 'sse');
    const sig = generateSignature(source.connectionId);

    const { server } = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      logPrefix: 'cb-remap',
      handlersDir: false,
      hooks: { messaging: true, onMessage },
    });

    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('no addr');
    const port = addr.port;

    const res = await post(port, `/_/callback/${source.connectionId}/${sig}`, JSON.stringify({ hello: 'world' }));

    expect(res.statusCode).toBe(202);
    expect(pushed.length).toBe(1);
    // The message was pushed to target, not source
    expect(JSON.parse(pushed[0])).toEqual({ hello: 'world' });

    removeConnection(target.connectionId);
    removeConnection(source.connectionId);
    server.close();
  });

  it('passes through unchanged when onMessage returns void', async () => {
    const pushed: string[] = [];
    const onMessage = vi.fn(); // returns undefined
    const entry = createConnection({ ...mockRoute, onMessage }, mockReqCtx, (data) => pushed.push(data), 'sse');
    const sig = generateSignature(entry.connectionId);

    const { server } = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      logPrefix: 'cb-void',
      handlersDir: false,
      hooks: { messaging: true, onMessage },
    });

    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('no addr');
    const port = addr.port;

    const originalBody = JSON.stringify({ passthrough: true });
    const res = await post(port, `/_/callback/${entry.connectionId}/${sig}`, originalBody);

    expect(res.statusCode).toBe(202);
    expect(pushed.length).toBe(1);
    expect(JSON.parse(pushed[0])).toEqual({ passthrough: true });

    removeConnection(entry.connectionId);
    server.close();
  });

  it('rejects invalid signature with 403', async () => {
    const pushed: string[] = [];
    const onRequest = vi.fn().mockReturnValue(next);
    const entry = createConnection({ ...mockRoute, onRequest }, mockReqCtx, (data) => pushed.push(data), 'sse');

    const { server } = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      logPrefix: 'cb-sig-reject',
      handlersDir: false,
      hooks: { messaging: true, onRequest },
    });

    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('no addr');
    const port = addr.port;

    const res = await post(port, `/_/callback/${entry.connectionId}/bad-signature`, JSON.stringify({ data: 'x' }));

    expect(res.statusCode).toBe(403);
    expect(JSON.parse(res.body).error).toBe('Invalid signature');
    // onRequest should still have been called (it fires before sig check)
    expect(onRequest).toHaveBeenCalledOnce();
    expect(pushed.length).toBe(0);

    removeConnection(entry.connectionId);
    server.close();
  });
});
