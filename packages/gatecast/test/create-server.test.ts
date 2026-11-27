/**
 * `createServer`: a Node server with gatecast inside. What gatecast does not
 * own reaches the app through Node's own events; gatecast's events and methods
 * are on `server.gatecast`.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { Server as HttpsServer } from 'node:https';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { WebSocket, WebSocketServer } from 'ws';
import { createServer, type GatecastServer } from '../src/create-server.js';
import { MessageClient } from '../src/browser/index';

let server: GatecastServer;
let base: string;
const seen: string[] = [];
const optionCalls: string[] = [];

beforeAll(async () => {
  server = await createServer(
    {
      logPrefix: 'create-server',
      handlersDir: false,
      builtinPlugins: false,
      hooks: { messaging: true, replay: true },
      // An option callback the app already had: still called, alongside the events.
      onClientSubscribe: (topic) => { optionCalls.push(`subscribe ${topic}`); },
    },
    (req, res) => res.writeHead(200, { 'content-type': 'text/plain' }).end(`app ${req.method} ${req.url}`),
  );
  // The app's own WebSocket, on a path gatecast does not own.
  const appSockets = new WebSocketServer({ noServer: true });
  server.on('upgrade', (req, socket, head) => {
    if (req.url !== '/app-ws') return;
    appSockets.handleUpgrade(req, socket, head, (ws) => ws.on('message', (m) => ws.send(`app says ${String(m)}`)));
  });
  server.gatecast.on('connect', (info) => { seen.push(`connect ${info.connectionId.length}`); });
  server.gatecast.on('subscribe', (topic) => { seen.push(`subscribe ${topic}`); });
  server.gatecast.on('publish', (message) => { seen.push(`publish ${message.topic} ${JSON.stringify(message.data)}`); });
  server.gatecast.on('unsubscribe', (topic) => { seen.push(`unsubscribe ${topic}`); });
  server.gatecast.on('disconnect', () => { seen.push('disconnect'); });
  // A listener that fails must not break anything.
  server.gatecast.on('subscribe', () => { throw new Error('listener bug'); });
  server.gatecast.on('publish', async () => { throw new Error('async listener bug'); });
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
  base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
});

afterAll(async () => {
  await server.gatecast.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  server.closeAllConnections();
  await new Promise<void>((r) => server.close(() => r()));
});

type Client = InstanceType<typeof MessageClient>;
const connected = (c: Client) => new Promise<void>((resolve, reject) => {
  const off = c.on('connect', () => { off(); resolve(); });
  c.on('error', (err: unknown) => reject(err instanceof Error ? err : new Error(String(err))));
  c.connect();
});
const until = async (check: () => boolean) => {
  for (let i = 0; i < 200 && !check(); i++) await new Promise((r) => setTimeout(r, 10));
};

describe('createServer', () => {
  it('is a Node server, and what gatecast does not own is the app\'s', async () => {
    const res = await fetch(`${base}/hello?x=1`);
    expect(await res.text()).toBe('app GET /hello?x=1');
    const ws = new WebSocket(`${base.replace('http', 'ws')}/app-ws`);
    const reply = await new Promise<string>((resolve, reject) => {
      ws.once('open', () => ws.send('hi'));
      ws.once('message', (m) => resolve(String(m)));
      ws.once('error', reject);
    });
    ws.close();
    expect(reply).toBe('app says hi');
  });

  it('gatecast events: connect, subscribe, publish, unsubscribe, disconnect — failing listeners ignored', async () => {
    seen.length = 0;
    const client = new MessageClient({ baseUrl: base, path: '/_gatecast', reconnect: false });
    await connected(client);
    await client.subscribe('room');
    await client.publish('room', { n: 1 });
    await client.unsubscribe('room');
    client.disconnect();
    await until(() => seen.includes('disconnect'));
    expect(seen).toEqual(['connect 36', 'subscribe room', 'publish room {"n":1}', 'unsubscribe room', 'disconnect']);
    expect(optionCalls).toContain('subscribe room');
  });

  it('publish() reaches subscribers, with a replay id; on(\'topic\') sees every message', async () => {
    const topics: unknown[] = [];
    const off = server.gatecast.on('topic', 'news.*', (topic, message) => { topics.push([topic, message.data]); });
    const client = new MessageClient({ baseUrl: base, path: '/_gatecast', reconnect: false });
    try {
      await connected(client);
      const got = new Promise<{ id?: string; data: unknown }>((resolve) => client.on('topic', 'news.1', (m: { id?: string; data: unknown }) => resolve(m)));
      await client.subscribe('news.1');
      expect(await server.gatecast.publish('news.1', { headline: 'hi' })).toBe(1);
      const message = await got;
      expect(message.data).toEqual({ headline: 'hi' });
      expect(typeof message.id).toBe('string');
      await until(() => topics.length === 1);
      expect(topics).toEqual([['news.1', { headline: 'hi' }]]);
    } finally {
      off();
      client.disconnect();
    }
  });

  it('on() returns a function that stops listening', async () => {
    const calls: string[] = [];
    const off = server.gatecast.on('subscribe', (topic) => { calls.push(topic); });
    off();
    const client = new MessageClient({ baseUrl: base, path: '/_gatecast', reconnect: false });
    try {
      await connected(client);
      await client.subscribe('quiet');
      expect(calls).toEqual([]);
    } finally {
      client.disconnect();
    }
  });
});

describe('createServer with https', () => {
  it('serves HTTPS, gatecast inside', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'gatecast-create-server-'));
    try {
      execFileSync('openssl', ['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', join(dir, 'key.pem'), '-out', join(dir, 'cert.pem'), '-days', '1', '-subj', '/CN=localhost'], { stdio: 'ignore' });
      const secure = await createServer(
        { logPrefix: 'create-server-tls', handlersDir: false, builtinPlugins: false, hooks: { messaging: true },
          https: { key: readFileSync(join(dir, 'key.pem')), cert: readFileSync(join(dir, 'cert.pem')) } },
        (_req, res) => res.end('secure app'),
      );
      try {
        expect(secure).toBeInstanceOf(HttpsServer);
        await new Promise<void>((r) => secure.listen(0, '127.0.0.1', r));
        const port = (secure.address() as AddressInfo).port;
        const ws = new WebSocket(`wss://127.0.0.1:${port}/_gatecast`, { rejectUnauthorized: false });
        const hello = await new Promise<Record<string, unknown>>((resolve, reject) => {
          ws.once('message', (m) => resolve(JSON.parse(String(m)) as Record<string, unknown>));
          ws.once('error', reject);
        });
        ws.close();
        expect(hello).toHaveProperty('connectionId');
      } finally {
        await secure.gatecast.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
        secure.closeAllConnections();
        await new Promise<void>((r) => secure.close(() => r()));
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
