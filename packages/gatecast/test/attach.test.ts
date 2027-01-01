/**
 * `attachGateway`: the gateway inside an app's own HTTP server. The gateway's
 * paths reach the gateway; everything else — including an upgrade listener the
 * app adds AFTER attaching, as Next.js adds its hot-reload socket — reaches
 * the app, untouched.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createServer, request as httpRequest, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { WebSocket, WebSocketServer } from 'ws';
import { attachGateway, attachedGateway, type AttachedGateway } from '../src/attach.js';
import { MessageClient } from '../src/browser/index';

let app: Server;
let attached: AttachedGateway;
let port: number;
let base: string;

beforeAll(async () => {
  app = createServer((req, res) => res.writeHead(200, { 'content-type': 'text/plain' }).end(`app ${req.url}`));
  attached = await attachGateway(app, { logPrefix: 'attach', handlersDir: false, hooks: { messaging: true }, builtinPlugins: false, backends: { default: 'http://127.0.0.1:9' } });
  // Added after attaching — the gateway must not race it for its own upgrades.
  const hmr = new WebSocketServer({ noServer: true });
  app.on('upgrade', (req, socket, head) => {
    if (req.url !== '/_next/hmr') { socket.destroy(); return; }
    hmr.handleUpgrade(req, socket, head, (ws) => ws.on('message', (m) => ws.send(`hmr ${String(m)}`)));
  });
  await new Promise<void>((r) => app.listen(0, '127.0.0.1', r));
  port = (app.address() as AddressInfo).port;
  base = `http://127.0.0.1:${port}`;
});

afterAll(async () => {
  await attached.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  await new Promise<void>((r) => app.close(() => r()));
});

function get(path: string): Promise<{ status: number; type: string; body: string }> {
  return new Promise((resolve, reject) => {
    httpRequest({ host: '127.0.0.1', port, path, agent: false }, (res) => {
      let body = '';
      res.on('data', (c: Buffer) => { body += c.toString(); });
      res.on('end', () => resolve({ status: res.statusCode!, type: String(res.headers['content-type'] ?? ''), body }));
    }).on('error', reject).end();
  });
}

/** `client.js`'s redirect target. */
function locationOf(path: string): Promise<string> {
  return new Promise((resolve, reject) => {
    httpRequest({ host: '127.0.0.1', port, path, agent: false }, (res) => {
      res.resume();
      resolve(String(res.headers.location ?? ''));
    }).on('error', reject).end();
  });
}

describe('attachGateway', () => {
  it('the app keeps every path the gateway does not own', async () => {
    expect(await get('/dashboard?x=1')).toMatchObject({ status: 200, body: 'app /dashboard?x=1' });
    // A look-alike of a gateway path is still the app's.
    expect((await get('/_ish')).body).toBe('app /_ish');
    expect(attached.owns('/_/client.js')).toBe(true);
    expect(attached.owns('/_')).toBe(true);
    expect(attached.owns('/_x')).toBe(false);
  });

  it('the gateway serves its own paths: the client script, built for the connection path', async () => {
    expect((await get('/_/client.js')).status).toBe(302);
    const r = await get('/_/' + (await locationOf('/_/client.js')));
    expect(r.status).toBe(200);
    expect(r.type).toContain('javascript');
    expect(r.body).toContain('/_');
  });

  it('a WebSocket the app handles (added after attaching) still reaches the app', async () => {
    const reply = await new Promise<string>((resolve, reject) => {
      const ws = new WebSocket(`ws://127.0.0.1:${port}/_next/hmr`);
      ws.on('open', () => ws.send('ping'));
      ws.on('message', (m) => { ws.close(); resolve(String(m)); });
      ws.on('error', reject);
    });
    expect(reply).toBe('hmr ping');
  });

  it('real-time messaging through the attached gateway, with gatecast/client', async () => {
    const reader = new MessageClient({ baseUrl: base, path: '/_', reconnect: false });
    const writer = new MessageClient({ baseUrl: base, path: '/_', reconnect: false });
    const connected = (c: InstanceType<typeof MessageClient>) => new Promise<void>((resolve, reject) => {
      c.on('connect', () => resolve());
      c.on('error', (err: unknown) => reject(err instanceof Error ? err : new Error(String(err))));
      c.connect();
    });
    try {
      await Promise.all([connected(reader), connected(writer)]);
      const received = new Promise<unknown>((resolve) => reader.on('topic', 'room', (m: { data: unknown }) => resolve(m.data)));
      await reader.subscribe('room');
      await writer.publish('room', { n: 1 });
      await expect(received).resolves.toEqual({ n: 1 });
    } finally {
      reader.disconnect();
      writer.disconnect();
    }
  });
});

describe('publishing from the server side', () => {
  it('attachedGateway() finds it, and publish() reaches a subscribed client', async () => {
    expect(attachedGateway()).toBe(attached);
    const reader = new MessageClient({ baseUrl: base, path: '/_', reconnect: false });
    try {
      await new Promise<void>((resolve, reject) => { reader.on('connect', () => resolve()); reader.on('error', reject); reader.connect(); });
      const received = new Promise<unknown>((resolve) => reader.on('topic', 'news', (m: { data: unknown }) => resolve(m.data)));
      await reader.subscribe('news');
      expect(await attached.publish('news', { headline: 'hi' })).toBe(1);
      await expect(received).resolves.toEqual({ headline: 'hi' });
      const flagged = new Promise<unknown>((resolve) => reader.on('topic', 'news', (m: { ephemeral?: true }) => { if (m.ephemeral) resolve(m); }));
      expect(await attached.publish('news', { headline: 'brief' }, { ephemeral: true })).toBe(1);
      await expect(flagged).resolves.toMatchObject({ data: { headline: 'brief' }, ephemeral: true });
    } finally {
      reader.disconnect();
    }
  });
});

describe('attachGateway stop()', () => {
  it('gives the paths back to the app', async () => {
    const own = createServer((req, res) => res.end(`app ${req.url}`));
    const gw = await attachGateway(own, { logPrefix: 'attach-stop', handlersDir: false, hooks: { messaging: true }, builtinPlugins: false, backends: { default: 'http://127.0.0.1:9' } });
    await new Promise<void>((r) => own.listen(0, '127.0.0.1', r));
    const p = (own.address() as AddressInfo).port;
    const fetchText = (path: string) => new Promise<string>((resolve) => {
      httpRequest({ host: '127.0.0.1', port: p, path, agent: false }, (res) => { let b = ''; res.on('data', (c: Buffer) => { b += c; }); res.on('end', () => resolve(b)); }).end();
    });
    expect(await fetchText('/_/client.js')).not.toBe('app /_/client.js');
    await gw.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    expect(await fetchText('/_/client.js')).toBe('app /_/client.js');
    await new Promise<void>((r) => own.close(() => r()));
  });
});
