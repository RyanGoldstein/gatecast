/**
 * Webhook intake (`webhooks.ts`): third-party POSTs answered at once, handed to
 * the app byte for byte, and published — with replay — for an installation
 * that subscribes from elsewhere.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { request as httpRequest } from 'node:http';
import type { AddressInfo } from 'node:net';
import { createServer, type GatecastServer } from '../src/create-server.js';
import { webhookPath, webhookTopic, webhookIntake, type Webhook } from '../src/webhooks.js';
import { MessageClient } from '../src/browser/index';

describe('paths and topics', () => {
  const intake = webhookIntake({ path: '/hooks/', topic: 'hooks.{1}' });
  it('the path after the prefix, only under it', () => {
    expect(webhookPath(intake, '/hooks/ryan/github?x=1')).toBe('/ryan/github');
    expect(webhookPath(intake, '/hooks')).toBe('/');
    expect(webhookPath(intake, '/hooksy/ryan')).toBeUndefined();
    expect(webhookPath(intake, '/other')).toBeUndefined();
  });
  it('a topic from plain segments only — never a dot or a wildcard into another topic', () => {
    expect(webhookTopic('hooks.{1}', '/ryan/github')).toBe('hooks.ryan');
    expect(webhookTopic('hooks.{1}.{2}', '/ryan/github')).toBe('hooks.ryan.github');
    expect(webhookTopic('hooks.{1}', '/')).toBeUndefined();
    expect(webhookTopic('hooks.{1}', '/a.b')).toBeUndefined();
    expect(webhookTopic('hooks.{1}', '/*')).toBeUndefined();
    expect(webhookTopic('hooks.{1}', '/%2A')).toBeUndefined();
  });
  it('refuses a path of "/" and a bad limit', () => {
    expect(() => webhookIntake({ path: '/' })).toThrow(/path/);
    expect(() => webhookIntake({ path: '/h', maxBodyBytes: 0 })).toThrow(/maxBodyBytes/);
  });
});

let server: GatecastServer;
let base: string;
const received: Webhook[] = [];

beforeAll(async () => {
  server = await createServer(
    {
      logPrefix: 'webhooks', handlersDir: false, builtinPlugins: false,
      hooks: { messaging: true, replay: true },
      webhooks: { path: '/hooks', topic: 'hooks.{1}', maxBodyBytes: 64 },
    },
    (_req, res) => res.end('app'),
  );
  server.gatecast.on('webhook', (webhook) => { received.push(webhook); });
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
  base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
});

afterAll(async () => {
  await server.gatecast.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  server.closeAllConnections();
  await new Promise<void>((r) => server.close(() => r()));
});

/** POST raw bytes; `chunked` sends no content-length. */
function post(path: string, body: Buffer, headers: Record<string, string> = {}, chunked = false): Promise<{ status: number; body: string }> {
  return new Promise((resolve, reject) => {
    const req = httpRequest(`${base}${path}`, { method: 'POST', headers: chunked ? headers : { ...headers, 'content-length': String(body.length) } }, (res) => {
      let text = '';
      res.on('data', (c: Buffer) => { text += c.toString(); });
      res.on('end', () => resolve({ status: res.statusCode!, body: text }));
    });
    req.on('error', reject);
    if (chunked) { req.write(body.subarray(0, 10)); req.write(body.subarray(10)); } else req.write(body);
    req.end();
  });
}

type Client = InstanceType<typeof MessageClient>;
const connected = (c: Client) => new Promise<void>((resolve, reject) => {
  const off = c.on('connect', () => { off(); resolve(); });
  c.on('error', (err: unknown) => reject(err instanceof Error ? err : new Error(String(err))));
  c.connect();
});
const until = async (check: () => boolean) => {
  for (let i = 0; i < 200 && !check(); i++) await new Promise((r) => setTimeout(r, 10));
};

describe('webhooks on a server', () => {
  it('202, the app gets the exact bytes and kept headers, and subscribers get it published with an id', async () => {
    const client = new MessageClient({ baseUrl: base, path: '/_gatecast', reconnect: false });
    const got: { id?: string; data: Record<string, unknown> }[] = [];
    client.on('topic', 'hooks.ryan', (m: { id?: string; data: Record<string, unknown> }) => got.push(m));
    try {
      await connected(client);
      await client.subscribe('hooks.ryan');
      // Not valid UTF-8, and a signature header in mixed case: both must survive.
      const body = Buffer.from([0x7b, 0xff, 0x00, 0xfe, 0x7d]);
      received.length = 0;
      const res = await post('/hooks/ryan/github', body, { 'X-Hub-Signature-256': 'sha256=abc', 'X-GitHub-Event': 'push', 'X-Secret-Internal': 'nope', 'content-type': 'application/json' });
      expect(res).toEqual({ status: 202, body: '{"ok":true}' });

      await until(() => received.length === 1 && got.length === 1);
      const hook = received[0];
      expect(hook.body.equals(body)).toBe(true);
      expect(hook).toMatchObject({ path: '/ryan/github', method: 'POST', topic: 'hooks.ryan' });
      expect(hook.headers).toEqual({ 'x-hub-signature-256': 'sha256=abc', 'x-github-event': 'push', 'content-type': 'application/json' });
      expect(typeof hook.id).toBe('string');

      const message = got[0];
      expect(message.id).toBe(hook.id);
      expect(Buffer.from(message.data.body as string, 'base64').equals(body)).toBe(true);
      expect(message.data).toMatchObject({ method: 'POST', path: '/ryan/github', headers: hook.headers, receivedAt: hook.receivedAt });
    } finally {
      client.disconnect();
    }
  });

  it('a subscriber that was away resumes from its stored id', async () => {
    received.length = 0;
    await post('/hooks/away/github', Buffer.from('{"n":1}'));
    await until(() => received.length === 1);
    const stored = received[0].id!;
    await post('/hooks/away/github', Buffer.from('{"n":2}'));
    const client = new MessageClient({ baseUrl: base, path: '/_gatecast', reconnect: false });
    const bodies: string[] = [];
    client.on('topic', 'hooks.away', (m: { data: { body: string } }) => bodies.push(Buffer.from(m.data.body, 'base64').toString()));
    try {
      await connected(client);
      const ack = await client.subscribe('hooks.away', { since: stored }) as { data?: unknown };
      expect(ack.data).toEqual({ replayed: 1 });
      await until(() => bodies.length === 1);
      expect(bodies).toEqual(['{"n":2}']);
    } finally {
      client.disconnect();
    }
  });

  it('refusals: 405 not POST, 413 over the limit (declared or streamed), 404 a path the topic cannot be made from', async () => {
    received.length = 0;
    const get = await fetch(`${base}/hooks/ryan/github`);
    expect([get.status, get.headers.get('allow'), await get.text()]).toEqual([405, 'POST', '{"error":"Method not allowed"}']);
    expect(await post('/hooks/ryan/github', Buffer.alloc(65))).toEqual({ status: 413, body: '{"error":"Payload too large"}' });
    expect((await post('/hooks/ryan/github', Buffer.alloc(200), {}, true)).status).toBe(413);
    expect((await post('/hooks/a.b/github', Buffer.from('x'))).status).toBe(404);
    expect((await post('/hooks', Buffer.from('x'))).status).toBe(404);
    expect(received).toEqual([]);
  });

  it('what is not under the webhook path is still the app\'s', async () => {
    expect(await (await fetch(`${base}/hooksy`)).text()).toBe('app');
  });
});

describe('allowCidrs', () => {
  it('a peer outside the list is refused (403) before the body is read', async () => {
    const guarded = await createServer({
      logPrefix: 'webhooks-cidr', handlersDir: false, builtinPlugins: false, hooks: { messaging: true },
      webhooks: { path: '/hooks', allowCidrs: ['10.0.0.0/8'] },
    });
    try {
      await new Promise<void>((r) => guarded.listen(0, '127.0.0.1', r));
      const res = await fetch(`http://127.0.0.1:${(guarded.address() as AddressInfo).port}/hooks/x`, { method: 'POST', body: 'x' });
      expect([res.status, await res.text()]).toEqual([403, '{"error":"Forbidden"}']);
    } finally {
      await guarded.gatecast.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
      guarded.closeAllConnections();
      await new Promise<void>((r) => guarded.close(() => r()));
    }
  });
});
