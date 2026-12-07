/**
 * Fetch over the socket (docs/WEB-APPS.md): `createFetch` / `interceptFetch`
 * send matching HTTP calls as RPCs on the page's gatecast WebSocket and answer
 * them with ordinary `Response`s; everything else goes over the network,
 * untouched. Against a real gateway whose backend is an app served in process
 * (`appBackend`), with the real browser client on both protocols.
 */
import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import type { AddressInfo } from 'node:net';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { startServer, type StartServerResult } from '../src/server.js';
import { appBackend } from '../src/functions.js';
import { MessageClient } from '../src/browser/index';
import { createFetch, interceptFetch } from '../src/browser/fetch';

type Client = InstanceType<typeof MessageClient>;
const PNG = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 0, 255]);
const seen: { method: string; url: string; type: string | undefined; body: Buffer; auth: string | undefined }[] = [];
let server: StartServerResult;
let origin: string;

beforeAll(async () => {
  const app = (req: IncomingMessage, res: ServerResponse) => {
    const chunks: Buffer[] = [];
    req.on('data', (c: Buffer) => chunks.push(c));
    req.on('end', () => {
      const body = Buffer.concat(chunks);
      seen.push({ method: req.method!, url: req.url!, type: req.headers['content-type'], body, auth: req.headers.authorization });
      if (req.url === '/v1/empty') return res.writeHead(204).end();
      if (req.url === '/v1/logo') return res.writeHead(200, { 'content-type': 'image/png' }).end(Buffer.from(PNG));
      if (req.url === '/v1/text') return res.writeHead(200, { 'content-type': 'text/plain' }).end('plain words');
      if (req.url === '/v1/missing') return res.writeHead(404, { 'content-type': 'application/json' }).end('{"message":"no"}');
      res.writeHead(200, { 'content-type': 'application/json', 'x-app': 'yes' }).end(JSON.stringify({ method: req.method, url: req.url, got: body.toString('utf8') }));
    });
  };
  server = await startServer({
    port: 0, logPrefix: 'fetch-socket', handlersDir: false,
    backends: { default: 'http://127.0.0.1:9' },
    rpc: { timeoutMs: 300 },
    functions: { api: appBackend(app), slow: () => new Promise(() => {}) },
    hooks: { name: 'messages', shouldHandle: '/', auth: false, backend: 'api', messaging: true, protocols: ['json', 'binary'] },
  });
  origin = `http://127.0.0.1:${(server.server.address() as AddressInfo).port}`;
});
afterAll(async () => {
  await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
});

const connected = (c: Client) => new Promise<void>((resolve, reject) => {
  const off = c.on('connect', () => { off(); resolve(); });
  c.on('error', (err: unknown) => reject(err instanceof Error ? err : new Error(String(err))));
  c.connect();
});

/** The network: records what reached it, answers 299. */
const network: { input: unknown; body: string | null }[] = [];
const networkFetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
  const body = input instanceof Request ? await input.text() : typeof init?.body === 'string' ? init.body : null;
  network.push({ input: input instanceof Request ? input.url : String(input), body });
  return new Response('from the network', { status: 299 });
}) as typeof fetch;

const clients: Client[] = [];
async function open(protocol: 'json' | 'binary' = 'json'): Promise<Client> {
  const client = new MessageClient({ baseUrl: origin, protocol, reconnect: false });
  clients.push(client);
  await connected(client);
  return client;
}
afterEach(() => {
  for (const c of clients.splice(0)) c.disconnect();
  seen.length = 0;
  network.length = 0;
});

for (const protocol of ['json', 'binary'] as const) {
  describe(`createFetch on a ${protocol} socket`, () => {
    it('a matching GET: the app gets the stripped path, the page an ordinary Response', async () => {
      const client = await open(protocol);
      const f = createFetch({ client, match: `${origin}/api/`, stripPrefix: '/api', fetch: networkFetch });
      const res = await f(`${origin}/api/v1/notes?x=1`, { headers: { authorization: 'Bearer t' } });
      expect(res.status).toBe(200);
      expect(res.ok).toBe(true);
      expect(res.url).toBe(`${origin}/api/v1/notes?x=1`);
      expect(res.headers.get('x-app')).toBe('yes');
      expect(await res.json()).toEqual({ method: 'GET', url: '/v1/notes?x=1', got: '' });
      expect(seen).toMatchObject([{ method: 'GET', url: '/v1/notes?x=1', auth: 'Bearer t' }]);
      expect(network).toEqual([]);
    });

    it('a JSON body, a bytes body and a bytes answer, a text answer, a 404 and a 204', async () => {
      const client = await open(protocol);
      const f = createFetch({ client, match: `${origin}/api/`, stripPrefix: '/api', fetch: networkFetch });
      const posted = await f(`${origin}/api/v1/notes`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ text: 'hi' }) });
      expect(await posted.json()).toMatchObject({ method: 'POST', got: '{"text":"hi"}' });
      expect(seen[0].type).toBe('application/json');

      await f(`${origin}/api/v1/upload`, { method: 'PUT', headers: { 'content-type': 'image/png' }, body: PNG });
      expect(seen[1]).toMatchObject({ method: 'PUT', type: 'image/png' });
      expect(Array.from(seen[1].body)).toEqual(Array.from(PNG));

      const logo = await f(`${origin}/api/v1/logo`);
      expect(logo.headers.get('content-type')).toBe('image/png');
      expect(Array.from(new Uint8Array(await logo.arrayBuffer()))).toEqual(Array.from(PNG));

      expect(await (await f(`${origin}/api/v1/text`)).text()).toBe('plain words');

      const missing = await f(`${origin}/api/v1/missing`);
      expect(missing.status).toBe(404);
      expect(missing.ok).toBe(false);
      expect(await missing.json()).toEqual({ message: 'no' });

      const empty = await f(`${origin}/api/v1/empty`, { method: 'DELETE' });
      expect(empty.status).toBe(204);
      expect(await empty.text()).toBe('');
    });
  });
}

describe('createFetch: what is left to the network, and failures', () => {
  it('a request that does not match goes to the network untouched, its body unread', async () => {
    const client = await open();
    const f = createFetch({ client, match: `${origin}/api/`, fetch: networkFetch });
    const res = await f(new Request(`${origin}/other`, { method: 'POST', body: 'keep me' }));
    expect(res.status).toBe(299);
    expect(network).toEqual([{ input: `${origin}/other`, body: 'keep me' }]);
    expect(seen).toEqual([]);
  });

  it('a path match is on the page\'s origin; another origin with that path is not matched', async () => {
    const client = await open();
    const f = createFetch({ client, match: '/api/', stripPrefix: '/api', origin, fetch: networkFetch });
    expect((await f('/api/v1/notes')).status).toBe(200);
    expect((await f('https://elsewhere.example/api/v1/notes')).status).toBe(299);
  });

  it('with no WebSocket open: the network, or a TypeError with whenDisconnected: error', async () => {
    const sse = new MessageClient({ baseUrl: origin, transport: 'sse', reconnect: false });
    expect(sse.canRequest).toBe(false);
    const f = createFetch({ client: sse, match: `${origin}/api/`, fetch: networkFetch });
    expect((await f(`${origin}/api/v1/notes`)).status).toBe(299);
    const strict = createFetch({ client: sse, match: `${origin}/api/`, whenDisconnected: 'error', fetch: networkFetch });
    await expect(strict(`${origin}/api/v1/notes`)).rejects.toBeInstanceOf(TypeError);
  });

  it('a gateway refusal is a Response with its status; an abort rejects with the signal\'s reason', async () => {
    const client = await open();
    const f = createFetch({ client, match: `${origin}/`, backend: 'slow', fetch: networkFetch });
    const timedOut = await f(`${origin}/x`);
    expect(timedOut.status).toBe(504);
    expect(timedOut.headers.get('x-gatecast-error')).toBe('1');
    expect(await timedOut.json()).toHaveProperty('error');

    const controller = new AbortController();
    const pending = f(`${origin}/x`, { signal: controller.signal });
    controller.abort();
    await expect(pending).rejects.toMatchObject({ name: 'AbortError' });
  });

  it('interceptFetch puts it in place of fetch, and its undo puts fetch back', async () => {
    const client = await open();
    const before = globalThis.fetch;
    const undo = interceptFetch({ client, match: `${origin}/api/`, stripPrefix: '/api' });
    try {
      expect(globalThis.fetch).not.toBe(before);
      const res = await fetch(`${origin}/api/v1/notes`);
      expect(await res.json()).toMatchObject({ url: '/v1/notes' });
      expect(seen).toHaveLength(1);
    } finally {
      undo();
    }
    expect(globalThis.fetch).toBe(before);
  });
});
