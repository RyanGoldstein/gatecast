/**
 * Function backends (docs/FUNCTIONS.md).
 *
 * - `grpcBackend` against the shared corpus (`fixtures/function-backends.json`,
 *   also run by `crates/gatecast-proxy/tests/function_backends.rs`): the same
 *   requests, the same answers, protobuf bytes included.
 * - End to end: socket RPCs (`gatecast.json.v1` and `gatecast.binary.v1`) and
 *   an SSE client's message naming a function backend call it in process; an
 *   Express-style app served by `appBackend` sees an ordinary request; the RPC
 *   timeout and a failing function answer as a backend's would.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { WebSocket } from 'ws';
import { readFileSync } from 'node:fs';
import type { AddressInfo } from 'node:net';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { startServer, type StartServerResult } from '../src/server.js';
import { appBackend, grpcBackend, GrpcError, type FunctionRequest } from '../src/functions.js';
import { GrpcStatus } from '../src/schema/transcode.js';
import { decodeBinaryFrame, encodeBinaryFrame, GATECAST_BINARY, GATECAST_JSON } from '../src/browser/protocols.js';

interface Case {
  name: string;
  request: { method: string; path: string; contentType?: string; body?: string; bodyBase64?: string };
  expect: { status: number; contentType: string; body?: Record<string, unknown>; bodyBase64?: string };
  engineMessage?: boolean;
}
const corpus = JSON.parse(readFileSync(new URL('./fixtures/function-backends.json', import.meta.url), 'utf8')) as { spec: string; cases: Case[] };
const SPEC = new URL(`./fixtures/${corpus.spec}`, import.meta.url).pathname;

const PETS: Record<string, unknown> = { '7': { id: 7, name: 'Rex', tag: 'dog' }, '9': { id: 9, name: 'Tom' } };
/** What every harness binds (the corpus's `about`). */
const pets = () => grpcBackend({
  spec: SPEC, packageName: 'petstore', serviceName: 'PetStore',
  methods: {
    ShowPetById: (m) => { const p = PETS[String(m.petId)]; if (!p) throw new GrpcError(GrpcStatus.NOT_FOUND, 'no such pet'); return p; },
    CreatePet: (m) => { if (m.name === 'boom') throw new Error('boom'); return m; },
  },
});

describe('grpcBackend: the shared corpus', () => {
  const fn = pets();
  for (const c of corpus.cases) {
    it(c.name, async () => {
      const r = c.request;
      const body = r.bodyBase64 ? Buffer.from(r.bodyBase64, 'base64') : Buffer.from(r.body ?? '', 'utf8');
      const a = await fn({ method: r.method, path: r.path, headers: r.contentType ? { 'content-type': r.contentType } : {}, body, connectionId: 'c1' });
      const bytes = Buffer.from(a.body as Buffer);
      expect(a.status).toBe(c.expect.status);
      expect(a.headers?.['content-type']).toBe(c.expect.contentType);
      if (c.expect.bodyBase64 !== undefined) expect(bytes.toString('base64')).toBe(c.expect.bodyBase64);
      else {
        const got = JSON.parse(bytes.toString('utf8')) as Record<string, unknown>;
        if (c.engineMessage) {
          expect(typeof got.error).toBe('string');
          delete got.error;
        }
        expect(got).toEqual(c.expect.body);
      }
    });
  }

  it('a function name that is not an rpc of the spec fails at once', () => {
    expect(() => grpcBackend({ spec: SPEC, packageName: 'petstore', serviceName: 'PetStore', methods: { ShowPet: () => ({}) } }))
      .toThrow(/not an rpc of the spec: ShowPet/);
  });
});

describe('function backends, end to end', () => {
  let server: StartServerResult;
  let base: string;
  const appSaw: { method: string; url: string; type: string; principal: string | undefined; body: string; remote: string | undefined }[] = [];
  let lastRequest: FunctionRequest | undefined;

  beforeAll(async () => {
    // An Express-style listener: what Nest's adapter hands Node.
    const app = (req: IncomingMessage, res: ServerResponse) => {
      const chunks: Buffer[] = [];
      req.on('data', (c: Buffer) => chunks.push(c));
      req.on('end', () => {
        appSaw.push({ method: req.method!, url: req.url!, type: String(req.headers['content-type']), principal: req.headers['proxy-principal-id'] as string | undefined, body: Buffer.concat(chunks).toString('utf8'), remote: req.socket.remoteAddress });
        res.writeHead(201, { 'content-type': 'application/json', 'x-app': 'yes' }).end(JSON.stringify({ created: true }));
      });
    };
    server = await startServer({
      port: 0, logPrefix: 'functions', handlersDir: false,
      backends: { default: 'http://127.0.0.1:9' },
      rpc: { timeoutMs: 300 },
      functions: {
        pets: pets(),
        api: appBackend(app),
        slow: () => new Promise(() => {}),
        broken: () => { throw new Error('secret detail'); },
        echo: (req) => { lastRequest = req; return { body: { path: req.path, method: req.method, body: req.body.toString('utf8') } }; },
      },
      hooks: { name: 'messages', shouldHandle: '/', auth: false, backend: 'echo', messaging: true, protocols: ['json', 'binary'] },
    });
    base = `127.0.0.1:${(server.server.address() as AddressInfo).port}`;
  });
  afterAll(async () => {
    await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  });

  async function open(protocol: string) {
    const ws = new WebSocket(`ws://${base}/`, protocol);
    const queue: unknown[] = [];
    const waiters: ((v: unknown) => void)[] = [];
    ws.on('message', (data: Buffer, isBinary: boolean) => {
      const item = isBinary ? decodeBinaryFrame(new Uint8Array(data)) : JSON.parse(String(data));
      const w = waiters.shift();
      if (w) w(item); else queue.push(item);
    });
    await new Promise<void>((resolve, reject) => { ws.once('open', () => resolve()); ws.once('error', reject); });
    const next = () => (queue.length ? Promise.resolve(queue.shift()) : new Promise((r) => waiters.push(r)));
    const hello = await next() as { connectionId: string; messageUrl: string };
    return { ws, next, hello };
  }

  it('a JSON socket RPC to a grpcBackend, by REST path', async () => {
    const s = await open(GATECAST_JSON);
    s.ws.send(JSON.stringify({ _ref: 'a', request: { backend: 'pets', method: 'GET', path: '/pets/9' } }));
    expect(await s.next()).toMatchObject({ _ref: 'a', response: { status: 200, body: { id: '9', name: 'Tom' } } });
    s.ws.send(JSON.stringify({ _ref: 'b', request: { backend: 'pets', method: 'GET', path: '/pets/1' } }));
    expect(await s.next()).toMatchObject({ _ref: 'b', response: { status: 404, body: { error: 'no such pet', code: 5 } } });
    s.ws.close();
  });

  it('a binary socket RPC to the gRPC path: protobuf bytes in, protobuf bytes out', async () => {
    const c = corpus.cases.find((k) => k.request.contentType === 'application/x-protobuf')!;
    const s = await open(GATECAST_BINARY);
    s.ws.send(Buffer.from(encodeBinaryFrame(
      { _ref: 'p', contentType: 'application/x-protobuf', request: { backend: 'pets', method: 'POST', path: c.request.path } },
      Buffer.from(c.request.bodyBase64!, 'base64'),
    )));
    const answer = await s.next() as { header: Record<string, unknown>; payload: Uint8Array };
    expect(answer.header).toMatchObject({ _ref: 'p', response: { status: 200, contentType: 'application/x-protobuf' } });
    expect(Buffer.from(answer.payload).toString('base64')).toBe(c.expect.bodyBase64);
    s.ws.close();
  });

  it('appBackend: the app gets an ordinary request in memory, and its answer comes back', async () => {
    appSaw.length = 0;
    const s = await open(GATECAST_JSON);
    s.ws.send(JSON.stringify({ _ref: 'n', request: { backend: 'api', method: 'POST', path: '/v1/notes?x=1', headers: { 'Proxy-Principal-Id': 'forged' }, body: { text: 'hi' } } }));
    expect(await s.next()).toMatchObject({ _ref: 'n', response: { status: 201, headers: { 'x-app': 'yes' }, body: { created: true } } });
    // The client never names the principal: the forged header is stripped, and
    // an anonymous connection carries none.
    expect(appSaw).toEqual([{ method: 'POST', url: '/v1/notes?x=1', type: 'application/json', principal: undefined, body: '{"text":"hi"}', remote: '127.0.0.1' }]);
    s.ws.close();
  });

  it('an SSE client\'s message to a function backend is answered on its stream', async () => {
    const s = await open(GATECAST_JSON);
    const res = await fetch(s.hello.messageUrl.replace(/^https?:\/\/[^/]+/, `http://${base}`), {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ hello: 1 }),
    });
    expect(res.status).toBeLessThan(300);
    // `messageUrl` is the connection's: the reply is pushed to it.
    expect(await s.next()).toMatchObject({ method: 'POST', path: '/' });
    s.ws.close();
  }, 10_000);

  it('the RPC timeout bounds a function (504); a throw is 500 with its message kept out', async () => {
    const s = await open(GATECAST_JSON);
    s.ws.send(JSON.stringify({ _ref: 't', request: { backend: 'slow', path: '/x' } }));
    expect(await s.next()).toMatchObject({ _ref: 't', error: { status: 504 } });
    s.ws.send(JSON.stringify({ _ref: 'e', request: { backend: 'broken', path: '/x' } }));
    const failed = await s.next() as { error: { status: number; message: string } };
    expect(failed).toMatchObject({ _ref: 'e', error: { status: 500 } });
    expect(JSON.stringify(failed)).not.toContain('secret detail');
    s.ws.close();
  });

  it('a function is given the request a backend would get', async () => {
    const s = await open(GATECAST_JSON);
    s.ws.send(JSON.stringify({ _ref: 'q', request: { backend: 'echo', method: 'PUT', path: '/things/1', body: 'raw' } }));
    expect(await s.next()).toMatchObject({ _ref: 'q', response: { status: 200, body: { path: '/things/1', method: 'PUT', body: 'raw' } } });
    expect(lastRequest).toMatchObject({ connectionId: s.hello.connectionId, headers: { 'content-type': 'application/json' } });
    expect(lastRequest?.principal).toBeUndefined();
    s.ws.close();
  });

  it('a name in both functions and backends refuses to start', async () => {
    await expect(startServer({ port: 0, handlersDir: false, backends: { api: 'http://127.0.0.1:9' }, functions: { api: () => ({}) } }))
      .rejects.toThrow(/api also named in backends/);
  });
});
