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
import { appBackend, caller, gatecastContext, grpcBackend, GrpcError, normaliseAnswer, type FunctionRequest } from '../src/functions.js';
import { createServer as createHttpServer } from 'node:http';
import { DescriptorCodec } from '../src/schema/codec.js';
import { compileOpenApi } from '../src/schema/openapi.js';
import { fakeRest, restSeen } from './helpers/fake-rest.js';
import { GrpcStatus } from '../src/schema/transcode.js';
import { decodeBinaryFrame, encodeBinaryFrame, GATECAST_BINARY, GATECAST_JSON } from '../src/browser/protocols.js';

interface Case {
  name: string;
  request: { method: string; path: string; contentType?: string; body?: string; bodyBase64?: string };
  expect: { status: number; contentType: string; body?: Record<string, unknown>; bodyBase64?: string };
  engineMessage?: boolean;
}
const corpus = JSON.parse(readFileSync(new URL('./fixtures/function-backends.json', import.meta.url), 'utf8')) as { spec: string; cases: Case[]; restCases: (Case & { restSaw: { method: string; path: string; body: string; type?: string }[] })[] };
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

describe('grpcBackend with rest: rpcs without a function become REST calls (the shared corpus)', () => {
  const fn = grpcBackend({ spec: SPEC, packageName: 'petstore', serviceName: 'PetStore', rest: fakeRest });
  for (const c of corpus.restCases) {
    it(c.name, async () => {
      restSeen.length = 0;
      const r = c.request;
      const body = r.bodyBase64 ? Buffer.from(r.bodyBase64, 'base64') : Buffer.from(r.body ?? '', 'utf8');
      const a = normaliseAnswer(await fn({ method: r.method, path: r.path, headers: r.contentType ? { 'content-type': r.contentType } : {}, body, connectionId: 'c1' }));
      expect(a.statusCode).toBe(c.expect.status);
      expect(a.headers['content-type']).toBe(c.expect.contentType);
      if (c.expect.bodyBase64 !== undefined) expect(a.body.toString('base64')).toBe(c.expect.bodyBase64);
      else expect(JSON.parse(a.body.toString('utf8'))).toEqual(c.expect.body);
      expect(restSeen.map((x) => ({ method: x.method, path: x.path, body: x.body, ...(x.type ? { type: x.type } : {}) }))).toEqual(c.restSaw);
    });
  }

  it('a function bound to an rpc wins over rest; the REST path of that rpc reaches the function too', async () => {
    restSeen.length = 0;
    const both = grpcBackend({ spec: SPEC, packageName: 'petstore', serviceName: 'PetStore', rest: fakeRest, methods: { ShowPetById: () => ({ id: 1, name: 'bound' }) } });
    const call = (path: string) => Promise.resolve(both({ method: 'GET', path, headers: {}, body: Buffer.alloc(0), connectionId: 'c' })).then(normaliseAnswer);
    expect(JSON.parse((await call('/pets/5')).body.toString())).toEqual({ id: '1', name: 'bound' });
    expect(restSeen).toEqual([]);
  });

  it('a REST answer that is not JSON is 502', async () => {
    const text = grpcBackend({ spec: SPEC, packageName: 'petstore', serviceName: 'PetStore', rest: () => ({ status: 200, body: 'plain' }) });
    const a = normaliseAnswer(await text({ method: 'POST', path: '/petstore.PetStore/ShowPetById', headers: { 'content-type': 'application/json' }, body: Buffer.from('{"petId":"1"}'), connectionId: 'c' }));
    expect(a.statusCode).toBe(502);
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
        // Pushes to its caller before answering, and again after a delay. ⇄ Rust `notify`.
        notify: async () => {
          const from = caller()!;
          from.push({ topic: 'pets.viewed', data: { by: from.principal?.id ?? null } });
          await new Promise((r) => setTimeout(r, 5));
          setTimeout(() => from.push('{"note":"a string goes as is"}'), 5);
          return { body: { connection: from.connectionId } };
        },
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

  it('a plain function pushes to its caller through caller()', async () => {
    const s = await open(GATECAST_JSON);
    s.ws.send(JSON.stringify({ _ref: 'n', request: { backend: 'notify', path: '/x' } }));
    const frames = [await s.next(), await s.next(), await s.next()];
    expect(frames).toContainEqual({ topic: 'pets.viewed', data: { by: null } });
    expect(frames).toContainEqual({ note: 'a string goes as is' });
    expect(frames).toContainEqual(expect.objectContaining({ _ref: 'n', response: expect.objectContaining({ body: { connection: s.hello.connectionId } }) }));
    // Outside a function call there is none.
    expect(caller()).toBeUndefined();
    s.ws.close();
  });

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

describe('gRPC to the app, and the caller\'s connection inside it', () => {
  let server: StartServerResult;
  let base: string;
  const contexts: unknown[] = [];
  // A plain Node app (what Nest's adapter hands Node): REST only, no gRPC code.
  const app = (req: IncomingMessage, res: ServerResponse) => {
    const context = gatecastContext(req);
    contexts.push(context ? { connectionId: context.connectionId, principal: context.principal } : undefined);
    const pet = /^\/pets\/([^/?]+)/.exec(req.url ?? '');
    if (pet) {
      // A follow-up message to the caller, beside the answer.
      context?.push({ topic: 'pets.viewed', data: { id: pet[1] } });
      res.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify({ id: Number(pet[1]), name: `Pet ${pet[1]}` }));
      return;
    }
    res.writeHead(404, { 'content-type': 'application/json' }).end('{"message":"no route"}');
  };
  const codec = DescriptorCodec.fromDescriptorSet(compileOpenApi(JSON.parse(readFileSync(SPEC, 'utf8')) as Record<string, unknown>, { packageName: 'petstore', serviceName: 'PetStore' }).descriptorSet);

  beforeAll(async () => {
    server = await startServer({
      port: 0, logPrefix: 'grpc-app', handlersDir: false,
      backends: { default: 'http://127.0.0.1:9' },
      functions: { api: grpcBackend({ spec: SPEC, packageName: 'petstore', serviceName: 'PetStore', rest: appBackend(app) }) },
      hooks: { name: 'messages', shouldHandle: '/', auth: false, backend: 'api', messaging: true, protocols: ['json', 'binary'] },
    });
    base = `127.0.0.1:${(server.server.address() as AddressInfo).port}`;
  });
  afterAll(async () => { await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }); });

  it('a protobuf rpc over a binary socket reaches the app as its REST call; the app pushes to the caller', async () => {
    const ws = new WebSocket(`ws://${base}/`, GATECAST_BINARY);
    const frames: { header: Record<string, unknown>; payload: Uint8Array }[] = [];
    ws.on('message', (d: Buffer) => frames.push(decodeBinaryFrame(new Uint8Array(d)) as never));
    await new Promise<void>((resolve, reject) => { ws.once('open', () => resolve()); ws.once('error', reject); });
    const next = async () => { for (let i = 0; i < 300 && frames.length === 0; i++) await new Promise((r) => setTimeout(r, 10)); return frames.shift()!; };
    const hello = (await next()).header as { connectionId: string };
    contexts.length = 0;
    ws.send(Buffer.from(encodeBinaryFrame(
      { _ref: 'g', contentType: 'application/x-protobuf', request: { method: 'POST', path: '/petstore.PetStore/ShowPetById' } },
      codec.encode('petstore.ShowPetByIdRequest', { petId: '7' }),
    )));
    const pushed = await next();
    expect(pushed.header).toMatchObject({ topic: 'pets.viewed', data: { id: '7' } });
    const answer = await next();
    expect(answer.header).toMatchObject({ _ref: 'g', response: { status: 200, contentType: 'application/x-protobuf' } });
    expect(codec.decode('petstore.ShowPetByIdResponse', Buffer.from(answer.payload))).toEqual({ result: { id: '7', name: 'Pet 7' } });
    expect(contexts).toEqual([{ connectionId: hello.connectionId, principal: undefined }]);
    ws.close();
  });

  it('a request that came over HTTP has no gatecast context, whatever its headers say', async () => {
    const plain = createHttpServer(app);
    await new Promise<void>((r) => plain.listen(0, '127.0.0.1', r));
    contexts.length = 0;
    try {
      const res = await fetch(`http://127.0.0.1:${(plain.address() as AddressInfo).port}/pets/3`, { headers: { 'x-gatecast-connection': 'forged' } });
      expect(res.status).toBe(200);
      expect(contexts).toEqual([undefined]);
    } finally {
      await new Promise<void>((r) => plain.close(() => r()));
    }
  });
});
