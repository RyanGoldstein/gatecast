/**
 * Function backends from annotated classes (docs/FUNCTIONS.md, "Annotations").
 *
 * - REST routing against the shared corpus (`fixtures/rest-routes.json`, also
 *   run by `crates/gatecast-proxy/tests/function_backends.rs`).
 * - `@GrpcService` + `@MessageRpc` answer the gRPC corpus
 *   (`fixtures/function-backends.json`) exactly as `grpcBackend` does.
 * - Standard decorators, and `experimentalDecorators` (Nest projects): the
 *   same marks either way.
 * - End to end: a socket RPC reaches a decorated method, with the caller.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { WebSocket } from 'ws';
import { readFileSync } from 'node:fs';
import type { AddressInfo } from 'node:net';
import { startServer, type StartServerResult } from '../src/server.js';
import { GrpcError, normaliseAnswer } from '../src/functions.js';
import { GrpcStatus } from '../src/schema/transcode.js';
import {
  functionBackend, GrpcService, HttpError, MessageController, MessageDelete, MessageGet, MessagePost, MessageRpc,
  reply, restBackend, type RestRequest, type RestRoute,
} from '../src/decorators.js';

const fixture = (name: string) => JSON.parse(readFileSync(new URL(`./fixtures/${name}`, import.meta.url), 'utf8')) as Record<string, unknown>;
const SPEC = new URL('./fixtures/openapi/petstore.json', import.meta.url).pathname;

interface RouteSpec { name: string; method: string; path: string; answer: unknown }
interface Case { name: string; request: { method: string; path: string; contentType?: string; body?: string; bodyBase64?: string }; expect: { status: number; contentType?: string; headers?: Record<string, string>; body?: unknown; text?: string; bodyBase64?: string }; engineMessage?: boolean }

/** The corpus's answers, as handlers. */
function handlerFor(route: RouteSpec): RestRoute['handler'] {
  const a = route.answer as string | Record<string, unknown>;
  return (req: RestRequest) => {
    if (a === 'echo') return { route: route.name, params: req.params, query: req.query, body: req.body ?? null };
    if (a === 'empty') return undefined;
    if (a === 'throw') throw new Error('boom');
    const r = a as { reply?: { status: number; body: unknown; headers: Record<string, string> }; httpError?: [number, string]; grpcError?: [number, string]; text?: string };
    if (r.reply) return reply(r.reply.status, r.reply.body, r.reply.headers);
    if (r.httpError) throw new HttpError(r.httpError[0], r.httpError[1]);
    if (r.grpcError) throw new GrpcError(r.grpcError[0], r.grpcError[1]);
    return r.text;
  };
}

async function run(fn: ReturnType<typeof restBackend>, c: Case) {
  const r = c.request;
  const body = r.bodyBase64 ? Buffer.from(r.bodyBase64, 'base64') : Buffer.from(r.body ?? '', 'utf8');
  return normaliseAnswer(await fn({ method: r.method, path: r.path, headers: r.contentType ? { 'content-type': r.contentType } : {}, body, connectionId: 'c1' }));
}

function check(a: Awaited<ReturnType<typeof run>>, c: Case) {
  expect(a.statusCode, c.name).toBe(c.expect.status);
  if (c.expect.contentType !== undefined) expect(a.headers['content-type'], c.name).toBe(c.expect.contentType);
  for (const [k, v] of Object.entries(c.expect.headers ?? {})) expect(a.headers[k], c.name).toBe(v);
  if (c.expect.text !== undefined) expect(a.body.toString('utf8')).toBe(c.expect.text);
  else if (c.expect.bodyBase64 !== undefined) expect(a.body.toString('base64')).toBe(c.expect.bodyBase64);
  else if (c.expect.body !== undefined) {
    const got = JSON.parse(a.body.toString('utf8')) as Record<string, unknown>;
    if (c.engineMessage) { expect(typeof got.error).toBe('string'); delete got.error; }
    expect(got, c.name).toEqual(c.expect.body);
  } else expect(a.body.length, c.name).toBe(0);
}

describe('REST routing: the shared corpus', () => {
  const corpus = fixture('rest-routes.json') as { routes: RouteSpec[]; cases: Case[] };
  const fn = restBackend(corpus.routes.map((r) => ({ method: r.method, path: r.path, handler: handlerFor(r) })));
  for (const c of corpus.cases) it(c.name, async () => check(await run(fn, c), c));
});

// ── Annotated classes ────────────────────────────────────────────────

const PETS: Record<string, unknown> = { '7': { id: 7, name: 'Rex', tag: 'dog' }, '9': { id: 9, name: 'Tom' } };

@GrpcService({ spec: SPEC, packageName: 'petstore', serviceName: 'PetStore' })
class PetStore {
  private readonly pets = PETS;
  @MessageRpc()
  ShowPetById(message: Record<string, unknown>) {
    const pet = this.pets[String(message.petId)];
    if (!pet) throw new GrpcError(GrpcStatus.NOT_FOUND, 'no such pet');
    return pet;
  }
  @MessageRpc('CreatePet')
  create(message: Record<string, unknown>) {
    if (message.name === 'boom') throw new Error('boom');
    return message;
  }
}

describe('@GrpcService + @MessageRpc', () => {
  const corpus = fixture('function-backends.json') as { cases: Case[] };
  const fn = functionBackend(new PetStore());
  for (const c of corpus.cases) it(`answers as grpcBackend: ${c.name}`, async () => check(await run(fn, c), c));
});

@MessageController('/v1/notes')
class Notes {
  private readonly notes = new Map<string, { id: string; text: string; owner?: string }>([['1', { id: '1', text: 'first' }]]);
  @MessageGet('/{id}')
  show(req: RestRequest) {
    const note = this.notes.get(req.params.id);
    if (!note) throw new HttpError(404, 'no such note');
    return note;
  }
  @MessagePost()
  create(req: RestRequest) {
    const id = String(this.notes.size + 1);
    const note = { id, text: (req.body as { text: string }).text, owner: req.principal?.id };
    this.notes.set(id, note);
    return reply(201, note, { location: `/v1/notes/${id}` });
  }
  @MessageDelete('/{id}')
  @MessagePost('/{id}/delete')
  remove(req: RestRequest) {
    this.notes.delete(req.params.id);
  }
  notAnnotated() { return 'never routed'; }
}

describe('@MessageController', () => {
  const call = (fn: ReturnType<typeof functionBackend>, method: string, path: string, body?: unknown) =>
    Promise.resolve(fn({ method, path, headers: body === undefined ? {} : { 'content-type': 'application/json' }, body: Buffer.from(body === undefined ? '' : JSON.stringify(body)), connectionId: 'c', principal: { id: 'alice' } })).then(normaliseAnswer);

  it('routes under the prefix, calls methods on the instance, and two marks on one method both route', async () => {
    const fn = functionBackend(new Notes());
    const created = await call(fn, 'POST', '/v1/notes', { text: 'hi' });
    expect(created.statusCode).toBe(201);
    expect(created.headers.location).toBe('/v1/notes/2');
    expect(JSON.parse(created.body.toString())).toEqual({ id: '2', text: 'hi', owner: 'alice' });
    expect(JSON.parse((await call(fn, 'GET', '/v1/notes/2')).body.toString())).toMatchObject({ text: 'hi' });
    expect((await call(fn, 'POST', '/v1/notes/2/delete')).statusCode).toBe(204);
    expect((await call(fn, 'GET', '/v1/notes/2')).statusCode).toBe(404);
    expect((await call(fn, 'DELETE', '/v1/notes/1')).statusCode).toBe(204);
    expect((await call(fn, 'GET', '/notAnnotated')).statusCode).toBe(404);
  });

  it('experimentalDecorators (a Nest project) marks the same way', async () => {
    class Legacy {
      hello(req: RestRequest) { return { hello: req.params.name }; }
    }
    // What TypeScript emits under experimentalDecorators: (prototype, key, descriptor).
    MessageGet('/hello/{name}')(Legacy.prototype, 'hello', Object.getOwnPropertyDescriptor(Legacy.prototype, 'hello'));
    MessageController('/legacy')(Legacy);
    const answer = await call(functionBackend(new Legacy()), 'GET', '/legacy/hello/bo');
    expect(JSON.parse(answer.body.toString())).toEqual({ hello: 'bo' });
  });

  it('a class with routes and a gRPC service: the routes first, then the service', async () => {
    @GrpcService({ spec: SPEC, packageName: 'petstore', serviceName: 'PetStore' })
    class Both {
      @MessageGet('/health') health() { return { ok: true }; }
      @MessageRpc() ShowPetById() { return { id: 1, name: 'One' }; }
    }
    const fn = functionBackend(new Both());
    expect(JSON.parse((await call(fn, 'GET', '/health')).body.toString())).toEqual({ ok: true });
    expect(JSON.parse((await call(fn, 'GET', '/pets/1')).body.toString())).toEqual({ id: '1', name: 'One' });
  });

  it('refuses what it cannot serve', () => {
    class Bare { method() { return 1; } }
    expect(() => functionBackend(new Bare())).toThrow(/has no @MessageGet/);
    class NoService { @MessageRpc() ShowPetById() { return {}; } }
    expect(() => functionBackend(new NoService())).toThrow(/needs @GrpcService/);
    @GrpcService({ spec: SPEC, packageName: 'petstore', serviceName: 'PetStore' })
    class Twice { @MessageRpc('ShowPetById') a() { return {}; } @MessageRpc('ShowPetById') b() { return {}; } }
    expect(() => functionBackend(new Twice())).toThrow(/bound twice/);
    @GrpcService({ spec: SPEC, packageName: 'petstore', serviceName: 'PetStore' })
    class Unknown { @MessageRpc() ShowPet() { return {}; } }
    expect(() => functionBackend(new Unknown())).toThrow(/not an rpc of the spec: ShowPet/);
  });
});

describe('end to end', () => {
  let server: StartServerResult;
  beforeAll(async () => {
    server = await startServer({
      port: 0, logPrefix: 'decorators', handlersDir: false,
      backends: { default: 'http://127.0.0.1:9' },
      functions: { notes: functionBackend(new Notes()), pets: functionBackend(new PetStore()) },
      hooks: { name: 'messages', shouldHandle: '/', auth: false, backend: 'notes', messaging: true },
    });
  });
  afterAll(async () => { await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }); });

  it('socket RPCs reach decorated methods', async () => {
    const ws = new WebSocket(`ws://127.0.0.1:${(server.server.address() as AddressInfo).port}/`, 'gatecast.json.v1');
    const frames: unknown[] = [];
    ws.on('message', (d) => frames.push(JSON.parse(String(d))));
    await new Promise<void>((resolve, reject) => { ws.once('open', () => resolve()); ws.once('error', reject); });
    const next = async () => { for (let i = 0; i < 200 && frames.length === 0; i++) await new Promise((r) => setTimeout(r, 10)); return frames.shift(); };
    await next(); // the greeting
    ws.send(JSON.stringify({ _ref: 'a', request: { method: 'GET', path: '/v1/notes/1' } }));
    expect(await next()).toMatchObject({ _ref: 'a', response: { status: 200, body: { id: '1', text: 'first' } } });
    ws.send(JSON.stringify({ _ref: 'b', request: { backend: 'pets', method: 'GET', path: '/pets/7' } }));
    expect(await next()).toMatchObject({ _ref: 'b', response: { status: 200, body: { id: '7', name: 'Rex' } } });
    ws.close();
  });
});
