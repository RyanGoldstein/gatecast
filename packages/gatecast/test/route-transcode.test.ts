import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { createServer, Server } from 'node:http';
import { mkdtemp, writeFile, mkdir, rm } from 'node:fs/promises';
import { readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { startServer, type StartServerResult } from '../src/server.js';
import { compileOpenApi } from '../src/schema/openapi.js';
import { DescriptorCodec } from '../src/schema/codec.js';
import { frameGrpcMessage, GrpcStatus } from '../src/schema/transcode.js';
import { decodeText, encodeText, parseResponse } from '../src/schema/grpc-web.js';

/**
 * 33-7's exit test: ONE OpenAPI spec, ONE REST backend, and through one route
 * both a REST client and gRPC-Web clients. The Rust twin is
 * `crates/gatecast-proxy/tests/route_transcode.rs`.
 */
const SPEC = new URL('./fixtures/openapi/petstore.json', import.meta.url).pathname;
const OPTIONS = { packageName: 'petstore', serviceName: 'PetStore' };
const compiled = compileOpenApi(JSON.parse(readFileSync(SPEC, 'utf8')) as Record<string, unknown>, OPTIONS);
const codec = DescriptorCodec.fromDescriptorSet(compiled.descriptorSet);

const PETS: Record<string, { id: number; name: string; tag?: string }> = {
  '7': { id: 7, name: 'Rex', tag: 'dog' },
  '9': { id: 9, name: 'Tom' },
};
const seen: Array<{ method: string; url: string; body: string; contentType?: string }> = [];

let backend: Server;
let proxy: StartServerResult;
let port: number;
let root: string;

beforeAll(async () => {
  backend = createServer((req, res) => {
    let body = '';
    req.on('data', (c: Buffer) => { body += c.toString(); });
    req.on('end', () => {
      seen.push({ method: req.method!, url: req.url!, body, contentType: req.headers['content-type'] });
      const url = new URL(req.url!, 'http://x');
      const json = (status: number, value: unknown) => res.writeHead(status, { 'content-type': 'application/json' }).end(JSON.stringify(value));
      if (req.method === 'GET' && url.pathname === '/pets') {
        const limit = Number(url.searchParams.get('limit') ?? 10);
        return json(200, { pets: Object.values(PETS).slice(0, limit) });
      }
      if (req.method === 'POST' && url.pathname === '/pets') return json(201, JSON.parse(body || '{}'));
      const m = /^\/pets\/([^/]+)$/.exec(url.pathname);
      if (req.method === 'GET' && m) return PETS[m[1]] ? json(200, PETS[m[1]]) : json(404, { error: 'no such pet' });
      json(404, {});
    });
  });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  const backendPort = (backend.address() as { port: number }).port;

  root = await mkdtemp(join(tmpdir(), 'route-transcode-'));
  const handlersDir = join(root, 'handlers');
  await mkdir(handlersDir, { recursive: true });
  await writeFile(join(handlersDir, 'petstore.js'), `export default {
    shouldHandle: '/', backend: 'pets', auth: false,
    transcode: { spec: ${JSON.stringify(SPEC)}, expose: 'grpc', packageName: 'petstore', serviceName: 'PetStore' },
  };`);
  proxy = await startServer({
    port: 0, logPrefix: 'route-transcode', handlersDir, builtinPlugins: false,
    backends: { pets: `http://127.0.0.1:${backendPort}` },
  });
  port = (proxy.server.address() as { port: number }).port;
});

afterAll(async () => {
  await new Promise<void>((r) => proxy.server.close(() => r()));
  await new Promise<void>((r) => backend.close(() => r()));
  await rm(root, { recursive: true, force: true });
});

async function grpcWeb(method: string, requestType: string, message: object, responseType: string, text = false) {
  const frame = frameGrpcMessage(codec.encode(requestType, message));
  const res = await fetch(`http://127.0.0.1:${port}/petstore.PetStore/${method}`, {
    method: 'POST',
    headers: { 'content-type': text ? 'application/grpc-web-text' : 'application/grpc-web+proto', 'x-grpc-web': '1' },
    body: text ? encodeText(frame) : frame,
  });
  const raw = Buffer.from(await res.arrayBuffer());
  const parsed = parseResponse(text ? decodeText(raw.toString('latin1')) : raw);
  return {
    http: res.status,
    contentType: res.headers.get('content-type'),
    status: parsed.trailers.status,
    message: parsed.trailers.message,
    replies: parsed.messages.map((m) => codec.decode(responseType, m)),
  };
}

describe('one spec, one REST backend, two kinds of client', () => {
  it('a REST client passes through untouched', async () => {
    const res = await fetch(`http://127.0.0.1:${port}/pets/7`);
    expect(res.status).toBe(200);
    expect(await res.json()).toEqual(PETS['7']);
  });

  it('gRPC-Web ShowPetById → GET /pets/{petId} → a Pet message', async () => {
    const r = await grpcWeb('ShowPetById', 'petstore.ShowPetByIdRequest', { petId: '7' }, 'petstore.ShowPetByIdResponse');
    expect(r).toMatchObject({ http: 200, status: GrpcStatus.OK, contentType: 'application/grpc-web+proto' });
    expect(r.replies).toEqual([{ result: expect.objectContaining({ id: '7', name: 'Rex', tag: 'dog' }) }]);
    expect(seen.at(-1)).toMatchObject({ method: 'GET', url: '/pets/7' });
  });

  it('query parameters and the text encoding: ListPets(limit 1) → GET /pets?limit=1', async () => {
    const r = await grpcWeb('ListPets', 'petstore.ListPetsRequest', { limit: 1 }, 'petstore.ListPetsResponse', true);
    expect(r.status).toBe(GrpcStatus.OK);
    expect(r.contentType).toBe('application/grpc-web-text');
    expect((r.replies[0] as { result: { pets: unknown[] } }).result.pets).toHaveLength(1);
    expect(seen.at(-1)).toMatchObject({ method: 'GET', url: '/pets?limit=1' });
  });

  it('a body: CreatePet → POST /pets with JSON', async () => {
    const r = await grpcWeb('CreatePet', 'petstore.CreatePetRequest', { id: 12, name: 'Kit' }, 'petstore.CreatePetResponse');
    expect(r.status).toBe(GrpcStatus.OK);
    expect(r.replies[0]).toMatchObject({ result: { id: '12', name: 'Kit' } });
    expect(seen.at(-1)).toMatchObject({ method: 'POST', url: '/pets', contentType: 'application/json' });
    // proto3's JSON mapping writes int64 as a STRING (JSON numbers cannot hold
    // 64 bits safely) — what Envoy's transcoder does too.
    expect(JSON.parse(seen.at(-1)!.body)).toMatchObject({ id: '12', name: 'Kit' });
  });

  it('a backend 404 becomes NOT_FOUND, still HTTP 200 as gRPC-Web requires', async () => {
    const r = await grpcWeb('ShowPetById', 'petstore.ShowPetByIdRequest', { petId: '404' }, 'petstore.ShowPetByIdResponse');
    expect(r).toMatchObject({ http: 200, status: GrpcStatus.NOT_FOUND, replies: [] });
  });

  it('a streaming rpc and an unknown method answer UNIMPLEMENTED without reaching the backend', async () => {
    const before = seen.length;
    expect((await grpcWeb('WatchPets', 'petstore.WatchPetsRequest', {}, 'petstore.Pet')).status).toBe(GrpcStatus.UNIMPLEMENTED);
    expect((await grpcWeb('Nope', 'petstore.WatchPetsRequest', {}, 'petstore.Pet')).status).toBe(GrpcStatus.UNIMPLEMENTED);
    expect(seen.length).toBe(before);
  });
});

describe('start-up', () => {
  it('a spec that does not compile fails the start, naming the route', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'route-transcode-bad-'));
    try {
      await mkdir(join(dir, 'handlers'));
      await writeFile(join(dir, 'handlers', 'bad.js'), `export default {
        name: 'bad', shouldHandle: '/', backend: 'x',
        transcode: { spec: ${JSON.stringify(SPEC)}, expose: 'grpc', packageName: 'petstore', serviceName: 'Pets' },
      };`);
      await expect(startServer({ port: 0, logPrefix: 'bad', handlersDir: join(dir, 'handlers'), builtinPlugins: false, backends: { x: 'http://127.0.0.1:9' } }))
        .rejects.toThrow(/route bad: transcode spec does not compile/);
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });
});
