/**
 * The `codec` stage in either engine (`route-transcode.ts` `Codec`): the same
 * route with `engine: { codec: 'native' }` must serve gRPC clients exactly as
 * the JavaScript one does — the same response bytes, the same request to the
 * backend — and the startup plan must say which one runs.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { createServer, type Server } from 'node:http';
import { mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises';
import { readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { startServer, type StartServerResult } from '../src/server.js';
import { compileOpenApi } from '../src/schema/openapi.js';
import { DescriptorCodec } from '../src/schema/codec.js';
import { frameGrpcMessage } from '../src/schema/transcode.js';
import { nativeBindings } from '../src/native.js';

const SPEC = new URL('./fixtures/openapi/petstore.json', import.meta.url).pathname;
const compiled = compileOpenApi(JSON.parse(readFileSync(SPEC, 'utf8')) as Record<string, unknown>, { packageName: 'petstore', serviceName: 'PetStore' });
const codec = DescriptorCodec.fromDescriptorSet(compiled.descriptorSet);

const seen: string[] = [];
let backend: Server;
let root: string;
const servers: Record<'js' | 'native', { proxy: StartServerResult; port: number; log: string[] }> = {} as never;

beforeAll(async () => {
  backend = createServer((req, res) => {
    let body = '';
    req.on('data', (c: Buffer) => { body += c.toString(); });
    req.on('end', () => {
      seen.push(`${req.method} ${req.url} ${req.headers['content-type'] ?? ''} ${body}`);
      const json = (status: number, value: unknown) => res.writeHead(status, { 'content-type': 'application/json' }).end(JSON.stringify(value));
      if (req.method === 'GET' && req.url === '/pets/7') return json(200, { id: 7, name: 'Rex', tag: 'dog' });
      if (req.method === 'GET' && req.url?.startsWith('/pets?')) return json(200, { pets: [{ id: 7, name: 'Rex' }, { id: 9, name: 'Tom' }] });
      if (req.method === 'POST' && req.url === '/pets') return json(201, JSON.parse(body || '{}'));
      if (req.url === '/pets/teapot') return json(200, 'not a pet');
      json(404, { error: 'no such pet' });
    });
  });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  const backendPort = (backend.address() as { port: number }).port;
  root = await mkdtemp(join(tmpdir(), 'codec-engine-'));
  for (const engine of ['js', 'native'] as const) {
    const dir = join(root, engine);
    await mkdir(dir, { recursive: true });
    await writeFile(join(dir, 'petstore.js'), `export default {
      name: 'petstore', shouldHandle: '/', backend: 'pets', auth: false,
      // Only the codec differs: an unset forwarder would follow it (stickiness).
      engine: { codec: '${engine}', forwarder: 'js' },
      transcode: { spec: ${JSON.stringify(SPEC)}, expose: 'grpc', packageName: 'petstore', serviceName: 'PetStore' },
    };`);
    const log: string[] = [];
    const spy = vi.spyOn(console, 'log').mockImplementation((...args: unknown[]) => { log.push(args.map(String).join(' ')); });
    const proxy = await startServer({
      port: 0, logPrefix: `codec-${engine}`, handlersDir: dir, builtinPlugins: false,
      backends: { pets: `http://127.0.0.1:${backendPort}` },
    });
    await new Promise((r) => setTimeout(r, 20)); // the plan is printed once listening
    spy.mockRestore();
    servers[engine] = { proxy, port: (proxy.server.address() as { port: number }).port, log };
  }
});

afterAll(async () => {
  for (const { proxy } of Object.values(servers)) await new Promise<void>((r) => proxy.server.close(() => r()));
  await new Promise<void>((r) => backend.close(() => r()));
  await rm(root, { recursive: true, force: true });
});

/** One gRPC-Web call; the raw answer, byte for byte. */
async function call(port: number, method: string, frame: Buffer): Promise<[number, string | null, string]> {
  const res = await fetch(`http://127.0.0.1:${port}/petstore.PetStore/${method}`, {
    method: 'POST', headers: { 'content-type': 'application/grpc-web+proto', 'x-grpc-web': '1' }, body: frame,
  });
  return [res.status, res.headers.get('content-type'), Buffer.from(await res.arrayBuffer()).toString('hex')];
}

async function session(port: number): Promise<unknown[]> {
  seen.length = 0;
  const out: unknown[] = [];
  out.push(await call(port, 'ShowPetById', frameGrpcMessage(codec.encode('petstore.ShowPetByIdRequest', { petId: '7' }))));
  out.push(await call(port, 'ListPets', frameGrpcMessage(codec.encode('petstore.ListPetsRequest', { limit: 2 }))));
  out.push(await call(port, 'CreatePet', frameGrpcMessage(codec.encode('petstore.CreatePetRequest', { id: 12, name: 'Kit', tag: 'cat' }))));
  out.push(await call(port, 'ShowPetById', frameGrpcMessage(codec.encode('petstore.ShowPetByIdRequest', { petId: '404' }))));
  // A backend answer the response type cannot hold: INTERNAL, with the engine's own reason.
  const teapot = await call(port, 'ShowPetById', frameGrpcMessage(codec.encode('petstore.ShowPetByIdRequest', { petId: 'teapot' })));
  out.push(['teapot', teapot[0], teapot[1], teapot[2].length > 0]);
  out.push(['backend saw', [...seen]]);
  return out;
}

describe.skipIf(!nativeBindings()?.TranscoderNative)('the codec stage, JavaScript or native', () => {
  it('the plan says which engine each route runs', () => {
    const line = (engine: 'js' | 'native') => servers[engine].log.find((l) => l.includes('codec='));
    expect(line('native')).toMatch(/codec=native forwarder=js/);
    // An all-JavaScript server prints no per-route line; one that does says js.
    expect(line('js') === undefined || /codec=js/.test(line('js')!)).toBe(true);
  });

  it('⚠ the same answers, byte for byte, and the same requests to the backend', async () => {
    // And the native route really runs the Rust codec: its calls are counted.
    const proto = nativeBindings()!.TranscoderNative!.prototype as { grpcToRestRequest: (...a: unknown[]) => unknown; restToGrpcResponse: (...a: unknown[]) => unknown };
    const toRest = vi.spyOn(proto, 'grpcToRestRequest');
    const toGrpc = vi.spyOn(proto, 'restToGrpcResponse');
    const fromJs = await session(servers.js.port);
    expect([toRest.mock.calls.length, toGrpc.mock.calls.length]).toEqual([0, 0]);
    const fromNative = await session(servers.native.port);
    expect(toRest.mock.calls.length).toBe(5);
    expect(toGrpc.mock.calls.length).toBeGreaterThanOrEqual(3);
    toRest.mockRestore();
    toGrpc.mockRestore();
    expect(fromNative).toEqual(fromJs);
  });
});
