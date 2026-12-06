/**
 * `transcode: { expose: 'rest' }` (docs/TRANSCODING.md): a gRPC backend
 * implementing the service an OpenAPI spec compiles to, served to REST
 * clients. Each REST call becomes its rpc's message and goes to the backend as
 * native gRPC over HTTP/2; the answer comes back as the operation's JSON, a
 * non-OK status as its HTTP status. The same calls against `gatecast-server`
 * (Rust), when built, must answer the same.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createServer as createHttp2Server, type Http2Server } from 'node:http2';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createServer as createNetServer, type AddressInfo } from 'node:net';
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync } from 'node:fs';
import { startServer, type StartServerResult } from '../src/server.js';
import { compileOpenApi } from '../src/schema/openapi.js';
import { DescriptorCodec } from '../src/schema/codec.js';
import { frameGrpcMessage, unframeGrpcMessage } from '../src/schema/transcode.js';

const SPEC = new URL('./fixtures/openapi/petstore.json', import.meta.url).pathname;
const compiled = compileOpenApi(JSON.parse(readFileSync(SPEC, 'utf8')) as Record<string, unknown>, { packageName: 'petstore', serviceName: 'PetStore' });
const codec = DescriptorCodec.fromDescriptorSet(compiled.descriptorSet);
const rules = new Map(compiled.httpRules.map((r) => [`/${r.service}/${r.rpc}`, r]));
const PETS: Record<string, { id: number; name: string; tag?: string }> = { '7': { id: 7, name: 'Rex', tag: 'dog' }, '9': { id: 9, name: 'Tom' } };

/** What the gRPC backend received: the path, its content type, the decoded message. */
const calls: { path: string; contentType: string; te: string; message: unknown }[] = [];
let grpc: Http2Server;
let proxy: StartServerResult;
let base: string;
let dir: string;

beforeAll(async () => {
  grpc = createHttp2Server();
  grpc.on('stream', (stream, headers) => {
    const chunks: Buffer[] = [];
    stream.on('data', (c: Buffer) => chunks.push(c));
    stream.on('end', () => {
      const path = String(headers[':path']);
      const rule = rules.get(path)!;
      const message = codec.decode(rule.requestType, unframeGrpcMessage(Buffer.concat(chunks)).message) as Record<string, unknown>;
      calls.push({ path, contentType: String(headers['content-type']), te: String(headers.te), message });
      const ok = (value: unknown) => {
        stream.respond({ ':status': 200, 'content-type': 'application/grpc' }, { waitForTrailers: true });
        stream.on('wantTrailers', () => stream.sendTrailers({ 'grpc-status': '0' }));
        stream.end(frameGrpcMessage(codec.encode(rule.responseType, { result: value })));
      };
      if (rule.rpc === 'ShowPetById') {
        const pet = PETS[String(message.petId)];
        if (pet) return ok(pet);
        // Trailers-only: the status rides in the headers.
        return stream.respond({ ':status': 200, 'content-type': 'application/grpc', 'grpc-status': '5', 'grpc-message': 'no%20such%20pet' }, { endStream: true });
      }
      if (rule.rpc === 'ListPets') return ok({ pets: Object.values(PETS).slice(0, Number(message.limit ?? 10)) });
      if (rule.rpc === 'CreatePet') return ok(message);
      stream.respond({ ':status': 200, 'content-type': 'application/grpc', 'grpc-status': '12' }, { endStream: true });
    });
  });
  await new Promise<void>((r) => grpc.listen(0, '127.0.0.1', r));
  dir = mkdtempSync(join(tmpdir(), 'gc-expose-rest-'));
  writeFileSync(join(dir, 'petstore.js'), `export default { name: 'petstore', shouldHandle: '/', auth: false, backend: 'pets',
    transcode: { spec: ${JSON.stringify(SPEC)}, expose: 'rest', packageName: 'petstore', serviceName: 'PetStore' } };`);
  proxy = await startServer({
    port: 0, logPrefix: 'expose-rest', handlersDir: dir,
    backends: { pets: `http://127.0.0.1:${(grpc.address() as AddressInfo).port}` },
  });
  base = `http://127.0.0.1:${(proxy.server.address() as AddressInfo).port}`;
});

afterAll(async () => {
  await proxy.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  await new Promise<void>((r) => grpc.close(() => r()));
  rmSync(dir, { recursive: true, force: true });
});

const call = async (path: string, init?: RequestInit) => {
  const res = await fetch(`${base}${path}`, init);
  return { status: res.status, type: res.headers.get('content-type'), body: await res.json() as unknown };
};

describe("transcode expose: 'rest' — a gRPC backend for REST clients", () => {
  it('⚠ a path parameter: the rpc called over HTTP/2 as native gRPC; the answer unwrapped', async () => {
    const before = calls.length;
    const r = await call('/pets/7');
    // int64 travels as a JSON string (proto3 JSON), as the other direction documents.
    expect(r).toEqual({ status: 200, type: 'application/json', body: { id: '7', name: 'Rex', tag: 'dog' } });
    expect(calls.slice(before)).toEqual([{ path: '/petstore.PetStore/ShowPetById', contentType: 'application/grpc', te: 'trailers', message: { petId: '7' } }]);
  });

  it('a non-OK status (trailers-only) is its HTTP status, with the message', async () => {
    expect(await call('/pets/42')).toEqual({ status: 404, type: 'application/json', body: { error: 'no such pet', code: 5 } });
  });

  it('the query and the body become the message', async () => {
    const list = await call('/pets?limit=1');
    expect(list.status).toBe(200);
    expect((list.body as { pets: unknown[] }).pets).toHaveLength(1);
    expect(calls.at(-1)!.message).toEqual({ limit: 1 });
    const created = await call('/pets', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ id: 3, name: 'Kit' }) });
    expect(created.status).toBe(200);
    expect(calls.at(-1)!.message).toMatchObject({ name: 'Kit' });
  });

  it('a path matching no operation is 404 and bad JSON is 400, neither reaching the backend', async () => {
    const before = calls.length;
    expect((await call('/nope')).status).toBe(404);
    expect((await call('/pets', { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{' })).status).toBe(400);
    expect(calls.length).toBe(before);
  });
});

const RUST_BIN = new URL('../../../target/debug/gatecast-server', import.meta.url).pathname;

describe.skipIf(!existsSync(RUST_BIN))("transcode expose: 'rest' — gatecast-server (Rust) answers the same", () => {
  let child: ChildProcess;
  let rustBase = '';
  let rustDir = '';

  beforeAll(async () => {
    const port = await new Promise<number>((resolve) => {
      const probe = createNetServer();
      probe.listen(0, '127.0.0.1', () => { const p = (probe.address() as AddressInfo).port; probe.close(() => resolve(p)); });
    });
    rustDir = mkdtempSync(join(tmpdir(), 'gc-expose-rest-rs-'));
    const config = join(rustDir, 'proxy.json');
    const pets = `127.0.0.1:${(grpc.address() as AddressInfo).port}`;
    writeFileSync(config, JSON.stringify({
      port, backend: pets, backends: { pets },
      routes: [{ name: 'petstore', path: '/', auth: false, backend: 'pets',
        transcode: { spec: SPEC, expose: 'rest', packageName: 'petstore', serviceName: 'PetStore' } }],
    }));
    child = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
    await new Promise<void>((resolve, reject) => {
      const t = setTimeout(() => reject(new Error('gatecast-server did not start')), 10_000);
      child.stdout!.on('data', (c: Buffer) => { if (c.toString().includes('listening on tcp')) { clearTimeout(t); resolve(); } });
      child.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}`)));
    });
    rustBase = `http://127.0.0.1:${port}`;
  }, 20_000);

  afterAll(() => {
    child?.kill();
    if (rustDir) rmSync(rustDir, { recursive: true, force: true });
  });

  it('⚠ the same answers, and the gRPC backend received the same messages', async () => {
    const script: [string, RequestInit?][] = [
      ['/pets/7'], ['/pets/42'], ['/pets?limit=1'],
      ['/pets', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ id: 3, name: 'Kit' }) }],
      ['/nope'], ['/pets', { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{' }],
    ];
    const run = async (at: string) => {
      const out: unknown[] = [];
      for (const [path, init] of script) {
        const before = calls.length;
        const res = await fetch(`${at}${path}`, init);
        const body = await res.json() as Record<string, unknown>;
        // Error texts from a decoder are each runtime's own; the shape and status are not.
        out.push([res.status, res.headers.get('content-type'), res.status === 400 ? Object.keys(body) : body, calls.slice(before)]);
      }
      return out;
    };
    const fromTs = await run(base);
    const fromRust = await run(rustBase);
    expect(fromRust).toEqual(fromTs);
  });
});
