/**
 * Route transcoding against the TypeScript gateway (`startServer`) and the
 * Rust one (`gatecast-server`): the same calls — native gRPC over HTTP/2 and
 * gRPC-Web — through one spec to one REST backend, compared byte for byte
 * (status, gRPC headers, trailers, body).
 *
 * Needs the Rust binary: `cargo build -p gatecast-server` at the repository root.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { createServer as createHttpServer, type Server as HttpServer } from 'node:http';
import { connect, type IncomingHttpHeaders } from 'node:http2';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { startServer, type StartServerResult } from '../../src/server.js';
import { compileOpenApi } from '../../src/schema/openapi.js';
import { DescriptorCodec } from '../../src/schema/codec.js';
import { frameGrpcMessage } from '../../src/schema/transcode.js';

const RUST_BIN = new URL('../../../../target/debug/gatecast-server', import.meta.url).pathname;
const rustBuilt = existsSync(RUST_BIN);
const SPEC = new URL('../fixtures/openapi/petstore.json', import.meta.url).pathname;
const OPTIONS = { packageName: 'petstore', serviceName: 'PetStore' };
const codec = DescriptorCodec.fromDescriptorSet(
  compileOpenApi(JSON.parse(readFileSync(SPEC, 'utf8')) as Record<string, unknown>, OPTIONS).descriptorSet,
);

function freePort(): Promise<number> {
  return new Promise((resolve) => {
    const s = createServer();
    s.listen(0, '127.0.0.1', () => {
      const port = (s.address() as { port: number }).port;
      s.close(() => resolve(port));
    });
  });
}

/** What a client can observe, minus what differs by nature (date, ports). */
interface Observed { status: unknown; contentType: unknown; grpcStatus: unknown; grpcMessage: unknown; trailers: Record<string, unknown>; body: string }

async function call(base: string, method: string, contentType: string, frame: Buffer, service = 'petstore.PetStore'): Promise<Observed> {
  const session = connect(base);
  try {
    return await new Promise<Observed>((resolve, reject) => {
      const stream = session.request({ ':method': 'POST', ':path': `/${service}/${method}`, 'content-type': contentType, te: 'trailers' }, { endStream: false });
      let headers: IncomingHttpHeaders = {};
      let trailers: IncomingHttpHeaders = {};
      const chunks: Buffer[] = [];
      stream.on('response', (h) => { headers = h; });
      stream.on('trailers', (t) => { trailers = t; });
      stream.on('data', (c: Buffer) => chunks.push(c));
      stream.on('end', () => resolve({
        status: headers[':status'],
        contentType: headers['content-type'],
        grpcStatus: headers['grpc-status'],
        grpcMessage: headers['grpc-message'],
        trailers: { ...trailers },
        body: Buffer.concat(chunks).toString('hex'),
      }));
      stream.on('error', reject);
      stream.end(frame);
    });
  } finally {
    session.close();
  }
}

describe.skipIf(!rustBuilt)('route transcoding — the same calls against TypeScript and Rust', () => {
  let backend: HttpServer;
  let ts: StartServerResult;
  let rust: ChildProcess;
  let tsBase: string;
  let rustBase: string;
  let dir: string;

  beforeAll(async () => {
    backend = createHttpServer((req, res) => {
      let body = '';
      req.on('data', (c: Buffer) => { body += c.toString(); });
      req.on('end', () => {
        const json = (status: number, value: unknown) => res.writeHead(status, { 'content-type': 'application/json' }).end(JSON.stringify(value));
        if (req.method === 'GET' && req.url === '/pets/7') return json(200, { id: 7, name: 'Rex', tag: 'dog' });
        if (req.method === 'POST' && req.url === '/pets') return json(201, JSON.parse(body || '{}'));
        json(404, { error: 'no such pet' });
      });
    });
    const backendPort = await new Promise<number>((r) => backend.listen(0, '127.0.0.1', () => r((backend.address() as { port: number }).port)));

    dir = mkdtempSync(join(tmpdir(), 'gatecast-transcode-parity-'));
    writeFileSync(join(dir, 'petstore.js'), `export default {
      shouldHandle: '/', backend: 'pets', auth: false,
      transcode: { spec: ${JSON.stringify(SPEC)}, expose: 'grpc', packageName: 'petstore', serviceName: 'PetStore' },
    };`);
    // Native gRPC clients speak plaintext HTTP/2 (prior knowledge), opt-in in both runtimes.
    ts = await startServer({ h2c: true, port: 0, logPrefix: 'transcode-parity-ts', handlersDir: dir, builtinPlugins: false, backends: { pets: `http://127.0.0.1:${backendPort}` } });
    tsBase = `http://127.0.0.1:${(ts.server.address() as { port: number }).port}`;

    const port = await freePort();
    const config = join(dir, 'proxy.json');
    writeFileSync(config, JSON.stringify({
      port,
      h2c: true,
      backend: `127.0.0.1:${backendPort}`,
      backends: { pets: `127.0.0.1:${backendPort}` },
      routes: [{ name: 'petstore', path: '/', backend: 'pets', transcode: { spec: SPEC, expose: 'grpc', packageName: 'petstore', serviceName: 'PetStore' } }],
    }));
    rust = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
    await new Promise<void>((resolve, reject) => {
      const t = setTimeout(() => reject(new Error('gatecast-server did not start')), 10_000);
      rust.stdout!.on('data', (chunk: Buffer) => {
        if (chunk.toString().includes('listening on tcp')) { clearTimeout(t); resolve(); }
      });
      rust.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}`)));
    });
    rustBase = `http://127.0.0.1:${port}`;
  }, 20_000);

  afterAll(async () => {
    rust?.kill();
    await ts?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    backend?.close();
    if (dir) rmSync(dir, { recursive: true, force: true });
  });

  const frames = {
    show: () => frameGrpcMessage(codec.encode('petstore.ShowPetByIdRequest', { petId: '7' })),
    create: () => frameGrpcMessage(codec.encode('petstore.CreatePetRequest', { id: 12, name: 'Kit' })),
    missing: () => frameGrpcMessage(codec.encode('petstore.ShowPetByIdRequest', { petId: '404' })),
    empty: () => frameGrpcMessage(Buffer.alloc(0)),
  };
  const cases: Array<[string, string, string, keyof typeof frames]> = [
    ['native: ShowPetById', 'ShowPetById', 'application/grpc', 'show'],
    ['native: CreatePet (a body)', 'CreatePet', 'application/grpc', 'create'],
    ['native: a backend 404', 'ShowPetById', 'application/grpc', 'missing'],
    ['native: an unknown method', 'Nope', 'application/grpc', 'empty'],
    ['native: a streaming rpc', 'WatchPets', 'application/grpc', 'empty'],
    ['gRPC-Web: ShowPetById', 'ShowPetById', 'application/grpc-web+proto', 'show'],
    ['gRPC-Web: a backend 404', 'ShowPetById', 'application/grpc-web+proto', 'missing'],
  ];

  for (const [name, method, contentType, frame] of cases) {
    it(`${name}: the same answer, byte for byte`, async () => {
      const fromTs = await call(tsBase, method, contentType, frames[frame]());
      const fromRust = await call(rustBase, method, contentType, frames[frame]());
      expect(fromTs).toEqual(fromRust);
    });
  }
});

/**
 * What a BACKEND receives: the golden corpus's gRPC → REST requests through
 * both runtimes, recorded at a REST backend and compared as TEXT — method,
 * URL and body, key order included — with each other and with the corpus.
 * The answers above could not show this: a Rust body that moved its last key
 * into a path parameter's place (fixed 1e5ea78) reached backends unnoticed.
 */
describe.skipIf(!rustBuilt)('route transcoding — what the backend receives, both runtimes', () => {
  const GOLDEN = new URL('../fixtures/transcode-golden/', import.meta.url);
  const corpus = JSON.parse(readFileSync(new URL('corpus.json', GOLDEN), 'utf8')) as {
    options: { packageName: string; serviceName: string };
    grpcToRestRequest: { name: string; rpc: string; frame: string; expect: { method: string; path: string; body: unknown } }[];
  };
  const spec = fileURLToPath(new URL('spec.json', GOLDEN));
  const transcode = { spec, expose: 'grpc', ...corpus.options };
  const received: string[] = [];
  let backend: HttpServer;
  let ts: StartServerResult;
  let rust: ChildProcess;
  let tsBase: string;
  let rustBase: string;
  let dir: string;

  beforeAll(async () => {
    backend = createHttpServer((req, res) => {
      let body = '';
      req.on('data', (c: Buffer) => { body += c.toString(); });
      req.on('end', () => {
        received.push(`${req.method} ${req.url} ${body}`);
        res.writeHead(200, { 'content-type': 'application/json' }).end('{}');
      });
    });
    const backendPort = await new Promise<number>((r) => backend.listen(0, '127.0.0.1', () => r((backend.address() as { port: number }).port)));
    dir = mkdtempSync(join(tmpdir(), 'gatecast-transcode-backend-'));
    writeFileSync(join(dir, 'golden.js'), `export default { shouldHandle: '/', backend: 'items', auth: false, transcode: ${JSON.stringify(transcode)} };`);
    ts = await startServer({ h2c: true, port: 0, logPrefix: 'transcode-backend-ts', handlersDir: dir, builtinPlugins: false, backends: { items: `http://127.0.0.1:${backendPort}` } });
    tsBase = `http://127.0.0.1:${(ts.server.address() as { port: number }).port}`;
    const port = await freePort();
    const config = join(dir, 'proxy.json');
    writeFileSync(config, JSON.stringify({
      port, h2c: true, backend: `127.0.0.1:${backendPort}`, backends: { items: `127.0.0.1:${backendPort}` },
      routes: [{ name: 'golden', path: '/', backend: 'items', transcode }],
    }));
    rust = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
    await new Promise<void>((resolve, reject) => {
      const t = setTimeout(() => reject(new Error('gatecast-server did not start')), 10_000);
      rust.stdout!.on('data', (chunk: Buffer) => {
        if (chunk.toString().includes('listening on tcp')) { clearTimeout(t); resolve(); }
      });
      rust.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}`)));
    });
    rustBase = `http://127.0.0.1:${port}`;
  }, 20_000);

  afterAll(async () => {
    rust?.kill();
    await ts?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    backend?.close();
    if (dir) rmSync(dir, { recursive: true, force: true });
  });

  for (const c of corpus.grpcToRestRequest) {
    it(`${c.name}: the same request text reaches the backend`, async () => {
      const frame = Buffer.from(c.frame, 'hex');
      const service = `${corpus.options.packageName}.${corpus.options.serviceName}`;
      received.length = 0;
      await call(tsBase, c.rpc, 'application/grpc', frame, service);
      await call(rustBase, c.rpc, 'application/grpc', frame, service);
      const body = c.expect.body === null ? '' : JSON.stringify(c.expect.body);
      expect(received).toEqual([`${c.expect.method} ${c.expect.path} ${body}`, `${c.expect.method} ${c.expect.path} ${body}`]);
    });
  }
});
