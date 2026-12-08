/**
 * HTTP/2 with prior knowledge (h2c, what gRPC clients send) against the
 * TypeScript gateway (`startServer`) and the Rust one (`gatecast-server`),
 * compared answer for answer. Rust's listener has served HTTP/2 since 0.1.0;
 * TypeScript's since `src/http2.ts`.
 *
 * Needs the Rust binary: `cargo build -p gatecast-server` at the repository root.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { createServer as createHttpServer, type Server as HttpServer } from 'node:http';
import { connect, type IncomingHttpHeaders } from 'node:http2';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { startServer, type StartServerResult } from '../../src/server.js';

const RUST_BIN = new URL('../../../../target/debug/gatecast-server', import.meta.url).pathname;
const rustBuilt = existsSync(RUST_BIN);

function freePort(): Promise<number> {
  return new Promise((resolve) => {
    const s = createServer();
    s.listen(0, '127.0.0.1', () => {
      const port = (s.address() as { port: number }).port;
      s.close(() => resolve(port));
    });
  });
}

interface Answer { status: number; contentType: string; connection: unknown; body: string }

async function call(base: string, headers: Record<string, string>, body?: Buffer): Promise<Answer> {
  const session = connect(base);
  try {
    return await new Promise<Answer>((resolve, reject) => {
      const stream = session.request(headers, { endStream: body === undefined });
      let response: IncomingHttpHeaders = {};
      let text = '';
      stream.on('response', (h) => { response = h; });
      stream.on('data', (c: Buffer) => { text += c.toString(); });
      stream.on('end', () => resolve({
        status: Number(response[':status']),
        contentType: String(response['content-type'] ?? ''),
        connection: response.connection,
        body: text,
      }));
      stream.on('error', reject);
      if (body !== undefined) stream.end(body);
    });
  } finally {
    session.close();
  }
}

describe.skipIf(!rustBuilt)('HTTP/2 prior knowledge — the same calls against TypeScript and Rust', () => {
  let echo: HttpServer;
  let ts: StartServerResult;
  let rust: ChildProcess;
  let tsBase: string;
  let rustBase: string;
  let dir: string | undefined;

  beforeAll(async () => {
    echo = createHttpServer((req, res) => {
      let bytes = 0;
      req.on('data', (c: Buffer) => { bytes += c.length; });
      req.on('end', () => {
        const pseudo = Object.keys(req.headers).filter((name) => name.startsWith(':'));
        const status = req.url === '/missing' ? 404 : 200;
        // Connection-specific headers, as an HTTP/1.1 backend sends them.
        res.writeHead(status, { 'content-type': 'application/json', connection: 'keep-alive' });
        res.end(JSON.stringify({ method: req.method, path: req.url, bytes, pseudo }));
      });
    });
    const echoPort = await new Promise<number>((r) => echo.listen(0, '127.0.0.1', () => r((echo.address() as { port: number }).port)));

    ts = await startServer({
      // Plaintext HTTP/2 (prior knowledge) is opt-in, in both runtimes.
      h2c: true,
      port: 0,
      logPrefix: 'h2-parity-ts',
      handlersDir: false,
      // The fall-through route to the default backend, as the other parity suites use.
      hooks: { messaging: true },
      builtinPlugins: false,
      backends: { default: `http://127.0.0.1:${echoPort}` },
    });
    tsBase = `http://127.0.0.1:${(ts.server.address() as { port: number }).port}`;

    const port = await freePort();
    dir = mkdtempSync(join(tmpdir(), 'gatecast-h2-parity-'));
    const config = join(dir, 'proxy.json');
    writeFileSync(config, JSON.stringify({ port, backend: `127.0.0.1:${echoPort}`, h2c: true }));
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
    echo?.close();
    if (dir) rmSync(dir, { recursive: true, force: true });
  });

  const cases: Array<[string, Record<string, string>, Buffer | undefined]> = [
    ['a GET with a query', { ':method': 'GET', ':path': '/things?x=1' }, undefined],
    ['a POST with a 256 KiB body', { ':method': 'POST', ':path': '/upload', 'content-type': 'application/octet-stream' }, Buffer.alloc(256 * 1024, 3)],
    ['a backend 404', { ':method': 'GET', ':path': '/missing' }, undefined],
  ];

  for (const [name, headers, body] of cases) {
    it(`${name}: the same answer from both`, async () => {
      const fromTs = await call(tsBase, headers, body);
      const fromRust = await call(rustBase, headers, body);
      expect(fromTs).toEqual(fromRust);
      // And the answer is the backend's, untouched by HTTP/2.
      expect(JSON.parse(fromTs.body)).toMatchObject({ method: headers[':method'], path: headers[':path'], bytes: body?.length ?? 0, pseudo: [] });
      expect(fromTs.connection).toBeUndefined();
    });
  }
});
