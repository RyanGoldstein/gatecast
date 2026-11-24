import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { createServer, request as httpReq, IncomingHttpHeaders, Server } from 'node:http';
import { startServer, type StartServerResult } from '../src/server.js';
import { next, respond } from '../src/hooks.js';

// Twin of gatecast-native's `response_headers_are_set_on_EVERY_response`
// (crates/gatecast-proxy/tests/rust_handlers.rs).

function get(port: number, path: string) {
  return new Promise<{ statusCode: number; headers: IncomingHttpHeaders }>((resolve, reject) => {
    httpReq({ hostname: '127.0.0.1', port, path }, (res) => {
      res.resume();
      res.on('end', () => resolve({ statusCode: res.statusCode ?? 0, headers: res.headers }));
    }).on('error', reject).end();
  });
}

let backend: Server;
let proxy: StartServerResult;
let port: number;

beforeAll(async () => {
  backend = createServer((_req, res) => {
    // A backend naming the same header must not leak through.
    res.writeHead(200, { 'Content-Type': 'text/plain', 'X-Build': 'backend' });
    res.end('plain');
  });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  const backendPort = (backend.address() as { port: number }).port;

  proxy = await startServer({
    port: 0,
    logPrefix: 'response-headers',
    handlersDir: false,
    builtinPlugins: false,
    backends: { default: `http://127.0.0.1:${backendPort}` },
    hooks: {
      onRequest: (req) =>
        req.url === '/answer'
          ? respond(200, Buffer.from('answered'), { 'content-type': 'text/plain', 'x-build': 'route' })
          : next,
    },
    denyPaths: ['/refused'],
    responseHeaders: { 'x-build': '1.2.3-45' },
  });
  port = (proxy.server.address() as { port: number }).port;
});

afterAll(async () => {
  await new Promise<void>((r) => proxy.server.close(() => r()));
  await new Promise<void>((r) => backend.close(() => r()));
});

describe('responseHeaders', () => {
  it('is set on EVERY response, replacing a same-named header', async () => {
    for (const [path, status] of [
      ['/plain', 200], // forwarded
      ['/answer', 200], // answered by the route
      ['/refused', 404], // refused by the path filter
    ] as const) {
      const res = await get(port, path);
      expect(res.statusCode, path).toBe(status);
      expect(res.headers['x-build'], path).toBe('1.2.3-45');
    }
  });

  it('refuses an invalid header at start', async () => {
    await expect(startServer({
      port: 0,
      handlersDir: false,
      builtinPlugins: false,
      responseHeaders: { 'bad header': 'x' },
    })).rejects.toThrow(/bad header/);
  });
});
