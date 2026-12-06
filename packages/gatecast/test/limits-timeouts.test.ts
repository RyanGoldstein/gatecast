/**
 * Timeouts and size limits (`docs/LIMITS.md` §4, §5), on the JavaScript
 * listener and the native one (routes served in Rust):
 * - a backend that never answers is 504 after `timeouts.backendHeadersMs`,
 *   with the same body in both, and counted as `backend_timeout`;
 * - ⚠ a client that never finishes its headers is cut off after
 *   `timeouts.headersMs` (slowloris);
 * - a request head over `maxHeaderBytes` is 431;
 * - a WebSocket message over `websocket.maxMessageBytes` closes with 1009;
 * - a control-endpoint body over 1 MiB is 413 (it was unbounded in TypeScript).
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { createServer, request as httpRequest, type Server } from 'node:http';
import { connect } from 'node:net';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { WebSocket } from 'ws';
import { startServer, type StartServerOptions, type StartServerResult } from '../src/server.js';
import { nativeAvailable } from '../src/native.js';

let backend: Server;
let dir: string;
let options: StartServerOptions;
const started: StartServerResult[] = [];

beforeAll(async () => {
  // `/hang` is never answered.
  backend = createServer((req, res) => {
    req.resume();
    if (req.url?.startsWith('/hang')) return;
    req.on('end', () => res.end('ok'));
  });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  dir = mkdtempSync(join(tmpdir(), 'gatecast-limits-'));
  const routes = join(dir, 'routes');
  mkdirSync(routes);
  writeFileSync(join(routes, 'hang.js'), `export default { name: 'hang', shouldHandle: '/hang', backend: 'web', auth: false };`);
  writeFileSync(join(routes, 'open.js'), `export default { name: 'open', shouldHandle: '/open', backend: 'web', auth: false };`);
  writeFileSync(join(routes, 'rooms.js'), `export default { name: 'rooms', shouldHandle: '/rooms', backend: 'web', auth: false, messaging: true };`);
  options = {
    port: 0, handlersDir: routes,
    backends: { web: `http://127.0.0.1:${(backend.address() as AddressInfo).port}` },
    timeouts: { headersMs: 500, backendHeadersMs: 300 },
    maxHeaderBytes: 8 * 1024,
    websocket: { maxMessageBytes: 1000 },
  };
});

afterAll(async () => {
  for (const s of started) await s.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  backend.closeAllConnections();
  await new Promise<void>((r) => backend.close(() => r()));
  rmSync(dir, { recursive: true, force: true });
});

const portOf = (s: StartServerResult) => (s.server.address() as AddressInfo).port;

function send(server: StartServerResult, method: string, path: string, headers: Record<string, string> = {}, body?: Buffer | string): Promise<{ status: number; body: string }> {
  return new Promise((resolve, reject) => {
    const req = httpRequest({ host: '127.0.0.1', port: portOf(server), method, path, agent: false, headers }, (res) => {
      let text = '';
      res.on('data', (c: Buffer) => { text += c.toString(); });
      res.on('end', () => resolve({ status: res.statusCode!, body: text }));
    });
    req.on('error', reject);
    req.end(body);
  });
}

const engines = nativeAvailable() ? (['javascript', 'native'] as const) : (['javascript'] as const);

describe.each(engines)('limits (%s listener)', (engine) => {
  let server: StartServerResult;

  beforeAll(async () => {
    const log = vi.spyOn(console, 'log');
    try {
      server = await startServer({ ...options, logPrefix: `limits-${engine}`, ...(engine === 'native' ? { listener: { engine: 'native' as const } } : {}) });
      if (engine === 'native') expect(log.mock.calls.map((c) => String(c[0])).join('\n')).toMatch(/served in Rust: .*hang/);
    } finally {
      log.mockRestore();
    }
    started.push(server);
  });

  it('a backend that never answers: 504 after backendHeadersMs, the same body', async () => {
    const began = Date.now();
    const reply = await send(server, 'GET', '/hang/x');
    expect(reply.status).toBe(504);
    expect(JSON.parse(reply.body)).toEqual({ error: 'backend did not respond within 300ms', class: 'timeout' });
    expect(Date.now() - began).toBeLessThan(3_000);
  });

  it('⚠ a client that never finishes its headers is cut off after headersMs', async () => {
    const began = Date.now();
    const closed = await new Promise<number>((resolve, reject) => {
      const socket = connect(portOf(server), '127.0.0.1', () => socket.write('GET /open/x HTTP/1.1\r\nHost: x\r\nX-Slow: '));
      socket.on('data', () => undefined);
      socket.on('close', () => resolve(Date.now() - began));
      socket.on('error', () => undefined);
      setTimeout(() => { socket.destroy(); reject(new Error('still open after 5 s')); }, 5_000);
    });
    expect(closed).toBeGreaterThanOrEqual(400);
    expect(closed).toBeLessThan(3_000);
  });

  it('a request head over maxHeaderBytes is 431', async () => {
    expect((await send(server, 'GET', '/open/x', { 'x-big': 'a'.repeat(12 * 1024) })).status).toBe(431);
    expect((await send(server, 'GET', '/open/x', { 'x-small': 'a'.repeat(1024) })).status).toBe(200);
  });

  it('a WebSocket message over maxMessageBytes closes with 1009', async () => {
    const ws = new WebSocket(`ws://127.0.0.1:${portOf(server)}/rooms`, 'gatecast.json.v1');
    await new Promise<void>((resolve, reject) => { ws.once('open', () => resolve()); ws.once('error', reject); });
    const code = await new Promise<number>((resolve) => {
      ws.once('close', (c) => resolve(c));
      ws.send(JSON.stringify({ action: 'publish', topic: 't', data: 'x'.repeat(2_000) }));
    });
    expect(code).toBe(1009);
  });

  it('⚠ a malformed WebSocket frame closes that connection and nothing else (it stopped the process)', async () => {
    const reply = await new Promise<string>((resolve, reject) => {
      const socket = connect(portOf(server), '127.0.0.1', () => socket.write(
        'GET /rooms HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Protocol: gatecast.json.v1\r\n'
        + 'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n'));
      let seen = Buffer.alloc(0);
      let sent = false;
      socket.on('data', (d: Buffer) => {
        seen = Buffer.concat([seen, d]);
        // A frame with reserved opcode 3, masked, empty.
        if (!sent && seen.toString().includes('\r\n\r\n')) { sent = true; socket.write(Buffer.from([0x83, 0x80, 1, 2, 3, 4])); }
      });
      socket.on('close', () => resolve(seen.toString('latin1')));
      socket.on('error', reject);
    });
    expect(reply).toMatch(/^HTTP\/1\.1 101/);
    expect((await send(server, 'GET', '/open/x')).status).toBe(200);
  });
});

describe('control-endpoint bodies', () => {
  it('⚠ over 1 MiB is 413 (TypeScript buffered any size)', async () => {
    const server = await startServer({ ...options, logPrefix: 'limits-control', surfaces: { main: { proxy: true, endpoints: ['publish'] } }, authConfig: { internal: { cidrs: '127.0.0.1/32' } } });
    started.push(server);
    // Declared over the limit, refused before it is read: only a few bytes
    // are sent, so the refusal cannot race a client still writing.
    const big = await new Promise<{ status: number; body: string }>((resolve, reject) => {
      const req = httpRequest({ host: '127.0.0.1', port: portOf(server), method: 'POST', path: '/_/publish/t', agent: false,
        headers: { 'content-type': 'application/json', 'content-length': String(1024 * 1024 + 1) } }, (res) => {
        let text = '';
        res.on('data', (c: Buffer) => { text += c.toString(); });
        res.on('end', () => { req.destroy(); resolve({ status: res.statusCode!, body: text }); });
      });
      req.on('error', (err: NodeJS.ErrnoException) => { if (err.code !== 'ECONNRESET' && err.code !== 'EPIPE') reject(err); });
      req.write('{"x":');
    });
    expect(big.status).toBe(413);
    expect(JSON.parse(big.body)).toEqual({ error: 'body exceeds the control-endpoint limit' });
    expect((await send(server, 'POST', '/_/publish/t', { 'content-type': 'application/json' }, '{"x":1}')).status).not.toBe(413);
  });
});
