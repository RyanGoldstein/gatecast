/**
 * WebSockets over HTTP/2 (RFC 8441, extended CONNECT): a client on an HTTP/2
 * connection opens a gatecast messaging socket on a stream — answered 200,
 * then WebSocket frames both ways — through the same upgrade handling as
 * HTTP/1.1, refusals included. ⇄ Rust: `crates/gatecast-proxy/tests/h2_websocket.rs`.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { connect, type ClientHttp2Session, type ClientHttp2Stream } from 'node:http2';
import { createServer as createNetServer, type AddressInfo } from 'node:net';
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { startServer, type StartServerResult } from '../src/server.js';

/** One client frame: text, masked as RFC 6455 requires of a client. */
function clientText(text: string): Buffer {
  const payload = Buffer.from(text);
  const mask = Buffer.from([1, 2, 3, 4]);
  const head = payload.length < 126 ? Buffer.from([0x81, 0x80 | payload.length]) : Buffer.from([0x81, 0x80 | 126, payload.length >> 8, payload.length & 255]);
  const masked = Buffer.from(payload.map((b, i) => b ^ mask[i % 4]));
  return Buffer.concat([head, mask, masked]);
}

/** Server frames (unmasked text), as they arrive on the stream. */
function frames(stream: ClientHttp2Stream): () => Promise<string> {
  let buffer = Buffer.alloc(0);
  const queue: string[] = [];
  const waiters: ((s: string) => void)[] = [];
  stream.on('data', (chunk: Buffer) => {
    buffer = Buffer.concat([buffer, chunk]);
    for (;;) {
      if (buffer.length < 2) return;
      let len = buffer[1] & 0x7f;
      let at = 2;
      if (len === 126) { if (buffer.length < 4) return; len = buffer.readUInt16BE(2); at = 4; }
      if (buffer.length < at + len) return;
      const text = buffer.subarray(at, at + len).toString();
      buffer = buffer.subarray(at + len);
      const w = waiters.shift();
      if (w) w(text); else queue.push(text);
    }
  });
  return () => {
    const s = queue.shift();
    if (s !== undefined) return Promise.resolve(s);
    return new Promise((resolve, reject) => {
      const t = setTimeout(() => reject(new Error('no frame within 3s')), 3000);
      waiters.push((v) => { clearTimeout(t); resolve(v); });
    });
  };
}

const RUST_BIN = new URL('../../../target/debug/gatecast-server', import.meta.url).pathname;

let server: StartServerResult;
let session: ClientHttp2Session;
let routesDir = '';

beforeAll(async () => {
  routesDir = mkdtempSync(join(tmpdir(), 'gc-h2ws-ts-'));
  writeFileSync(join(routesDir, 'a-chat.js'), `export default { name: 'chat', shouldHandle: '/chat', auth: false, messaging: true };`);
  writeFileSync(join(routesDir, 'b-echo.js'), `export default { name: 'echo', shouldHandle: '/echo', auth: false };`);
  server = await startServer({
    // Plaintext HTTP/2 (prior knowledge) is opt-in.
    h2c: true,
    port: 0, logPrefix: 'h2-ws', handlersDir: routesDir, backends: { default: 'http://127.0.0.1:9' },
    denyPaths: ['/blocked'],
  });
  session = connect(`http://127.0.0.1:${(server.server.address() as AddressInfo).port}`);
  await new Promise<void>((resolve) => session.once('remoteSettings', () => resolve()));
});

afterAll(async () => {
  session?.close();
  await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  rmSync(routesDir, { recursive: true, force: true });
});

/** A socket on a route without messaging: refused 404, as over HTTP/1.1 (realtime is opt-in per route). */
async function notMessaging(on: ClientHttp2Session): Promise<number> {
  const { status, stream } = await open('/echo', {}, on);
  stream.close();
  return status;
}

function open(path: string, extra: Record<string, string> = {}, on: ClientHttp2Session = session): Promise<{ status: number; headers: Record<string, unknown>; stream: ClientHttp2Stream }> {
  const stream = on.request({ ':method': 'CONNECT', ':protocol': 'websocket', ':path': path, ':scheme': 'http', 'sec-websocket-version': '13', 'sec-websocket-protocol': 'gatecast.json.v1', ...extra });
  return new Promise((resolve, reject) => {
    stream.once('response', (headers) => resolve({ status: Number(headers[':status']), headers, stream }));
    stream.once('error', reject);
  });
}

describe('WebSockets over HTTP/2 (RFC 8441)', () => {
  it('the server offers extended CONNECT', () => {
    expect(session.remoteSettings.enableConnectProtocol).toBe(true);
  });

  it('⚠ a messaging socket on a stream: 200, the greeting, then a subscribe answered', async () => {
    const { status, stream } = await open('/chat');
    expect(status).toBe(200);
    const next = frames(stream);
    expect(JSON.parse(await next())).toHaveProperty('connectionId');
    stream.write(clientText(JSON.stringify({ topic: 'room', action: 'subscribe', _ref: 's1' })));
    expect(JSON.parse(await next())).toMatchObject({ topic: 'room', action: 'subscribed', _ref: 's1' });
    stream.close();
  });

  it('the typed protocol is agreed (not the credential beside it), as over HTTP/1.1', async () => {
    const { status, headers, stream } = await open('/chat', { 'sec-websocket-protocol': 'bearer.x, gatecast.json.v1' });
    expect(status).toBe(200);
    expect(headers['sec-websocket-protocol']).toBe('gatecast.json.v1');
    stream.close();
  });

  it('⚠ a route without messaging refuses it 404, as over HTTP/1.1', async () => {
    expect(await notMessaging(session)).toBe(404);
  });

  it('refusals come back as they are: the path filter (404)', async () => {
    const blocked = await open('/blocked');
    expect(blocked.status).toBe(404);
    blocked.stream.close();
  });
});

describe.skipIf(!existsSync(RUST_BIN))('WebSockets over HTTP/2 — gatecast-server (Rust)', () => {
  let child: ChildProcess;
  let dir: string;
  let rust: ClientHttp2Session;

  beforeAll(async () => {
    const port = await new Promise<number>((resolve) => {
      const probe = createNetServer();
      probe.listen(0, '127.0.0.1', () => { const p = (probe.address() as AddressInfo).port; probe.close(() => resolve(p)); });
    });
    dir = mkdtempSync(join(tmpdir(), 'gc-h2ws-'));
    const config = join(dir, 'proxy.json');
    writeFileSync(config, JSON.stringify({
      port, backend: '127.0.0.1:9', h2c: true,
      routes: [{ name: 'chat', path: '/chat', messaging: true, auth: false }, { name: 'echo', path: '/echo', auth: false }],
      control: { prefix: '/_', endpoints: ['callback', 'message'] },
    }));
    child = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'], env: { ...process.env, DENY_PATHS: '/blocked' } });
    await new Promise<void>((resolve, reject) => {
      const t = setTimeout(() => reject(new Error('gatecast-server did not start')), 10_000);
      child.stdout!.on('data', (c: Buffer) => { if (c.toString().includes('listening on tcp')) { clearTimeout(t); resolve(); } });
      child.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}`)));
    });
    rust = connect(`http://127.0.0.1:${port}`);
    await new Promise<void>((resolve) => rust.once('remoteSettings', () => resolve()));
  }, 20_000);

  afterAll(() => {
    rust?.close();
    child?.kill();
    if (dir) rmSync(dir, { recursive: true, force: true });
  });

  it('⚠ the same: extended CONNECT offered, 200, the greeting, a subscribe answered, the subprotocol agreed', async () => {
    expect(rust.remoteSettings.enableConnectProtocol).toBe(true);
    const { status, stream } = await open('/chat', {}, rust);
    expect(status).toBe(200);
    const next = frames(stream);
    expect(JSON.parse(await next())).toHaveProperty('connectionId');
    stream.write(clientText(JSON.stringify({ topic: 'room', action: 'subscribe', _ref: 's1' })));
    expect(JSON.parse(await next())).toMatchObject({ topic: 'room', action: 'subscribed', _ref: 's1' });
    stream.close();
    const agreed = await open('/chat', { 'sec-websocket-protocol': 'bearer.x, gatecast.json.v1' }, rust);
    expect(agreed.headers['sec-websocket-protocol']).toBe('gatecast.json.v1');
    agreed.stream.close();
  });

  it('⚠ a route without messaging refuses it 404', async () => {
    expect(await notMessaging(rust)).toBe(404);
  });

  it('a refusal comes back as it is (path filter 404)', async () => {
    const blocked = await open('/blocked', {}, rust);
    expect(blocked.status).toBe(404);
    blocked.stream.close();
  });
});
