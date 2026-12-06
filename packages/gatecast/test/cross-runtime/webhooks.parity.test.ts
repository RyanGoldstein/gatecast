/**
 * Webhook intake: the SAME requests against both runtimes — the TypeScript
 * server (`startServer`) and the Rust one (`gatecast-server`) — compared reply
 * for reply, and what a subscriber receives byte for byte (key order
 * included). Replay ids and receive times differ by nature; they are
 * normalized away.
 *
 * Needs the Rust binary: `cargo build -p gatecast-server` at the repository root.
 * Skipped when it is absent, so this suite never fails for want of a build.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { request as httpRequest } from 'node:http';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { startServer, type StartServerResult } from '../../src/server.js';

const RUST_BIN = new URL('../../../../target/debug/gatecast-server', import.meta.url).pathname;
const rustBuilt = existsSync(RUST_BIN);

const WEBHOOKS = { path: '/hooks', topic: 'hooks.{1}', maxBodyBytes: 64 };

type Frame = Record<string, unknown>;

function freePort(): Promise<number> {
  return new Promise((resolve) => {
    const s = createServer();
    s.listen(0, '127.0.0.1', () => {
      const port = (s.address() as { port: number }).port;
      s.close(() => resolve(port));
    });
  });
}

/** A WebSocket client that queues every frame it receives. */
async function socket(url: string): Promise<{ send(f: Frame): void; next(): Promise<Frame>; close(): void }> {
  const ws = new WebSocket(url, 'gatecast.json.v1');
  const queue: Frame[] = [];
  const waiters: ((f: Frame) => void)[] = [];
  ws.onmessage = (e) => {
    const frame = JSON.parse(String(e.data)) as Frame;
    const w = waiters.shift();
    if (w) w(frame); else queue.push(frame);
  };
  await new Promise<void>((resolve, reject) => { ws.onopen = () => resolve(); ws.onerror = () => reject(new Error(`ws ${url}`)); });
  return {
    send: (f) => ws.send(JSON.stringify(f)),
    next: () => {
      const f = queue.shift();
      if (f) return Promise.resolve(f);
      return new Promise((resolve, reject) => {
        const t = setTimeout(() => reject(new Error('no frame within 3s')), 3000);
        waiters.push((frame) => { clearTimeout(t); resolve(frame); });
      });
    },
    close: () => ws.close(),
  };
}

/** A raw request: headers in this order, the body as given (`chunked`: no content-length). */
function send(base: string, method: string, path: string, body: Buffer, headers: [string, string][] = [], chunked = false): Promise<[number, string | undefined, string]> {
  return new Promise((resolve, reject) => {
    const all: [string, string][] = chunked || method === 'GET' ? headers : [...headers, ['content-length', String(body.length)]];
    const req = httpRequest(`${base}${path}`, { method, headers: Object.fromEntries(all) }, (res) => {
      let text = '';
      res.on('data', (c: Buffer) => { text += c.toString(); });
      res.on('end', () => resolve([res.statusCode!, res.headers.allow as string | undefined, text]));
    });
    req.on('error', reject);
    if (method !== 'GET') { if (chunked) { req.write(body.subarray(0, 10)); req.write(body.subarray(10)); } else req.write(body); }
    req.end();
  });
}

/** One scripted session; returns the transcript, normalized. */
async function session(base: string): Promise<unknown[]> {
  const out: unknown[] = [];
  const reader = await socket(`${base.replace(/^http/, 'ws')}/`);
  await reader.next(); // connection details
  reader.send({ topic: 'hooks.ryan', action: 'subscribe', _ref: 's' });
  await reader.next();

  const body = Buffer.from([0x7b, 0xff, 0x00, 0xfe, 0x7d]);
  out.push(['accepted', await send(base, 'POST', '/hooks/ryan/github?delivery=1', body, [
    ['Content-Type', 'application/json'], ['X-Hub-Signature-256', 'sha256=abc'], ['X-Internal-Secret', 'never kept'], ['X-GitHub-Event', 'push'],
  ])]);
  const received = await reader.next();
  const data = received.data as Record<string, unknown>;
  out.push(['body-bytes-exact', Buffer.from(data.body as string, 'base64').equals(body)]);
  out.push(['received', { ...received, id: typeof received.id, data: { ...data, receivedAt: typeof data.receivedAt } }]);

  out.push(['not-post', await send(base, 'GET', '/hooks/ryan/github', Buffer.alloc(0))]);
  out.push(['too-large', await send(base, 'POST', '/hooks/ryan/github', Buffer.alloc(65))]);
  out.push(['too-large-streamed', await send(base, 'POST', '/hooks/ryan/github', Buffer.alloc(200), [], true)]);
  out.push(['dotted-segment', await send(base, 'POST', '/hooks/a.b/github', Buffer.from('x'))]);
  out.push(['no-segment', await send(base, 'POST', '/hooks', Buffer.from('x'))]);
  reader.close();
  return out;
}

describe.skipIf(!rustBuilt)('webhooks — the same requests against TypeScript and Rust', () => {
  let ts: StartServerResult;
  let rust: ChildProcess;
  let rustBase = '';
  let dir: string;

  beforeAll(async () => {
    ts = await startServer({
      port: 0, logPrefix: 'webhooks-parity-ts', handlersDir: false, builtinPlugins: false,
      backends: { default: 'http://127.0.0.1:9' },
      hooks: { messaging: true, replay: true },
      webhooks: WEBHOOKS,
    });
    const port = await freePort();
    dir = mkdtempSync(join(tmpdir(), 'gc-webhooks-parity-'));
    const config = join(dir, 'proxy.json');
    writeFileSync(config, JSON.stringify({
      port,
      backend: '127.0.0.1:9',
      routes: [{ name: 'all', path: '/', messaging: true, replay: true }],
      control: { prefix: '/_', endpoints: ['callback', 'message'] },
      webhooks: WEBHOOKS,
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
    if (dir) rmSync(dir, { recursive: true, force: true });
  });

  it('⚠ the same replies, and the same message byte for byte', async () => {
    const fromTs = await session(`http://127.0.0.1:${(ts.server.address() as { port: number }).port}`);
    const fromRust = await session(rustBase);
    if (process.env.PARITY_DUMP) console.log(JSON.stringify(fromTs, null, 0));
    expect(fromRust).toEqual(fromTs);
    expect(JSON.stringify(fromRust)).toBe(JSON.stringify(fromTs));
  }, 20_000);
});
