/**
 * Limits on what a connection sends (`docs/LIMITS.md` §2, §3), over a
 * WebSocket and over SSE's message endpoint:
 * - `subscriptionsPerConnection`: a subscribe past it is refused
 *   (`TooManySubscriptions`), a topic already held is not;
 * - `subscribes`, `publishes`, `messages` rate limits: refused with
 *   `RateLimited` and `retryAfterMs`; on SSE's message endpoint, 429.
 * The replies are byte for byte Rust's (`crates/gatecast-proxy/tests/messaging_parity.rs`).
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createServer, request as httpRequest, type Server } from 'node:http';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { WebSocket } from 'ws';
import { startServer, type StartServerOptions, type StartServerResult } from '../src/server.js';

let backend: Server;
let dir: string;
let base: StartServerOptions;
const started: StartServerResult[] = [];

beforeAll(async () => {
  backend = createServer((req, res) => { req.resume(); req.on('end', () => res.end('{}')); });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  dir = mkdtempSync(join(tmpdir(), 'gatecast-actions-'));
  const routes = join(dir, 'routes');
  mkdirSync(routes);
  writeFileSync(join(routes, 'rooms.js'), `export default { name: 'rooms', shouldHandle: '/rooms', backend: 'web', auth: false, messaging: true };`);
  base = { port: 0, handlersDir: routes, backends: { web: `http://127.0.0.1:${(backend.address() as AddressInfo).port}` } };
});

afterAll(async () => {
  for (const s of started) await s.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  await new Promise<void>((r) => backend.close(() => r()));
  rmSync(dir, { recursive: true, force: true });
});

async function start(limits: StartServerOptions['limits']): Promise<StartServerResult> {
  const server = await startServer({ ...base, limits, logPrefix: 'actions' });
  started.push(server);
  return server;
}

const portOf = (s: StartServerResult) => (s.server.address() as AddressInfo).port;

/** A socket, and the reply to each frame by its `_ref` (or the raw frame). */
async function socket(server: StartServerResult): Promise<{ ws: WebSocket; send: (frame: Record<string, unknown>) => Promise<string> }> {
  const ws = new WebSocket(`ws://127.0.0.1:${portOf(server)}/rooms`, 'gatecast.json.v1');
  const frames: string[] = [];
  const waiters: (() => void)[] = [];
  ws.on('message', (data) => { frames.push(data.toString()); waiters.splice(0).forEach((w) => w()); });
  await new Promise<void>((resolve, reject) => { ws.once('open', () => resolve()); ws.once('error', reject); });
  // The first frame is the connection's own `connected` message.
  while (frames.length === 0) await new Promise<void>((r) => waiters.push(r));
  frames.length = 0;
  const send = async (frame: Record<string, unknown>) => {
    ws.send(JSON.stringify(frame));
    const ref = frame._ref as string | undefined;
    for (;;) {
      const found = frames.findIndex((f) => (ref === undefined ? true : f.includes(`"_ref":"${ref}"`)));
      if (found >= 0) return frames.splice(found, 1)[0];
      await new Promise<void>((r) => waiters.push(r));
    }
  };
  return { ws, send };
}

describe('limits on what a connection sends', () => {
  it('subscriptionsPerConnection: past it a new topic is refused, a held one is not', async () => {
    const { ws, send } = await socket(await start({ subscriptionsPerConnection: 2 }));
    expect(await send({ action: 'subscribe', topic: 't1', _ref: 'r1' })).not.toContain('"error"');
    expect(await send({ action: 'subscribe', topic: 't2', _ref: 'r2' })).not.toContain('"error"');
    expect(await send({ action: 'subscribe', topic: 't3', _ref: 'r3' })).toBe('{"topic":"t3","action":"error","_ref":"r3","data":"TooManySubscriptions"}');
    expect(await send({ action: 'subscribe', topic: 't1', _ref: 'r4' })).not.toContain('TooManySubscriptions');
    ws.close();
  });

  it('subscribes and publishes: RateLimited with retryAfterMs', async () => {
    const { ws, send } = await socket(await start({ rate: [
      { name: 'sub', count: 'subscribes', key: 'global', rate: '1/min' },
      { name: 'pub', count: 'publishes', key: 'global', rate: '1/min' },
    ] }));
    expect(await send({ action: 'subscribe', topic: 'a', _ref: 's1' })).not.toContain('"error"');
    expect(await send({ action: 'subscribe', topic: 'b', _ref: 's2' })).toMatch(/^\{"topic":"b","action":"error","_ref":"s2","data":"RateLimited","retryAfterMs":\d+000\}$/);
    expect(await send({ topic: 'a', data: 1, _ref: 'p1' })).not.toContain('RateLimited');
    expect(await send({ topic: 'a', data: 2, _ref: 'p2' })).toMatch(/^\{"topic":"a","action":"error","_ref":"p2","data":"RateLimited","retryAfterMs":\d+000\}$/);
    ws.close();
  });

  it('messages: every frame counts; refused frames get a RateLimited reply', async () => {
    const { ws, send } = await socket(await start({ rate: [{ name: 'msg', count: 'messages', key: 'global', rate: '1/min' }] }));
    expect(await send({ action: 'subscribe', topic: 'a', _ref: 'm1' })).not.toContain('RateLimited');
    expect(await send({ action: 'subscribe', topic: 'b' })).toMatch(/^\{"topic":"","action":"error","data":"RateLimited","retryAfterMs":\d+000\}$/);
    ws.close();
  });

  it('messages over SSE: 429 with Retry-After on the message endpoint', async () => {
    const server = await start({ rate: [{ name: 'msg', count: 'messages', key: 'global', rate: '1/min' }] });
    const connected = await new Promise<{ messageUrl: string }>((resolve, reject) => {
      httpRequest({ host: '127.0.0.1', port: portOf(server), path: '/rooms', headers: { accept: 'text/event-stream' } }, (res) => {
        res.on('data', (c: Buffer) => {
          const line = c.toString().split('\n').find((l) => l.startsWith('data: '));
          if (line) resolve(JSON.parse(line.slice(6)) as { messageUrl: string });
        });
      }).on('error', reject).end();
    });
    const post = () => new Promise<{ status: number; retryAfter?: string; body: string }>((resolve, reject) => {
      const url = new URL(connected.messageUrl);
      const req = httpRequest({ host: '127.0.0.1', port: portOf(server), path: url.pathname, method: 'POST', headers: { 'content-type': 'application/json' } }, (res) => {
        let body = '';
        res.on('data', (c: Buffer) => { body += c.toString(); });
        res.on('end', () => resolve({ status: res.statusCode!, retryAfter: res.headers['retry-after'] as string | undefined, body }));
      });
      req.on('error', reject);
      req.end(JSON.stringify({ action: 'subscribe', topic: 'a' }));
    });
    expect((await post()).status).not.toBe(429);
    const refused = await post();
    expect(refused.status).toBe(429);
    expect(Number(refused.retryAfter)).toBeGreaterThanOrEqual(1);
    expect(refused.body).toMatch(/^\{"topic":"","action":"error","data":"RateLimited","retryAfterMs":\d+000\}$/);
  });
});
