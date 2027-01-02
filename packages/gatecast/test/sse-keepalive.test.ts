/**
 * SSE keep-alive (`timeouts.sseKeepAliveMs`, default 25 s; 0 off): a
 * `: keepalive` comment on an idle stream, so a proxy in front that cuts a
 * silent response — CloudFront's origin read timeout, at most 60 s — does not.
 * EventSource ignores comments. Both runtimes.
 */
import { afterAll, describe, expect, it } from 'vitest';
import { request } from 'node:http';
import type { AddressInfo } from 'node:net';
import type { ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DEFAULT_SSE_KEEPALIVE_MS, startServer } from '../src/server.js';
import { GATECAST_SERVER_BIN as RUST_BIN, startGatecastServer } from './support/gatecast-server.js';

const cleanups: (() => Promise<void> | void)[] = [];
afterAll(async () => { for (const c of cleanups) await c(); });

/** What an SSE stream on `port` carried in `ms`. */
function listen(port: number, ms: number): Promise<string> {
  return new Promise((resolve, reject) => {
    const req = request({ host: '127.0.0.1', port, path: '/', headers: { accept: 'text/event-stream' } }, (res) => {
      let text = '';
      res.on('data', (c: Buffer) => { text += c.toString(); });
      setTimeout(() => { req.destroy(); resolve(text); }, ms);
    });
    req.on('error', (err) => { if ((err as NodeJS.ErrnoException).code !== 'ECONNRESET') reject(err); });
    req.end();
  });
}

const count = (text: string) => text.split(': keepalive\n\n').length - 1;

async function typescript(sseKeepAliveMs: number): Promise<number> {
  const server = await startServer({
    port: 0, logPrefix: 'sse-keepalive', handlersDir: false, backends: { default: 'http://127.0.0.1:9' },
    hooks: { name: 'chat', shouldHandle: '/', auth: false, messaging: true }, timeouts: { sseKeepAliveMs },
  });
  cleanups.push(() => server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }));
  return (server.server.address() as AddressInfo).port;
}

async function rust(sseKeepAliveMs: number): Promise<number> {
  const dir = mkdtempSync(join(tmpdir(), 'gc-sse-'));
  let child: ChildProcess | undefined;
  cleanups.push(() => { child?.kill(); rmSync(dir, { recursive: true, force: true }); });
  const server = await startGatecastServer({
    configPath: join(dir, 'proxy.json'),
    config: (port) => ({
      port, backend: '127.0.0.1:9', timeouts: { sseKeepAliveMs },
      routes: [{ name: 'chat', path: '/', messaging: true, auth: false }],
      control: { prefix: '/_', endpoints: ['callback', 'message'] },
    }),
  });
  child = server.child;
  return server.port;
}

describe('SSE keep-alive', () => {
  it('defaults to 25 s', () => {
    expect(DEFAULT_SSE_KEEPALIVE_MS).toBe(25_000);
  });

  it.each([['TypeScript', typescript], ...(existsSync(RUST_BIN) ? [['gatecast-server (Rust)', rust] as const] : [])] as const)(
    '⚠ %s: comments on an idle stream at the configured interval; none when 0',
    async (_name, start) => {
      const on = await listen(await start(100), 450);
      expect(on).toContain('connectionId');
      expect(count(on)).toBeGreaterThanOrEqual(3);
      expect(count(on)).toBeLessThanOrEqual(5);
      expect(count(await listen(await start(0), 300))).toBe(0);
    },
    20_000,
  );
});
