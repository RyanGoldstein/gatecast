/**
 * SSE keep-alive (`timeouts.sseKeepAliveMs`, default 25 s; 0 off): a
 * `: keepalive` comment on an idle stream, so a proxy in front that cuts a
 * silent response — CloudFront's origin read timeout, at most 60 s — does not.
 * EventSource ignores comments. Both runtimes.
 */
import { afterAll, describe, expect, it } from 'vitest';
import { request } from 'node:http';
import { createServer as createNetServer, type AddressInfo } from 'node:net';
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DEFAULT_SSE_KEEPALIVE_MS, startServer } from '../src/server.js';

const RUST_BIN = new URL('../../../target/debug/gatecast-server', import.meta.url).pathname;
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
  const port = await new Promise<number>((resolve) => {
    const probe = createNetServer();
    probe.listen(0, '127.0.0.1', () => { const p = (probe.address() as AddressInfo).port; probe.close(() => resolve(p)); });
  });
  const dir = mkdtempSync(join(tmpdir(), 'gc-sse-'));
  const config = join(dir, 'proxy.json');
  writeFileSync(config, JSON.stringify({
    port, backend: '127.0.0.1:9', timeouts: { sseKeepAliveMs },
    routes: [{ name: 'chat', path: '/', messaging: true, auth: false }],
    control: { prefix: '/_', endpoints: ['callback', 'message'] },
  }));
  const child: ChildProcess = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
  cleanups.push(() => { child.kill(); rmSync(dir, { recursive: true, force: true }); });
  await new Promise<void>((resolve, reject) => {
    const t = setTimeout(() => reject(new Error('gatecast-server did not start')), 10_000);
    child.stdout!.on('data', (c: Buffer) => { if (c.toString().includes('listening on tcp')) { clearTimeout(t); resolve(); } });
    child.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}`)));
  });
  return port;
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
