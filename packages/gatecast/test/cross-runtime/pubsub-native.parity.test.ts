/**
 * The `pubsub` stage in either engine, on a live Redis: a TypeScript server
 * whose transport runs in Rust (`engine: { pubsub: 'native' }`), one whose
 * transport is JavaScript, and the Rust server — one fleet. A publish on any
 * reaches subscribers on all the others, with the same message.
 *
 * Needs `REDIS_TEST_URL` (a scratch Redis) and the Rust binary
 * (`cargo build -p gatecast-server`); skipped otherwise.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { startServer, type StartServerResult } from '../../src/server.js';
import { nativeBindings } from '../../src/native.js';

const RUST_BIN = new URL('../../../../target/debug/gatecast-server', import.meta.url).pathname;
const REDIS = process.env.REDIS_TEST_URL;
const ready = Boolean(REDIS) && existsSync(RUST_BIN) && Boolean(nativeBindings()?.NativePubSub);
const keyPrefix = `gc-pubsub-native-${Date.now().toString(36)}:`;

type Frame = Record<string, unknown>;

function freePort(): Promise<number> {
  return new Promise((resolve) => {
    const s = createServer();
    s.listen(0, '127.0.0.1', () => { const { port } = s.address() as { port: number }; s.close(() => resolve(port)); });
  });
}

async function socket(url: string): Promise<{ send(f: Frame): void; next(): Promise<Frame>; close(): void }> {
  const ws = new WebSocket(url);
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

describe.skipIf(!ready)('pubsub — a native transport in a mixed fleet on one Redis', () => {
  let native: StartServerResult;
  let js: StartServerResult;
  let rust: ChildProcess;
  let dir: string;
  const bases: Record<'native' | 'js' | 'rust', string> = { native: '', js: '', rust: '' };

  const ts = (engine: 'js' | 'native') => startServer({
    port: 0, logPrefix: `pubsub-${engine}`, handlersDir: false,
    hooks: { messaging: true },
    backends: { default: 'http://127.0.0.1:9' },
    engine: { pubsub: engine },
    pubsubConfig: { redis: { url: REDIS!, keyPrefix } },
  });

  beforeAll(async () => {
    native = await ts('native');
    js = await ts('js');
    bases.native = `ws://127.0.0.1:${(native.server.address() as { port: number }).port}`;
    bases.js = `ws://127.0.0.1:${(js.server.address() as { port: number }).port}`;
    const port = await freePort();
    dir = mkdtempSync(join(tmpdir(), 'gc-pubsub-native-'));
    const config = join(dir, 'proxy.json');
    writeFileSync(config, JSON.stringify({
      port, backend: '127.0.0.1:9',
      routes: [{ name: 'all', path: '/', messaging: true }],
      control: { endpoints: ['callback', 'message'] },
      pubsub: { redis: { url: REDIS, keyPrefix } },
    }));
    rust = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
    await new Promise<void>((resolve, reject) => {
      const t = setTimeout(() => reject(new Error('gatecast-server did not start')), 10_000);
      rust.stdout!.on('data', (chunk: Buffer) => { if (chunk.toString().includes('listening on tcp')) { clearTimeout(t); resolve(); } });
      rust.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}`)));
    });
    bases.rust = `ws://127.0.0.1:${port}`;
    await new Promise((r) => setTimeout(r, 300)); // transports connect after listening
  }, 20_000);

  afterAll(async () => {
    rust?.kill();
    await js?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    if (dir) rmSync(dir, { recursive: true, force: true });
  });

  it('the native server really runs its transport in Rust', () => {
    expect(native.pubsub.active.map((t) => t.plugin.description ?? '')).toEqual([expect.stringContaining('(native)')]);
    expect(js.pubsub.active.map((t) => t.plugin.description ?? '')).not.toEqual([expect.stringContaining('(native)')]);
  });

  for (const from of ['native', 'js', 'rust'] as const) {
    it(`a publish on ${from} reaches subscribers on the other two`, async () => {
      const topic = `fleet.${from}`;
      const others = (['native', 'js', 'rust'] as const).filter((n) => n !== from);
      const subscribers = await Promise.all(others.map(async (n) => {
        const s = await socket(`${bases[n]}/`);
        await s.next(); // connection details
        s.send({ topic, action: 'subscribe', _ref: 's' });
        await s.next();
        return s;
      }));
      await new Promise((r) => setTimeout(r, 200)); // the transports' own subscriptions
      const publisher = await socket(`${bases[from]}/`);
      await publisher.next();
      const proto = nativeBindings()!.NativePubSub!.prototype as { publish: (...a: unknown[]) => unknown };
      const spy = vi.spyOn(proto, 'publish');
      publisher.send({ topic, data: { from }, _ref: 'p' });
      await publisher.next(); // the ack
      const received = await Promise.all(subscribers.map((s) => s.next()));
      for (const message of received) expect(message).toMatchObject({ topic, data: { from } });
      // Only the native server's publishes go through the Rust transport.
      expect(spy.mock.calls.length > 0).toBe(from === 'native');
      spy.mockRestore();
      for (const s of [...subscribers, publisher]) s.close();
    }, 10_000);
  }

  it('⚠ the native transport stops cleanly — its callback does not hold the process open', async () => {
    const started = Date.now();
    await native.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    expect(Date.now() - started).toBeLessThan(3000);
  });
});
