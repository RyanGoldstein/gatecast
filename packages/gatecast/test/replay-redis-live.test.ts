/**
 * Replay through Redis (live; set REPLAY_REDIS_URL): an instance that started
 * AFTER the messages were published resumes a client from the shared store —
 * what memory alone cannot do.
 *
 *   podman run -d --rm --name gatecast-replay-redis -p 16379:6379 docker.io/library/redis:7
 *   REPLAY_REDIS_URL=redis://127.0.0.1:16379 npx vitest run test/replay-redis-live.test.ts
 */
import { afterAll, describe, expect, it } from 'vitest';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { randomUUID } from 'node:crypto';
import { startServer, type StartServerResult } from '../src/server.js';
import { MessageClient } from '../src/browser/index';

const url = process.env.REPLAY_REDIS_URL;
const dir = mkdtempSync(join(tmpdir(), 'gatecast-replay-redis-'));
writeFileSync(join(dir, 'chat.js'), `export default { name: 'chat', shouldHandle: '/chat', auth: false, messaging: true, replay: true };`);
const started: StartServerResult[] = [];

afterAll(async () => {
  for (const s of started) await s.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  rmSync(dir, { recursive: true, force: true });
});

async function gateway(keyPrefix: string): Promise<string> {
  const s = await startServer({
    port: 0, logPrefix: 'replay-redis', handlersDir: dir, builtinPlugins: false, backends: { default: 'http://127.0.0.1:9' },
    pubsubConfig: { redis: { url: url!, keyPrefix } },
  });
  started.push(s);
  return `http://127.0.0.1:${(s.server.address() as AddressInfo).port}`;
}

/** Wait until the store holds `count` entries for `topic` (writes are in the background). */
async function stored(keyPrefix: string, topic: string, count: number): Promise<void> {
  const { createClient } = (await import('redis')) as unknown as {
    createClient(o: { url: string }): { connect(): Promise<unknown>; lLen(k: string): Promise<number>; quit(): Promise<unknown> };
  };
  const client = createClient({ url: url! });
  await client.connect();
  try {
    const key = `${keyPrefix.replace(/:$/, '')}:replay:${topic}`;
    for (let i = 0; i < 300 && (await client.lLen(key)) < count; i++) await new Promise((r) => setTimeout(r, 10));
  } finally {
    await client.quit();
  }
}

type Client = InstanceType<typeof MessageClient>;
const connected = (c: Client) => new Promise<void>((resolve, reject) => {
  const off = c.on('connect', () => { off(); resolve(); });
  c.on('error', (err: unknown) => reject(err instanceof Error ? err : new Error(String(err))));
  c.connect();
});
const until = async (check: () => boolean) => { for (let i = 0; i < 300 && !check(); i++) await new Promise((r) => setTimeout(r, 10)); };

describe.runIf(url)('replay through Redis', () => {
  it('a gateway started after the messages resumes a client from Redis', async () => {
    const keyPrefix = `gatecast-test-${randomUUID().slice(0, 8)}:`;
    const first = await gateway(keyPrefix);
    const reader = new MessageClient({ baseUrl: first, path: '/chat', reconnect: false });
    const writer = new MessageClient({ baseUrl: first, path: '/chat', reconnect: false });
    const got: unknown[] = [];
    reader.on('topic', 'room', (m: { data: unknown }) => got.push(m.data));
    try {
      await Promise.all([connected(reader), connected(writer)]);
      await reader.subscribe('room');
      await writer.publish('room', { n: 1 });
      await until(() => got.length === 1);
      reader.disconnect();
      await writer.publish('room', { n: 2 });
      await writer.publish('room', { n: 3 });
      await stored(keyPrefix, 'room', 3); // Redis writes are in the background
      // A message published while the close was under way may still have
      // reached it — and moved its cursor; the resume replays only the rest.
      const before = got.length;

      // A NEW gateway — nothing in its memory — on the same store; the same
      // client (its cursor) reconnects there.
      const second = await gateway(keyPrefix);
      // The setter connects a disconnected client itself.
      await new Promise<void>((resolve) => {
        const off = reader.on('connect', () => { off(); resolve(); });
        reader.baseUrl = second;
      });
      const ack = await reader.subscribe('room') as { data?: unknown };
      await until(() => got.length === 3);
      expect(ack.data).toEqual({ replayed: 3 - before });
      expect(got).toEqual([{ n: 1 }, { n: 2 }, { n: 3 }]);
    } finally {
      reader.disconnect();
      writer.disconnect();
    }
  });
});
