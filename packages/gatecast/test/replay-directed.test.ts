/**
 * Replay with a directed transport (docs/REPLAY.md): an instance receives only
 * what its own clients subscribed to, so its memory cannot vouch for a topic it
 * never heard of — a pattern resume is a gap. Its own file: the replay policy
 * is process-wide.
 */
import { describe, expect, it } from 'vitest';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { WebSocket } from 'ws';
import { startServer } from '../src/server.js';

const until = async (check: () => boolean) => {
  for (let i = 0; i < 200 && !check(); i++) await new Promise((r) => setTimeout(r, 10));
};

describe('a directed transport', () => {
  it('⚠ new topics cannot be vouched for: a pattern resume is a gap', async () => {
    const d = mkdtempSync(join(tmpdir(), 'gatecast-replay-directed-'));
    writeFileSync(join(d, 'chat.js'), `export default { name: 'chat', shouldHandle: '/', auth: false, messaging: true, replay: true };`);
    const directed = await startServer({
      port: 0, logPrefix: 'replay-directed', handlersDir: d, builtinPlugins: false, backends: { default: 'http://127.0.0.1:9' },
      pubsub: 'directed-test',
      pubsubPlugins: [{ name: 'directed-test', publish() {}, onSubscribe() {} }],
    });
    try {
      const url = `ws://127.0.0.1:${(directed.server.address() as AddressInfo).port}/`;
      const ws = new WebSocket(url);
      const replies: Record<string, unknown>[] = [];
      await new Promise<void>((resolve, reject) => { ws.once('open', () => resolve()); ws.once('error', reject); });
      ws.on('message', (m) => replies.push(JSON.parse(String(m)) as Record<string, unknown>));
      ws.send(JSON.stringify({ topic: 'room.*', action: 'subscribe', since: { topics: {}, at: Date.now() }, _ref: 's' }));
      await until(() => replies.some((r) => r._ref === 's'));
      ws.close();
      expect(replies.find((r) => r._ref === 's')).toMatchObject({ data: { replayed: 0, gap: true } });
    } finally {
      await directed.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
      rmSync(d, { recursive: true, force: true });
    }
  });
});

