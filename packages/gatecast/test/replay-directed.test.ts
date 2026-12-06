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
  it('⚠ memory cannot vouch for a resume: a pattern and a single topic are gaps (no Redis)', async () => {
    const d = mkdtempSync(join(tmpdir(), 'gatecast-replay-directed-'));
    writeFileSync(join(d, 'chat.js'), `export default { name: 'chat', shouldHandle: '/', auth: false, messaging: true, replay: true };`);
    const directed = await startServer({
      port: 0, logPrefix: 'replay-directed', handlersDir: d, builtinPlugins: false, backends: { default: 'http://127.0.0.1:9' },
      pubsub: 'directed-test',
      pubsubPlugins: [{ name: 'directed-test', publish() {}, onSubscribe() {} }],
    });
    try {
      const url = `ws://127.0.0.1:${(directed.server.address() as AddressInfo).port}/`;
      const ws = new WebSocket(url, 'gatecast.json.v1');
      const replies: Record<string, unknown>[] = [];
      await new Promise<void>((resolve, reject) => { ws.once('open', () => resolve()); ws.once('error', reject); });
      ws.on('message', (m) => replies.push(JSON.parse(String(m)) as Record<string, unknown>));
      ws.send(JSON.stringify({ topic: 'room.*', action: 'subscribe', since: { topics: {}, at: Date.now() }, _ref: 's' }));
      await until(() => replies.some((r) => r._ref === 's'));
      expect(replies.find((r) => r._ref === 's')).toMatchObject({ data: { replayed: 0, gap: true } });

      // ⚠ One topic too: memory holds the id, but under a directed transport it
      // may have missed what came after (no local subscriber) — without Redis, a gap.
      ws.send(JSON.stringify({ topic: 'doc.1', action: 'subscribe', _ref: 'd1' }));
      await until(() => replies.some((r) => r._ref === 'd1'));
      ws.send(JSON.stringify({ topic: 'doc.1', data: { n: 1 }, echo: true, _ref: 'p1' }));
      await until(() => replies.some((r) => r.topic === 'doc.1' && typeof r.id === 'string'));
      const id = replies.find((r) => r.topic === 'doc.1' && typeof r.id === 'string')!.id;
      ws.send(JSON.stringify({ topic: 'doc.1', data: { n: 2 }, _ref: 'p2' }));
      await until(() => replies.some((r) => r._ref === 'p2'));
      ws.send(JSON.stringify({ topic: 'doc.1', action: 'subscribe', since: id, _ref: 'd2' }));
      await until(() => replies.some((r) => r._ref === 'd2'));
      ws.close();
      expect(replies.find((r) => r._ref === 'd2')).toMatchObject({ data: { replayed: 0, gap: true } });
    } finally {
      await directed.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
      rmSync(d, { recursive: true, force: true });
    }
  });
});

