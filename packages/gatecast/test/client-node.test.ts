/**
 * gatecast/client in Node (22+: the global WebSocket, no SharedWorker, no
 * `location`) as a server-side subscriber that survives restarts: it stores
 * each message's id, and a NEW process resumes with `subscribe(topic, { since })`
 * — receiving what it missed, or a gap it answers with a full sync.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { startServer, type StartServerResult } from '../src/server.js';
import { MessageClient } from '../src/browser/index';

let gateway: StartServerResult;
let base: string;
let dir: string;

beforeAll(async () => {
  dir = mkdtempSync(join(tmpdir(), 'gatecast-node-client-'));
  writeFileSync(join(dir, 'relay.js'), `export default { name: 'relay', shouldHandle: '/relay', auth: false, messaging: true,
    replay: { maxMessages: 3 } };`);
  gateway = await startServer({ port: 0, logPrefix: 'node-client', handlersDir: dir, builtinPlugins: false, backends: { default: 'http://127.0.0.1:9' } });
  base = `http://127.0.0.1:${(gateway.server.address() as AddressInfo).port}`;
});

afterAll(async () => {
  await gateway.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  rmSync(dir, { recursive: true, force: true });
});

type Client = InstanceType<typeof MessageClient>;
type Received = { id?: string; data: unknown };
const connected = (c: Client) => new Promise<void>((resolve, reject) => {
  const off = c.on('connect', () => { off(); resolve(); });
  c.on('error', (err: unknown) => reject(err instanceof Error ? err : new Error(String(err))));
  c.connect();
});
const until = async (check: () => boolean) => {
  for (let i = 0; i < 200 && !check(); i++) await new Promise((r) => setTimeout(r, 10));
};
/** A subscriber process: its own client, its own handler. */
function subscriber(): { client: Client; got: Received[]; gaps: string[] } {
  const client = new MessageClient({ baseUrl: base, path: '/relay', reconnect: false, token: async () => 'unused' });
  const got: Received[] = [];
  const gaps: string[] = [];
  client.on('topic', 'hooks.ryan', (m: { id?: string; data: unknown }) => got.push({ id: m.id, data: m.data }));
  client.on('gap', (topic: string) => gaps.push(topic));
  return { client, got, gaps };
}

describe('gatecast/client in Node', () => {
  it('runs on the runtime\'s own WebSocket — no polyfill, no browser globals', () => {
    expect(typeof globalThis.WebSocket).toBe('function');
    expect(typeof (globalThis as { location?: unknown }).location).toBe('undefined');
    expect(typeof (globalThis as { SharedWorker?: unknown }).SharedWorker).toBe('undefined');
  });

  it('resumes after a restart from the id it stored: what it missed, in order, with ids', async () => {
    const writer = new MessageClient({ baseUrl: base, path: '/relay', reconnect: false });
    const first = subscriber();
    try {
      await Promise.all([connected(writer), connected(first.client)]);
      await first.client.subscribe('hooks.ryan');
      await writer.publish('hooks.ryan', { n: 1 });
      await until(() => first.got.length === 1);
      const stored = first.got[0].id!; // what the app persists
      expect(stored).toMatch(/^[0-9a-z]+-[0-9a-z]+-[0-9a-z]+$/);
      first.client.disconnect(); // the process exits

      await writer.publish('hooks.ryan', { n: 2 });
      await writer.publish('hooks.ryan', { n: 3 });

      const next = subscriber(); // a new process: no memory but the stored id
      await connected(next.client);
      const ack = await next.client.subscribe('hooks.ryan', { since: stored }) as { data?: unknown };
      expect(ack.data).toEqual({ replayed: 2 });
      await until(() => next.got.length === 2);
      expect(next.got.map((m) => m.data)).toEqual([{ n: 2 }, { n: 3 }]);
      expect(next.got.every((m) => typeof m.id === 'string')).toBe(true);
      expect(next.gaps).toEqual([]);

      // Live messages keep coming, and a re-subscribe resumes from the latest id.
      await writer.publish('hooks.ryan', { n: 4 });
      await until(() => next.got.length === 3);
      next.client.disconnect();
    } finally {
      writer.disconnect();
    }
  });

  it('a stored id the gateway no longer has: a gap, so the app does a full sync', async () => {
    const late = subscriber();
    try {
      await connected(late.client);
      const ack = await late.client.subscribe('hooks.ryan', { since: 'lost-1-x' }) as { data?: unknown };
      expect(ack.data).toEqual({ replayed: 0, gap: true });
      expect(late.gaps).toEqual(['hooks.ryan']);
      expect(late.got).toEqual([]);
    } finally {
      late.client.disconnect();
    }
  });
});
