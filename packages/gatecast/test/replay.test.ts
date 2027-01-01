/**
 * Replay (docs/REPLAY.md): a client that reconnects receives what it missed,
 * or is told it missed too much. Against a real gateway, with gatecast/client.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { WebSocket } from 'ws';
import { startServer, type StartServerResult } from '../src/server.js';
import { MessageClient } from '../src/browser/index';
import { PATTERN_CLOCK_MARGIN_MS, replayRules } from '../src/replay.js';

describe('replayRules', () => {
  it('true: every topic, default limits', () => {
    expect(replayRules(true)).toEqual([{ pattern: '**', limits: { maxMessages: 1000, maxAgeMs: 300_000 } }]);
  });
  it('limits and topics, in order; false never records', () => {
    expect(replayRules({ maxMessages: 10, topics: { 'chat.*': { maxAgeMs: 5 }, 'presence.*': false, '**': true } })).toEqual([
      { pattern: 'chat.*', limits: { maxMessages: 10, maxAgeMs: 5 } },
      { pattern: 'presence.*', limits: false },
      { pattern: '**', limits: { maxMessages: 10, maxAgeMs: 300_000 } },
    ]);
  });
  it('off', () => {
    expect(replayRules(undefined)).toEqual([]);
    expect(replayRules(false)).toEqual([]);
  });
});

let proxy: StartServerResult;
let base: string;
let dir: string;
/** When the server (and its replay memory) started. */
let startedAt = 0;

beforeAll(async () => {
  dir = mkdtempSync(join(tmpdir(), 'gatecast-replay-'));
  writeFileSync(join(dir, 'a-chat.js'), `export default { name: 'chat', shouldHandle: '/chat', auth: false, messaging: true,
    replay: { maxMessages: 3, topics: { 'presence.*': false, '**': true } } };`);
  writeFileSync(join(dir, 'b-plain.js'), `export default { name: 'plain', shouldHandle: '/plain', auth: false, messaging: true };`);
  proxy = await startServer({
    port: 0, logPrefix: 'replay', handlersDir: dir, builtinPlugins: false, backends: { default: 'http://127.0.0.1:9' },
    // Redis configured but unreachable: memory answers (the fallback).
    pubsubConfig: { redis: { url: 'redis://127.0.0.1:1' } },
  });
  base = `http://127.0.0.1:${(proxy.server.address() as AddressInfo).port}`;
  // After start-up: no earlier than the replay store's own start, which the margin must clear.
  startedAt = Date.now();
});

afterAll(async () => {
  await proxy.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  rmSync(dir, { recursive: true, force: true });
});

type Client = InstanceType<typeof MessageClient>;
const connected = (c: Client) => new Promise<void>((resolve, reject) => {
  const off = c.on('connect', () => { off(); resolve(); });
  c.on('error', (err: unknown) => reject(err instanceof Error ? err : new Error(String(err))));
  c.connect();
});
const until = async (check: () => boolean) => {
  for (let i = 0; i < 200 && !check(); i++) await new Promise((r) => setTimeout(r, 10));
};

describe('resuming after a reconnect', () => {
  it('receives exactly what was missed, in order, once', async () => {
    const reader = new MessageClient({ baseUrl: base, path: '/chat', reconnect: false });
    const writer = new MessageClient({ baseUrl: base, path: '/chat', reconnect: false });
    const got: { id?: string; data: unknown }[] = [];
    reader.on('topic', 'chat.1', (m: { id?: string; data: unknown }) => got.push({ id: m.id, data: m.data }));
    try {
      await Promise.all([connected(reader), connected(writer)]);
      await reader.subscribe('chat.1');
      await writer.publish('chat.1', { n: 1 });
      await until(() => got.length === 1);
      expect(got[0].id).toMatch(/^[0-9a-z]+-[0-9a-z]+-[0-9a-z]+$/);

      reader.disconnect();
      await writer.publish('chat.1', { n: 2 });
      await writer.publish('chat.1', { n: 3 });
      // A message published while the close was under way may still have
      // reached it — and moved its cursor; the resume replays only the rest.
      const before = got.length;

      await connected(reader);
      const ack = await reader.subscribe('chat.1') as { data?: { replayed?: number } };
      await until(() => got.length === 3);
      expect(got.map((m) => m.data)).toEqual([{ n: 1 }, { n: 2 }, { n: 3 }]);
      expect(ack.data).toEqual({ replayed: 3 - before });
    } finally {
      reader.disconnect();
      writer.disconnect();
    }
  });

  it('missed more than is kept (maxMessages 3): a gap, and the client says so', async () => {
    const reader = new MessageClient({ baseUrl: base, path: '/chat', reconnect: false });
    const writer = new MessageClient({ baseUrl: base, path: '/chat', reconnect: false });
    const gaps: string[] = [];
    reader.on('gap', (topic: string) => gaps.push(topic));
    let last = 0;
    reader.on('topic', 'chat.2', () => { last += 1; });
    try {
      await Promise.all([connected(reader), connected(writer)]);
      await reader.subscribe('chat.2');
      await writer.publish('chat.2', { n: 0 });
      await until(() => last === 1);
      reader.disconnect();
      for (let n = 1; n <= 4; n++) await writer.publish('chat.2', { n });
      await connected(reader);
      const ack = await reader.subscribe('chat.2') as { data?: unknown };
      expect(ack.data).toEqual({ replayed: 0, gap: true });
      expect(gaps).toEqual(['chat.2']);
    } finally {
      reader.disconnect();
      writer.disconnect();
    }
  });
});

describe('ephemeral publishes', () => {
  it('⚠ delivered without an id, acknowledged without one, never replayed — binary too', async () => {
    const reader = new MessageClient({ baseUrl: base, path: '/chat', reconnect: false });
    const writer = new MessageClient({ baseUrl: base, path: '/chat', reconnect: false });
    const got: { id?: string; ephemeral?: true; data: unknown; bytes?: Uint8Array }[] = [];
    reader.on('topic', 'chat.e', (m: { id?: string; ephemeral?: true; data: unknown; bytes?: Uint8Array }) => got.push(m));
    try {
      await Promise.all([connected(reader), connected(writer)]);
      await reader.subscribe('chat.e');
      const kept = await writer.publish('chat.e', { n: 1 }) as { data: { id?: string } };
      const ack = await writer.publish('chat.e', { n: 2 }, { ephemeral: true }) as { data: Record<string, unknown> };
      await writer.publish('chat.e', new Uint8Array([1, 2, 3]), { ephemeral: true });
      await writer.publish('chat.e', { n: 4 }, { ephemeral: false });
      await until(() => got.length === 4);
      expect(typeof kept.data.id).toBe('string');
      expect(ack.data).toEqual({ recipients: 1 });
      expect(got.map((m) => [m.ephemeral ?? false, typeof m.id])).toEqual([[false, 'string'], [true, 'undefined'], [true, 'undefined'], [false, 'string']]);
      expect([...got[2].bytes!]).toEqual([1, 2, 3]);

      // A late reader resuming from the first sees only the recorded one.
      const late = new MessageClient({ baseUrl: base, path: '/chat', reconnect: false });
      const replayed: unknown[] = [];
      late.on('topic', 'chat.e', (m: { data: unknown }) => replayed.push(m.data));
      try {
        await connected(late);
        const resumed = await late.subscribe('chat.e', { since: kept.data.id }) as { data?: unknown };
        await until(() => replayed.length === 1);
        expect(resumed.data).toEqual({ replayed: 1 });
        expect(replayed).toEqual([{ n: 4 }]);
      } finally {
        late.disconnect();
      }
    } finally {
      reader.disconnect();
      writer.disconnect();
    }
  });
});

describe('resuming a pattern subscription', () => {
  it('⚠ the topics it saw from their ids, and a topic that began while away from at', async () => {
    const reader = new MessageClient({ baseUrl: base, path: '/chat', reconnect: false });
    const writer = new MessageClient({ baseUrl: base, path: '/chat', reconnect: false });
    const got: { topic: string; data: unknown }[] = [];
    const gaps: string[] = [];
    reader.on('topic', 'room.*', (m: { topic: string; data: unknown }) => got.push({ topic: m.topic, data: m.data }));
    reader.on('gap', (topic: string) => gaps.push(topic));
    // New topics replay from at less the clock margin, which must not reach
    // back before this server's memory began (that would be a gap).
    const wait = startedAt + PATTERN_CLOCK_MARGIN_MS + 50 - Date.now();
    if (wait > 0) await new Promise((r) => setTimeout(r, wait));
    try {
      await Promise.all([connected(reader), connected(writer)]);
      const first = await reader.subscribe('room.*') as { data?: { at?: unknown } };
      expect(typeof first.data?.at).toBe('number');
      await writer.publish('room.a', { n: 1 });
      await until(() => got.length === 1);

      reader.disconnect();
      await writer.publish('room.a', { n: 2 });
      await writer.publish('room.b', { n: 1 });
      const before = got.length;

      await connected(reader);
      const ack = await reader.subscribe('room.*') as { data?: { replayed?: number; at?: number } };
      await until(() => got.length === 3);
      expect(got).toEqual([
        { topic: 'room.a', data: { n: 1 } },
        { topic: 'room.a', data: { n: 2 } },
        { topic: 'room.b', data: { n: 1 } },
      ]);
      expect(ack.data?.replayed).toBe(3 - before);
      expect(gaps).toEqual([]);
    } finally {
      reader.disconnect();
      writer.disconnect();
    }
  });

  it('a topic that dropped messages by count after at is a gap', async () => {
    const at = Date.now();
    const writer = new MessageClient({ baseUrl: base, path: '/chat', reconnect: false });
    try {
      await connected(writer);
      // maxMessages 3: the fourth trims the first, recorded after at.
      for (let n = 1; n <= 4; n++) await writer.publish('lane.x', { n });
      await new Promise((r) => setTimeout(r, 50));
    } finally {
      writer.disconnect();
    }
    const replies = await raw('/chat', [{ topic: 'lane.*', action: 'subscribe', since: { topics: {}, at }, _ref: 's' }]);
    expect(replies.at(-1)).toMatchObject({ data: { replayed: 0, gap: true } });
  });
});

/** A raw WebSocket exchange, to send what the client would not. */
async function raw(path: string, frames: Record<string, unknown>[]): Promise<Record<string, unknown>[]> {
  const ws = new WebSocket(`${base.replace('http', 'ws')}${path}`, 'gatecast.json.v1');
  const replies: Record<string, unknown>[] = [];
  await new Promise<void>((resolve, reject) => { ws.once('open', () => resolve()); ws.once('error', reject); });
  ws.on('message', (m) => replies.push(JSON.parse(String(m)) as Record<string, unknown>));
  await new Promise((r) => setTimeout(r, 50)); // the greeting, if any
  for (const frame of frames) {
    const before = replies.length;
    ws.send(JSON.stringify(frame));
    await until(() => replies.length > before);
  }
  await new Promise((r) => setTimeout(r, 50));
  ws.close();
  // Topic frames only — not the connection's greeting.
  return replies.filter((reply) => typeof reply.topic === 'string');
}

describe('what a resume cannot answer is a gap', () => {
  it.each([
    ['an unknown since', '/chat', 'chat.9'],
    ['a route without replay', '/plain', 'chat.9'],
    ['a topic the route does not record (presence.*: false)', '/chat', 'presence.1'],
    ['a pattern subscription with one topic\'s id', '/chat', 'chat.*'],
  ])('%s', async (_label, path, topic) => {
    const replies = await raw(path, [{ topic, action: 'subscribe', since: 'nope-1-x', _ref: 's' }]);
    expect(replies.at(-1)).toMatchObject({ topic, action: 'subscribed', _ref: 's', data: { replayed: 0, gap: true } });
  });

  it.each([
    ['no at (the client followed too many topics)', { topics: {} }],
    ['an at before this instance started', { topics: {}, at: 0 }],
    ['a topic the pattern does not match', { topics: { 'other.1': 'x-1-y' }, at: Date.now() }],
    ['a known topic\'s id gone', { topics: { 'chat.p': 'nope-1-x' }, at: Date.now() }],
  ])('a pattern resume: %s', async (_label, since) => {
    const replies = await raw('/chat', [{ topic: 'chat.*', action: 'subscribe', since, _ref: 's' }]);
    expect(replies.at(-1)).toMatchObject({ topic: 'chat.*', action: 'subscribed', _ref: 's', data: { replayed: 0, gap: true } });
    expect(typeof (replies.at(-1)!.data as { at?: unknown }).at).toBe('number');
  });

  it('a pattern resume shape on one topic is a gap', async () => {
    const replies = await raw('/chat', [{ topic: 'chat.9', action: 'subscribe', since: { topics: {}, at: Date.now() }, _ref: 's' }]);
    expect(replies.at(-1)).toMatchObject({ data: { replayed: 0, gap: true } });
  });

  it('a subscribe without since is answered as before', async () => {
    const replies = await raw('/chat', [{ topic: 'chat.9', action: 'subscribe', _ref: 's' }]);
    expect(replies.at(-1)).toEqual({ topic: 'chat.9', action: 'subscribed', _ref: 's' });
  });

  it('a pattern subscription on a replaying route is told this server\'s at; elsewhere, as before', async () => {
    const before = Date.now();
    const [reply] = await raw('/chat', [{ topic: 'chat.*', action: 'subscribe', _ref: 's' }]);
    expect(reply).toMatchObject({ topic: 'chat.*', action: 'subscribed', _ref: 's' });
    const at = (reply.data as { at: number }).at;
    expect(at).toBeGreaterThanOrEqual(before);
    expect(at).toBeLessThanOrEqual(Date.now());
    const plain = await raw('/plain', [{ topic: 'chat.*', action: 'subscribe', _ref: 's' }]);
    expect(plain.at(-1)).toEqual({ topic: 'chat.*', action: 'subscribed', _ref: 's' });
  });
});

describe('ids', () => {
  it('a client cannot choose one; an unrecorded topic gets none', async () => {
    const replies = await raw('/chat', [
      { topic: 'chat.3', action: 'subscribe', _ref: 's1' },
      { topic: 'presence.3', action: 'subscribe', _ref: 's2' },
      { topic: 'chat.3', data: 1, id: 'forged', echo: true, _ref: 'p1' },
      { topic: 'presence.3', data: 1, echo: true, _ref: 'p2' },
    ]);
    const chat = replies.find((r) => r.topic === 'chat.3' && r.data === 1)!;
    expect(chat.id).not.toBe('forged');
    expect(typeof chat.id).toBe('string');
    const presence = replies.find((r) => r.topic === 'presence.3' && r.data === 1)!;
    expect(presence.id).toBeUndefined();
  });
});
