/**
 * Topic leadership through Redis (live; set LEADERSHIP_REDIS_URL): the Lua
 * script replays every Redis board of `fixtures/leadership.json` and answers
 * as the pure state machine does; two instances agree through it, hand over
 * on an orderly leave, and reap an instance whose lease is gone.
 *
 *   podman run -d --rm --name gatecast-leader-redis -p 16379:6379 docker.io/library/redis:7
 *   LEADERSHIP_REDIS_URL=redis://127.0.0.1:16379 npx vitest run test/leadership-redis-live.test.ts
 */
import { afterAll, describe, expect, it } from 'vitest';
import { readFileSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import { leadershipKeys, LEADERSHIP_KEY_TTL_MS, leadershipRules, type Outcome } from '../src/leadership-rules.js';
import { Leadership, leadershipScript } from '../src/leadership.js';
import type { ClusterMessage } from '../src/cluster-route.js';
import type { Cluster } from '../src/cluster.js';
import { createConnection, removeConnection, type ConnectionEntry } from '../src/connections.js';
import { addSubscription } from '../src/topics.js';
import { defaultHooks, lazyBody, type Context } from '../src/hooks.js';
import type { ResolvedRoute } from '../src/proxy.js';

const url = process.env.LEADERSHIP_REDIS_URL;

interface RedisClient {
  connect(): Promise<unknown>;
  eval(script: string, options: { keys: string[]; arguments: string[] }): Promise<unknown>;
  hGetAll(key: string): Promise<Record<string, string>>;
  pTTL(key: string): Promise<number>;
  exists(key: string): Promise<number>;
  quit(): Promise<unknown>;
}

const fixture = JSON.parse(readFileSync(new URL('./fixtures/leadership.json', import.meta.url), 'utf8')) as {
  boards: { name: string; redis: boolean; steps: Record<string, unknown>[] }[];
  stateBoards: { name: string; steps: Record<string, unknown>[] }[];
};

/** One fixture step through the script: its arguments, and the reply as the fixture writes it. */
async function luaStep(client: RedisClient, keys: string[], step: Record<string, unknown>): Promise<[unknown, unknown]> {
  const now = String(step.now ?? 0);
  const ttl = String(LEADERSHIP_KEY_TTL_MS);
  let args: string[];
  if (step.op === 'join') {
    const m = step.member as { connectionId: string; principal?: string; eligible: boolean; instance: string };
    args = ['join', now, ttl, m.connectionId, m.principal ?? '', m.eligible ? '1' : '0', m.instance];
  } else if (step.op === 'leave') {
    args = ['leave', now, ttl, step.connectionId as string, step.holdUntil !== undefined ? String(step.holdUntil) : ''];
  } else if (step.op === 'reap') {
    args = ['reap', now, ttl, ...(step.dead as string[])];
  } else if (step.op === 'setState') {
    args = ['state', now, ttl, step.connectionId as string, String(step.term), step.covers as string, step.data as string, String(step.keepMs)];
  } else if (step.op === 'getState') {
    args = ['getstate', now, ttl];
  } else {
    args = ['read', now, ttl];
  }
  const reply = JSON.parse(String(await client.eval(leadershipScript(), { keys, arguments: args }))) as Record<string, unknown> | null;
  const leaderOf = (l: { c: string; p?: string } | undefined) => (l ? { leader: { connectionId: l.c, ...(l.p !== undefined ? { principal: l.p } : {}) } } : {});
  if (step.op === 'getState') return [reply, step.state];
  if (step.op === 'setState') {
    const r = reply as { ok: boolean; term: number; leader?: { c: string; p?: string } };
    return [r.ok ? { ok: true, term: r.term } : { ok: false, term: r.term, ...leaderOf(r.leader) }, step.answer];
  }
  const r = reply as { changed: boolean; term: number; leader?: { c: string; p?: string } };
  const got: Outcome = { changed: r.changed, term: r.term, ...leaderOf(r.leader) };
  return [got, step.outcome];
}

const opened: ConnectionEntry[] = [];
afterAll(() => { for (const e of opened) removeConnection(e.connectionId); });

describe.runIf(url)('leadership through Redis', () => {
  it('⚠ the Lua script answers every Redis board of the fixture as the state machine does', async () => {
    const { createClient } = (await import('redis')) as unknown as { createClient(o: { url: string }): RedisClient };
    const client = createClient({ url: url! });
    await client.connect();
    try {
      for (const scenario of [...fixture.boards.filter((b) => b.redis), ...fixture.stateBoards]) {
        const keys = leadershipKeys(`gctest-${randomUUID()}`, 'doc.1');
        for (const [n, step] of scenario.steps.entries()) {
          const [got, want] = await luaStep(client, keys, step);
          expect(got, `${scenario.name}, step ${n}`).toEqual(want);
        }
      }
    } finally {
      await client.quit();
    }
  });

  it('⚠ two instances agree, hand over on an orderly leave, and reap an instance whose lease is gone', async () => {
    const keyBase = `gctest-${randomUUID()}`;
    const listeners = new Map<string, (m: ClusterMessage) => void>();
    const gone = new Set<string>();
    const cluster = (tag: string): Cluster => ({
      tag,
      active: true,
      onMessage(l: (m: ClusterMessage) => void) { listeners.set(tag, l); return () => listeners.delete(tag); },
      async send(m: ClusterMessage) { for (const [other, l] of listeners) if (other !== tag) l(m); },
      async goneByLease(tags: readonly string[]) { return tags.filter((t) => gone.has(t)); },
    }) as unknown as Cluster;
    const rules = leadershipRules({ topics: { 'doc.*': {} } });
    const one = new Leadership({ rules, tag: 'one', cluster: cluster('one'), redis: { url: url!, keyBase }, intervalMs: 50, leaseMs: 150 });
    const two = new Leadership({ rules, tag: 'two', cluster: cluster('two'), redis: { url: url!, keyBase }, intervalMs: 50, leaseMs: 150 });
    expect(one.mode).toBe('redis');
    one.start(); two.start();
    const route: ResolvedRoute = { ...defaultHooks, backend: 'default' };
    const ctx: Context = { method: 'GET', path: '/', headers: {}, backend: 'default', ...lazyBody(async () => Buffer.alloc(0)) };
    const frames = new Map<string, Record<string, unknown>[]>();
    const conn = () => {
      const entry = createConnection(route, ctx, (d) => frames.get(entry.connectionId)!.push(JSON.parse(d) as Record<string, unknown>), 'ws');
      frames.set(entry.connectionId, []);
      opened.push(entry);
      return entry;
    };
    try {
      const a = conn(); const b = conn(); const c = conn();
      addSubscription(a.connectionId, 'doc.1'); addSubscription(b.connectionId, 'doc.1'); addSubscription(c.connectionId, 'doc.1');
      expect(await one.join(a, 'doc.1', true)).toMatchObject({ connectionId: a.connectionId, term: 1, you: true });
      expect(await two.join(b, 'doc.1', true)).toMatchObject({ connectionId: a.connectionId, term: 1, you: false });
      await one.join(c, 'doc.1', true);
      await one.leave(a.connectionId, 'doc.1', false);
      // Two was told by the notice; its subscriber leads.
      expect(frames.get(b.connectionId)!.at(-1)).toEqual({ topic: 'doc.1', action: 'leader', leader: { connectionId: b.connectionId, term: 2, you: true }, '$gatecast': true });
      expect(await one.leader('doc.1')).toEqual({ connectionId: b.connectionId, term: 2 });
      // Two's lease is gone: one's sweep reaps its member, and c leads.
      gone.add('two');
      listeners.delete('two');
      for (let i = 0; i < 100 && (await one.leader('doc.1'))?.connectionId !== c.connectionId; i++) await new Promise((r) => setTimeout(r, 20));
      expect(await one.leader('doc.1')).toEqual({ connectionId: c.connectionId, term: 3 });
    } finally {
      await one.stop(); await two.stop();
    }
  });
});

describe.runIf(url)('the topic state through Redis', () => {
  it('⚠ the leader on one instance sets it; a joiner on the other reads it from Redis; a waiting one there is sent it; keepMs is the key\'s expiry', async () => {
    const { createClient } = (await import('redis')) as unknown as { createClient(o: { url: string }): RedisClient };
    const redis = createClient({ url: url! });
    await redis.connect();
    const keyBase = `gctest-${randomUUID()}`;
    const listeners = new Map<string, (m: ClusterMessage) => void>();
    const cluster = (tag: string): Cluster => ({
      tag,
      active: true,
      onMessage(l: (m: ClusterMessage) => void) { listeners.set(tag, l); return () => listeners.delete(tag); },
      async send(m: ClusterMessage) { for (const [other, l] of listeners) if (other !== tag) l(m); },
      async goneByLease() { return []; },
    }) as unknown as Cluster;
    const rules = leadershipRules({ topics: { 'doc.*': { state: { keepMs: 60_000 } } } });
    const one = new Leadership({ rules, tag: 'one', cluster: cluster('one'), redis: { url: url!, keyBase }, intervalMs: 1000, leaseMs: 3000 });
    const two = new Leadership({ rules, tag: 'two', cluster: cluster('two'), redis: { url: url!, keyBase }, intervalMs: 1000, leaseMs: 3000 });
    one.start(); two.start();
    const route: ResolvedRoute = { ...defaultHooks, backend: 'default' };
    const ctx: Context = { method: 'GET', path: '/', headers: {}, backend: 'default', ...lazyBody(async () => Buffer.alloc(0)) };
    const frames = new Map<string, Record<string, unknown>[]>();
    const conn = () => {
      const entry = createConnection(route, ctx, (d) => frames.get(entry.connectionId)!.push(JSON.parse(d) as Record<string, unknown>), 'ws');
      frames.set(entry.connectionId, []);
      opened.push(entry);
      return entry;
    };
    const [, , , stateKey] = leadershipKeys(keyBase, 'doc.7');
    try {
      const a = conn(); const b = conn(); const c = conn();
      for (const e of [a, b, c]) addSubscription(e.connectionId, 'doc.7');
      await one.join(a, 'doc.7', true);
      await two.join(b, 'doc.7', true);
      // b, on two, finds no state anywhere: it waits, and a — on one — is asked.
      expect(await two.stateFor('doc.7')).toBeNull();
      two.awaitState(b.connectionId, 'doc.7');
      for (let i = 0; i < 50 && !frames.get(a.connectionId)!.some((f) => f.action === 'stateWanted'); i++) await new Promise((r) => setTimeout(r, 10));
      expect(frames.get(a.connectionId)!.filter((f) => f.action === 'stateWanted')).toEqual([{ topic: 'doc.7', action: 'stateWanted', stateWanted: true, '$gatecast': true }]);
      expect(await two.setState(b.connectionId, 'doc.7', 1, 'id-0', 'AQ==', 1), 'fenced in Redis').toEqual({ ok: false, term: 1, leader: { connectionId: a.connectionId } });
      expect(await one.setState(a.connectionId, 'doc.7', 1, 'id-1', 'AQID', 3)).toEqual({ ok: true, term: 1 });
      // In Redis, under the topic's hash tag.
      expect(await redis.hGetAll(stateKey)).toEqual({ data: 'AQID', covers: 'id-1', term: '1', keep: '60000' });
      for (let i = 0; i < 50 && !frames.get(b.connectionId)!.some((f) => f.action === 'state'); i++) await new Promise((r) => setTimeout(r, 10));
      expect(frames.get(b.connectionId)!.filter((f) => f.action === 'state')).toEqual([{ topic: 'doc.7', action: 'state', state: { dataBase64: 'AQID', covers: 'id-1', term: 1 }, '$gatecast': true }]);
      // A joiner on two reads it from Redis; so does the server API.
      await two.join(c, 'doc.7', true);
      expect(await two.stateFor('doc.7')).toEqual({ data: 'AQID', covers: 'id-1', term: 1 });
      expect(await two.topicState('doc.7')).toEqual({ bytes: Buffer.from([1, 2, 3]), covers: 'id-1', term: 1 });
      // While members remain, the key does not run out; after the last leaves, it lives keepMs.
      expect(await redis.pTTL(stateKey)).toBeGreaterThan(LEADERSHIP_KEY_TTL_MS - 5_000);
      await one.leave(a.connectionId, 'doc.7', false);
      await two.leave(b.connectionId, 'doc.7', false);
      await two.leave(c.connectionId, 'doc.7', false);
      const ttl = await redis.pTTL(stateKey);
      expect(ttl).toBeGreaterThan(55_000);
      expect(ttl).toBeLessThanOrEqual(60_000);
      expect(await one.stateFor('doc.7'), 'kept for whoever comes next').toEqual({ data: 'AQID', covers: 'id-1', term: 1 });
    } finally {
      await one.stop(); await two.stop();
      await redis.quit();
    }
  });
});
