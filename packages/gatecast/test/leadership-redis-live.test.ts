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
  quit(): Promise<unknown>;
}

const fixture = JSON.parse(readFileSync(new URL('./fixtures/leadership.json', import.meta.url), 'utf8')) as {
  boards: { name: string; redis: boolean; steps: Record<string, unknown>[] }[];
};

const opened: ConnectionEntry[] = [];
afterAll(() => { for (const e of opened) removeConnection(e.connectionId); });

describe.runIf(url)('leadership through Redis', () => {
  it('⚠ the Lua script answers every Redis board of the fixture as the state machine does', async () => {
    const { createClient } = (await import('redis')) as unknown as { createClient(o: { url: string }): RedisClient };
    const client = createClient({ url: url! });
    await client.connect();
    try {
      for (const scenario of fixture.boards.filter((b) => b.redis)) {
        const keys = leadershipKeys(`gctest-${randomUUID()}`, 'doc.1');
        for (const [n, step] of scenario.steps.entries()) {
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
          } else {
            args = ['read', now, ttl];
          }
          const reply = JSON.parse(String(await client.eval(leadershipScript(), { keys, arguments: args }))) as { changed: boolean; term: number; leader?: { c: string; p?: string } };
          const got: Outcome = {
            changed: reply.changed,
            term: reply.term,
            ...(reply.leader ? { leader: { connectionId: reply.leader.c, ...(reply.leader.p !== undefined ? { principal: reply.leader.p } : {}) } } : {}),
          };
          expect(got, `${scenario.name}, step ${n}`).toEqual(step.outcome);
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
      expect(frames.get(b.connectionId)!.at(-1)).toEqual({ topic: 'doc.1', action: 'leader', leader: { connectionId: b.connectionId, term: 2, you: true } });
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
