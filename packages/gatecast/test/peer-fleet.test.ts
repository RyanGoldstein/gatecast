/**
 * A fleet of TypeScript gateways on the peer transport, no Redis
 * (docs/PEER-TRANSPORT.md): each in its own process (test/peer-fleet/instance.ts),
 * clients on real WebSockets. A message published on one reaches a subscriber
 * on another; topic leadership agrees and hands over when the leader's
 * instance stops, and its state moves to a joiner elsewhere; a late instance
 * resumes from the others' replay memory (docs/REPLAY.md). ⇄ Rust
 * crates/gatecast-proxy/tests/peer.rs (LEADERSHIP_*, REPLAY_*).
 */
import { afterEach, describe, expect, it } from 'vitest';

import { cleanup, client, freePort, instance, sleep, until, type Client, type Frame, type Instance } from './peer-fleet/harness.js';

afterEach(cleanup);

/** Three, each naming the other two. */
async function fleet(extra: { replay?: object; leadership?: object } = {}): Promise<Instance[]> {
  const ports = [await freePort(), await freePort(), await freePort()];
  return Promise.all(ports.map((port, i) => instance({
    name: `fleet-${i}`, port, urls: ports.filter((p) => p !== port).map((p) => `http://127.0.0.1:${p}`), ...extra,
  })));
}

const leaderOf = (c: Client, topic: string): string | null | undefined => {
  // The subscribe reply names the leader; a change is pushed.
  const frame = c.last((f) => (f.action === 'leader' || f.action === 'subscribed') && f.topic === topic && 'leader' in f);
  if (!frame) return undefined;
  const leader = frame.leader as { connectionId?: string } | null;
  return leader?.connectionId ?? null;
};

describe('a fleet of TypeScript gateways on the peer transport', () => {
  it('⚠ a message published on A reaches a subscriber on C', async () => {
    const [a, , c] = await fleet();
    const sub = await client(c.base);
    await sub.ask({ action: 'subscribe', topic: 'room.*' });
    const pub = await client(a.base);
    // Until A has heard C's interest, the publish may not cross: publish until it does.
    await until(() => {
      if (!sub.frames.some((f) => f.topic === 'room.1' && (f.data as Frame | undefined)?.n === 1)) {
        pub.send({ action: 'publish', topic: 'room.1', data: { n: 1 } });
        return false;
      }
      return true;
    }, 'C\'s subscriber got it');
  }, 60_000);

  it('⚠ LEADERSHIP: three instances agree; the leader\'s instance stops and the others hand over', async () => {
    const [one, two, three] = await fleet({ leadership: { topics: { 'doc.*': {} } } });
    const a = await client(one.base);
    const b = await client(two.base);
    const c = await client(three.base);
    await sleep(1_500); // hellos: each instance knows the others
    await a.ask({ action: 'subscribe', topic: 'doc.1' });
    await sleep(200);
    await b.ask({ action: 'subscribe', topic: 'doc.1' });
    await sleep(200);
    await c.ask({ action: 'subscribe', topic: 'doc.1' });
    await until(() => [a, b, c].every((x) => leaderOf(x, 'doc.1') === a.id), 'all agree on a');
    await one.stop();
    await until(() => {
      const x = leaderOf(b, 'doc.1');
      return typeof x === 'string' && x !== a.id && x === leaderOf(c, 'doc.1');
    }, 'two and three agree on a new leader');
  }, 60_000);

  it('⚠ LEADERSHIP: a joiner on another instance gets the state, moved by state.request', async () => {
    const [one, two] = await fleet({ leadership: { topics: { 'doc.*': { state: {} } } } });
    const a = await client(one.base);
    await sleep(1_500);
    await a.ask({ action: 'subscribe', topic: 'doc.1' });
    await until(() => leaderOf(a, 'doc.1') === a.id, 'a leads');
    const set = await a.ask({ action: 'state', topic: 'doc.1', dataBase64: 'AQID', covers: 'id-1', term: 1 });
    expect(set.ok, JSON.stringify(set)).toBe(true);
    const b = await client(two.base);
    await b.ask({ action: 'subscribe', topic: 'doc.1' });
    await until(() => b.frames.some((f) => f.action === 'state' && (f.state as Frame | null)?.dataBase64 === 'AQID'), 'the state reached b');
  }, 60_000);

  it('⚠ REPLAY: a late instance resumes from the others\' memory; a gap when none holds it, and never with Redis', async () => {
    const replay = { maxMessages: 10 };
    const [pa, pb, pc, pd] = [await freePort(), await freePort(), await freePort(), await freePort()];
    const url = (p: number): string => `http://127.0.0.1:${p}`;
    const a = await instance({ name: 'replay-a', port: pa, urls: [url(pb)], replay });
    await instance({ name: 'replay-b', port: pb, urls: [url(pa)], replay });
    await sleep(1_000);
    const pub = await client(a.base);
    const ids: string[] = [];
    for (let n = 1; n <= 3; n++) {
      const answer = await pub.ask({ action: 'publish', topic: 'room.1', data: { n } });
      ids.push((answer.data as { id: string }).id);
    }
    expect(ids.every((id) => typeof id === 'string'), JSON.stringify(ids)).toBe(true);
    await sleep(300);

    // A late instance: its memory starts empty; A and B hold the messages.
    const c = await instance({ name: 'replay-c', port: pc, urls: [url(pa), url(pb)], replay });
    await sleep(1_500); // C knows the others, and they know where C is
    const s = await client(c.base);
    const reply = await s.ask({ action: 'subscribe', topic: 'room.1', since: ids[0] });
    expect(reply.data, JSON.stringify(reply)).toEqual({ replayed: 2 });
    const frames = s.frames.filter((f) => f.topic === 'room.1' && f.action !== 'subscribed');
    expect(frames.map((f) => (f.data as Frame).n)).toEqual([2, 3]);

    // Nobody holds it: a gap, after the wait.
    const t = await client(c.base);
    const gap = await t.ask({ action: 'subscribe', topic: 'room.1', since: 'nobody-has-this' });
    expect(gap.data).toEqual({ replayed: 0, gap: true });

    // With Redis behind replay (here unreachable), nobody is asked: a gap at once.
    const d = await instance({ name: 'replay-d', port: pd, urls: [url(pa), url(pb)], replay, redis: `redis://127.0.0.1:${await freePort()}` });
    await sleep(1_500);
    const u = await client(d.base);
    const began = Date.now();
    const none = await u.ask({ action: 'subscribe', topic: 'room.1', since: ids[0] });
    expect(none.data).toEqual({ replayed: 0, gap: true });
    expect(Date.now() - began, 'no replay.request waited on').toBeLessThan(900);
  }, 90_000);
});
