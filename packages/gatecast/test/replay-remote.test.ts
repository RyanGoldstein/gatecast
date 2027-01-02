/**
 * Replay across instances without Redis (docs/REPLAY.md), in one gateway:
 * memory answers only from what it holds WHOLE (`noteReplayHole`); an answer
 * to `replay.request` is refused unsigned (403) and unasked (404), accepted
 * once; and the peer transport's wiring in startServer — refused at start
 * when it cannot authenticate or be reached, its path never proxied.
 * ⇄ Rust `replay::tests::memory_answers_only_from_an_entry_recorded_since_it_was_last_WHOLE`
 * and `REPLAY_an_answer_is_refused_unsigned_403_and_unasked_404`.
 * The fleets are in peer-fleet.test.ts and cross-runtime/peer.parity.test.ts.
 */
import type { AddressInfo } from 'node:net';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { WebSocket } from 'ws';

import { getCluster } from '../src/cluster.js';
import { REPLAY_REQUEST_HEADER } from '../src/peer-rules.js';
import { getReplayRemote } from '../src/replay-remote.js';
import {
  PATTERN_CLOCK_MARGIN_MS, configureReplay, noteReplayHole, recordForReplay, replayMemorySince, replayPatternSince, replayResume, replayRules, replaySince,
} from '../src/replay.js';
import { startServer, type StartServerResult } from '../src/server.js';

const SECRET = 'replay-secret-0123456789';
const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

describe('replay memory is answered only while whole', () => {
  it('⚠ a hole (messages from elsewhere may be missing) stops memory vouching for anything before it', async () => {
    configureReplay({ rules: replayRules({ maxMessages: 10 }), instanceId: 'whole-test' });
    try {
      const record = (n: number): string => recordForReplay('room.a', { topic: 'room.a', n }).id as string;
      const first = record(1);
      record(2);
      expect(await replaySince('room.a', first)).toEqual({ frames: [expect.stringContaining('"n":2')] });
      expect(replayMemorySince('room.a', first)).toHaveLength(1);
      // A pattern resume whose subscription began now: memory vouches for new topics since.
      // ⚠ After the clock moved past the records: the cutoff is inclusive, so in the same millisecond they count.
      await sleep(2);
      const at = Date.now() + PATTERN_CLOCK_MARGIN_MS;
      expect(await replayPatternSince('room.*', { topics: {}, at })).toEqual({ frames: [] });

      await sleep(3);
      noteReplayHole();
      expect(await replaySince('room.a', first)).toEqual({ gap: true });
      expect(replayMemorySince('room.a', first)).toBeUndefined();
      expect(await replayPatternSince('room.*', { topics: {}, at }), 'new topics from before the hole').toEqual({ gap: true });
      // Without another instance to ask, a resume is the same gap.
      expect(await replayResume('room.a', first)).toEqual({ gap: true });

      // Recorded after it: answered again.
      const third = record(3);
      record(4);
      expect(replayMemorySince('room.a', third)).toHaveLength(1);
      expect(replayMemorySince('room.other', third), 'not recorded there').toBeUndefined();
    } finally {
      configureReplay(undefined);
    }
  });
});

describe('the peer transport in startServer', () => {
  let proxy: StartServerResult;
  let base: string;

  beforeAll(async () => {
    proxy = await startServer({
      port: 0, logPrefix: 'replay-remote', handlersDir: false, builtinPlugins: false, auth: false,
      backends: { default: 'http://127.0.0.1:9' },
      hooks: { name: 'all', shouldHandle: '/', auth: false, messaging: true, replay: { maxMessages: 10 } } as never,
      pubsub: 'peer',
      pubsubConfig: { peer: { urls: 'http://127.0.0.1:1', secret: SECRET } },
      authConfig: { internal: { cidrs: 'private' } },
      callbackBaseUrl: 'http://127.0.0.1:1',
      cluster: true,
    });
    base = `http://127.0.0.1:${(proxy.server.address() as AddressInfo).port}`;
    for (let i = 0; i < 200 && !getCluster()?.active; i++) await sleep(10);
  });
  afterAll(async () => { await proxy?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }); });

  it('⚠ an answer to replay.request: unasked 404, a bad signature 403, asked once 200 then 404', async () => {
    const replyUrl = getCluster()!.replyUrl!;
    const local = replyUrl.replace('http://127.0.0.1:1', base);
    const post = (to: string, id: string, body = '{"frames":[]}') =>
      fetch(to, { method: 'POST', headers: { 'content-type': 'application/json', [REPLAY_REQUEST_HEADER]: id }, body });
    expect((await post(local, 'Rq0123456789abcdefABCD')).status).toBe(404);
    expect((await post(`${local}x`, 'Rq0123456789abcdefABCD')).status).toBe(403);

    // Asked: the book waits on an id (no other instance is known, so ask the book directly).
    const remote = getReplayRemote()!;
    const book = (remote as unknown as { book: { ask(id: string, t: string, s: string, now: number): void } }).book;
    const waiters = (remote as unknown as { waiters: Map<string, { resolve(f?: string[]): void; timer: NodeJS.Timeout }> }).waiters;
    let got: string[] | undefined;
    book.ask('Rq0123456789abcdefABCE', 'room.a', 'x', Date.now());
    waiters.set('Rq0123456789abcdefABCE', { resolve: (f) => { got = f; }, timer: setTimeout(() => {}, 1) });
    expect((await post(local, 'Rq0123456789abcdefABCE', '{"frames":"nope"}')).status).toBe(400);
    book.ask('Rq0123456789abcdefABCE', 'room.a', 'x', Date.now());
    waiters.set('Rq0123456789abcdefABCE', { resolve: (f) => { got = f; }, timer: setTimeout(() => {}, 1) });
    expect((await post(local, 'Rq0123456789abcdefABCE', '{"frames":["{\\"topic\\":\\"room.a\\",\\"id\\":\\"b\\"}"]}')).status).toBe(200);
    expect(got).toEqual(['{"topic":"room.a","id":"b"}']);
    expect((await post(local, 'Rq0123456789abcdefABCE')).status, 'once').toBe(404);
  });

  it('a plain request to {prefix}/peer is refused 400, never proxied; a WebSocket without the handshake gets a challenge', async () => {
    const plain = await fetch(`${base}/_/peer`);
    expect(plain.status).toBe(400);
    const ws = new WebSocket(`${base.replace('http', 'ws')}/_/peer`, 'gatecast.peer.v1');
    const first = await new Promise<string>((resolve, reject) => {
      ws.once('message', (d) => resolve(d.toString()));
      ws.once('error', reject);
    });
    expect(JSON.parse(first).op).toBe('challenge');
    ws.terminate();
  });

  it('⚠ startServer refuses a peer transport with no secret, or that nobody could reach', async () => {
    const options = {
      port: 0, logPrefix: 'peer-refused', handlersDir: false as const, builtinPlugins: false, auth: false as const,
      backends: { default: 'http://127.0.0.1:9' },
      hooks: { name: 'all', shouldHandle: '/', auth: false, messaging: true } as never,
      pubsub: 'peer',
    };
    await expect(startServer({ ...options, pubsubConfig: { peer: { urls: 'http://127.0.0.1:1' } } })).rejects.toThrow(/secret/);
    await expect(startServer({ ...options, pubsubConfig: { peer: { secret: SECRET } } })).rejects.toThrow(/discovery/);
    await expect(startServer({ ...options, pubsubConfig: { peer: { urls: 'http://127.0.0.1:1', secret: SECRET } } })).rejects.toThrow(/networks/);
  });
});
