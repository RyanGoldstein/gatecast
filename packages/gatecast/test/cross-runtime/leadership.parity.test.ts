/**
 * Topic leadership across runtimes (docs/LEADERSHIP.md), transport-only: a
 * TypeScript pod (`startServer`) and a Rust pod (`gatecast-server`) on one
 * transport and no Redis agree on a topic's leader, hand over when it leaves,
 * and hand over again when the other pod is killed — after the lease, which
 * the test shortens with `clusterTiming`.
 *
 * The transport is the Elasticsearch registry (directed): an in-process fake.
 * A Redis transport would make Redis the store (leadership's Redis mode), and
 * the fake Redis has no EVAL; the live Redis suites cover that mode.
 *
 * With `LEADERSHIP_REDIS_URL` set (a scratch Redis), the same pair on the
 * Redis transport — Redis the store — share a topic's state: a joiner on one
 * runtime receives the state its leader set on the other, then the replay
 * after it; a waiting subscriber is sent it; and the publish ack carries the
 * replay id.
 *
 * The browser client (`MessageClient.leadership()`, its byRef resolution)
 * runs against both: a leader on one runtime uploads a large state by POST,
 * and a joiner on the other is sent it by reference and resolves it.
 *
 * Needs the Rust binary (`cargo build -p gatecast-server`); skipped without it.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync, writeFileSync } from 'node:fs';
import { createServer as createHttpServer, type Server as HttpServer } from 'node:http';
import { createServer as createNetServer, type Server as NetServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { getLeadership, type LeaderChange } from '../../src/leadership.js';
import { gapJoinersWait, type GapClient } from '../helpers/gap-joiners.js';
import { startServer, type StartServerResult } from '../../src/server.js';
import * as Y from 'yjs';
import { MessageClient, yjsAdapter, type Collab } from '../../src/browser/index';
import type { TopicState } from '../../src/browser/leadership';

const RUST_BIN = new URL('../../../../target/debug/gatecast-server', import.meta.url).pathname;
const rustBuilt = existsSync(RUST_BIN);

type Frame = Record<string, unknown>;

const TIMING = { intervalMs: 100, leaseMs: 1000 };
const LEADERSHIP = { topics: { 'doc.*': {} } };

function listen(server: NetServer | HttpServer): Promise<number> {
  return new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve((server.address() as { port: number }).port)));
}

async function freePort(): Promise<number> {
  const s = createNetServer();
  const port = await listen(s);
  await new Promise((r) => s.close(r));
  return port;
}

async function until(check: () => boolean | Promise<boolean>, what: string): Promise<void> {
  for (let i = 0; i < 1000; i++) {
    if (await check()) return;
    await new Promise((r) => setTimeout(r, 10));
  }
  if (!(await check())) throw new Error(`timed out waiting for ${what}`);
}

// ── A fake Elasticsearch: the five APIs the transport uses ────────────────

interface Doc { [k: string]: unknown }
function fakeElasticsearch(): { server: HttpServer; docs: Map<string, Doc> } {
  const docs = new Map<string, Doc>();
  let indexed = false;
  const server = createHttpServer((req, res) => {
    let body = '';
    req.on('data', (c) => { body += c; });
    req.on('end', () => {
      const url = new URL(req.url ?? '/', 'http://es');
      const parts = url.pathname.split('/').filter(Boolean);
      const json = (status: number, value: unknown): void => {
        res.writeHead(status, { 'content-type': 'application/json' });
        res.end(JSON.stringify(value));
      };
      if (req.method === 'PUT' && parts.length === 1) {
        if (indexed) return json(400, { error: { type: 'resource_already_exists_exception' } });
        indexed = true;
        return json(200, { acknowledged: true });
      }
      if (parts[1] === '_doc' && parts.length === 3) {
        const id = decodeURIComponent(parts[2]);
        if (req.method === 'PUT') { docs.set(id, JSON.parse(body) as Doc); return json(201, { result: 'created' }); }
        if (req.method === 'DELETE') return docs.delete(id) ? json(200, { result: 'deleted' }) : json(404, { result: 'not_found' });
      }
      if (parts[1] === '_search') {
        const now = new Date().toISOString();
        return json(200, { hits: { hits: [...docs].filter(([, d]) => String(d.expiresAt) > now).map(([id, d]) => ({ _id: id, _source: d })) } });
      }
      if (parts[1] === '_delete_by_query') {
        const query = (JSON.parse(body) as { query: { term?: Record<string, string>; range?: { expiresAt: { lte: string } } } }).query;
        let deleted = 0;
        for (const [id, d] of docs) {
          const term = query.term && Object.entries(query.term)[0];
          const hit = term ? d[term[0]] === term[1] : query.range ? String(d.expiresAt) <= query.range.expiresAt.lte : false;
          if (hit) { docs.delete(id); deleted += 1; }
        }
        return json(200, { deleted });
      }
      if (parts[0] === '_bulk') {
        for (const line of body.split('\n').filter(Boolean)) docs.delete((JSON.parse(line) as { delete: { _id: string } }).delete._id);
        return json(200, { errors: false });
      }
      json(404, { error: 'unhandled' });
    });
  });
  return { server, docs };
}

// ── Clients ───────────────────────────────────────────────────────────────

interface Client { id: string; hello: Frame; send(f: Frame): void; frames: Frame[]; leader(): Frame | null | undefined; close(): void }

/** A raw-protocol client; `leader()` is the last leader it was told (reply or push). */
async function socket(url: string): Promise<Client> {
  const ws = new WebSocket(url, 'gatecast.json.v1');
  const frames: Frame[] = [];
  let leader: Frame | null | undefined;
  ws.onmessage = (e) => {
    const frame = JSON.parse(String(e.data)) as Frame;
    frames.push(frame);
    if ((frame.action === 'subscribed' || frame.action === 'leader') && 'leader' in frame) leader = frame.leader as Frame | null;
  };
  await new Promise<void>((resolve, reject) => { ws.onopen = () => resolve(); ws.onerror = () => reject(new Error(`ws ${url}`)); });
  await until(() => frames.length > 0, 'greeting');
  const hello = frames.shift()!;
  return { id: hello.connectionId as string, hello, send: (f) => ws.send(JSON.stringify(f)), frames, leader: () => leader, close: () => ws.close() };
}

async function subscribe(client: Client, topic: string): Promise<Frame> {
  client.send({ topic, action: 'subscribe', _ref: `s-${topic}` });
  await until(() => client.frames.some((f) => f.action === 'subscribed' && f.topic === topic), `subscribed to ${topic}`);
  return client.frames.find((f) => f.action === 'subscribed' && f.topic === topic)!;
}

describe.runIf(rustBuilt)('topic leadership across runtimes (transport-only)', () => {
  const es = fakeElasticsearch();
  let ts: StartServerResult;
  let rust: ChildProcess;
  let rustLog = '';
  let tsPort: number;
  let rustPort: number;
  const changes: LeaderChange[] = [];

  beforeAll(async () => {
    const url = `http://127.0.0.1:${await listen(es.server)}`;
    tsPort = await freePort();
    ts = await startServer({
      port: tsPort,
      logPrefix: 'leadership-parity',
      handlersDir: false,
      hooks: { messaging: true, leadership: LEADERSHIP },
      backends: { default: 'http://127.0.0.1:9' },
      pubsub: 'elasticsearch',
      pubsubConfig: { elasticsearch: { url, index: 'subs' } },
      callbackBaseUrl: `http://127.0.0.1:${tsPort}`,
      clusterTiming: TIMING,
    });
    ts.on('leader', (change) => changes.push(change));

    rustPort = await freePort();
    const dir = mkdtempSync(join(tmpdir(), 'gc-leadership-'));
    const config = join(dir, 'proxy.json');
    writeFileSync(config, JSON.stringify({
      port: rustPort,
      backend: '127.0.0.1:9',
      routes: [{ name: 'all', path: '/', messaging: true, leadership: LEADERSHIP }],
      control: { prefix: '/_', endpoints: ['callback', 'publish', 'message'] },
      pubsub: { plugin: 'elasticsearch', elasticsearch: { url, index: 'subs' } },
      callbackBaseUrl: `http://127.0.0.1:${rustPort}`,
      clusterTiming: TIMING,
    }));
    rust = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
    rust.stderr!.on('data', (c: Buffer) => { rustLog += c.toString(); });
    rust.stdout!.on('data', (c: Buffer) => { rustLog += c.toString(); });
    await new Promise<void>((resolve, reject) => {
      const t = setTimeout(() => reject(new Error(`gatecast-server did not start: ${rustLog}`)), 10_000);
      rust.stdout!.on('data', () => { if (rustLog.includes('listening on tcp')) { clearTimeout(t); resolve(); } });
      rust.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}: ${rustLog}`)));
    });
  }, 20_000);

  afterAll(async () => {
    rust?.kill('SIGKILL');
    await ts?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    es.server.close();
  });

  it('⚠ agree on the leader, hand over on an orderly leave, and hand over after the other pod is killed', async () => {
    expect(rustLog).toContain('kept by the transport');
    // Both pods' cluster subscriptions are in the registry before anyone joins.
    await until(() => [...es.docs.values()].filter((d) => d.topic === '$gatecast.cluster').length === 2, 'both cluster subscriptions');

    const a = await socket(`ws://127.0.0.1:${tsPort}/`);
    expect((await subscribe(a, 'doc.1')).leader).toEqual({ connectionId: a.id, term: 1, you: true });
    const b = await socket(`ws://127.0.0.1:${rustPort}/`);
    // Rust hears TypeScript's members on the change and every interval; b may
    // be told who leads in its reply or, if Rust had not yet heard, in a push.
    await new Promise((r) => setTimeout(r, 3 * TIMING.intervalMs));
    await subscribe(b, 'doc.1');
    await until(() => (b.leader() as Frame | null | undefined)?.connectionId === a.id, 'b told a leads');
    expect(b.leader()).toMatchObject({ connectionId: a.id, you: false });
    const c = await socket(`ws://127.0.0.1:${tsPort}/`);
    await subscribe(c, 'doc.1');
    expect(c.leader()).toMatchObject({ connectionId: a.id, you: false });
    expect((await ts.leader('doc.1'))?.connectionId).toBe(a.id);

    // An orderly leave on TypeScript: b, on Rust, leads — as both see it.
    a.send({ topic: 'doc.1', action: 'unsubscribe', _ref: 'u' });
    await until(() => (b.leader() as Frame | null | undefined)?.connectionId === b.id, 'b told it leads');
    expect(b.leader()).toMatchObject({ connectionId: b.id, you: true });
    await until(() => (c.leader() as Frame | null | undefined)?.connectionId === b.id, 'c told b leads');
    expect((await ts.leader('doc.1'))?.connectionId).toBe(b.id);
    expect(changes.at(-1)).toMatchObject({ topic: 'doc.1', leader: { connectionId: b.id }, previous: { connectionId: a.id } });
    const term = (await ts.leader('doc.1'))!.term;

    // The Rust pod is killed: within the lease nothing changes; after it, c leads.
    const killed = Date.now();
    rust.kill('SIGKILL');
    await new Promise((r) => setTimeout(r, TIMING.leaseMs / 2));
    expect((await ts.leader('doc.1'))?.connectionId).toBe(b.id);
    await until(() => (c.leader() as Frame | null | undefined)?.connectionId === c.id, 'c told it leads');
    expect(Date.now() - killed).toBeGreaterThanOrEqual(TIMING.leaseMs - TIMING.intervalMs);
    expect(c.leader()).toMatchObject({ connectionId: c.id, you: true });
    expect((await ts.leader('doc.1'))!.term).toBeGreaterThan(term);
    for (const client of [a, b, c]) client.close();
  }, 30_000);
});

const REDIS_URL = process.env.LEADERSHIP_REDIS_URL;

async function reply(client: Client, frame: Frame): Promise<Frame> {
  client.send(frame);
  await until(() => client.frames.some((f) => f._ref === frame._ref), `reply ${String(frame._ref)}`);
  return client.frames.find((f) => f._ref === frame._ref)!;
}

describe.runIf(rustBuilt && REDIS_URL)('topic state across runtimes (Redis)', () => {
  const keyPrefix = `gc-leader-parity-${Date.now().toString(36)}:`;
  // `co.*`: collab documents, with the default 1 MiB state.
  const STATE_LEADERSHIP = { topics: { 'doc.*': { state: { maxBytes: 64 } }, 'co.*': { state: true } } };
  let ts: StartServerResult;
  let rust: ChildProcess;
  let rustLog = '';
  let tsPort: number;
  let rustPort: number;

  beforeAll(async () => {
    tsPort = await freePort();
    ts = await startServer({
      port: tsPort,
      logPrefix: 'leadership-state-parity',
      handlersDir: false,
      builtinPlugins: true,
      hooks: { messaging: true, replay: true, leadership: STATE_LEADERSHIP },
      backends: { default: 'http://127.0.0.1:9' },
      pubsubConfig: { redis: { url: REDIS_URL!, keyPrefix } },
      callbackBaseUrl: `http://127.0.0.1:${tsPort}`,
      clusterTiming: TIMING,
    });

    rustPort = await freePort();
    const dir = mkdtempSync(join(tmpdir(), 'gc-leadership-state-'));
    const config = join(dir, 'proxy.json');
    writeFileSync(config, JSON.stringify({
      port: rustPort,
      backend: '127.0.0.1:9',
      routes: [{ name: 'all', path: '/', messaging: true, replay: true, leadership: STATE_LEADERSHIP }],
      control: { prefix: '/_', endpoints: ['callback', 'publish', 'message'] },
      pubsub: { redis: { url: REDIS_URL, keyPrefix } },
      callbackBaseUrl: `http://127.0.0.1:${rustPort}`,
      clusterTiming: TIMING,
    }));
    rust = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
    rust.stderr!.on('data', (c: Buffer) => { rustLog += c.toString(); });
    rust.stdout!.on('data', (c: Buffer) => { rustLog += c.toString(); });
    await new Promise<void>((resolve, reject) => {
      const t = setTimeout(() => reject(new Error(`gatecast-server did not start: ${rustLog}`)), 10_000);
      rust.stdout!.on('data', () => { if (rustLog.includes('listening on tcp')) { clearTimeout(t); resolve(); } });
      rust.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}: ${rustLog}`)));
    });
    // Both pods' cluster subscriptions are up before anyone joins.
    await new Promise((r) => setTimeout(r, 3 * TIMING.intervalMs));
  }, 20_000);

  afterAll(async () => {
    rust?.kill('SIGKILL');
    await ts?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  });

  it('⚠ a joiner on Rust receives the state a TypeScript leader set, then the replay after it; both acks carry the replay id', async () => {
    const a = await socket(`ws://127.0.0.1:${tsPort}/`);
    expect((await subscribe(a, 'doc.1')).leader).toEqual({ connectionId: a.id, term: 1, you: true });
    expect(a.frames.find((f) => f.action === 'state')).toEqual({ topic: 'doc.1', action: 'state', state: null, '$gatecast': true });
    const p1 = await reply(a, { topic: 'doc.1', n: 1, _ref: 'p1' });
    expect(p1).toMatchObject({ action: 'published', data: { recipients: 0, id: expect.any(String) } });
    const id1 = (p1.data as { id: string }).id;
    expect(await reply(a, { topic: 'doc.1', action: 'state', dataBase64: 'AQID', covers: id1, term: 1, _ref: 'st' }))
      .toEqual({ topic: 'doc.1', action: 'state', _ref: 'st', ok: true });
    await reply(a, { topic: 'doc.1', n: 2, _ref: 'p2' });
    // Replay writes to Redis are in the background.
    await new Promise((r) => setTimeout(r, 200));

    const b = await socket(`ws://127.0.0.1:${rustPort}/`);
    const subscribed = await subscribe(b, 'doc.1');
    expect(subscribed).toMatchObject({ data: { replayed: 1 }, leader: { connectionId: a.id, term: 1, you: false } });
    const order = b.frames.map((f) => (f.action === 'state' ? 'state' : f.action === 'subscribed' ? 'reply' : `n${String(f.n)}`));
    expect(order).toEqual(['state', 'n2', 'reply']);
    expect(b.frames[0]).toEqual({ topic: 'doc.1', action: 'state', state: { dataBase64: 'AQID', covers: id1, term: 1 }, '$gatecast': true });
    // Rust's publish ack carries its replay id too.
    expect(await reply(b, { topic: 'doc.1', n: 3, _ref: 'p3' })).toMatchObject({ action: 'published', data: { id: expect.any(String) } });
    expect(await ts.topicState('doc.1')).toEqual({ bytes: Buffer.from([1, 2, 3]), covers: id1, term: 1 });
    a.close(); b.close();
  }, 20_000);

  it('⚠ a TypeScript subscriber waits; the Rust leader is asked, uploads its state as bytes, and the waiting one is sent it', async () => {
    const leader = await socket(`ws://127.0.0.1:${rustPort}/`);
    expect((await subscribe(leader, 'doc.2')).leader).toEqual({ connectionId: leader.id, term: 1, you: true });
    const waiting = await socket(`ws://127.0.0.1:${tsPort}/`);
    await subscribe(waiting, 'doc.2');
    expect(waiting.frames.filter((f) => f.action === 'state')).toEqual([{ topic: 'doc.2', action: 'state', state: null, '$gatecast': true }]);
    await until(() => leader.frames.some((f) => f.action === 'stateWanted'), 'the Rust leader is asked');
    expect(leader.frames.filter((f) => f.action === 'stateWanted')).toEqual([{ topic: 'doc.2', action: 'stateWanted', stateWanted: true, '$gatecast': true }]);

    const post = (who: Client, bytes: Buffer, headers: Record<string, string>) => fetch(String(who.hello.messageUrl), {
      method: 'POST', body: bytes, headers: { 'content-type': 'application/octet-stream', 'gatecast-topic': 'doc.2', ...headers },
    });
    const big = await post(leader, Buffer.alloc(65), { 'gatecast-covers': 'x', 'gatecast-term': '1' });
    expect([big.status, await big.json()]).toEqual([413, { topic: 'doc.2', action: 'error', error: 'too_large' }]);
    const notLeader = await post(waiting, Buffer.from([9]), { 'gatecast-covers': 'x', 'gatecast-term': '1' });
    expect([notLeader.status, await notLeader.json()]).toEqual([409, { topic: 'doc.2', action: 'error', error: 'not_leader', leader: { connectionId: leader.id, term: 1, you: false } }]);
    // Both pods hand out pod-addressed message URLs; the Rust leader's,
    // posted to the TypeScript pod, is forwarded to Rust.
    expect(String(leader.hello.messageUrl)).toMatch(new RegExp(`^http://127\\.0\\.0\\.1:${rustPort}/_/i/[a-z0-9]+/message/${leader.id}$`));
    expect(String(waiting.hello.messageUrl)).toMatch(new RegExp(`^http://127\\.0\\.0\\.1:${tsPort}/_/i/[a-z0-9]+/message/${waiting.id}$`));
    const ok = await fetch(String(leader.hello.messageUrl).replace(`:${rustPort}/`, `:${tsPort}/`), {
      method: 'POST', body: Buffer.from([0, 255, 7]),
      headers: { 'content-type': 'application/octet-stream', 'gatecast-topic': 'doc.2', 'gatecast-covers': 'id-x', 'gatecast-term': '1' },
    });
    expect([ok.status, await ok.json()]).toEqual([200, { topic: 'doc.2', action: 'state', ok: true }]);
    const sent = { topic: 'doc.2', action: 'state', state: { dataBase64: 'AP8H', covers: 'id-x', term: 1 }, '$gatecast': true };
    await until(() => waiting.frames.filter((f) => f.action === 'state').length === 2, 'the waiting subscriber is sent it');
    expect(waiting.frames.filter((f) => f.action === 'state')).toEqual([{ topic: 'doc.2', action: 'state', state: null, '$gatecast': true }, sent]);
    // A joiner on TypeScript reads it from Redis.
    const joiner = await socket(`ws://127.0.0.1:${tsPort}/`);
    await subscribe(joiner, 'doc.2');
    expect(joiner.frames.find((f) => f.action === 'state')).toEqual(sent);
    for (const c of [leader, waiting, joiner]) c.close();
  }, 20_000);

  it('⚠ client.collab() across runtimes: writers on each converge, and a late joiner on the other runtime gets the state and the replay after it', async () => {
    const connect = async (port: number): Promise<MessageClient> => {
      const c = new MessageClient({ baseUrl: `http://127.0.0.1:${port}`, reconnect: false });
      await new Promise<void>((resolve) => { const off = c.on('connect', () => { off(); resolve(); }); c.connect(); });
      return c;
    };
    const open = (c: MessageClient) => {
      const doc = new Y.Doc();
      const collab: Collab = c.collab('co.x', yjsAdapter(Y, doc), { coversLagMs: 200, stateIntervalMs: 300 });
      return { c, doc, collab, text: () => doc.getText('t').toString() };
    };
    const a = open(await connect(tsPort));
    await until(() => a.collab.synced, 'the first writer synced');
    const b = open(await connect(rustPort));
    await until(() => b.collab.synced, 'the second writer synced');
    for (let i = 0; i < 20; i++) {
      a.doc.getText('t').insert(0, 'a');
      b.doc.getText('t').insert(0, 'b');
      await new Promise((r) => setTimeout(r, 5));
    }
    await Promise.all([a.collab.flush(), b.collab.flush()]);
    await until(() => a.text().length === 40 && a.text() === b.text(), 'the writers converge');
    // The leader (on TypeScript) sets the state on its timer; then more typing, which only replay carries.
    await new Promise((r) => setTimeout(r, 800));
    a.doc.getText('t').insert(0, 'z');
    await a.collab.flush();
    await new Promise((r) => setTimeout(r, 200));

    const late = open(await connect(rustPort));
    await until(() => late.collab.synced, 'the late joiner synced');
    await until(() => late.text() === a.text() && late.text().length === 41, 'the late joiner has the document');
    for (const e of [a, b, late]) { await e.collab.close(); e.c.disconnect(); }
  }, 20_000);
});

// ── Transport-only: the state moved between pods, and large frames by GET ──

describe.runIf(rustBuilt)('the topic state moved between runtimes, and large frames by reference (transport-only)', () => {
  const es = fakeElasticsearch();
  const STATE = { topics: { 'doc.*': { state: { maxBytes: 4096 } } } };
  const BY_REFERENCE = { minBytes: 400, ttlMs: 1500 };
  let ts: StartServerResult;
  let rust: ChildProcess;
  let rustLog = '';
  let tsPort: number;
  let rustPort: number;

  beforeAll(async () => {
    const url = `http://127.0.0.1:${await listen(es.server)}`;
    tsPort = await freePort();
    ts = await startServer({
      port: tsPort,
      logPrefix: 'transfer-parity',
      handlersDir: false,
      hooks: { messaging: { byReference: BY_REFERENCE }, leadership: STATE },
      backends: { default: 'http://127.0.0.1:9' },
      pubsub: 'elasticsearch',
      pubsubConfig: { elasticsearch: { url, index: 'subs' } },
      callbackBaseUrl: `http://127.0.0.1:${tsPort}`,
      clusterTiming: TIMING,
    });
    rustPort = await freePort();
    const dir = mkdtempSync(join(tmpdir(), 'gc-transfer-'));
    const config = join(dir, 'proxy.json');
    writeFileSync(config, JSON.stringify({
      port: rustPort,
      backend: '127.0.0.1:9',
      routes: [{ name: 'all', path: '/', messaging: { byReference: BY_REFERENCE }, leadership: STATE }],
      control: { prefix: '/_', endpoints: ['callback', 'publish', 'message'] },
      pubsub: { plugin: 'elasticsearch', elasticsearch: { url, index: 'subs' } },
      callbackBaseUrl: `http://127.0.0.1:${rustPort}`,
      clusterTiming: TIMING,
    }));
    rust = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
    rust.stderr!.on('data', (c: Buffer) => { rustLog += c.toString(); });
    rust.stdout!.on('data', (c: Buffer) => { rustLog += c.toString(); });
    await new Promise<void>((resolve, reject) => {
      const t = setTimeout(() => reject(new Error(`gatecast-server did not start: ${rustLog}`)), 10_000);
      rust.stdout!.on('data', () => { if (rustLog.includes('listening on tcp')) { clearTimeout(t); resolve(); } });
      rust.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}: ${rustLog}`)));
    });
    await until(() => [...es.docs.values()].filter((d) => d.topic === '$gatecast.cluster').length === 2, 'both cluster subscriptions');
    // Each pod has heard the other's hello (its base) before anyone joins.
    await new Promise((r) => setTimeout(r, 3 * TIMING.intervalMs));
  }, 20_000);

  afterAll(async () => {
    rust?.kill('SIGKILL');
    if (process.env.XRT_RUST_LOG) writeFileSync(process.env.XRT_RUST_LOG, rustLog);
    await ts?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    es.server.close();
  });

  const states = (c: Client) => c.frames.filter((f) => f.action === 'state' && f._ref === undefined);
  const byRefs = (c: Client) => c.frames.filter((f) => f.byRef !== undefined).map((f) => f.byRef as { url: string; bytes: number; contentType: string; topic?: string });
  /** The same URL, sent to the other pod (which forwards it). */
  const via = (url: string, port: number) => url.replace(/:\d+\//, `:${port}/`);

  it('⚠ a joiner on one runtime gets the state a leader on the other set, moved by transfer; later joiners are served from the copy', async () => {
    const a = await socket(`ws://127.0.0.1:${tsPort}/`);
    expect((await subscribe(a, 'doc.1')).leader).toEqual({ connectionId: a.id, term: 1, you: true });
    expect(states(a)).toEqual([{ topic: 'doc.1', action: 'state', state: null, '$gatecast': true }]);
    expect(await reply(a, { topic: 'doc.1', action: 'state', dataBase64: 'AQID', covers: 'c-1', term: 1, _ref: 'st' })).toMatchObject({ ok: true });
    await new Promise((r) => setTimeout(r, 3 * TIMING.intervalMs));

    const b = await socket(`ws://127.0.0.1:${rustPort}/`);
    const started = Date.now();
    await subscribe(b, 'doc.1');
    expect(Date.now() - started, 'answered, not timed out').toBeLessThan(1500);
    const moved = { topic: 'doc.1', action: 'state', state: { dataBase64: 'AQID', covers: 'c-1', term: 1 }, '$gatecast': true };
    expect(states(b)).toEqual([moved]);
    expect(b.frames.findIndex((f) => f.action === 'state')).toBeLessThan(b.frames.findIndex((f) => f.action === 'subscribed'));
    const c = await socket(`ws://127.0.0.1:${rustPort}/`);
    await subscribe(c, 'doc.1');
    expect(states(c), 'from Rust\'s copy').toEqual([moved]);

    // The other way: a Rust leader's state, to a TypeScript joiner.
    const r = await socket(`ws://127.0.0.1:${rustPort}/`);
    expect((await subscribe(r, 'doc.2')).leader).toEqual({ connectionId: r.id, term: 1, you: true });
    expect(await reply(r, { topic: 'doc.2', action: 'state', dataBase64: 'BAUG', covers: 'c-2', term: 1, _ref: 'st' })).toMatchObject({ ok: true });
    await new Promise((res) => setTimeout(res, 3 * TIMING.intervalMs));
    const t = await socket(`ws://127.0.0.1:${tsPort}/`);
    await subscribe(t, 'doc.2');
    expect(states(t)).toEqual([{ topic: 'doc.2', action: 'state', state: { dataBase64: 'BAUG', covers: 'c-2', term: 1 }, '$gatecast': true }]);
    expect(await ts.topicState('doc.2')).toEqual({ bytes: Buffer.from([4, 5, 6]), covers: 'c-2', term: 1 });
    for (const client of [a, b, c, r, t]) client.close();
  }, 20_000);

  it('⚠ no holder answers within 2 s: state: null, then the next state the leader sets (both ways)', async () => {
    const a = await socket(`ws://127.0.0.1:${tsPort}/`);
    await subscribe(a, 'doc.3');
    await new Promise((r) => setTimeout(r, 3 * TIMING.intervalMs));
    const b = await socket(`ws://127.0.0.1:${rustPort}/`);
    const started = Date.now();
    await subscribe(b, 'doc.3');
    expect(Date.now() - started).toBeGreaterThanOrEqual(1900);
    expect(states(b)).toEqual([{ topic: 'doc.3', action: 'state', state: null, '$gatecast': true }]);
    await until(() => a.frames.some((f) => f.action === 'stateWanted'), 'the TypeScript leader is asked');
    await reply(a, { topic: 'doc.3', action: 'state', dataBase64: 'Bw==', covers: 'c-3', term: 1, _ref: 'st' });
    await until(() => states(b).length === 2, 'the Rust subscriber is sent the next state');
    expect(states(b)[1]).toEqual({ topic: 'doc.3', action: 'state', state: { dataBase64: 'Bw==', covers: 'c-3', term: 1 }, '$gatecast': true });

    const r = await socket(`ws://127.0.0.1:${rustPort}/`);
    await subscribe(r, 'doc.4');
    await new Promise((res) => setTimeout(res, 3 * TIMING.intervalMs));
    const t = await socket(`ws://127.0.0.1:${tsPort}/`);
    const from = Date.now();
    await subscribe(t, 'doc.4');
    expect(Date.now() - from).toBeGreaterThanOrEqual(1900);
    expect(states(t)).toEqual([{ topic: 'doc.4', action: 'state', state: null, '$gatecast': true }]);
    await until(() => r.frames.some((f) => f.action === 'stateWanted'), 'the Rust leader is asked');
    await reply(r, { topic: 'doc.4', action: 'state', dataBase64: 'CA==', covers: 'c-4', term: 1, _ref: 'st' });
    await until(() => states(t).length === 2, 'the TypeScript subscriber is sent the next state');
    expect(states(t)[1]).toEqual({ topic: 'doc.4', action: 'state', state: { dataBase64: 'CA==', covers: 'c-4', term: 1 }, '$gatecast': true });
    for (const client of [a, b, r, t]) client.close();
  }, 20_000);

  it('⚠ large frames go by reference: fetched through the other pod, once, by that connection only, within ttlMs', async () => {
    const b = await socket(`ws://127.0.0.1:${rustPort}/`);
    const c = await socket(`ws://127.0.0.1:${tsPort}/`);
    // The publisher is a third connection: a publisher is not sent its own message.
    const p = await socket(`ws://127.0.0.1:${tsPort}/`);
    await subscribe(b, 'big.1');
    await subscribe(c, 'big.1');
    await new Promise((r) => setTimeout(r, 3 * TIMING.intervalMs));
    const data = 'x'.repeat(1000);
    await reply(p, { topic: 'big.1', data, _ref: 'p1' });
    await until(() => byRefs(b).length === 1 && byRefs(c).length === 1, 'a byRef frame on each runtime');

    for (const [who, own, other] of [[b, rustPort, tsPort], [c, tsPort, rustPort]] as const) {
      const [ref] = byRefs(who);
      expect(ref.url.startsWith(`${String(who.hello.messageUrl)}?ref=`), ref.url).toBe(true);
      expect(ref.url).toContain(`:${own}/_/i/`);
      expect(ref.contentType).toBe('application/json');
      // It names the kept frame's topic, on both runtimes.
      expect(ref.topic).toBe('big.1');
      // Another connection's message URL with this ref: 404, and it is not used up.
      const query = ref.url.slice(ref.url.indexOf('?'));
      const stranger = who === b ? c : b;
      expect((await fetch(`${String(stranger.hello.messageUrl)}${query}`)).status).toBe(404);
      const got = await fetch(via(ref.url, other));
      expect(got.status, `${ref.url} through the other pod`).toBe(200);
      const text = await got.text();
      expect(Buffer.byteLength(text)).toBe(ref.bytes);
      expect(JSON.parse(text)).toMatchObject({ topic: 'big.1', data });
      const again = await fetch(ref.url);
      expect(again.status, 'single use').toBe(404);
    }

    // Past ttlMs: gone.
    await reply(p, { topic: 'big.1', data, _ref: 'p2' });
    await until(() => byRefs(b).length === 2 && byRefs(c).length === 2, 'the second byRef on each runtime');
    await new Promise((r) => setTimeout(r, BY_REFERENCE.ttlMs + 200));
    expect((await fetch(byRefs(b)[1].url)).status).toBe(404);
    expect((await fetch(byRefs(c)[1].url)).status).toBe(404);
    b.close(); c.close(); p.close();
  }, 20_000);

  it('⚠ a joiner\'s state larger than minBytes goes by reference, in the state\'s place', async () => {
    const a = await socket(`ws://127.0.0.1:${tsPort}/`);
    await subscribe(a, 'doc.9');
    const dataBase64 = Buffer.alloc(900, 7).toString('base64');
    expect(await reply(a, { topic: 'doc.9', action: 'state', dataBase64, covers: 'c-9', term: 1, _ref: 'st' })).toMatchObject({ ok: true });
    await new Promise((r) => setTimeout(r, 3 * TIMING.intervalMs));
    const b = await socket(`ws://127.0.0.1:${rustPort}/`);
    await subscribe(b, 'doc.9');
    const order = b.frames.map((f) => (f.byRef ? 'byRef' : String(f.action)));
    expect(order).toEqual(['byRef', 'subscribed']);
    const got = await fetch(via(byRefs(b)[0].url, tsPort));
    expect(got.status).toBe(200);
    expect(JSON.parse(await got.text())).toEqual({ topic: 'doc.9', action: 'state', state: { dataBase64, covers: 'c-9', term: 1 }, '$gatecast': true });
    a.close(); b.close();
  }, 20_000);

  it('⚠ the browser client on either runtime: a leader\'s large state goes by POST, a joiner on the other is sent it by reference and resolves it', async () => {
    const connect = async (port: number): Promise<MessageClient> => {
      const c = new MessageClient({ baseUrl: `http://127.0.0.1:${port}`, reconnect: false });
      await new Promise<void>((resolve) => { const off = c.on('connect', () => { off(); resolve(); }); c.connect(); });
      return c;
    };
    for (const [topic, leaderPort, joinerPort] of [['doc.xb1', rustPort, tsPort], ['doc.xb2', tsPort, rustPort]] as const) {
      const leader = await connect(leaderPort);
      const lead = leader.leadership(topic, { socketMaxBytes: 64 });
      await leader.subscribe(topic);
      expect(lead.isLeader, topic).toBe(true);
      const posts = vi.spyOn(globalThis, 'fetch');
      await lead.setState(new Uint8Array(900).fill(5), `c-${topic}`);
      expect(posts.mock.calls.filter(([, init]) => (init?.headers as Record<string, string> | undefined)?.['Gatecast-Topic'] === topic), 'uploaded by POST').toHaveLength(1);
      posts.mockRestore();
      await new Promise((r) => setTimeout(r, 3 * TIMING.intervalMs));

      const joiner = await connect(joinerPort);
      const states: (TopicState | null)[] = [];
      joiner.leadership(topic).on('state', (s) => states.push(s));
      const topics: string[] = [];
      joiner.on('topic', (m) => topics.push(m.topic));
      await joiner.subscribe(topic);
      await until(() => states.length === 1, `${topic}: the joiner's state`);
      expect(states[0], topic).toEqual({ data: new Uint8Array(900).fill(5), covers: `c-${topic}`, term: 1 });
      // Transport-only, each instance numbers terms itself: compare who, not the term.
      expect(joiner.leadership(topic).leader, topic).toMatchObject({ connectionId: leader.connectionId, you: false });
      expect(topics, 'nothing reached the topic listeners').toEqual([]);
      leader.disconnect(); joiner.disconnect();
    }
  }, 20_000);
});

describe.runIf(rustBuilt)('a joiner whose state is followed by a gap waits for the next state (transport-only)', () => {
  const es = fakeElasticsearch();
  const STATE = { topics: { 'doc.*': { state: {} } } };
  const REPLAY = { maxMessages: 3 };
  let ts: StartServerResult;
  let rust: ChildProcess;
  let rustLog = '';
  let tsPort: number;
  let rustPort: number;
  let gate: { topic: string; reached: () => void; open: Promise<void> } | undefined;
  const arm = (topic: string) => {
    let reached!: () => void;
    let open!: () => void;
    const atGate = new Promise<void>((r) => { reached = r; });
    gate = { topic, reached, open: new Promise<void>((r) => { open = r; }) };
    return { atGate, open: () => { gate = undefined; open(); } };
  };
  const client = async (url: string): Promise<GapClient> => {
    const c = await socket(url);
    return { id: c.id, frames: c.frames, reply: (f) => reply(c, f), close: () => c.close() };
  };

  beforeAll(async () => {
    const url = `http://127.0.0.1:${await listen(es.server)}`;
    tsPort = await freePort();
    ts = await startServer({
      port: tsPort,
      logPrefix: 'gap-parity',
      handlersDir: false,
      hooks: { messaging: true, replay: REPLAY, leadership: STATE },
      backends: { default: 'http://127.0.0.1:9' },
      pubsub: 'elasticsearch',
      pubsubConfig: { elasticsearch: { url, index: 'subs' } },
      callbackBaseUrl: `http://127.0.0.1:${tsPort}`,
      clusterTiming: TIMING,
    });
    const leadership = getLeadership()!;
    expect(leadership.mode).toBe('transport');
    const joinTopic = leadership.join.bind(leadership);
    leadership.join = async (entry, topic, eligible) => {
      const g = gate;
      if (g && g.topic === topic) { g.reached(); await g.open; }
      return joinTopic(entry, topic, eligible);
    };
    rustPort = await freePort();
    const dir = mkdtempSync(join(tmpdir(), 'gc-gap-'));
    const config = join(dir, 'proxy.json');
    writeFileSync(config, JSON.stringify({
      port: rustPort,
      backend: '127.0.0.1:9',
      routes: [{ name: 'all', path: '/', messaging: true, replay: REPLAY, leadership: STATE }],
      control: { prefix: '/_', endpoints: ['callback', 'publish', 'message'] },
      pubsub: { plugin: 'elasticsearch', elasticsearch: { url, index: 'subs' } },
      callbackBaseUrl: `http://127.0.0.1:${rustPort}`,
      clusterTiming: TIMING,
    }));
    rust = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
    rust.stderr!.on('data', (c: Buffer) => { rustLog += c.toString(); });
    rust.stdout!.on('data', (c: Buffer) => { rustLog += c.toString(); });
    await new Promise<void>((resolve, reject) => {
      const t = setTimeout(() => reject(new Error(`gatecast-server did not start: ${rustLog}`)), 10_000);
      rust.stdout!.on('data', () => { if (rustLog.includes('listening on tcp')) { clearTimeout(t); resolve(); } });
      rust.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}: ${rustLog}`)));
    });
    await until(() => [...es.docs.values()].filter((d) => d.topic === '$gatecast.cluster').length === 2, 'both cluster subscriptions');
    await new Promise((r) => setTimeout(r, 3 * TIMING.intervalMs));
  }, 20_000);

  afterAll(async () => {
    rust?.kill('SIGKILL');
    await ts?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    es.server.close();
  });

  it('⚠ on one TypeScript pod of a transport fleet: a gap after the state waits; the leader holding the copy is still asked', async () => {
    // Elasticsearch is directed: its pods' memory replay answers every resume
    // with a gap, so the two causes are not told apart here (they are in
    // memory, through Redis, and in Rust's transport test).
    await gapJoinersWait(() => client(`ws://127.0.0.1:${tsPort}/`), arm, 'transport (TypeScript)', { directed: true });
  }, 20_000);

  it('⚠ across runtimes: a gap joiner on one waits, the leader on the other is asked, and its next state reaches the joiner (both ways)', async () => {
    for (const [leaderPort, joinerPort, topic] of [[tsPort, rustPort, 'doc.x1'], [rustPort, tsPort, 'doc.x2']] as const) {
      const way = leaderPort === tsPort ? 'TypeScript leader, Rust joiner' : 'Rust leader, TypeScript joiner';
      const a = await socket(`ws://127.0.0.1:${leaderPort}/`);
      const term = ((await subscribe(a, topic)).leader as { term: number }).term;
      const publish = async (n: number) => ((await reply(a, { topic, n, _ref: `${topic}-p${n}` })).data as { id: string }).id;
      const id0 = await publish(0);
      expect(await reply(a, { topic, action: 'state', dataBase64: 'AQ==', covers: id0, term, _ref: `${topic}-st0` }), way).toMatchObject({ ok: true });
      let last = '';
      for (const n of [1, 2, 3]) last = await publish(n);
      await new Promise((r) => setTimeout(r, 3 * TIMING.intervalMs));

      const b = await socket(`ws://127.0.0.1:${joinerPort}/`);
      const joined = await subscribe(b, topic);
      expect(joined.data, way).toMatchObject({ gap: true });
      const states = () => b.frames.filter((f) => f.action === 'state' && f.topic === topic);
      expect(states(), way).toMatchObject([{ state: { covers: id0 } }]);
      await until(() => a.frames.some((f) => f.action === 'stateWanted' && f.topic === topic), `${way}: the leader asked`);
      expect(await reply(a, { topic, action: 'state', dataBase64: 'Ag==', covers: last, term, _ref: `${topic}-st1` }), way).toMatchObject({ ok: true });
      await until(() => states().length === 2, `${way}: the next state reaches the gap joiner`);
      expect(states()[1], way).toEqual({ topic, action: 'state', state: { dataBase64: 'Ag==', covers: last, term }, '$gatecast': true });
      a.close(); b.close();
    }
  }, 20_000);
});

describe.runIf(rustBuilt)('a state whose covers is empty (one instance of each runtime, replay in memory)', () => {
  // `covers: ""` — the state was set before any message: it holds nothing
  // yet. A joiner is sent the state, then EVERYTHING replay still holds for
  // the topic; a gap only once an older message was trimmed (docs/LEADERSHIP.md,
  // docs/REPLAY.md; the rule is `replayAfterCovers`, held to fixtures/leadership.json).
  const STATE = { topics: { 'doc.*': { state: {} } } };
  const REPLAY = { maxMessages: 3 };
  let ts: StartServerResult;
  let rust: ChildProcess;
  let rustLog = '';
  let tsPort: number;
  let rustPort: number;

  beforeAll(async () => {
    tsPort = await freePort();
    ts = await startServer({
      port: tsPort,
      logPrefix: 'empty-covers-parity',
      handlersDir: false,
      hooks: { messaging: true, replay: REPLAY, leadership: STATE },
      backends: { default: 'http://127.0.0.1:9' },
    });
    rustPort = await freePort();
    const dir = mkdtempSync(join(tmpdir(), 'gc-empty-covers-'));
    const config = join(dir, 'proxy.json');
    writeFileSync(config, JSON.stringify({
      port: rustPort,
      backend: '127.0.0.1:9',
      routes: [{ name: 'all', path: '/', messaging: true, replay: REPLAY, leadership: STATE }],
      control: { prefix: '/_', endpoints: ['callback', 'message'] },
    }));
    rust = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
    rust.stderr!.on('data', (c: Buffer) => { rustLog += c.toString(); });
    rust.stdout!.on('data', (c: Buffer) => { rustLog += c.toString(); });
    await new Promise<void>((resolve, reject) => {
      const t = setTimeout(() => reject(new Error(`gatecast-server did not start: ${rustLog}`)), 10_000);
      rust.stdout!.on('data', () => { if (rustLog.includes('listening on tcp')) { clearTimeout(t); resolve(); } });
      rust.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}: ${rustLog}`)));
    });
  }, 20_000);

  afterAll(async () => {
    rust?.kill('SIGKILL');
    await ts?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  });

  /** The session, as what each joiner saw: `state`, `n<k>`, then the reply's data. */
  async function session(port: number): Promise<unknown> {
    const topic = 'doc.e';
    const a = await socket(`ws://127.0.0.1:${port}/`);
    const term = ((await subscribe(a, topic)).leader as { term: number }).term;
    expect(await reply(a, { topic, action: 'state', dataBase64: 'AQ==', covers: '', term, _ref: 'st' })).toMatchObject({ ok: true });
    const publish = async (n: number) => { await reply(a, { topic, n, _ref: `p${n}` }); };
    const joiner = async () => {
      const c = await socket(`ws://127.0.0.1:${port}/`);
      const joined = await subscribe(c, topic);
      const seen = c.frames.filter((f) => f.topic === topic).map((f) => (f.action === 'state' ? `state:${JSON.stringify((f.state as Frame | null)?.covers)}` : f.action === 'subscribed' ? 'reply' : `n${String(f.n)}`));
      c.close();
      return { seen, data: joined.data };
    };
    const beforeAny = await joiner();
    await publish(1);
    await publish(2);
    const afterTwo = await joiner();
    // maxMessages 3: the fourth trims the first.
    await publish(3);
    await publish(4);
    const afterTrim = await joiner();
    // That joiner waits for the next state: the leader is asked.
    await until(() => a.frames.some((f) => f.action === 'stateWanted' && f.topic === topic), 'the leader asked for a state');
    a.close();
    return { beforeAny, afterTwo, afterTrim };
  }

  it('⚠ a joiner is sent the state, then everything still held; a gap only once an older message was trimmed — the same in both', async () => {
    const want = {
      beforeAny: { seen: ['state:""', 'reply'], data: { replayed: 0 } },
      afterTwo: { seen: ['state:""', 'n1', 'n2', 'reply'], data: { replayed: 2 } },
      afterTrim: { seen: ['state:""', 'reply'], data: { replayed: 0, gap: true } },
    };
    expect(await session(tsPort), 'TypeScript').toEqual(want);
    expect(await session(rustPort), 'Rust').toEqual(want);
  }, 20_000);
});
