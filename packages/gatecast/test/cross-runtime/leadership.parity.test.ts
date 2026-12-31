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
 * Needs the Rust binary (`cargo build -p gatecast-server`); skipped without it.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync, writeFileSync } from 'node:fs';
import { createServer as createHttpServer, type Server as HttpServer } from 'node:http';
import { createServer as createNetServer, type Server as NetServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import type { LeaderChange } from '../../src/leadership.js';
import { startServer, type StartServerResult } from '../../src/server.js';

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

interface Client { id: string; send(f: Frame): void; frames: Frame[]; leader(): Frame | null | undefined; close(): void }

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
  return { id: hello.connectionId as string, send: (f) => ws.send(JSON.stringify(f)), frames, leader: () => leader, close: () => ws.close() };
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
