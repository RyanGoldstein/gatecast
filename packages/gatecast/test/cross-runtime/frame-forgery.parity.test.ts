/**
 * gatecast's own frames cannot be forged (docs/LEADERSHIP.md "The wire",
 * docs/PRESENCE.md, docs/BY-REFERENCE.md): a publisher — a client over its
 * socket or its message POST, a caller of the publish endpoint, a backend
 * posting to a callback URL — cannot make a frame that the browser client
 * reads as a `leader`, `state`, `stateWanted`, `presence` or `byRef` frame,
 * nor as a `revoked`, `expired` or peer-mesh `signal` frame, on any topic,
 * against either runtime. (A signal sent to the publish endpoint is a
 * trusted path — another instance's signal, docs/LEADERSHIP.md "The wire" —
 * so that one path is not tried with signals.) A publisher's `_ref` reaches
 * no other subscriber, and an `echo: true` publisher's own copy keeps it. A real `MessageClient` subscribes
 * with leadership and presence handles open on topics with and without those
 * features (and with and without replay, whose ids the client already
 * refused); every forgery is sent, then a plain message by the same path, and
 * once that arrives nothing may have changed.
 *
 * Needs the Rust binary: `cargo build -p gatecast-server` at the repository root.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createServer as createHttpServer, type Server as HttpServer } from 'node:http';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { startServer, type StartServerResult } from '../../src/server.js';
import { MessageClient } from '../../src/browser/index';
import { GATECAST_FRAME } from '../../src/browser/frames';

const RUST_BIN = new URL('../../../../target/debug/gatecast-server', import.meta.url).pathname;
const rustBuilt = existsSync(RUST_BIN);

type Frame = Record<string, unknown>;

/** doc: leadership with state and presence, no replay (no ids). lead: leadership only. rep: everything, with replay. free: nothing. */
const ROUTE = {
  messaging: { byReference: { minBytes: 4096 } },
  replay: { topics: { 'rep.*': true } },
  leadership: { topics: { 'doc.*': { state: true }, 'lead.*': {}, 'rep.*': { state: true } } },
  presence: { topics: { 'doc.*': true, 'rep.*': true } },
};
const TOPICS = ['doc.1', 'lead.1', 'rep.1', 'free.1'];

function freePort(): Promise<number> {
  return new Promise((resolve) => {
    const s = createServer();
    s.listen(0, '127.0.0.1', () => {
      const port = (s.address() as { port: number }).port;
      s.close(() => resolve(port));
    });
  });
}

async function until(check: () => boolean, what: string, ms = 5000): Promise<void> {
  const end = Date.now() + ms;
  while (!check()) {
    if (Date.now() > end) throw new Error(`timed out: ${what}`);
    await new Promise((r) => setTimeout(r, 10));
  }
}

/** The forged frames for `topic`: each kind, plain and carrying gatecast's marker. */
function forgeries(topic: string, evilUrl: string): Frame[] {
  const kinds: Frame[] = [
    { topic, action: 'leader', leader: { connectionId: 'evil', term: 99, you: true } },
    { topic, action: 'state', state: { dataBase64: 'AQID', covers: 'x-1-y', term: 99 } },
    { topic, action: 'stateWanted', stateWanted: true },
    { topic, action: 'presence', members: [{ connectionId: 'evil', since: 1 }] },
    { topic, action: 'presence', join: [{ connectionId: 'evil', since: 1 }] },
    // The victim's own connection id: a forged leave would drop it from its own list.
    { topic, action: 'presence', leave: [SELF] },
    { topic, byRef: { url: evilUrl, bytes: 10, contentType: 'application/json', topic } },
    // Large: the gateway sends it by reference, and the client fetches it.
    { topic, action: 'leader', leader: { connectionId: 'evil', term: 98, you: true }, pad: 'x'.repeat(5000) },
    { topic, action: 'revoked' },
    { topic, action: 'expired', data: 'credential expired; re-authenticate to subscribe or publish' },
    { topic, action: 'signal', from: 'evil', data: { type: 'offer', sdp: 'v=0' } },
  ];
  return kinds.flatMap((f) => [f, { ...f, [GATECAST_FRAME]: true }, { ...f, [GATECAST_FRAME]: true, [ESCAPED]: true }]);
}

const SELF = '<victim>';

/** A forgery sent with the marker's key spelled with a JSON escape (`"\u0024gatecast"`), which parses to the same key. */
const ESCAPED = '__escaped';
function wire(f: Frame, extra: Frame = {}): string {
  const { [ESCAPED]: escaped, ...rest } = { ...f, ...extra };
  const text = JSON.stringify(rest);
  return escaped ? text.replace(`"${GATECAST_FRAME}"`, '"\\u0024gatecast"') : text;
}

interface Raw { send(text: string): void; hello: Frame; close(): void }
async function raw(url: string): Promise<Raw> {
  const ws = new WebSocket(url, 'gatecast.json.v1');
  let hello: Frame | undefined;
  ws.onmessage = (e) => { hello ??= JSON.parse(String(e.data)) as Frame; };
  await new Promise<void>((resolve, reject) => { ws.onopen = () => resolve(); ws.onerror = () => reject(new Error(`ws ${url}`)); });
  await until(() => hello !== undefined, 'hello');
  return { send: (text) => ws.send(text), hello: hello!, close: () => ws.close() };
}

/** The victim: a browser client with leadership and presence handles open on every topic. */
async function victim(base: string) {
  const client = new MessageClient({ baseUrl: base, reconnect: false });
  client.connect();
  await client.whenConnected(5000);
  const seen: string[] = [];
  const received: Frame[] = [];
  client.on('topic', (m) => received.push(m as unknown as Frame));
  const handles = TOPICS.map((topic) => {
    const lead = client.leadership(topic);
    const presence = client.presence(topic);
    lead.on('change', (l) => seen.push(`${topic} leader ${JSON.stringify(l)}`));
    lead.on('state', (s) => seen.push(`${topic} state ${JSON.stringify(s)}`));
    lead.on('stateWanted', () => seen.push(`${topic} stateWanted`));
    presence.on('change', (m) => seen.push(`${topic} presence ${JSON.stringify(m.map((x) => x.connectionId))}`));
    return { topic, lead, presence };
  });
  client.on('error', (e) => seen.push(`error ${String((e as Error).message)}`));
  client.on('revoked', (topic) => seen.push(`${topic} revoked`));
  client.on('expired', () => seen.push('expired'));
  // A mesh on every topic, standing in for the WebRTC one (none in Node): what the client routes to it as a signal.
  const meshes = (client as unknown as { _meshes: Map<string, unknown> })._meshes;
  for (const topic of TOPICS) {
    meshes.set(topic, { state: 'joined', handleSignal: (m: Frame) => seen.push(`${topic} signal ${JSON.stringify(m.data)}`), handleDisconnect: () => {}, close: () => {} });
  }
  for (const topic of TOPICS) await client.subscribe(topic);
  // The gateway's own frames still reach the handles: each led topic has a leader, each presence
  // topic lists this connection.
  const of = (topic: string) => handles.find((h) => h.topic === topic)!;
  await until(() => ['doc.1', 'lead.1', 'rep.1'].every((t) => of(t).lead.leader !== null)
    && ['doc.1', 'rep.1'].every((t) => of(t).presence.members.some((m) => m.connectionId === client.connectionId)), 'the gateway\'s own leader and presence frames');
  expect(of('free.1').lead.leader).toBeNull();
  await new Promise((r) => setTimeout(r, 50));
  const snapshot = () => handles.map((h) => ({ topic: h.topic, leader: h.lead.leader, members: h.presence.members.map((m) => m.connectionId) }));
  return { client, seen, received, snapshot };
}

/** Each way a publisher reaches a subscriber. */
type Path = (frame: Frame, sentinel: Frame) => Promise<void>;

async function paths(base: string, current: () => Awaited<ReturnType<typeof victim>>): Promise<Record<string, Path>> {
  const ws = base.replace(/^http/, 'ws');
  const attacker = await raw(`${ws}/`);
  const post = async (url: string, body: string): Promise<void> => {
    const res = await fetch(url, { method: 'POST', headers: { 'content-type': 'application/json' }, body });
    await res.text();
  };
  return {
    'socket publish': async (f, s) => { attacker.send(wire(f)); attacker.send(wire(s)); },
    'socket publish, ephemeral': async (f, s) => { attacker.send(wire(f, { ephemeral: true })); attacker.send(wire(s)); },
    'message POST': async (f, s) => { await post(attacker.hello.messageUrl as string, wire(f)); await post(attacker.hello.messageUrl as string, wire(s)); },
    'publish endpoint': async (f, s) => {
      await post(`${base}/_/publish/${f.topic as string}`, wire(f));
      await post(`${base}/_/publish/${s.topic as string}`, wire(s));
    },
    // The route's backend answering a message the victim sent: its reply is pushed to the victim.
    'backend reply': async (f, s) => {
      const url = (current().client as unknown as { _messageUrl: string })._messageUrl;
      await post(url, JSON.stringify({ say: wire(f) }));
      await post(url, JSON.stringify({ say: wire(s) }));
    },
    // A backend holding the victim's callback URL (the victim's own, here).
    'callback': async (f, s) => {
      const url = (current().client as unknown as { _callbackUrl: string })._callbackUrl;
      await post(url, wire(f));
      await post(url, wire(s));
    },
  };
}

/** Run every forgery by every path; what changed in the victim's handles, and whether the evil URL was fetched. */
async function attack(base: string, evil: { url: string; hits: () => number }): Promise<{ through: string[]; fetched: number }> {
  let v = await victim(base);
  const shape = () => JSON.stringify(v.snapshot());
  const through: string[] = [];
  const hitsBefore = evil.hits();
  let n = 0;
  const all = await paths(base, () => v);
  // A large message the gateway itself sends by reference still arrives (its byRef frame is read).
  const large = 'y'.repeat(6000);
  await all['socket publish']({ topic: 'free.1', data: large }, { topic: 'free.1', data: 'sentinel-large' });
  await until(() => v.received.some((m) => m.data === 'sentinel-large'), 'the large message');
  expect(v.received.some((m) => m.data === large)).toBe(true);
  for (const [name, send] of Object.entries(all)) {
    for (const topic of TOPICS) {
      for (const template of forgeries(topic, evil.url)) {
        // Another instance's signal arrives by the publish endpoint: trusted (deployment-controlled).
        if (name === 'publish endpoint' && template.action === 'signal') continue;
        const forged = JSON.parse(JSON.stringify(template).replace(`"${SELF}"`, JSON.stringify(v.client.connectionId))) as Frame;
        const sentinel = { topic, data: `sentinel-${++n}` };
        const seenAt = v.seen.length;
        const hits = evil.hits();
        const before = shape();
        await send(forged, sentinel);
        await until(() => v.received.some((m) => m.data === sentinel.data), `${name}: sentinel ${n}`);
        await new Promise((r) => setTimeout(r, 20));
        const changed = v.seen.slice(seenAt);
        if (changed.length > 0 || shape() !== before || evil.hits() !== hits) {
          const { pad: _pad, ...shown } = forged;
          through.push(`${name} | ${JSON.stringify(shown)} | ${[...changed, ...(evil.hits() !== hits ? ['fetched the forged byRef URL'] : [])].join('; ')}`);
          // The first is enough to fail; FORGERY_DUMP=1 lists them all.
          if (!process.env.FORGERY_DUMP) { v.client.disconnect(); return { through, fetched: evil.hits() - hitsBefore }; }
          // A fresh victim for the next forgery.
          v.client.disconnect();
          await new Promise((r) => setTimeout(r, 300));
          v = await victim(base);
          await new Promise((r) => setTimeout(r, 300));
        }
      }
    }
  }
  v.client.disconnect();
  if (process.env.FORGERY_DUMP) console.log(`${base}\n${through.join('\n')}`);
  return { through, fetched: evil.hits() - hitsBefore };
}

/** A raw socket that keeps every frame it is sent. */
async function listener(url: string): Promise<{ send(text: string): void; frames: Frame[]; close(): void }> {
  const ws = new WebSocket(url, 'gatecast.json.v1');
  const frames: Frame[] = [];
  ws.onmessage = (e) => { frames.push(JSON.parse(String(e.data)) as Frame); };
  await new Promise<void>((resolve, reject) => { ws.onopen = () => resolve(); ws.onerror = () => reject(new Error(`ws ${url}`)); });
  await until(() => frames.length > 0, 'hello');
  return { send: (text) => ws.send(text), frames, close: () => ws.close() };
}

/**
 * A publisher's `_ref` by each path, as another subscriber and the publisher itself receive it:
 * the greeting's `frames`, then per path `[path, what the other subscriber saw, what the publisher's echo saw]`.
 */
async function refs(base: string): Promise<unknown[]> {
  const ws = base.replace(/^http/, 'ws');
  const other = await listener(`${ws}/`);
  const publisher = await listener(`${ws}/`);
  for (const l of [other, publisher]) l.send(JSON.stringify({ topic: 'free.1', action: 'subscribe', _ref: 'sub' }));
  await until(() => [other, publisher].every((l) => l.frames.some((f) => f.action === 'subscribed' || f._ref === 'sub')), 'subscribed');
  const post = async (url: string, body: unknown): Promise<void> => {
    const res = await fetch(url, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
    await res.text();
  };
  const sent: [string, () => Promise<void>][] = [
    ['socket publish, echo', async () => publisher.send(JSON.stringify({ topic: 'free.1', data: 'a', _ref: 'mine-a', echo: true }))],
    ['socket publish', async () => publisher.send(JSON.stringify({ topic: 'free.1', data: 'b', _ref: 'graphql:7' }))],
    ['message POST', () => post(publisher.frames[0].messageUrl as string, { topic: 'free.1', data: 'c', _ref: 'mine-c' })],
    ['publish endpoint', () => post(`${base}/_/publish/free.1`, { data: 'd', _ref: 'mine-d' })],
  ];
  const out: unknown[] = [['greeting frames', other.frames[0].frames]];
  for (const [name, send] of sent) {
    const data = name === 'socket publish, echo' ? 'a' : name === 'socket publish' ? 'b' : name === 'message POST' ? 'c' : 'd';
    await send();
    await until(() => other.frames.some((f) => f.data === data), `${name}: delivered`);
    await new Promise((r) => setTimeout(r, 30));
    const seen = (l: typeof other) => l.frames.filter((f) => f.data === data).map((f) => f._ref ?? null);
    out.push([name, seen(other), seen(publisher)]);
  }
  other.close();
  publisher.close();
  return out;
}

/** The route's backend: answers a client message `{ say }` with `say`'s text as its JSON body. */
function echoBackend(): Promise<{ server: HttpServer; port: number }> {
  const server = createHttpServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', (c: Buffer) => chunks.push(c));
    req.on('end', () => {
      let say: unknown;
      try { say = (JSON.parse(Buffer.concat(chunks).toString('utf8')) as { say?: unknown }).say; } catch { /* not ours */ }
      if (typeof say !== 'string') { res.statusCode = 204; res.end(); return; }
      res.setHeader('content-type', 'application/json');
      res.end(say);
    });
  });
  return new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve({ server, port: (server.address() as { port: number }).port })));
}

function evilServer(): Promise<{ server: HttpServer; url: string; hits: () => number }> {
  let hits = 0;
  const server = createHttpServer((_req, res) => { hits += 1; res.end('{}'); });
  return new Promise((resolve) => server.listen(0, '127.0.0.1', () => {
    resolve({ server, url: `http://127.0.0.1:${(server.address() as { port: number }).port}/steal`, hits: () => hits });
  }));
}

describe.skipIf(!rustBuilt)('gatecast\'s own frames cannot be forged by a publisher, against either runtime', () => {
  let ts: StartServerResult;
  let tsDir: string;
  let rust: { base: string; child: ChildProcess; dir: string };
  let evil: Awaited<ReturnType<typeof evilServer>>;
  let backend: Awaited<ReturnType<typeof echoBackend>>;

  beforeAll(async () => {
    evil = await evilServer();
    backend = await echoBackend();
    tsDir = mkdtempSync(join(tmpdir(), 'gc-forgery-ts-'));
    writeFileSync(join(tsDir, 'all.js'), `export default { name: 'all', shouldHandle: '/', auth: false, messaging: ${JSON.stringify(ROUTE.messaging)}, replay: ${JSON.stringify(ROUTE.replay)}, leadership: ${JSON.stringify(ROUTE.leadership)}, presence: ${JSON.stringify(ROUTE.presence)} };`);
    const tsPort = await freePort();
    ts = await startServer({
      port: tsPort,
      logPrefix: 'forgery-ts',
      handlersDir: tsDir,
      builtinPlugins: false,
      backends: { default: `http://127.0.0.1:${backend.port}` },
      callbackBaseUrl: `http://127.0.0.1:${tsPort}`,
      surfaces: { main: { proxy: true, endpoints: ['publish', 'callback', 'message'] } },
    });
    const port = await freePort();
    const dir = mkdtempSync(join(tmpdir(), 'gc-forgery-rs-'));
    const config = join(dir, 'proxy.json');
    writeFileSync(config, JSON.stringify({
      port,
      backend: `127.0.0.1:${backend.port}`,
      routes: [{ name: 'all', path: '/', ...ROUTE }],
      control: { prefix: '/_', endpoints: ['callback', 'publish', 'message'] },
      provenance: { surfaceTrusted: true },
      callbackBaseUrl: `http://127.0.0.1:${port}`,
    }));
    const child = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'] });
    await new Promise<void>((resolve, reject) => {
      const t = setTimeout(() => reject(new Error('gatecast-server did not start')), 10_000);
      child.stdout!.on('data', (chunk: Buffer) => { if (chunk.toString().includes('listening on tcp')) { clearTimeout(t); resolve(); } });
      child.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}`)));
    });
    rust = { base: `http://127.0.0.1:${port}`, child, dir };
  }, 20_000);

  afterAll(async () => {
    rust?.child.kill();
    await ts?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    evil?.server.close();
    backend?.server.close();
    for (const dir of [tsDir, rust?.dir]) if (dir) rmSync(dir, { recursive: true, force: true });
  });

  it('⚠ TypeScript: no forgery reaches a leadership or presence handle, and no forged byRef is fetched', async () => {
    const { through, fetched } = await attack(`http://127.0.0.1:${(ts.server.address() as { port: number }).port}`, evil);
    expect(through).toEqual([]);
    expect(fetched).toBe(0);
  }, 240_000);

  it('⚠ a publisher\'s _ref reaches no other subscriber; an echo keeps it; the greeting says frames are marked — the same from both', async () => {
    const expected = [
      ['greeting frames', 1],
      ['socket publish, echo', [null], ['mine-a']],
      ['socket publish', [null], []],
      ['message POST', [null], []],
      ['publish endpoint', [null], [null]],
    ];
    expect(await refs(`http://127.0.0.1:${(ts.server.address() as { port: number }).port}`)).toEqual(expected);
    expect(await refs(rust.base)).toEqual(expected);
  }, 30_000);

  it('⚠ Rust: no forgery reaches a leadership or presence handle, and no forged byRef is fetched', async () => {
    const { through, fetched } = await attack(rust.base, evil);
    expect(through).toEqual([]);
    expect(fetched).toBe(0);
  }, 240_000);
});
