/**
 * Message ids (`mid`, docs/PEER-MESH.md "Direct publishes") and the embedded
 * Yjs asset, against both runtimes:
 * - a client publish keeps a `mid` only when it names the publisher's own
 *   connection (`<connectionId>.<seq>`), by its socket and by its message
 *   POST; anything else loses it and still goes; subscribers get it, and so
 *   does a subscriber resuming from replay; the publish endpoint (a trusted
 *   backend path) passes it as sent;
 * - `<prefix>/yjs.js` is served as the client is: a redirect to its
 *   versioned URL, that one immutable, the same bytes from both.
 *
 * Needs the Rust binary: `cargo build -p gatecast-server` at the repository root.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { request as httpRequest, type IncomingMessage } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { startServer, type StartServerResult } from '../../src/server.js';
import { getYjsJS } from '../../src/browser-bundle.js';

const RUST_BIN = new URL('../../../../target/debug/gatecast-server', import.meta.url).pathname;
const rustBuilt = existsSync(RUST_BIN);

type Frame = Record<string, unknown>;
const ROUTE = { messaging: {}, replay: { topics: { 'rep.*': true } } };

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

interface Socket { send(frame: Frame): void; frames: Frame[]; hello: Frame; close(): void }
async function socket(url: string): Promise<Socket> {
  const ws = new WebSocket(url, 'gatecast.json.v1');
  const frames: Frame[] = [];
  ws.onmessage = (e) => { frames.push(JSON.parse(String(e.data)) as Frame); };
  await new Promise<void>((resolve, reject) => { ws.onopen = () => resolve(); ws.onerror = () => reject(new Error(`ws ${url}`)); });
  await until(() => frames.length > 0, 'hello');
  return { send: (frame) => ws.send(JSON.stringify(frame)), frames, hello: frames[0], close: () => ws.close() };
}

/**
 * Each way a publish can name a `mid`, and what a subscriber (live, then by
 * replay) receives: `[case, live mid, replayed mid]`, with the publisher's
 * own connection id written `<self>` and the other's `<other>`.
 */
async function mids(base: string): Promise<unknown[]> {
  const ws = base.replace(/^http/, 'ws');
  const [publisher, other, reader] = [await socket(`${ws}/`), await socket(`${ws}/`), await socket(`${ws}/`)];
  const self = publisher.hello.connectionId as string;
  const otherId = other.hello.connectionId as string;
  reader.send({ topic: 'rep.1', action: 'subscribe', _ref: 's' });
  await until(() => reader.frames.some((f) => f._ref === 's'), 'subscribed');
  const post = async (url: string, body: Frame): Promise<void> => {
    const res = await fetch(url, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
    await res.text();
  };
  const socketPublish = (data: string, extra: Frame) => () => publisher.send({ topic: 'rep.1', data, ...extra });
  const postMessage = (data: string, mid: string) => () => post(publisher.hello.messageUrl as string, { topic: 'rep.1', data, mid });
  const cases: [string, string, () => Promise<void> | void][] = [
    ['own', 'own', socketPublish('own', { mid: `${self}.1` })],
    ['own, largest seq', 'large', socketPublish('large', { mid: `${self}.9007199254740991` })],
    ['another connection\'s', 'other', socketPublish('other', { mid: `${otherId}.7` })],
    ['a leading zero', 'zero', socketPublish('zero', { mid: `${self}.01` })],
    ['past 2^53', 'big', socketPublish('big', { mid: `${self}.9007199254740992` })],
    ['not a string', 'number', socketPublish('number', { mid: 5 })],
    ['ephemeral, own', 'eph', socketPublish('eph', { mid: `${self}.2`, ephemeral: true })],
    ['message POST, own', 'post-own', postMessage('post-own', `${self}.3`)],
    ['message POST, another\'s', 'post-other', postMessage('post-other', `${otherId}.3`)],
    ['publish endpoint (trusted), as sent', 'endpoint', () => post(`${base}/_/publish/rep.1`, { data: 'endpoint', mid: `${otherId}.4` })],
  ];
  const name = (mid: unknown) => (typeof mid === 'string' ? mid.replace(self, '<self>').replace(otherId, '<other>') : mid ?? null);
  const live: unknown[] = [];
  for (const [label, data, send] of cases) {
    await send();
    await until(() => reader.frames.some((f) => f.data === data), `${label}: delivered`);
    const got = reader.frames.find((f) => f.data === data)!;
    live.push([label, data, name(got.mid)]);
  }
  // A subscriber resuming from the first message's id gets the rest from replay, with the same mids.
  const first = reader.frames.find((f) => f.data === 'own')!;
  const replayer = await socket(`${ws}/`);
  replayer.send({ topic: 'rep.1', action: 'subscribe', since: first.id, _ref: 'since' });
  await until(() => replayer.frames.some((f) => f.data === 'endpoint'), 'replayed');
  const replayed = replayer.frames.filter((f) => typeof f.data === 'string' && f.topic === 'rep.1').map((f) => [f.data, name(f.mid)]);
  for (const s of [publisher, other, reader, replayer]) s.close();
  return [live, ['replayed after "own"', replayed]];
}

const EXPECTED = [
  [
    ['own', 'own', '<self>.1'],
    ['own, largest seq', 'large', '<self>.9007199254740991'],
    ['another connection\'s', 'other', null],
    ['a leading zero', 'zero', null],
    ['past 2^53', 'big', null],
    ['not a string', 'number', null],
    ['ephemeral, own', 'eph', '<self>.2'],
    ['message POST, own', 'post-own', '<self>.3'],
    ['message POST, another\'s', 'post-other', null],
    ['publish endpoint (trusted), as sent', 'endpoint', '<other>.4'],
  ],
  ['replayed after "own"', [
    ['large', '<self>.9007199254740991'], ['other', null], ['zero', null], ['big', null], ['number', null],
    ['post-own', '<self>.3'], ['post-other', null], ['endpoint', '<other>.4'],
  ]],
];

interface Reply { status: number; headers: IncomingMessage['headers']; body: Buffer }
function get(base: string, path: string): Promise<Reply> {
  return new Promise((resolve, reject) => {
    httpRequest(`${base}${path}`, { agent: false }, (res) => {
      const chunks: Buffer[] = [];
      res.on('data', (c: Buffer) => chunks.push(c));
      res.on('end', () => resolve({ status: res.statusCode!, headers: res.headers, body: Buffer.concat(chunks) }));
    }).on('error', reject).end();
  });
}

/** How `<prefix>/yjs.js` is served: the redirect, then the versioned file's status, headers and bytes' length. */
async function yjsServed(base: string): Promise<unknown[]> {
  const redirect = await get(base, '/_/yjs.js');
  const location = String(redirect.headers.location);
  const file = await get(base, `/_/${location}`);
  const stale = await get(base, '/_/yjs.0000000000000000.js');
  return [
    [redirect.status, redirect.headers['cache-control'], location],
    [file.status, file.headers['cache-control'], file.headers['content-type'], file.headers.etag, file.headers['x-typescript-types'] ?? null, file.body.length],
    [stale.status, stale.headers['cache-control'], stale.body.equals(file.body)],
  ];
}

describe.skipIf(!rustBuilt)('message ids and the embedded Yjs, against either runtime', () => {
  let ts: StartServerResult;
  let tsDir: string;
  let rust: { base: string; child: ChildProcess; dir: string };
  let tsBase: string;

  beforeAll(async () => {
    tsDir = mkdtempSync(join(tmpdir(), 'gc-mid-ts-'));
    writeFileSync(join(tsDir, 'all.js'), `export default { name: 'all', shouldHandle: '/', auth: false, messaging: {}, replay: ${JSON.stringify(ROUTE.replay)} };`);
    const tsPort = await freePort();
    ts = await startServer({
      port: tsPort, logPrefix: 'mid-ts', handlersDir: tsDir, builtinPlugins: false,
      backends: { default: 'http://127.0.0.1:9' },
      surfaces: { main: { proxy: true, endpoints: ['publish', 'callback', 'message', 'client'] } },
    });
    tsBase = `http://127.0.0.1:${tsPort}`;
    const port = await freePort();
    const dir = mkdtempSync(join(tmpdir(), 'gc-mid-rs-'));
    // The same embedded Yjs the TypeScript server serves (built from source here).
    const yjs = join(dir, 'yjs.js');
    writeFileSync(yjs, getYjsJS());
    const config = join(dir, 'proxy.json');
    writeFileSync(config, JSON.stringify({
      port,
      backend: '127.0.0.1:9',
      routes: [{ name: 'all', path: '/', ...ROUTE }],
      control: { prefix: '/_', endpoints: ['callback', 'publish', 'message', 'client'], yjsBundle: yjs },
      provenance: { surfaceTrusted: true },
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
    for (const dir of [tsDir, rust?.dir]) if (dir) rmSync(dir, { recursive: true, force: true });
  });

  it('⚠ a publish keeps only its own connection\'s mid, live and in replay — the same from both', async () => {
    expect(await mids(tsBase)).toEqual(EXPECTED);
    expect(await mids(rust.base)).toEqual(EXPECTED);
  }, 30_000);

  it('⚠ yjs.js: redirected to its versioned URL, that one immutable, the same bytes — the same from both', async () => {
    const [fromTs, fromRust] = [await yjsServed(tsBase), await yjsServed(rust.base)];
    expect(fromTs).toEqual(fromRust);
    const [[status, cache, location], [fileStatus, fileCache, type, , types, length]] = fromTs as [[number, string, string], unknown[]];
    expect([status, cache]).toEqual([302, 'public, max-age=300']);
    expect(location).toMatch(/^yjs\.[0-9a-f]{16}\.js$/);
    expect([fileStatus, fileCache, type, types]).toEqual([200, 'public, max-age=31536000, immutable', 'application/javascript', null]);
    expect(length).toBe(getYjsJS().length);
  }, 30_000);
});
