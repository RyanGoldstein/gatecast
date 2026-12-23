/**
 * The debug lines (`NODE_DEBUG=gatecast`): the SAME requests against both
 * runtimes — the TypeScript server (`startServer`) and the Rust one
 * (`gatecast-server`) — and the same lines out, once process ids, ports,
 * connection ids, message ids and timings are normalized away. Compared as a
 * sorted list: the two runtimes may interleave a request's lines with a
 * probe's differently, but must write the same lines.
 *
 * Needs the Rust binary: `cargo build -p gatecast-server` at the repository root.
 * Skipped when it is absent, so this suite never fails for want of a build.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createServer as createNetServer } from 'node:net';
import { createServer, type Server } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

// `NODE_DEBUG` is read when the process starts; capture the TypeScript lines instead.
const tsLines = vi.hoisted(() => [] as string[]);
vi.mock('node:util', async (original) => {
  const util = await original<typeof import('node:util')>();
  const debuglog = (() => {
    const log = (format: string, ...args: unknown[]) => { tsLines.push(util.format(format, ...args)); };
    return Object.assign(log, { enabled: true });
  }) as unknown as typeof util.debuglog;
  return { ...util, debuglog, default: { ...util, debuglog } };
});

const { startServer } = await import('../../src/server.js');
type StartServerResult = Awaited<ReturnType<typeof startServer>>;

const RUST_BIN = new URL('../../../../target/debug/gatecast-server', import.meta.url).pathname;
const rustBuilt = existsSync(RUST_BIN);

function freePort(): Promise<number> {
  return new Promise((resolve) => {
    const s = createNetServer();
    s.listen(0, '127.0.0.1', () => {
      const port = (s.address() as { port: number }).port;
      s.close(() => resolve(port));
    });
  });
}

/** Strip what differs by nature: pids, ports, ids, timings. */
function normalize(line: string, ports: number[]): string {
  let out = line.replace(/^GATECAST \d+: /, '');
  for (const port of ports) out = out.split(`:${port}`).join(':PORT');
  return out
    .replace(/elapsed=\d+(\.\d+)?ms/g, 'elapsed=Nms')
    .replace(/connectionId=[^\s,)]+/g, 'connectionId=ID')
    .replace(/resolvedId=[^\s,)]+/g, 'resolvedId=ID')
    .replace(/ id=[^\s,)]+/g, ' id=ID');
}

/** One session, the same for both runtimes. Answers nothing: only the lines count. */
async function session(base: string): Promise<void> {
  // A proxied request, and one the path filter refuses.
  await (await fetch(`${base}/app/x?q=1`)).text();
  await (await fetch(`${base}/blocked/y`)).text();
  // A socket: subscribe, publish, close.
  const ws = new WebSocket(`${base.replace('http', 'ws')}/chat`, 'gatecast.json.v1');
  const frames: unknown[] = [];
  ws.onmessage = (e) => frames.push(JSON.parse(String(e.data)));
  await new Promise<void>((resolve, reject) => { ws.onopen = () => resolve(); ws.onerror = () => reject(new Error('ws')); });
  const until = async (n: number) => { for (let i = 0; i < 100 && frames.length < n; i++) await new Promise((r) => setTimeout(r, 20)); };
  await until(1);
  ws.send(JSON.stringify({ action: 'subscribe', topic: 'room.a' }));
  await until(2);
  ws.send(JSON.stringify({ action: 'publish', topic: 'room.a', data: { hi: 1 } }));
  await until(3);
  ws.close();
  await new Promise((r) => setTimeout(r, 200));
}

describe.runIf(rustBuilt)('debug lines: the same requests, the same lines, in both runtimes', () => {
  let backend: Server;
  let backendPort: number;
  let ts: StartServerResult;
  let rust: { child: ChildProcess; port: number; lines: string[] };
  const dirs: string[] = [];

  beforeAll(async () => {
    backend = createServer((req, res) => { req.resume(); req.on('end', () => res.writeHead(200, { 'content-type': 'text/plain' }).end('ok')); });
    await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
    backendPort = (backend.address() as { port: number }).port;

    const tsDir = mkdtempSync(join(tmpdir(), 'gc-debug-parity-ts-'));
    dirs.push(tsDir);
    writeFileSync(join(tsDir, 'a-app.js'), `export default { name: 'app', shouldHandle: '/app', auth: false };`);
    writeFileSync(join(tsDir, 'b-chat.js'), `export default { name: 'chat', shouldHandle: '/chat', auth: false, messaging: true };`);
    ts = await startServer({
      port: 0, logPrefix: 'debug-parity-ts', handlersDir: tsDir, builtinPlugins: false,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      denyPaths: ['/blocked/**'],
      surfaces: { main: { proxy: true, endpoints: ['publish', 'callback', 'message'] } },
    });

    const port = await freePort();
    const dir = mkdtempSync(join(tmpdir(), 'gc-debug-parity-rust-'));
    dirs.push(dir);
    const config = join(dir, 'proxy.json');
    writeFileSync(config, JSON.stringify({
      port,
      backend: `127.0.0.1:${backendPort}`,
      routes: [
        { name: 'app', path: '/app' },
        { name: 'chat', path: '/chat', messaging: true },
      ],
      paths: { deny: ['/blocked/**'] },
      control: { prefix: '/_', endpoints: ['callback', 'publish', 'message'] },
      provenance: { surfaceTrusted: true },
    }));
    const child = spawn(RUST_BIN, ['--config', config], { stdio: ['ignore', 'pipe', 'pipe'], env: { ...process.env, NODE_DEBUG: 'gatecast' } });
    const lines: string[] = [];
    let buffered = '';
    child.stderr!.on('data', (chunk: Buffer) => {
      buffered += chunk.toString();
      const parts = buffered.split('\n');
      buffered = parts.pop() ?? '';
      for (const line of parts) if (line.startsWith('GATECAST ')) lines.push(line);
    });
    await new Promise<void>((resolve, reject) => {
      const t = setTimeout(() => reject(new Error('gatecast-server did not start')), 10_000);
      child.stdout!.on('data', (chunk: Buffer) => { if (chunk.toString().includes('listening on tcp')) { clearTimeout(t); resolve(); } });
      child.on('exit', (code) => reject(new Error(`gatecast-server exited ${code}`)));
    });
    rust = { child, port, lines };
  });

  afterAll(async () => {
    rust?.child.kill();
    await ts?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    await new Promise<void>((r) => backend.close(() => r()));
    for (const dir of dirs) rmSync(dir, { recursive: true, force: true });
  });

  it('a proxied request, a refused one and a socket session write the same debug lines', async () => {
    const tsPort = (ts.server.address() as { port: number }).port;
    tsLines.length = 0;
    await session(`http://127.0.0.1:${tsPort}`);
    const fromTs = tsLines.splice(0).map((l) => normalize(l, [tsPort, backendPort])).sort();
    rust.lines.length = 0;
    await session(`http://127.0.0.1:${rust.port}`);
    const fromRust = rust.lines.splice(0).map((l) => normalize(l, [rust.port, backendPort])).sort();
    // Not vacuous: the session writes the request, refusal, socket and pub-sub lines.
    expect(fromTs.length).toBeGreaterThan(10);
    for (const expected of ['[server] completed GET /app/x?q=1 status=200 elapsed=Nms upstream=127.0.0.1:PORT', '[pubsub] subscribe connectionId=ID topic=room.a']) {
      expect(fromTs).toContain(expected);
    }
    if (process.env.GATECAST_DEBUG_PARITY_PRINT) console.log(fromTs.join('\n'), '\n---\n', fromRust.join('\n'));
    expect(fromRust).toEqual(fromTs);
  });
});
