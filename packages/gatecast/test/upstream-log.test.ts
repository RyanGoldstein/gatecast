/**
 * `logUpstream` on a route: a backend answer with a chosen status is logged
 * with what the backend sent back, while the body still reaches the client
 * untouched. The option and the line are held to `fixtures/upstream-log.json`
 * (⇄ Rust `gatecast_core::upstream_log`).
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { readFileSync } from 'node:fs';
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { compileUpstreamLog, upstreamLogLine, type UpstreamCapture } from '../src/upstream-log.js';
import { startServer } from '../src/server.js';

const fixture = JSON.parse(readFileSync(new URL('./fixtures/upstream-log.json', import.meta.url), 'utf8')) as {
  probe: number[];
  compile: { option: unknown; logs?: number[]; bodyBytes?: number; error?: string }[];
  lines: { name: string; capture: Omit<UpstreamCapture, 'body'> & { bodyBytes: number[] }; line: string }[];
};

describe('the shared corpus', () => {
  for (const c of fixture.compile) {
    it(`compile ${JSON.stringify(c.option)}`, () => {
      if (c.error !== undefined) {
        expect(() => compileUpstreamLog(c.option)).toThrow(c.error);
        return;
      }
      const log = compileUpstreamLog(c.option);
      expect(fixture.probe.filter((s) => log.logs(s))).toEqual(c.logs);
      expect(log.bodyBytes).toBe(c.bodyBytes);
    });
  }
  for (const l of fixture.lines) {
    it(l.name, () => {
      expect(upstreamLogLine({ ...l.capture, body: Uint8Array.from(l.capture.bodyBytes) })).toBe(l.line);
    });
  }
});

let backend: Server | undefined;
afterEach(async () => {
  vi.restoreAllMocks();
  await new Promise<void>((r) => (backend ? backend.close(() => r()) : r()));
  backend = undefined;
});

const errorBody = `{"error":"${'x'.repeat(3000)}"}`;

async function startBackend(): Promise<number> {
  backend = createServer((req, res) => {
    req.resume();
    req.on('end', () => {
      if (req.url?.startsWith('/fail')) {
        res.writeHead(500, { 'content-type': 'application/json', 'set-cookie': 'secret=1' });
        res.end(errorBody);
      } else {
        res.writeHead(200, { 'content-type': 'text/plain' });
        res.end('fine');
      }
    });
  });
  await new Promise<void>((r) => backend!.listen(0, '127.0.0.1', r));
  return (backend.address() as AddressInfo).port;
}

describe('logUpstream on a route, end to end', () => {
  it('logs a 5xx with its headers and first bytes; the client gets the whole body; a 200 is not logged', async () => {
    const port = await startBackend();
    const warned: string[] = [];
    vi.spyOn(console, 'warn').mockImplementation((m: unknown) => { warned.push(String(m)); });
    vi.spyOn(console, 'log').mockImplementation(() => {});
    const server = await startServer({
      port: 0, logPrefix: 'gw', handlersDir: false, auth: false, backends: { default: `http://127.0.0.1:${port}` },
      hooks: { name: 'apm', shouldHandle: '/', auth: false, logUpstream: { bodyBytes: 32 } },
    });
    try {
      const gateway = (server.server.address() as AddressInfo).port;
      const failed = await fetch(`http://127.0.0.1:${gateway}/fail?token=hidden`, {
        method: 'POST', headers: { 'content-type': 'application/x-protobuf', cookie: 'mine=1' }, body: 'REQUEST-PAYLOAD',
      });
      expect(failed.status).toBe(500);
      expect(await failed.text()).toBe(errorBody);
      const ok = await fetch(`http://127.0.0.1:${gateway}/ok`);
      expect(await ok.text()).toBe('fine');
      for (let i = 0; i < 50 && !warned.some((l) => l.includes('upstream answered')); i++) await new Promise((r) => setTimeout(r, 10));
      const lines = warned.filter((l) => l.includes('upstream answered'));
      expect(lines).toHaveLength(1);
      const [line] = lines;
      expect(line).toMatch(new RegExp(`^gw: upstream answered 500 at=\\S+ route=apm POST /fail upstream=127\\.0\\.0\\.1:${port} `));
      expect(line).toContain('request={"content-type":"application/x-protobuf","content-length":"15"}');
      expect(line).toContain(`bodyLength=${errorBody.length} body=${JSON.stringify(errorBody.slice(0, 32))}`);
      for (const secret of ['hidden', 'REQUEST-PAYLOAD', 'mine=1', 'secret=1']) expect(line).not.toContain(secret);
    } finally {
      await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    }
  });

  it('a wrong option refuses the start, naming the route', async () => {
    await expect(startServer({
      port: 0, logPrefix: 'gw', handlersDir: false, auth: false, backends: { default: 'http://127.0.0.1:9' },
      hooks: { name: 'apm', shouldHandle: '/', auth: false, logUpstream: { statuses: ['6xx' as '5xx'] } },
    })).rejects.toThrow(/route "apm": logUpstream\.statuses/);
  });
});
