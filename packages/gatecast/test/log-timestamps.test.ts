/**
 * `logTimestamps` (ServerOptions) and the `completed` debug line's upstream:
 * what lets gatecast's lines be lined up with a backend's.
 * - With timestamps on, each printed line (and each `NODE_DEBUG=gatecast`
 *   line) starts with the time, ISO 8601 in UTC. Lines handed to a `logger`
 *   are not stamped. ⇄ Rust `gatecast_core::log::set_timestamps`.
 * - The `completed` line names the backend that answered and, behind a
 *   Service name, the address of the connection that answered.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';

// `NODE_DEBUG` is read when the process starts; capture the debug lines instead.
const debugLines = vi.hoisted(() => [] as string[]);
vi.mock('node:util', async (original) => {
  const util = await original<typeof import('node:util')>();
  const debuglog = (() => {
    const log = (format: string, ...args: unknown[]) => { debugLines.push(util.format(format, ...args)); };
    return Object.assign(log, { enabled: true });
  }) as unknown as typeof util.debuglog;
  return { ...util, debuglog, default: { ...util, debuglog } };
});

const { startServer } = await import('../src/server.js');
const { logInfo, logWarn, setLogger, setLogTimestamps } = await import('../src/log.js');
const { noteUpstream, upstreamOf, forwardRequest } = await import('../src/upstream.js');

const ISO = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z /;

let backend: Server | undefined;
afterEach(async () => {
  setLogTimestamps(false);
  setLogger(undefined);
  vi.restoreAllMocks();
  debugLines.length = 0;
  await new Promise<void>((r) => (backend ? backend.close(() => r()) : r()));
  backend = undefined;
});

async function startBackend(): Promise<number> {
  backend = createServer((_req, res) => { res.writeHead(200, { 'content-type': 'text/plain' }); res.end('ok'); });
  await new Promise<void>((r) => backend!.listen(0, '127.0.0.1', r));
  return (backend.address() as AddressInfo).port;
}

describe('log timestamps', () => {
  it('off by default: lines are printed as they were', () => {
    const log = vi.spyOn(console, 'log').mockImplementation(() => {});
    logInfo('plain line');
    expect(log).toHaveBeenCalledWith('plain line');
  });

  it('on: each printed line starts with the time, ISO 8601 in UTC', () => {
    const log = vi.spyOn(console, 'log').mockImplementation(() => {});
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    setLogTimestamps(true);
    const before = Date.now();
    logInfo('stamped', 1);
    logWarn('warned');
    const [line, extra] = log.mock.calls[0] as [string, number];
    expect(line).toMatch(ISO);
    expect(line.endsWith(' stamped')).toBe(true);
    expect(extra).toBe(1);
    expect(Math.abs(Date.parse(line.slice(0, 24)) - before)).toBeLessThan(5_000);
    expect(String(warn.mock.calls[0][0])).toMatch(ISO);
  });

  it('a logger keeps its own time: its lines are not stamped', () => {
    const seen: string[] = [];
    setLogger({ info: (m) => { seen.push(m); }, warn: () => {}, error: () => {} });
    setLogTimestamps(true);
    logInfo('to the logger');
    expect(seen).toEqual(['to the logger']);
  });

  it('startServer({ logTimestamps: true }) stamps the debug lines too', async () => {
    const port = await startBackend();
    vi.spyOn(console, 'log').mockImplementation(() => {});
    const server = await startServer({ port: 0, logPrefix: 'ts', handlersDir: false, auth: false, hooks: { name: 'all', shouldHandle: '/', auth: false }, logTimestamps: true, backends: { default: `http://127.0.0.1:${port}` } });
    try {
      const gateway = (server.server.address() as AddressInfo).port;
      expect((await fetch(`http://127.0.0.1:${gateway}/thing`)).status).toBe(200);
      const completed = debugLines.find((l) => l.includes('[server] completed GET /thing'));
      expect(completed).toMatch(ISO);
    } finally {
      await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    }
  });
});

describe('the completed line names the backend that answered', () => {
  it('a proxied request: upstream=<host:port>', async () => {
    const port = await startBackend();
    const server = await startServer({ port: 0, logPrefix: 'up', handlersDir: false, auth: false, hooks: { name: 'all', shouldHandle: '/', auth: false }, backends: { default: `http://127.0.0.1:${port}` } });
    try {
      const gateway = (server.server.address() as AddressInfo).port;
      await fetch(`http://127.0.0.1:${gateway}/v1/metrics`, { method: 'POST', body: 'x' });
      const completed = debugLines.find((l) => l.includes('[server] completed POST /v1/metrics'));
      expect(completed).toMatch(new RegExp(`status=200 elapsed=[\\d.]+ms upstream=127\\.0\\.0\\.1:${port}$`));
    } finally {
      await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    }
  });

  it('behind a name, the address that answered follows it — which pod, behind a Service', async () => {
    const port = await startBackend();
    const url = new URL(`http://localhost:${port}`);
    const res = await forwardRequest(url, 'GET', '/', {}, null);
    res.resume();
    const req = {} as import('node:http').IncomingMessage;
    noteUpstream(req, url, res);
    expect(upstreamOf(req)).toMatch(new RegExp(`^localhost:${port} \\((127\\.0\\.0\\.1|\\[::1\\]):${port}\\)$`));
  });

  it('a request no backend answered has no upstream', () => {
    expect(upstreamOf({} as import('node:http').IncomingMessage)).toBeUndefined();
  });
});
