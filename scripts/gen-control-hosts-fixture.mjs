#!/usr/bin/env node
// Regenerates packages/gatecast/test/fixtures/control-hosts.json: which
// surface answers a control request, and how, when the routes are matched by
// HOST — a backend's callback sent to the URL exactly as handed out (its Host
// is `callbackBaseUrl`'s IP:port, which no host-matched route matches), a
// forged one, and `publish` / `callback` asked for on the public port when the
// internal surface hosts them. Both runtimes are held to it
// (packages/gatecast/test/control-hosts.test.ts against `startServer`,
// crates/gatecast-proxy/tests/control_hosts.rs against `start_server`).
//
// Expectations come from the TypeScript server as BUILT:
//   npm run build -w gatecast && node scripts/gen-control-hosts-fixture.mjs
// Only regenerate for an intended change, and read the diff.
//
// Also imported by the vitest suite, which runs the same cases through
// `runControlHosts(startServer)` with the server from source.
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { request } from 'node:http';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

/** The host the one route matches. */
export const ROUTE_HOST = 'messages.example';

/**
 * The requests, in order. `port`: which listener (`public` proxies, `internal`
 * is trusted and hosts `publish` and `callback`). `path` and `host` may name
 * the connection's callback URL as handed out: `{callback}` its path,
 * `{forged}` its path with the signature changed, `{authority}` its host:port.
 */
export const CASES = [
  { name: 'a callback sent to the URL as handed out (Host: the callback base IP:port)', port: 'internal', host: '{authority}', path: '{callback}', body: '{"n":1}', delivered: true },
  { name: 'a callback with a forged signature, same Host', port: 'internal', host: '{authority}', path: '{forged}', body: '{"n":2}' },
  { name: 'a callback sent with the route\'s own Host', port: 'internal', host: ROUTE_HOST, path: '{callback}', body: '{"n":3}', delivered: true },
  { name: 'the callback path on the public port (the internal surface hosts it)', port: 'public', host: ROUTE_HOST, path: '{callback}', body: '{"n":4}' },
  { name: 'publish on the public port (the internal surface hosts it)', port: 'public', host: ROUTE_HOST, path: '/_/publish/news', body: '{"data":{"k":1}}' },
  { name: 'publish on the public port, a Host no route matches', port: 'public', host: '127.0.0.1', path: '/_/publish/news', body: '{"data":{"k":1}}' },
  { name: 'publish on the internal port', port: 'internal', host: '{authority}', path: '/_/publish/news', body: '{"data":{"k":1}}' },
];

/** A port free on every address, as the server binds it (`::`, both stacks). */
export function freePort() {
  return new Promise((resolve) => {
    const s = createServer();
    s.listen(0, () => {
      const port = s.address().port;
      s.close(() => resolve(port));
    });
  });
}

function send(port, method, path, headers, body) {
  return new Promise((resolve, reject) => {
    const req = request({ host: '127.0.0.1', port, method, path, headers: { 'content-type': 'application/json', ...headers } }, (res) => {
      let text = '';
      res.on('data', (c) => { text += c; });
      res.on('end', () => resolve({ status: res.statusCode, body: text }));
    });
    req.on('error', reject);
    req.end(body);
  });
}

/** An SSE connection on the route; `next()` is the next `data:` event, parsed. */
function openSse(port) {
  return new Promise((resolve, reject) => {
    const events = [];
    const waiters = [];
    let buffer = '';
    const req = request({ host: '127.0.0.1', port, path: '/', headers: { host: ROUTE_HOST, accept: 'text/event-stream' } }, (res) => {
      if (res.statusCode !== 200) return reject(new Error(`SSE answered ${res.statusCode}`));
      res.on('data', (chunk) => {
        buffer += chunk;
        let end;
        while ((end = buffer.indexOf('\n\n')) >= 0) {
          const block = buffer.slice(0, end);
          buffer = buffer.slice(end + 2);
          const data = block.split('\n').filter((l) => l.startsWith('data:')).map((l) => l.slice(5).trim()).join('\n');
          if (data === '') continue;
          const event = JSON.parse(data);
          const w = waiters.shift();
          if (w) w(event); else events.push(event);
        }
      });
      resolve({
        next: (ms = 2000) => {
          const e = events.shift();
          if (e !== undefined) return Promise.resolve(e);
          return new Promise((ok) => {
            const t = setTimeout(() => ok(null), ms);
            waiters.push((event) => { clearTimeout(t); ok(event); });
          });
        },
        close: () => req.destroy(),
      });
    });
    req.on('error', reject);
    req.end();
  });
}

/**
 * Play the cases against a server already listening on `publicPort` (proxy)
 * and `internalPort` (trusted: `publish`, `callback`), its one route matching
 * `ROUTE_HOST` with messaging. Returns each case with what it was answered.
 */
export async function play(publicPort, internalPort) {
  const sse = await openSse(publicPort);
  try {
    const greeting = await sse.next();
    const url = new URL(greeting.callbackUrl);
    const fill = (value) => value
      .replace('{callback}', url.pathname)
      .replace('{forged}', url.pathname.replace(/[0-9a-f]$/, (c) => (c === '0' ? '1' : '0')))
      .replace('{authority}', url.host);
    const results = [];
    for (const c of CASES) {
      const port = c.port === 'public' ? publicPort : internalPort;
      const reply = await send(port, 'POST', fill(c.path), { host: fill(c.host) }, c.body);
      let response;
      try { response = JSON.parse(reply.body); } catch { response = reply.body; }
      const result = { ...c, status: reply.status, response };
      if (c.delivered) result.pushed = await sse.next();
      results.push(result);
    }
    return { callbackPort: url.port === String(internalPort) ? 'internal' : url.port === String(publicPort) ? 'public' : 'other', cases: results };
  } finally {
    sse.close();
  }
}

/** Start the TypeScript server in the fixture's shape, play the cases, stop it. */
export async function runControlHosts(startServer) {
  const dir = mkdtempSync(join(tmpdir(), 'gatecast-control-hosts-'));
  writeFileSync(join(dir, 'messages.js'), `export default { name: 'messages', shouldHandle: { host: ${JSON.stringify(ROUTE_HOST)} }, messaging: true, auth: false, backend: 'web' };`);
  const publicPort = await freePort();
  let internalPort = await freePort();
  while (internalPort === publicPort) internalPort = await freePort();
  const started = await startServer({
    port: publicPort,
    logPrefix: 'control-hosts',
    handlersDir: dir,
    builtinPlugins: false,
    backends: { web: 'http://127.0.0.1:1' },
    // Where other pods reach this one: an IP, as `http://$POD_IP:$PORT`.
    callbackBaseUrl: `http://127.0.0.1:${publicPort}`,
    surfaces: {
      public: { proxy: true, endpoints: ['client', 'worker', 'message'] },
      internal: { port: internalPort, trusted: true, endpoints: ['publish', 'callback'] },
    },
  });
  try {
    return await play(publicPort, internalPort);
  } finally {
    await started.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    rmSync(dir, { recursive: true, force: true });
  }
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const { startServer } = await import('../packages/gatecast/dist/server.js');
  const played = await runControlHosts(startServer);
  const OUT = new URL('../packages/gatecast/test/fixtures/control-hosts.json', import.meta.url);
  writeFileSync(OUT, JSON.stringify({
    about: 'Control requests on host-matched routes (docs/CLUSTER.md "Callback URLs"). One route matching messages.example with messaging; a public surface (proxy: client, worker, message) and a trusted internal one on its own port (publish, callback); callbackBaseUrl an IP. Written by scripts/gen-control-hosts-fixture.mjs from the TypeScript server; read by packages/gatecast/test/control-hosts.test.ts and crates/gatecast-proxy/tests/control_hosts.rs.',
    ...played,
  }, null, 2) + '\n');
  process.exit(0);
}
