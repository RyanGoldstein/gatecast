import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { createServer, request as httpReq, IncomingMessage, Server } from 'node:http';
import { mkdtemp, rm, writeFile, mkdir } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { startServer, type StartServerResult } from '../src/server.js';

// ── HTTP helpers ─────────────────────────────────────────────────────

function body(res: IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    res.on('data', (chunk: Buffer) => chunks.push(chunk));
    res.on('end', () => resolve(Buffer.concat(chunks).toString('utf-8')));
    res.on('error', reject);
  });
}

function get(
  port: number,
  path: string,
  headers: Record<string, string> = {},
): Promise<{ statusCode: number; body: string }> {
  return new Promise((resolve, reject) => {
    httpReq({ hostname: '127.0.0.1', port, path, headers }, async (res) => {
      resolve({ statusCode: res.statusCode ?? 0, body: await body(res) });
    })
      .on('error', reject)
      .end();
  });
}

function post(
  port: number,
  path: string,
  payload: string,
  headers: Record<string, string> = {},
): Promise<{ statusCode: number; body: string }> {
  return new Promise((resolve, reject) => {
    const req = httpReq(
      {
        hostname: '127.0.0.1',
        port,
        path,
        method: 'POST',
        headers: { 'content-type': 'application/json', ...headers },
      },
      async (res) => resolve({ statusCode: res.statusCode ?? 0, body: await body(res) }),
    );
    req.on('error', reject);
    req.write(payload);
    req.end();
  });
}

/** Open an SSE connection and resolve once the init event has arrived. */
function openSSE(
  port: number,
  path: string,
  headers: Record<string, string> = {},
): Promise<{ status: number; init?: Record<string, unknown>; close: () => void }> {
  return new Promise((resolve, reject) => {
    const req = httpReq(
      { hostname: '127.0.0.1', port, path, headers: { accept: 'text/event-stream', ...headers } },
      (res) => {
        if (res.statusCode !== 200) {
          void body(res).then(() =>
            resolve({ status: res.statusCode ?? 0, close: () => res.destroy() }),
          );
          return;
        }
        let buffer = '';
        res.on('data', (chunk: Buffer) => {
          buffer += chunk.toString();
          const line = buffer.split('\n\n')[0]?.split('\n').find((l) => l.startsWith('data: '));
          if (line) {
            resolve({
              status: 200,
              init: JSON.parse(line.slice(6)) as Record<string, unknown>,
              close: () => res.destroy(),
            });
          }
        });
      },
    );
    req.on('error', reject);
    req.end();
  });
}

/** Wait for a condition, polling — used for fire-and-forget lifecycle hooks. */
async function until(
  predicate: () => boolean | Promise<boolean>,
  timeoutMs = 2000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

// ── Fixture ──────────────────────────────────────────────────────────

let root: string;
let backend: Server;
let backendPort: number;
let proxy: StartServerResult;
let proxyPort: number;

/** Records written by the fixture handler, read back through the control endpoint. */
const eventsPath = () => join(root, 'events.json');

beforeAll(async () => {
  root = await mkdtemp(join(tmpdir(), 'dp-integration-'));
  const handlersDir = join(root, 'handlers');
  const authDir = join(root, 'auth');
  const pubsubDir = join(root, 'pubsub');
  await mkdir(handlersDir);
  await mkdir(authDir);
  await mkdir(pubsubDir);

  // An auth plugin that accepts `Bearer good-<id>` and nothing else.
  await writeFile(
    join(authDir, 'token.js'),
    `export default {
       name: 'token',
       authenticate(req) {
         const auth = req.headers['authorization'];
         if (typeof auth !== 'string') return null;
         const match = auth.match(/^Bearer good-(.+)$/);
         return match ? { id: match[1], claims: { tier: 'pro' } } : null;
       },
     };`,
  );

  // A transport that records every call to a file the test can read.
  await writeFile(
    join(pubsubDir, 'recorder.js'),
    `import { appendFileSync } from 'node:fs';
     const LOG = ${JSON.stringify(join(root, 'pubsub.log'))};
     const record = (entry) => appendFileSync(LOG, JSON.stringify(entry) + '\\n');
     export default {
       name: 'recorder',
       canActivate: () => true,
       start(ctx) { record({ call: 'start', publishPath: ctx.publishPath }); },
       publish(topic, message) { record({ call: 'publish', topic, message }); },
       decode(bodyBuf, headers, urlTopic) {
         if (headers['x-envelope'] !== 'wrapped') return undefined;
         const inner = JSON.parse(JSON.parse(bodyBuf.toString()).payload);
         record({ call: 'decode', urlTopic });
         return { topic: inner.topic ?? urlTopic, message: inner };
       },
     };`,
  );

  // Two routes: one authenticated, one that opts out of the server default.
  await writeFile(
    join(handlersDir, 'secure.js'),
    `import { appendFileSync } from 'node:fs';
     const LOG = ${JSON.stringify(join(root, 'conn.log'))};
     export default {
       shouldHandle: '/secure',
       messaging: true,
       pubsub: 'recorder',
       auth: 'token',
       backend: 'default',
       onConnected(info) {
         appendFileSync(LOG, JSON.stringify({
           hook: 'connected', id: info.principal?.id,
           via: info.principal?.via, tier: info.principal?.claims?.tier,
         }) + '\\n');
         if (info.principal) info.subscribe('user.' + info.principal.id);
       },
       onDisconnected(info) {
         appendFileSync(LOG, JSON.stringify({
           hook: 'disconnected', id: info.principal?.id,
         }) + '\\n');
       },
     };`,
  );

  await writeFile(
    join(handlersDir, 'open.js'),
    `export default { shouldHandle: '/open', auth: false, backend: 'default', messaging: true, pubsub: 'recorder' };`,
  );

  backend = createServer((_req, res) => {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: 'backend' }));
  });
  await new Promise<void>((resolve) => backend.listen(0, '127.0.0.1', resolve));
  backendPort = (backend.address() as { port: number }).port;

  proxy = await startServer({
    port: 0,
    logPrefix: 'plugin-integration',
    handlersDir,
    authPluginsDir: authDir,
    pubsubPluginsDir: pubsubDir,
    builtinPlugins: false,
    auth: 'token',
    // A catch-all proxy: unmatched traffic is forwarded to the `default`
    // backend, which is what this suite uses as its transport. Since 3.0.0
    // the built-in fallback answers 404 instead, so say so explicitly.
    fallback: false,
    backends: { default: `http://127.0.0.1:${backendPort}` },
  });
  proxyPort = (proxy.server.address() as { port: number }).port;
});

afterAll(async () => {
  await new Promise<void>((resolve) => proxy.server.close(() => resolve()));
  await new Promise<void>((resolve) => backend.close(() => resolve()));
  if (root) await rm(root, { recursive: true, force: true });
});

/** Read the newline-delimited JSON log a fixture plugin/handler wrote. */
async function readLog(name: string): Promise<Record<string, unknown>[]> {
  const { readFile } = await import('node:fs/promises');
  try {
    const text = await readFile(join(root, name), 'utf-8');
    return text.trim().split('\n').filter(Boolean).map((line) => JSON.parse(line));
  } catch {
    return [];
  }
}

// ── Tests ────────────────────────────────────────────────────────────

describe('plugins are discovered from the configured directories', () => {
  it('loads only the consumer directories when built-ins are disabled', () => {
    expect(proxy.pubsub.discovered.map((entry) => entry.name)).toEqual(['recorder']);
    expect(proxy.auth.discovered.map((entry) => entry.name)).toEqual(['token']);
  });

  it('activates the transport and puts the auth plugin in use', () => {
    expect(proxy.pubsub.active.map((entry) => entry.name)).toEqual(['recorder']);
    expect(proxy.auth.inUse.map((entry) => entry.name)).toEqual(['token']);
    expect(proxy.auth.defaultPlugin).toBe('token');
  });

  it('starts the transport once the server is listening', async () => {
    await until(async () => (await readLog('pubsub.log')).length > 0);
    const entries = await readLog('pubsub.log');
    expect(entries[0]).toEqual({ call: 'start', publishPath: '/_proxy/publish' });
  });
});

describe('auth plugins gate proxied requests', () => {
  it('rejects a request with no credential', async () => {
    const res = await get(proxyPort, '/secure');
    expect(res.statusCode).toBe(401);
  });

  it('rejects a request with a bad credential', async () => {
    const res = await get(proxyPort, '/secure', { authorization: 'Bearer nope' });
    expect(res.statusCode).toBe(401);
  });

  it('forwards a request with a valid credential', async () => {
    const res = await get(proxyPort, '/secure', { authorization: 'Bearer good-u1' });
    expect(res.statusCode).toBe(200);
    expect(JSON.parse(res.body)).toEqual({ ok: 'backend' });
  });

  it('lets a route opt out of the server-wide default with auth: false', async () => {
    const res = await get(proxyPort, '/open');
    expect(res.statusCode).toBe(200);
  });
});

describe('auth plugins gate persistent connections', () => {
  it('rejects an unauthenticated SSE connection', async () => {
    const sse = await openSSE(proxyPort, '/secure');
    expect(sse.status).toBe(403);
    sse.close();
  });

  it('carries the principal into onConnected and onDisconnected', async () => {
    const sse = await openSSE(proxyPort, '/secure', { authorization: 'Bearer good-u42' });
    expect(sse.status).toBe(200);
    expect(sse.init).toHaveProperty('connectionId');

    await until(async () => (await readLog('conn.log')).length >= 1);
    sse.close();
    await until(async () => (await readLog('conn.log')).length >= 2);

    const entries = await readLog('conn.log');
    expect(entries).toEqual([
      { hook: 'connected', id: 'u42', via: 'token', tier: 'pro' },
      { hook: 'disconnected', id: 'u42' },
    ]);
  });
});

describe('the pub-sub transport carries messages', () => {
  it('decodes an enveloped publish and fans it out to the subscriber', async () => {
    const sse = await openSSE(proxyPort, '/secure', { authorization: 'Bearer good-u7' });
    expect(sse.status).toBe(200);
    await until(async () =>
      (await readLog('conn.log')).some((e) => e.id === 'u7' && e.hook === 'connected'),
    );

    const res = await post(
      proxyPort,
      '/_proxy/publish/ignored',
      JSON.stringify({ payload: JSON.stringify({ topic: 'user.u7', event: 'saved' }) }),
      { 'x-envelope': 'wrapped' },
    );

    expect(res.statusCode).toBe(202);
    // The plugin's decode() overrode the URL topic, so the subscriber matched.
    expect(JSON.parse(res.body)).toEqual({ ok: true, recipients: 1 });

    const entries = await readLog('pubsub.log');
    expect(entries).toContainEqual({ call: 'decode', urlTopic: 'ignored' });
    sse.close();
  });

  it('falls back to plain JSON when the plugin declines the body', async () => {
    // decode() returns undefined for an unenveloped POST, so the core parses it.
    const res = await post(
      proxyPort,
      '/_proxy/publish/nobody.listening',
      JSON.stringify({ event: 'direct' }),
    );
    expect(res.statusCode).toBe(202);
    expect(JSON.parse(res.body)).toEqual({ ok: true, recipients: 0 });
  });

  it('rejects a body that is neither enveloped nor valid JSON', async () => {
    const res = await post(proxyPort, '/_proxy/publish/t', 'not json');
    expect(res.statusCode).toBe(400);
  });

  it('forwards a client publish to the transport for cross-instance delivery', async () => {
    const sse = await openSSE(proxyPort, '/secure', { authorization: 'Bearer good-u9' });
    const messageUrl = sse.init?.messageUrl as string;
    const path = new URL(messageUrl).pathname;

    const res = await post(
      proxyPort,
      path,
      JSON.stringify({ topic: 'room.1', data: { text: 'hi' } }),
      { authorization: 'Bearer good-u9' },
    );
    expect(res.statusCode).toBe(200);

    await until(async () =>
      (await readLog('pubsub.log')).some((e) => e.call === 'publish'),
    );
    const published = (await readLog('pubsub.log')).find((e) => e.call === 'publish');
    expect(published).toMatchObject({ topic: 'room.1' });
    sse.close();
  });
});
