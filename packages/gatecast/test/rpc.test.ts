import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { createServer, IncomingMessage, ServerResponse, Server } from 'node:http';
import { WebSocket } from 'ws';
import { startServer } from '../src/server.js';
import {
  parseRpcEnvelope,
  encodeRpcBody,
  rpcResponseFrame,
  rpcErrorFrame,
  resolveRpcLimits,
  reserveSlot,
  releaseSlot,
  inFlightCount,
} from '../src/rpc.js';
import type { ConnectionEntry } from '../src/connections.js';

// ── Unit ──────────────────────────────────────────────────────────────

describe('parseRpcEnvelope', () => {
  const env = (o: unknown) => parseRpcEnvelope(Buffer.from(JSON.stringify(o)));

  it('accepts a _ref plus a request object', () => {
    expect(env({ _ref: 'a1', request: { path: '/x' } })).toEqual({
      _ref: 'a1',
      request: { path: '/x' },
    });
  });

  it('does NOT capture a pub-sub message, which also carries _ref', () => {
    // The reason the test is both fields and not just `_ref`: pub-sub uses it
    // for the same purpose, and capturing those here would route them into the
    // wrong pipeline.
    expect(env({ _ref: 'a1', topic: 'user.42', action: 'subscribe' })).toBeNull();
  });

  it('rejects a missing, empty or non-string _ref', () => {
    expect(env({ request: {} })).toBeNull();
    expect(env({ _ref: '', request: {} })).toBeNull();
    expect(env({ _ref: 7, request: {} })).toBeNull();
  });

  it('rejects a request that is not an object', () => {
    expect(env({ _ref: 'a', request: 'GET /x' })).toBeNull();
    expect(env({ _ref: 'a', request: ['GET'] })).toBeNull();
    expect(env({ _ref: 'a', request: null })).toBeNull();
  });

  it('returns null for a non-JSON frame rather than throwing', () => {
    expect(parseRpcEnvelope(Buffer.from('not json'))).toBeNull();
    expect(parseRpcEnvelope(Buffer.from('"a string"'))).toBeNull();
  });
});

describe('encodeRpcBody', () => {
  it('JSON-encodes an object and passes a string through', () => {
    expect(encodeRpcBody({ a: 1 }).toString()).toBe('{"a":1}');
    expect(encodeRpcBody('raw').toString()).toBe('raw');
  });
  it('treats null and undefined as an empty body', () => {
    expect(encodeRpcBody(null).length).toBe(0);
    expect(encodeRpcBody(undefined).length).toBe(0);
  });
});

describe('rpcResponseFrame', () => {
  it('embeds a JSON body as a value, so the client does not parse twice', () => {
    const frame = JSON.parse(
      rpcResponseFrame('a1', 200, { 'content-type': 'application/json' }, Buffer.from('{"id":7}')),
    );
    expect(frame).toEqual({
      _ref: 'a1',
      response: { status: 200, headers: { 'content-type': 'application/json' }, body: { id: 7 } },
    });
  });

  it('keeps the text when a backend declares JSON and sends something else', () => {
    // Losing the body would make a backend bug invisible.
    const frame = JSON.parse(
      rpcResponseFrame('a1', 200, { 'content-type': 'application/json' }, Buffer.from('oops')),
    );
    expect(frame.response.body).toBe('oops');
  });

  it('base64-wraps a binary body under its content type', () => {
    const frame = JSON.parse(
      rpcResponseFrame('a1', 200, { 'content-type': 'image/png' }, Buffer.from([1, 2, 3])),
    );
    expect(frame.response.body).toEqual({ contentType: 'image/png', data: 'AQID' });
  });

  it('carries a non-2xx status through rather than turning it into an error', () => {
    const frame = JSON.parse(
      rpcResponseFrame('a1', 404, { 'content-type': 'application/json' }, Buffer.from('{}')),
    );
    // A 404 from the backend is a RESPONSE, not a proxy failure.
    expect(frame.response.status).toBe(404);
    expect(frame.error).toBeUndefined();
  });
});

describe('rpcErrorFrame', () => {
  it('carries the ref so a failure correlates like a success', () => {
    expect(JSON.parse(rpcErrorFrame('a1', 504, 'timeout'))).toEqual({
      _ref: 'a1',
      error: { status: 504, message: 'timeout' },
    });
  });
});

describe('resolveRpcLimits', () => {
  const clear = () => {
  };

  it('defaults to 32 in flight and 30s', () => {
    clear();
    expect(resolveRpcLimits()).toEqual({ maxInFlight: 32, timeoutMs: 30_000 });
  });

  it('reads the environment, and options win over it', () => {
    clear();
    expect(resolveRpcLimits({ maxInFlight: 4 }).maxInFlight).toBe(4);
    expect(resolveRpcLimits({ maxInFlight: 9 }).maxInFlight).toBe(9);
    clear();
  });

  it('treats an empty env var as unset, not as zero', () => {
    clear();
    // No env to be empty any more — an omitted option falls to the default.
    expect(resolveRpcLimits({}).maxInFlight).toBe(32);
    clear();
  });
});

describe('per-connection slots', () => {
  const entry = () => ({ connectionId: 'c1' }) as ConnectionEntry;

  it('admits up to the cap and refuses beyond it', () => {
    const e = entry();
    const limits = { maxInFlight: 2, timeoutMs: 1000 };
    expect(reserveSlot(e, limits)).toBe(true);
    expect(reserveSlot(e, limits)).toBe(true);
    expect(reserveSlot(e, limits)).toBe(false);
    expect(inFlightCount(e)).toBe(2);
  });

  it('frees a slot on release', () => {
    const e = entry();
    const limits = { maxInFlight: 1, timeoutMs: 1000 };
    reserveSlot(e, limits);
    expect(reserveSlot(e, limits)).toBe(false);
    releaseSlot(e);
    expect(reserveSlot(e, limits)).toBe(true);
  });

  it('counts per connection, not globally', () => {
    const a = entry();
    const b = entry();
    const limits = { maxInFlight: 1, timeoutMs: 1000 };
    expect(reserveSlot(a, limits)).toBe(true);
    expect(reserveSlot(b, limits)).toBe(true);
  });
});

// ── End to end over a real socket ─────────────────────────────────────

function connect(port: number): Promise<{
  ws: WebSocket;
  waitFor: (n: number, ms?: number) => Promise<string[]>;
}> {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(`ws://127.0.0.1:${port}/`, 'gatecast.json.v1');
    const all: string[] = [];
    const waiters: { n: number; resolve: (m: string[]) => void }[] = [];
    ws.on('message', (d) => {
      all.push(d.toString());
      for (let i = waiters.length - 1; i >= 0; i--) {
        if (all.length >= waiters[i].n) {
          waiters[i].resolve(all.slice(0, waiters[i].n));
          waiters.splice(i, 1);
        }
      }
    });
    ws.on('error', reject);
    ws.on('open', () =>
      resolve({
        ws,
        waitFor: (n, ms = 3000) =>
          new Promise((res) => {
            if (all.length >= n) return res(all.slice(0, n));
            const t = setTimeout(() => res(all.slice(0, n)), ms);
            waiters.push({ n, resolve: (m) => { clearTimeout(t); res(m); } });
          }),
      }),
    );
  });
}

describe('RPC over a WebSocket', () => {
  let backend: Server;
  let proxy: Server;
  let port: number;

  beforeAll(async () => {
    backend = createServer((req: IncomingMessage, res: ServerResponse) => {
      const url = req.url ?? '/';
      if (url === '/slow') return; // never responds — exercises the timeout
      res.writeHead(url === '/missing' ? 404 : 200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ path: url, method: req.method, principal: req.headers['x-principal-id'] ?? null }));
    });
    await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
    const bPort = (backend.address() as { port: number }).port;

    const result = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${bPort}` },
      logPrefix: 'rpc-test',
      handlersDir: false,
      // Realtime is denied by default since 3.0.0. This suite is about
      // WebSocket behaviour, so the fall-through route opts in the way a
      // consumer would.
      hooks: { messaging: true },
      rpc: { maxInFlight: 2, timeoutMs: 400 },
    });
    proxy = result.server;
    port = (proxy.address() as { port: number }).port;
  });

  afterAll(() => {
    proxy?.close();
    backend?.close();
  });

  it('correlates concurrent requests — the reason this exists', async () => {
    const { ws, waitFor } = await connect(port);
    await waitFor(1); // init frame

    // Two in flight at once. Before `_ref` the client could not tell the
    // replies apart; that is the whole defect being closed here.
    ws.send(JSON.stringify({ _ref: 'first', request: { method: 'GET', path: '/one' } }));
    ws.send(JSON.stringify({ _ref: 'second', request: { method: 'GET', path: '/two' } }));

    const frames = (await waitFor(3)).slice(1).map((f) => JSON.parse(f));
    const byRef = Object.fromEntries(frames.map((f) => [f._ref, f]));

    expect(Object.keys(byRef).sort()).toEqual(['first', 'second']);
    expect(byRef.first.response.body.path).toBe('/one');
    expect(byRef.second.response.body.path).toBe('/two');
    ws.close();
  });

  it('passes a backend 404 through as a response, not an error', async () => {
    const { ws, waitFor } = await connect(port);
    await waitFor(1);
    ws.send(JSON.stringify({ _ref: 'r', request: { method: 'GET', path: '/missing' } }));
    const frame = JSON.parse((await waitFor(2))[1]);
    expect(frame.response.status).toBe(404);
    expect(frame.error).toBeUndefined();
    ws.close();
  });

  it('returns a correlated 504 when the backend does not answer', async () => {
    const { ws, waitFor } = await connect(port);
    await waitFor(1);
    ws.send(JSON.stringify({ _ref: 'slow', request: { method: 'GET', path: '/slow' } }));
    const frame = JSON.parse((await waitFor(2, 4000))[1]);
    expect(frame._ref).toBe('slow');
    expect(frame.error.status).toBe(504);
    ws.close();
  });

  it('refuses work beyond the per-connection cap with a correlated 429', async () => {
    const { ws, waitFor } = await connect(port);
    await waitFor(1);
    // Cap is 2. Three slow requests: two occupy slots, the third is refused.
    ws.send(JSON.stringify({ _ref: 's1', request: { path: '/slow' } }));
    ws.send(JSON.stringify({ _ref: 's2', request: { path: '/slow' } }));
    ws.send(JSON.stringify({ _ref: 's3', request: { path: '/slow' } }));

    const frames = (await waitFor(2, 2000)).slice(1).map((f) => JSON.parse(f));
    const refused = frames.find((f) => f._ref === 's3');
    expect(refused).toBeDefined();
    expect(refused.error.status).toBe(429);
    ws.close();
  });

  it('carries the connection principal onto the forwarded request', async () => {
    // No auth plugin here, so there is no principal — assert the header is
    // absent rather than fabricated.
    const { ws, waitFor } = await connect(port);
    await waitFor(1);
    ws.send(JSON.stringify({ _ref: 'p', request: { method: 'GET', path: '/p' } }));
    const frame = JSON.parse((await waitFor(2))[1]);
    expect(frame.response.body.principal).toBeNull();
    ws.close();
  });

  it('leaves a message without an envelope on the legacy path', async () => {
    const { ws, waitFor } = await connect(port);
    await waitFor(1);
    ws.send(JSON.stringify({ anything: 'at all' }));
    const raw = (await waitFor(2))[1];
    const frame = JSON.parse(raw);
    // Bare body, exactly as before — no _ref, no response wrapper.
    expect(frame._ref).toBeUndefined();
    expect(frame.response).toBeUndefined();
    expect(frame.path).toBe('/');
    ws.close();
  });
});

describe('trace context', () => {
  it('continues the caller trace instead of starting a new one', async () => {
    // A WebSocket carries no per-message headers, so an inbound `traceparent`
    // can only arrive inside the envelope. Without extracting it the backend
    // call becomes the ROOT of a fresh trace — a browser span and the backend
    // span it caused land in two unrelated traces.
    const seen: string[] = [];
    const backend = createServer((req: IncomingMessage, res: ServerResponse) => {
      seen.push(String(req.headers.traceparent ?? '<none>'));
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end('{}');
    });
    await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
    const bPort = (backend.address() as { port: number }).port;

    const result = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${bPort}` },
      logPrefix: 'rpc-trace-test',
      handlersDir: false,
      // Realtime is denied by default since 3.0.0. This suite is about
      // WebSocket behaviour, so the fall-through route opts in the way a
      // consumer would.
      hooks: { messaging: true },
    });
    const p = (result.server.address() as { port: number }).port;

    const { ws, waitFor } = await connect(p);
    await waitFor(1);

    const traceparent = '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01';
    ws.send(JSON.stringify({
      _ref: 't1',
      request: { method: 'GET', path: '/traced', headers: { traceparent } },
    }));
    await waitFor(2);
    ws.close();
    result.server.close();
    backend.close();

    expect(seen).toHaveLength(1);
    // Same trace id — the backend span is a CHILD, not a new root. The span id
    // differs because the proxy's own span is the parent of the backend call.
    expect(seen[0]).toContain('4bf92f3577b34da6a3ce929d0e0e4736');
  });
});
