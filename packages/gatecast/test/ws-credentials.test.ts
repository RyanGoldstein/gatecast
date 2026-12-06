import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { WebSocket } from 'ws';
import { startServer, type StartServerResult } from '../src/server.js';
import type { AuthPlugin } from '../src/auth/types.js';
import { extractToken } from '../src/auth/token-sources.js';

/**
 * A browser cannot set an Authorization header on `new WebSocket(..., 'gatecast.json.v1')`, so these
 * cover the transports that remain. The subprotocol case is the important one:
 * it is the only way to authenticate a browser WebSocket without putting the
 * token in the URL.
 */

/** Accepts `good-<id>` however it arrives. */
const tokenAuth: AuthPlugin = {
  name: 'token',
  authenticate(req) {
    // No explicit allowlist — this exercises the server-wide `tokenSources`.
    const extracted = extractToken(req);
    if (!extracted) return null;
    const match = extracted.token.match(/^good-(.+)$/);
    return match ? { id: match[1], claims: { via: extracted.source } } : null;
  },
};

let proxy: StartServerResult;
let port: number;

beforeAll(async () => {
  proxy = await startServer({
    port: 0,
    logPrefix: 'ws-creds',
    handlersDir: false,
    // Realtime is denied by default since 3.0.0. This suite is about
    // WebSocket behaviour, so the fall-through route opts in the way a
    // consumer would.
    hooks: { messaging: true },
    builtinPlugins: false,
    authPlugins: [tokenAuth],
    auth: 'token',
    // `query` is off by default; this deployment opts in so both paths are covered.
    tokenSources: ['bearer', 'cookie', 'subprotocol', 'header', 'query'],
    backends: { default: 'http://127.0.0.1:9' },
  });
  port = (proxy.server.address() as { port: number }).port;
});

afterAll(async () => {
  await new Promise<void>((resolve) => proxy.server.close(() => resolve()));
});

interface Attempt {
  opened: boolean;
  protocol: string;
  init?: Record<string, unknown>;
  error?: string;
}

/** Open a WebSocket and report how the handshake went. */
function connect(path: string, protocols?: string | string[]): Promise<Attempt> {
  return new Promise((resolve) => {
    const ws = protocols
      // The credential beside the protocol, as the client offers them.
      ? new WebSocket(`ws://127.0.0.1:${port}${path}`, ['gatecast.json.v1', ...(Array.isArray(protocols) ? protocols : [protocols])])
      : new WebSocket(`ws://127.0.0.1:${port}${path}`, 'gatecast.json.v1');

    const done = (result: Attempt) => {
      try { ws.close(); } catch { /* already closed */ }
      resolve(result);
    };

    ws.on('message', (raw: Buffer) => {
      done({ opened: true, protocol: ws.protocol, init: JSON.parse(raw.toString()) });
    });
    ws.on('error', (err: Error) => done({ opened: false, protocol: '', error: err.message }));
    ws.on('close', () => resolve({ opened: false, protocol: '' }));
    setTimeout(() => done({ opened: false, protocol: '', error: 'timeout' }), 2000);
  });
}

describe('WebSocket credentials', () => {
  it('rejects an upgrade with no credential', async () => {
    const attempt = await connect('/');
    expect(attempt.opened).toBe(false);
    expect(attempt.error).toMatch(/403/);
  });

  it('accepts a token carried as a subprotocol', async () => {
    const attempt = await connect('/', ['bearer.good-alice']);
    expect(attempt.opened).toBe(true);
    expect(attempt.init).toHaveProperty('connectionId');
  });

  it('echoes the typed protocol, not the credential beside it (which admission has already read)', async () => {
    const attempt = await connect('/', ['bearer.good-alice']);
    expect(attempt.protocol).toBe('gatecast.json.v1');
  });

  it('reads the credential out of a longer list', async () => {
    const attempt = await connect('/', ['graphql-ws', 'bearer.good-alice']);
    expect(attempt.opened).toBe(true);
    expect(attempt.protocol).toBe('gatecast.json.v1');
  });

  it('rejects an upgrade whose subprotocol token is invalid', async () => {
    const attempt = await connect('/', ['bearer.bad-token']);
    expect(attempt.opened).toBe(false);
  });

  it('accepts a token in the query string when that transport is permitted', async () => {
    const attempt = await connect('/?access_token=good-bob');
    expect(attempt.opened).toBe(true);
  });

  it('preserves an existing query string alongside the token', async () => {
    const attempt = await connect('/?foo=1&access_token=good-bob');
    expect(attempt.opened).toBe(true);
  });
});
