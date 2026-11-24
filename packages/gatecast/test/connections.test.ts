import { describe, it, expect, vi, afterEach } from 'vitest';
import { lazyBody } from '../src/hooks.js';
import {
  createConnection,
  getConnection,
  removeConnection,
  getAllConnections,
  generateSignature,
  verifySignature,
  buildCallbackUrl,
  formatResponseForPush,
  parseProxyPath,
  parsePublishPath,
  scheduleDisconnect,
  cancelDisconnect,
} from '../src/connections.js';
import { defaultHooks } from '../src/hooks.js';
import type { ResolvedRoute } from '../src/proxy.js';
import type { Context } from '../src/hooks.js';

const mockRoute: ResolvedRoute = {
  ...defaultHooks,
  backend: 'default',
};

const mockReqCtx: Context = {
  method: 'GET',
  path: '/test',
  headers: {},
  backend: 'default',
  ...lazyBody(async () => Buffer.alloc(0)),
};

describe('generateSignature / verifySignature', () => {
  it('generates a hex string', () => {
    const sig = generateSignature('test-id');
    expect(sig).toMatch(/^[a-f0-9]{64}$/);
  });

  it('generates consistent signatures for the same input', () => {
    const sig1 = generateSignature('same-id');
    const sig2 = generateSignature('same-id');
    expect(sig1).toBe(sig2);
  });

  it('generates different signatures for different inputs', () => {
    const sig1 = generateSignature('id-a');
    const sig2 = generateSignature('id-b');
    expect(sig1).not.toBe(sig2);
  });

  it('verifies a valid signature', () => {
    const id = 'verify-test';
    const sig = generateSignature(id);
    expect(verifySignature(id, sig)).toBe(true);
  });

  it('rejects an invalid signature', () => {
    expect(verifySignature('id', 'bad-sig')).toBe(false);
  });

  it('rejects a signature with wrong length', () => {
    expect(verifySignature('id', 'short')).toBe(false);
  });
});

describe('buildCallbackUrl', () => {
  it('constructs URL from host and x-forwarded-proto', () => {
    const url = buildCallbackUrl(
      { host: 'example.com', 'x-forwarded-proto': 'https' },
      'conn-123',
    );
    const sig = generateSignature('conn-123');
    expect(url).toBe(`https://example.com/_proxy/callback/conn-123/${sig}`);
  });

  it('defaults to http when x-forwarded-proto is absent', () => {
    const url = buildCallbackUrl({ host: 'example.com' }, 'conn-456');
    expect(url).toMatch(/^http:\/\/example\.com\/_proxy\/callback\/conn-456\//);
  });

  it('defaults host to localhost when missing', () => {
    const url = buildCallbackUrl({}, 'conn-789');
    expect(url).toMatch(/^http:\/\/localhost\/_proxy\/callback\/conn-789\//);
  });
});

describe('formatResponseForPush', () => {
  it('passes through JSON responses as-is', () => {
    const body = Buffer.from('{"key":"value"}');
    const result = formatResponseForPush('application/json', body);
    expect(result).toBe('{"key":"value"}');
  });

  it('passes through JSON with charset', () => {
    const body = Buffer.from('{"ok":true}');
    const result = formatResponseForPush('application/json; charset=utf-8', body);
    expect(result).toBe('{"ok":true}');
  });

  it('base64-encodes non-JSON responses', () => {
    const body = Buffer.from('Hello, World!');
    const result = formatResponseForPush('text/plain', body);
    const parsed = JSON.parse(result);
    expect(parsed.contentType).toBe('text/plain');
    expect(parsed.data).toBe(body.toString('base64'));
  });

  it('base64-encodes binary responses', () => {
    const body = Buffer.from([0x89, 0x50, 0x4e, 0x47]);
    const result = formatResponseForPush('image/png', body);
    const parsed = JSON.parse(result);
    expect(parsed.contentType).toBe('image/png');
    expect(parsed.data).toBe(body.toString('base64'));
  });

  it('defaults content type to application/octet-stream', () => {
    const body = Buffer.from('data');
    const result = formatResponseForPush(undefined, body);
    const parsed = JSON.parse(result);
    expect(parsed.contentType).toBe('application/octet-stream');
  });
});

describe('connection CRUD', () => {
  const ids: string[] = [];

  afterEach(() => {
    for (const id of ids) {
      removeConnection(id);
    }
    ids.length = 0;
  });

  it('creates and retrieves a connection', () => {
    const pushed: string[] = [];
    const entry = createConnection(mockRoute, mockReqCtx, (d) => pushed.push(d), 'sse');
    ids.push(entry.connectionId);

    expect(entry.connectionId).toMatch(
      /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/,
    );
    expect(entry.type).toBe('sse');
    expect(entry.callbackUrl).toBe('');
    expect(getConnection(entry.connectionId)).toBe(entry);
  });

  it('removes a connection', () => {
    const entry = createConnection(mockRoute, mockReqCtx, () => {}, 'ws');
    ids.push(entry.connectionId);

    removeConnection(entry.connectionId);
    expect(getConnection(entry.connectionId)).toBeUndefined();
  });

  it('returns undefined for unknown connection', () => {
    expect(getConnection('nonexistent')).toBeUndefined();
  });
});

describe('parseProxyPath', () => {
  it('parses callback path', () => {
    const result = parseProxyPath('/_proxy/callback/abc-123/sig456');
    expect(result).toEqual({ type: 'callback', connectionId: 'abc-123', signature: 'sig456' });
  });

  it('parses message path', () => {
    const result = parseProxyPath('/_proxy/message/abc-123');
    expect(result).toEqual({ type: 'message', connectionId: 'abc-123' });
  });

  it('parses message path with query string', () => {
    const result = parseProxyPath('/_proxy/message/abc-123?foo=bar');
    expect(result).toEqual({ type: 'message', connectionId: 'abc-123' });
  });

  it('returns null for non-proxy paths', () => {
    expect(parseProxyPath('/api/test')).toBeNull();
    expect(parseProxyPath('/')).toBeNull();
    expect(parseProxyPath('/_proxy/')).toBeNull();
  });
});

describe('scheduleDisconnect / cancelDisconnect', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('fires onDisconnected immediately when disconnectDelay is 0', async () => {
    const onDisconnected = vi.fn();
    const route: ResolvedRoute = { ...defaultHooks, onDisconnected, disconnectDelay: 0 };
    const entry = createConnection(route, mockReqCtx, () => {}, 'sse');
    entry.callbackUrl = 'http://localhost/_proxy/callback/test/sig';
    removeConnection(entry.connectionId);

    scheduleDisconnect(entry);

    // Fire-and-forget resolves on next microtask
    await new Promise((r) => setTimeout(r, 10));
    expect(onDisconnected).toHaveBeenCalledOnce();
    expect(onDisconnected).toHaveBeenCalledWith(
      expect.objectContaining({ connectionId: entry.connectionId, callbackUrl: entry.callbackUrl }),
      mockReqCtx,
    );
  });

  it('fires onDisconnected immediately when disconnectDelay is unset', async () => {
    const onDisconnected = vi.fn();
    const route: ResolvedRoute = { ...defaultHooks, onDisconnected };
    const entry = createConnection(route, mockReqCtx, () => {}, 'sse');
    entry.callbackUrl = 'http://localhost/_proxy/callback/test/sig';
    removeConnection(entry.connectionId);

    scheduleDisconnect(entry);

    await new Promise((r) => setTimeout(r, 10));
    expect(onDisconnected).toHaveBeenCalledOnce();
  });

  it('fires onDisconnected after the specified delay', async () => {
    const onDisconnected = vi.fn();
    const route: ResolvedRoute = { ...defaultHooks, onDisconnected, disconnectDelay: 100 };
    const entry = createConnection(route, mockReqCtx, () => {}, 'ws');
    entry.callbackUrl = 'http://localhost/_proxy/callback/test/sig';
    removeConnection(entry.connectionId);

    scheduleDisconnect(entry);

    // Should NOT have fired yet
    await new Promise((r) => setTimeout(r, 30));
    expect(onDisconnected).not.toHaveBeenCalled();

    // Wait for the delay to expire
    await new Promise((r) => setTimeout(r, 100));
    expect(onDisconnected).toHaveBeenCalledOnce();
  });

  it('does nothing when onDisconnected is not set', async () => {
    const route: ResolvedRoute = { ...defaultHooks, disconnectDelay: 0 };
    const entry = createConnection(route, mockReqCtx, () => {}, 'sse');
    removeConnection(entry.connectionId);

    // Should not throw
    scheduleDisconnect(entry);
    await new Promise((r) => setTimeout(r, 10));
  });

  it('cancelDisconnect prevents the hook from firing', async () => {
    const onDisconnected = vi.fn();
    const route: ResolvedRoute = { ...defaultHooks, onDisconnected, disconnectDelay: 100 };
    const entry = createConnection(route, mockReqCtx, () => {}, 'ws');
    entry.callbackUrl = 'http://localhost/_proxy/callback/test/sig';
    removeConnection(entry.connectionId);

    scheduleDisconnect(entry);

    const cancelled = cancelDisconnect(entry.connectionId);
    expect(cancelled).toBe(true);

    // Wait past the original delay
    await new Promise((r) => setTimeout(r, 150));
    expect(onDisconnected).not.toHaveBeenCalled();
  });

  it('cancelDisconnect returns false when no timer is pending', () => {
    expect(cancelDisconnect('nonexistent-id')).toBe(false);
  });
});

describe('getAllConnections', () => {
  const ids: string[] = [];

  afterEach(() => {
    for (const id of ids) {
      removeConnection(id);
    }
    ids.length = 0;
  });

  it('returns all active connections', () => {
    const entry1 = createConnection(mockRoute, mockReqCtx, () => {}, 'sse');
    const entry2 = createConnection(mockRoute, mockReqCtx, () => {}, 'ws');
    ids.push(entry1.connectionId, entry2.connectionId);

    const all = getAllConnections();
    const allIds = all.map((e) => e.connectionId);
    expect(allIds).toContain(entry1.connectionId);
    expect(allIds).toContain(entry2.connectionId);
  });

  it('does not include removed connections', () => {
    const entry = createConnection(mockRoute, mockReqCtx, () => {}, 'sse');
    removeConnection(entry.connectionId);

    const all = getAllConnections();
    const allIds = all.map((e) => e.connectionId);
    expect(allIds).not.toContain(entry.connectionId);
  });
});

describe('parsePublishPath — encoded topics', () => {
  it('decodes a percent-encoded topic so it matches real subscriptions', () => {
    // The regression: a caller building the URL with encodeURIComponent got a
    // 202 and `recipients: 0` — accepted, delivered to nobody, silent.
    expect(parsePublishPath('/_proxy/publish/load%2Ftopic%2F0')).toBe('load/topic/0');
  });

  it('leaves the documented path-segment form untouched', () => {
    // `/` is a topic separator, so this is the normal spelling and decoding it
    // must be a no-op rather than a second interpretation.
    expect(parsePublishPath('/_proxy/publish/load/topic/0')).toBe('load/topic/0');
  });

  it('agrees between the two spellings of the same topic', () => {
    expect(parsePublishPath('/_proxy/publish/a/b/c'))
      .toBe(parsePublishPath('/_proxy/publish/a%2Fb%2Fc'));
  });

  it('decodes other escaped characters', () => {
    expect(parsePublishPath('/_proxy/publish/user%40example.com')).toBe('user@example.com');
    expect(parsePublishPath('/_proxy/publish/with%20space')).toBe('with space');
  });

  it('does not throw on a malformed escape', () => {
    // `%zz` cannot be what the caller meant either way; a 500 would be worse
    // than a topic that simply does not match.
    expect(parsePublishPath('/_proxy/publish/bad%zz')).toBe('bad%zz');
  });
});

describe('parsePublishPath', () => {
  it('parses a topic from the subscribe path', () => {
    expect(parsePublishPath('/_proxy/publish/script.12345')).toBe('script.12345');
  });

  it('parses a dotted topic', () => {
    expect(parsePublishPath('/_proxy/publish/read.script.99')).toBe('read.script.99');
  });

  it('strips query string', () => {
    expect(parsePublishPath('/_proxy/publish/topic?foo=bar')).toBe('topic');
  });

  it('returns null for non-subscribe paths', () => {
    expect(parsePublishPath('/_proxy/callback/id/sig')).toBeNull();
    expect(parsePublishPath('/_proxy/message/id')).toBeNull();
    expect(parsePublishPath('/api/test')).toBeNull();
    expect(parsePublishPath('/')).toBeNull();
  });

  it('returns null when topic is empty', () => {
    expect(parsePublishPath('/_proxy/publish/')).toBeNull();
  });
});

describe('ConnectionEntry.subscriptions', () => {
  it('initializes with an empty subscriptions array', () => {
    const entry = createConnection(mockRoute, mockReqCtx, () => {}, 'sse');
    expect(entry.subscriptions).toEqual([]);
    removeConnection(entry.connectionId);
  });

  it('clears subscriptions on removeConnection', () => {
    const entry = createConnection(mockRoute, mockReqCtx, () => {}, 'sse');
    entry.subscriptions.push({ pattern: 'test', match: () => true });
    expect(entry.subscriptions).toHaveLength(1);

    removeConnection(entry.connectionId);
    expect(entry.subscriptions).toHaveLength(0);
  });
});
