import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { messaging } from '../src/server/index.js';
import { clearTopicHandlers, dispatchToTopicHandlers } from '../src/topic-handlers.js';

beforeEach(() => {
  // Reset messaging state before each test
  messaging._baseUrl = '';
  messaging._controlPath = '_proxy';
  messaging._headers = {};
});

afterEach(() => {
  clearTopicHandlers();
});

describe('messaging.init', () => {
  it('sets baseUrl, stripping trailing slash', () => {
    messaging.init({ baseUrl: 'https://proxy.example.com/' });

    expect(messaging._baseUrl).toBe('https://proxy.example.com');
  });

  it('sets controlPath', () => {
    messaging.init({ baseUrl: 'https://proxy.example.com', controlPath: '_custom' });

    expect(messaging._controlPath).toBe('_custom');
  });

  it('defaults controlPath to _proxy', () => {
    messaging.init({ baseUrl: 'https://proxy.example.com' });

    expect(messaging._controlPath).toBe('_proxy');
  });

  it('sets headers', () => {
    messaging.init({
      baseUrl: 'https://proxy.example.com',
      headers: { Authorization: 'Bearer abc' },
    });

    expect(messaging._headers).toEqual({ Authorization: 'Bearer abc' });
  });

  it('copies headers (does not hold a reference)', () => {
    const headers = { 'X-Custom': 'value' };
    messaging.init({ baseUrl: 'https://proxy.example.com', headers });

    headers['X-Custom'] = 'changed';
    expect(messaging._headers['X-Custom']).toBe('value');
  });
});

describe('messaging.send', () => {
  it('POSTs JSON to the callback URL', async () => {
    const mockFetch = vi.fn().mockResolvedValue(new Response('ok', { status: 202 }));
    vi.stubGlobal('fetch', mockFetch);

    messaging.init({ baseUrl: 'https://proxy.example.com' });
    const callbackUrl = 'https://proxy.example.com/_proxy/callback/conn-123/sig-abc';
    await messaging.send(callbackUrl, { hello: 'world' });

    expect(mockFetch).toHaveBeenCalledOnce();
    expect(mockFetch).toHaveBeenCalledWith(callbackUrl, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ hello: 'world' }),
    });

    vi.unstubAllGlobals();
  });

  it('includes configured headers', async () => {
    const mockFetch = vi.fn().mockResolvedValue(new Response('ok', { status: 202 }));
    vi.stubGlobal('fetch', mockFetch);

    messaging.init({
      baseUrl: 'https://proxy.example.com',
      headers: { Authorization: 'Bearer token123' },
    });
    await messaging.send('https://proxy.example.com/_proxy/callback/c/s', { data: 1 });

    expect(mockFetch).toHaveBeenCalledWith(
      expect.any(String),
      expect.objectContaining({
        headers: {
          'Content-Type': 'application/json',
          Authorization: 'Bearer token123',
        },
      }),
    );

    vi.unstubAllGlobals();
  });

  it('passes through string data without double-encoding', async () => {
    const mockFetch = vi.fn().mockResolvedValue(new Response('ok', { status: 202 }));
    vi.stubGlobal('fetch', mockFetch);

    messaging.init({ baseUrl: 'https://proxy.example.com' });
    await messaging.send('https://proxy.example.com/_proxy/callback/c/s', '{"raw":"json"}');

    expect(mockFetch).toHaveBeenCalledWith(
      expect.any(String),
      expect.objectContaining({
        body: '{"raw":"json"}',
      }),
    );

    vi.unstubAllGlobals();
  });
});

describe('messaging.publish', () => {
  it('POSTs to the publish endpoint with correct URL', async () => {
    const mockFetch = vi.fn().mockResolvedValue(new Response('ok', { status: 202 }));
    vi.stubGlobal('fetch', mockFetch);

    messaging.init({ baseUrl: 'https://proxy.example.com' });
    await messaging.publish('chat.room1', { text: 'hi' });

    expect(mockFetch).toHaveBeenCalledOnce();
    expect(mockFetch).toHaveBeenCalledWith(
      'https://proxy.example.com/_proxy/publish/chat.room1',
      {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ text: 'hi' }),
      },
    );

    vi.unstubAllGlobals();
  });

  it('uses custom controlPath', async () => {
    const mockFetch = vi.fn().mockResolvedValue(new Response('ok', { status: 202 }));
    vi.stubGlobal('fetch', mockFetch);

    messaging.init({ baseUrl: 'https://proxy.example.com', controlPath: '_custom' });
    await messaging.publish('user.42', { event: 'notify' });

    expect(mockFetch).toHaveBeenCalledWith(
      'https://proxy.example.com/_custom/publish/user.42',
      expect.any(Object),
    );

    vi.unstubAllGlobals();
  });

  it('encodes topic in the URL', async () => {
    const mockFetch = vi.fn().mockResolvedValue(new Response('ok', { status: 202 }));
    vi.stubGlobal('fetch', mockFetch);

    messaging.init({ baseUrl: 'https://proxy.example.com' });
    await messaging.publish('chat/room 1', { text: 'hi' });

    expect(mockFetch).toHaveBeenCalledWith(
      'https://proxy.example.com/_proxy/publish/chat%2Froom%201',
      expect.any(Object),
    );

    vi.unstubAllGlobals();
  });

  it('includes configured headers', async () => {
    const mockFetch = vi.fn().mockResolvedValue(new Response('ok', { status: 202 }));
    vi.stubGlobal('fetch', mockFetch);

    messaging.init({
      baseUrl: 'https://proxy.example.com',
      headers: { 'X-Api-Key': 'secret' },
    });
    await messaging.publish('topic', { data: 1 });

    expect(mockFetch).toHaveBeenCalledWith(
      expect.any(String),
      expect.objectContaining({
        headers: {
          'Content-Type': 'application/json',
          'X-Api-Key': 'secret',
        },
      }),
    );

    vi.unstubAllGlobals();
  });
});

describe('messaging.onTopic', () => {
  it('registers a topic handler that receives dispatched messages', async () => {
    const handler = vi.fn();
    messaging.onTopic(handler);

    await dispatchToTopicHandlers('test.topic', { data: 'hello' });

    expect(handler).toHaveBeenCalledOnce();
    expect(handler).toHaveBeenCalledWith('test.topic', { data: 'hello' });
  });

  it('supports pattern filtering', async () => {
    const handler = vi.fn();
    messaging.onTopic(handler, 'user.*');

    await dispatchToTopicHandlers('user.42', { event: 'login' });
    await dispatchToTopicHandlers('chat.room1', { event: 'msg' });

    expect(handler).toHaveBeenCalledOnce();
    expect(handler).toHaveBeenCalledWith('user.42', { event: 'login' });
  });

  it('supports RegExp pattern', async () => {
    const handler = vi.fn();
    messaging.onTopic(handler, /^chat\.room\.\d+$/);

    await dispatchToTopicHandlers('chat.room.1', { data: 'a' });
    await dispatchToTopicHandlers('chat.room.abc', { data: 'b' });

    expect(handler).toHaveBeenCalledOnce();
  });

  it('returns an unsubscribe function', async () => {
    const handler = vi.fn();
    const off = messaging.onTopic(handler);

    await dispatchToTopicHandlers('t', {});
    expect(handler).toHaveBeenCalledOnce();

    off();
    await dispatchToTopicHandlers('t', {});
    expect(handler).toHaveBeenCalledOnce(); // not called again
  });
});
