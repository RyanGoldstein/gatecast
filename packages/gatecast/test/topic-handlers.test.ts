import { describe, it, expect, vi, afterEach } from 'vitest';
import {
  addTopicHandler,
  removeTopicHandler,
  dispatchToTopicHandlers,
  clearTopicHandlers,
  type TopicHandler,
} from '../src/topic-handlers.js';

afterEach(() => {
  clearTopicHandlers();
});

describe('addTopicHandler', () => {
  it('registers a handler that receives all topics', async () => {
    const handler = vi.fn();
    addTopicHandler(handler);

    await dispatchToTopicHandlers('any.topic', { data: 'hello' });

    expect(handler).toHaveBeenCalledOnce();
    expect(handler).toHaveBeenCalledWith('any.topic', { data: 'hello' });
  });

  it('registers a handler filtered by exact string', async () => {
    const handler = vi.fn();
    addTopicHandler(handler, 'user.42');

    await dispatchToTopicHandlers('user.42', { event: 'update' });
    await dispatchToTopicHandlers('user.99', { event: 'update' });

    expect(handler).toHaveBeenCalledOnce();
    expect(handler).toHaveBeenCalledWith('user.42', { event: 'update' });
  });

  it('registers a handler filtered by glob pattern', async () => {
    const handler = vi.fn();
    addTopicHandler(handler, 'chat.*');

    await dispatchToTopicHandlers('chat.room1', { msg: 'hi' });
    await dispatchToTopicHandlers('chat.room2', { msg: 'hey' });
    await dispatchToTopicHandlers('user.42', { msg: 'nope' });

    expect(handler).toHaveBeenCalledTimes(2);
    expect(handler).toHaveBeenCalledWith('chat.room1', { msg: 'hi' });
    expect(handler).toHaveBeenCalledWith('chat.room2', { msg: 'hey' });
  });

  it('registers a handler filtered by double-star glob', async () => {
    const handler = vi.fn();
    addTopicHandler(handler, 'org.**');

    await dispatchToTopicHandlers('org.team.user', { x: 1 });
    await dispatchToTopicHandlers('org.admin', { x: 2 });
    await dispatchToTopicHandlers('other', { x: 3 });

    expect(handler).toHaveBeenCalledTimes(2);
  });

  it('registers a handler filtered by RegExp', async () => {
    const handler = vi.fn();
    addTopicHandler(handler, /^chat\.room\.\d+$/);

    await dispatchToTopicHandlers('chat.room.1', { data: 'a' });
    await dispatchToTopicHandlers('chat.room.99', { data: 'b' });
    await dispatchToTopicHandlers('chat.room.abc', { data: 'c' });

    expect(handler).toHaveBeenCalledTimes(2);
  });

  it('returns an unsubscribe function', async () => {
    const handler = vi.fn();
    const unsub = addTopicHandler(handler);

    await dispatchToTopicHandlers('t', {});
    expect(handler).toHaveBeenCalledOnce();

    unsub();
    await dispatchToTopicHandlers('t', {});
    expect(handler).toHaveBeenCalledOnce(); // not called again
  });
});

describe('removeTopicHandler', () => {
  it('removes a handler by reference', async () => {
    const handler = vi.fn();
    addTopicHandler(handler);

    removeTopicHandler(handler);
    await dispatchToTopicHandlers('t', {});

    expect(handler).not.toHaveBeenCalled();
  });

  it('does nothing if handler is not registered', () => {
    const handler: TopicHandler = vi.fn();
    expect(() => removeTopicHandler(handler)).not.toThrow();
  });
});

describe('dispatchToTopicHandlers', () => {
  it('calls multiple matching handlers', async () => {
    const h1 = vi.fn();
    const h2 = vi.fn();
    addTopicHandler(h1, 'user.*');
    addTopicHandler(h2);

    await dispatchToTopicHandlers('user.42', { action: 'login' });

    expect(h1).toHaveBeenCalledOnce();
    expect(h2).toHaveBeenCalledOnce();
  });

  it('catches and logs handler errors without stopping dispatch', async () => {
    const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    const badHandler = vi.fn(() => { throw new Error('boom'); });
    const goodHandler = vi.fn();

    addTopicHandler(badHandler);
    addTopicHandler(goodHandler);

    await dispatchToTopicHandlers('t', { data: 1 });

    expect(badHandler).toHaveBeenCalledOnce();
    expect(goodHandler).toHaveBeenCalledOnce();
    expect(errorSpy).toHaveBeenCalledWith('topic handler error:', expect.any(Error));
    errorSpy.mockRestore();
  });

  it('handles async handlers', async () => {
    const results: string[] = [];
    const asyncHandler: TopicHandler = async (topic) => {
      await new Promise((r) => setTimeout(r, 1));
      results.push(topic);
    };
    addTopicHandler(asyncHandler);

    await dispatchToTopicHandlers('async.topic', {});

    expect(results).toEqual(['async.topic']);
  });
});

describe('clearTopicHandlers', () => {
  it('removes all handlers', async () => {
    const h1 = vi.fn();
    const h2 = vi.fn();
    addTopicHandler(h1);
    addTopicHandler(h2, 'specific');

    clearTopicHandlers();
    await dispatchToTopicHandlers('specific', {});

    expect(h1).not.toHaveBeenCalled();
    expect(h2).not.toHaveBeenCalled();
  });
});
