import { describe, it, expect } from 'vitest';
import { PubSubMessage, isPubSubMessage } from '../src/pubsub-message.js';

describe('PubSubMessage', () => {
  describe('constructor', () => {
    it('sets topic only when no options given', () => {
      const msg = new PubSubMessage('user.42');
      expect(msg.topic).toBe('user.42');
      expect(msg.action).toBeUndefined();
      expect(msg.sender).toBeUndefined();
      expect(msg.data).toBeUndefined();
      expect(msg._ref).toBeUndefined();
    });

    it('sets all fields from options', () => {
      const msg = new PubSubMessage('doc.1', {
        action: 'subscribe',
        sender: 'conn-abc',
        data: { text: 'hello' },
        _ref: 'ref-123',
      });
      expect(msg.topic).toBe('doc.1');
      expect(msg.action).toBe('subscribe');
      expect(msg.sender).toBe('conn-abc');
      expect(msg.data).toEqual({ text: 'hello' });
      expect(msg._ref).toBe('ref-123');
    });

    it('leaves optional fields undefined when not provided', () => {
      const msg = new PubSubMessage('x', {});
      expect(msg.action).toBeUndefined();
      expect(msg.sender).toBeUndefined();
      expect(msg.data).toBeUndefined();
      expect(msg._ref).toBeUndefined();
    });
  });

  describe('static factories', () => {
    it('subscribe() creates a subscribe message', () => {
      const msg = PubSubMessage.subscribe('user.42');
      expect(msg.topic).toBe('user.42');
      expect(msg.action).toBe('subscribe');
      expect(msg.data).toBeUndefined();
    });

    it('unsubscribe() creates an unsubscribe message', () => {
      const msg = PubSubMessage.unsubscribe('user.42');
      expect(msg.topic).toBe('user.42');
      expect(msg.action).toBe('unsubscribe');
    });

    it('publish() creates a publish message with data', () => {
      const msg = PubSubMessage.publish('user.42', { text: 'hi' });
      expect(msg.topic).toBe('user.42');
      expect(msg.data).toEqual({ text: 'hi' });
      expect(msg.action).toBeUndefined();
    });

    it('publish() works without data', () => {
      const msg = PubSubMessage.publish('user.42');
      expect(msg.topic).toBe('user.42');
      expect(msg.data).toBeUndefined();
    });

    it('from() creates a message from a plain object', () => {
      const msg = PubSubMessage.from({
        topic: 'doc.1',
        action: 'subscribe',
        sender: 'conn-abc',
        data: 123,
        _ref: 'ref-1',
      });
      expect(msg).toBeInstanceOf(PubSubMessage);
      expect(msg.topic).toBe('doc.1');
      expect(msg.action).toBe('subscribe');
      expect(msg.sender).toBe('conn-abc');
      expect(msg.data).toBe(123);
      expect(msg._ref).toBe('ref-1');
    });

    it('from() handles sparse objects', () => {
      const msg = PubSubMessage.from({ topic: 'x' });
      expect(msg.topic).toBe('x');
      expect(msg.action).toBeUndefined();
      expect(msg.data).toBeUndefined();
    });
  });

  describe('isSubscribe / isUnsubscribe', () => {
    it('isSubscribe() returns true for subscribe action', () => {
      expect(PubSubMessage.subscribe('t').isSubscribe()).toBe(true);
      expect(PubSubMessage.subscribe('t').isUnsubscribe()).toBe(false);
    });

    it('isUnsubscribe() returns true for unsubscribe action', () => {
      expect(PubSubMessage.unsubscribe('t').isUnsubscribe()).toBe(true);
      expect(PubSubMessage.unsubscribe('t').isSubscribe()).toBe(false);
    });

    it('both return false for publish messages', () => {
      const msg = PubSubMessage.publish('t', {});
      expect(msg.isSubscribe()).toBe(false);
      expect(msg.isUnsubscribe()).toBe(false);
    });
  });

  describe('toJSON', () => {
    it('includes only defined fields', () => {
      const msg = new PubSubMessage('user.42');
      expect(msg.toJSON()).toEqual({ topic: 'user.42' });
    });

    it('includes all set fields', () => {
      const msg = new PubSubMessage('doc.1', {
        action: 'subscribe',
        sender: 'conn-1',
        data: { x: 1 },
        _ref: 'ref-1',
      });
      expect(msg.toJSON()).toEqual({
        topic: 'doc.1',
        action: 'subscribe',
        sender: 'conn-1',
        data: { x: 1 },
        _ref: 'ref-1',
      });
    });

    it('works with JSON.stringify', () => {
      const msg = PubSubMessage.subscribe('user.42');
      const json = JSON.parse(JSON.stringify(msg));
      expect(json).toEqual({ topic: 'user.42', action: 'subscribe' });
    });
  });
});

describe('isPubSubMessage', () => {
  it('returns true for objects with string topic', () => {
    expect(isPubSubMessage({ topic: 'user.42' })).toBe(true);
    expect(isPubSubMessage({ topic: 'x', action: 'subscribe' })).toBe(true);
    expect(isPubSubMessage({ topic: '', extra: 123 })).toBe(true);
  });

  it('returns false for objects without topic', () => {
    expect(isPubSubMessage({ action: 'subscribe' })).toBe(false);
    expect(isPubSubMessage({})).toBe(false);
  });

  it('returns false for objects with non-string topic', () => {
    expect(isPubSubMessage({ topic: 123 })).toBe(false);
    expect(isPubSubMessage({ topic: null })).toBe(false);
    expect(isPubSubMessage({ topic: undefined })).toBe(false);
  });

  it('returns false for non-objects', () => {
    expect(isPubSubMessage(null)).toBe(false);
    expect(isPubSubMessage(undefined)).toBe(false);
    expect(isPubSubMessage('string')).toBe(false);
    expect(isPubSubMessage(42)).toBe(false);
  });

  it('returns true for PubSubMessage instances', () => {
    expect(isPubSubMessage(new PubSubMessage('t'))).toBe(true);
  });
});
