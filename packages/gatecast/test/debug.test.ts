import { describe, it, expect } from 'vitest';
import { debug } from '../src/debug.js';

describe('debug', () => {
  it('exports a callable debug function', () => {
    expect(typeof debug).toBe('function');
  });

  it('does not throw when called', () => {
    expect(() => debug('[test] message %s', 'hello')).not.toThrow();
  });
});
