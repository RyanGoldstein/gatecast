import { describe, it, expect } from 'vitest';
import { envReader, readBoolEnv, readEnv, readIntEnv } from '../src/env.js';
import { createPubSubRuntime } from '../src/pubsub/registry.js';

/**
 * An empty variable means "not set".
 *
 * Not a stylistic preference — configuration reaches a container as a rendered
 * config map or Secret, which carries a key for every knob it declares, so an
 * unconfigured one arrives as `FOO=""`. Treating that as a value produced three
 * quiet, unrelated-looking failures before this existed.
 */

describe('readEnv', () => {
  it('reads a set value', () => {
    expect(readEnv('X', { X: 'value' })).toBe('value');
  });

  it('treats an empty variable as unset', () => {
    expect(readEnv('X', { X: '' })).toBeUndefined();
  });

  it('treats a whitespace-only variable as unset', () => {
    expect(readEnv('X', { X: '   ' })).toBeUndefined();
  });

  it('trims surrounding whitespace', () => {
    // A rendered list often picks up a stray space; `/a, /b` should not become
    // a rule with a leading space that matches nothing.
    expect(readEnv('X', { X: '  value  ' })).toBe('value');
  });

  it('is undefined for a genuinely absent variable', () => {
    expect(readEnv('MISSING', {})).toBeUndefined();
  });
});

describe('readIntEnv', () => {
  it('parses an integer', () => {
    expect(readIntEnv('X', 5, { X: '42' })).toBe(42);
  });

  it('falls back on an empty variable rather than producing NaN', () => {
    // `parseInt(process.env.X ?? '60000')` returns NaN here, which then flows
    // into a setTimeout as a disconnect delay.
    expect(readIntEnv('X', 60000, { X: '' })).toBe(60000);
  });

  it('falls back on an unparseable value', () => {
    expect(readIntEnv('X', 7, { X: 'soon' })).toBe(7);
  });

  it('falls back when absent', () => {
    expect(readIntEnv('X', 7, {})).toBe(7);
  });
});

describe('readBoolEnv', () => {
  it('accepts the usual spellings', () => {
    for (const t of ['true', 'TRUE', '1', 'yes']) expect(readBoolEnv('X', false, { X: t })).toBe(true);
    for (const f of ['false', 'FALSE', '0', 'no']) expect(readBoolEnv('X', true, { X: f })).toBe(false);
  });

  it('falls back on an empty or unrecognised value', () => {
    expect(readBoolEnv('X', true, { X: '' })).toBe(true);
    expect(readBoolEnv('X', true, { X: 'maybe' })).toBe(true);
  });
});

describe('envReader', () => {
  it('produces an accessor with the same empty-is-unset rule', () => {
    const env = envReader({ SET: 'v', EMPTY: '' });
    expect(env('SET')).toBe('v');
    expect(env('EMPTY')).toBeUndefined();
    expect(env('ABSENT')).toBeUndefined();
  });
});

describe('an empty pin does not silently disable a transport', () => {
  // The env-var half of this now lives in the host application — gatecast
  // takes typed config. What stays here is the selection rule itself, which is
  // where the original bug actually bit: an empty `select` used to filter to an
  // empty list and turn cross-instance delivery off, with no error and no log
  // line, presenting later as "messages sometimes don't arrive".
  const config = { redis: { url: 'redis://localhost:6379' } };

  it('auto-selects when the pin is unset', async () => {
    const runtime = await createPubSubRuntime({ instanceId: 'i', publishPath: '/p', config });
    expect(runtime.active.map((e) => e.name)).toEqual(['redis']);
  });

  it('still auto-selects when the pin is an empty string', async () => {
    const runtime = await createPubSubRuntime({
      instanceId: 'i', publishPath: '/p', config, select: '',
    });
    expect(runtime.active.map((e) => e.name)).toEqual(['redis']);
  });

  it('still honours an explicit false', async () => {
    const runtime = await createPubSubRuntime({
      instanceId: 'i', publishPath: '/p', config, select: false,
    });
    expect(runtime.active).toEqual([]);
  });

  it('activates on config presence, not on a truthy string', async () => {
    // A plugin with no entry gets {} and simply never activates.
    const runtime = await createPubSubRuntime({ instanceId: 'i', publishPath: '/p', config: {} });
    expect(runtime.active).toEqual([]);
  });
});
