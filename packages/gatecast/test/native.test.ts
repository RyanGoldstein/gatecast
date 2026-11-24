import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import {
  EXPECTED_ABI_VERSION,
  describeNative,
  loadNative,
  nativeAvailable,
  nativeBindings,
  resetNativeCache,
  validateBindings,
} from '../src/native.js';
import { resolveEngine } from '../src/engine.js';

/**
 * The addon does not exist yet. What is testable — and what has to be right
 * before one does — is every way loading it can fail, because each has a
 * different remedy and the wrong diagnosis sends someone hunting the wrong bug.
 */

describe('loadNative — resolution', () => {
  beforeEach(() => resetNativeCache());
  afterEach(() => {
    delete process.env.DYNAMIC_PROXY_NO_NATIVE;
    resetNativeCache();
  });

  // These must hold whether or not an addon happens to be installed on the
  // machine running them — a developer with one built and CI without must agree,
  // or the suite becomes a report on the checkout rather than on the code.

  it('never throws, whatever the outcome', () => {
    expect(() => loadNative()).not.toThrow();
  });

  it('reports exactly one of loaded or a reason, never both or neither', () => {
    const status = loadNative();
    expect(status.bindings === null).toBe(status.reason !== null);
  });

  it('agrees with nativeAvailable() and nativeBindings()', () => {
    const status = loadNative();
    expect(nativeAvailable()).toBe(status.bindings !== null);
    expect(nativeBindings()).toBe(status.bindings);
  });

  it('caches the result, so resolution is attempted once', () => {
    expect(loadNative()).toBe(loadNative());
  });

  it('is silent in the summary when simply not installed, and loud otherwise', () => {
    const status = loadNative();
    const line = describeNative();
    if (status.reason === 'not-installed') {
      // The default state for every deployment that has not opted in. Warning
      // about it would train people to ignore the line.
      expect(line).toBeNull();
    } else if (status.bindings) {
      expect(line).toMatch(/loaded \(ABI 3\)/);
    } else {
      expect(line).toMatch(/NOT IN USE/);
    }
  });

  it('honours DYNAMIC_PROXY_NO_NATIVE as its own reason', () => {
    process.env.DYNAMIC_PROXY_NO_NATIVE = '1';
    resetNativeCache();
    const status = loadNative();
    expect(status.bindings).toBeNull();
    // Distinguishable from not-installed: someone chose this, and the summary
    // must not imply the package is missing.
    expect(status.reason).toBe('disabled');
    expect(describeNative()).toMatch(/disabled/);
  });

  it('treats an empty DYNAMIC_PROXY_NO_NATIVE as unset', () => {
    process.env.DYNAMIC_PROXY_NO_NATIVE = '';
    resetNativeCache();
    expect(loadNative().reason).not.toBe('disabled');
  });
});

describe('loadNative — with an addon actually present', () => {
  beforeEach(() => resetNativeCache());

  it.runIf(nativeAvailable())('exposes the whole ABI and agrees on semantics', () => {
    const native = nativeBindings()!;
    expect(native.abiVersion()).toBe(EXPECTED_ABI_VERSION);
    // Spot-check against the documented semantics; the exhaustive comparison
    // lives in test/conformance, which runs this same binding.
    expect(native.globMatch('/api/*', '/api/users')).toBe(true);
    expect(native.globMatch('/api/*', '/api/users/1')).toBe(false);
    expect(native.globMatch('a.c', 'abc')).toBe(false);
    expect(native.topicMatch('user.42', 'userX42')).toBe(false);
  });
});

describe('validateBindings — a present-but-wrong addon must be refused', () => {
  const ok = {
    abiVersion: () => EXPECTED_ABI_VERSION,
    globMatch: () => true,
    topicMatch: () => true,
    // ⚠ Host matching has its own binding because its semantics differ from a
    // path glob. Added to the contract when routing began dispatching to it —
    // an addon lacking it is refused rather than silently falling back, which
    // would route hosts by one engine and paths by another.
    hostMatches: () => true,
  };

  it('refuses an addon built against a different ABI major', () => {
    // A breaking change to these signatures is exactly what a major bump means,
    // so a mismatched binary would corrupt rather than error. Refusal, not a warning.
    const status = validateBindings({ ...ok, abiVersion: () => EXPECTED_ABI_VERSION + 1 });
    expect(status.bindings).toBeNull();
    expect(status.reason).toBe('abi-mismatch');
    expect(status.detail).toContain('matching major');
  });

  it('refuses an addon that declares no ABI at all', () => {
    const { abiVersion: _drop, ...noAbi } = ok;
    const status = validateBindings(noAbi);
    expect(status.reason).toBe('invalid');
    expect(status.detail).toMatch(/abiVersion/);
  });

  it('refuses an addon whose abiVersion is a value rather than a function', () => {
    // napi-rs v2 emits a `#[napi] const` as an undefined property, so this is
    // the shape a naive addon actually produces.
    const status = validateBindings({ ...ok, abiVersion: 3 });
    expect(status.reason).toBe('invalid');
    expect(status.detail).toMatch(/abiVersion\(\)/);
  });

  it('refuses an addon whose abiVersion() throws', () => {
    const status = validateBindings({
      ...ok,
      abiVersion: () => { throw new Error('boom'); },
    });
    expect(status.reason).toBe('invalid');
    expect(status.detail).toMatch(/threw/);
  });

  it('refuses an addon missing a required function', () => {
    const { topicMatch: _drop, ...partial } = ok;
    const status = validateBindings(partial);
    expect(status.reason).toBe('invalid');
    expect(status.detail).toMatch(/topicMatch/);
  });

  it('refuses a non-object export', () => {
    expect(validateBindings(null).reason).toBe('invalid');
    expect(validateBindings('a string').reason).toBe('invalid');
  });

  it('accepts an addon that satisfies the whole contract', () => {
    const status = validateBindings(ok);
    expect(status.reason).toBeNull();
    expect(status.bindings).not.toBeNull();
  });
});

describe('engine resolution uses the probe', () => {
  it('degrades every native stage when no addon is loadable', () => {
    // Passed explicitly rather than probed, so the assertion is about the
    // resolver's behaviour and not about this machine.
    const { engine, degraded, warnings } = resolveEngine(
      { topics: 'native', codec: 'native' },
      { nativeAvailable: false },
    );
    expect(engine.topics).toBe('js');
    expect(degraded).toContain('topics');
    expect(warnings[0]).toMatch(/native addon is not installed/);
  });

  it('keeps native stages when one IS loadable', () => {
    const { engine, degraded } = resolveEngine(
      { topics: 'native' },
      { nativeAvailable: true },
    );
    expect(engine.topics).toBe('native');
    expect(degraded).toEqual([]);
  });

  it('a server asking for native still boots either way', () => {
    // The contract that matters: an optional binary must never be the
    // difference between serving traffic and not.
    expect(() => resolveEngine({ default: 'native' }, { nativeAvailable: false })).not.toThrow();
    expect(() => resolveEngine({ default: 'native' }, { nativeAvailable: true })).not.toThrow();
  });
});
