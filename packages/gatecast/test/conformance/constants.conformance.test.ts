import { describe, it, expect } from 'vitest';
import { createRequire } from 'node:module';
import { PRIVATE_RANGES } from '../../src/auth/net.js';
import {
  ALL_TOKEN_SOURCES,
  DEFAULT_TOKEN_SOURCES,
  DEFAULT_COOKIE_NAME,
  DEFAULT_QUERY_PARAM,
  DEFAULT_HEADER_NAME,
} from '../../src/auth/token-sources.js';
import { EXPECTED_ABI_VERSION, nativeAvailable } from '../../src/native.js';

/**
 * Every constant the two implementations must agree on.
 *
 * ⚠ **This file exists because mutation testing found the hole it closes.**
 * Adding `query` to the Rust default token sources — putting a live credential
 * in a query string by default, the single thing that module exists to prevent —
 * passed a 330-case differential suite completely untouched. Every test in that
 * suite passed an explicit allowlist, built from the *TypeScript* constants, so
 * the Rust ones were never called.
 *
 * A differential test only covers what it actually calls. A constant a binding
 * never takes as an argument needs its own comparison, or it is untested no
 * matter how thorough the rest looks.
 *
 * The native side returns them as ONE blob so a constant added there without a
 * matching assertion here shows up as an unexpected key rather than as silence.
 */

interface NativeConstants {
  sharedConstants(): string;
}

function loadNative(): NativeConstants {
  const require = createRequire(import.meta.url);
  return require('@gatecast/native') as NativeConstants;
}

describe('shared constants — TypeScript vs Rust', () => {
  const available = nativeAvailable();

  it.skipIf(!available)('agrees on every one, and on nothing extra', () => {
    const native = JSON.parse(loadNative().sharedConstants()) as Record<string, unknown>;

    const expected: Record<string, unknown> = {
      abiVersion: EXPECTED_ABI_VERSION,
      privateRanges: [...PRIVATE_RANGES],
      allTokenSources: [...ALL_TOKEN_SOURCES],
      defaultTokenSources: [...DEFAULT_TOKEN_SOURCES],
      defaultCookieName: DEFAULT_COOKIE_NAME,
      defaultQueryParam: DEFAULT_QUERY_PARAM,
      defaultHeaderName: DEFAULT_HEADER_NAME,
    };

    // Compared whole, in both directions: a constant added on the native side
    // without an assertion here fails as an unexpected key.
    expect(native).toEqual(expected);
  });

  it.skipIf(!available)('keeps `query` out of the defaults on BOTH sides', () => {
    // Stated separately from the equality above because it is the property, not
    // just a value: two implementations that both allowed it would agree
    // perfectly and both be wrong.
    const native = JSON.parse(loadNative().sharedConstants()) as {
      defaultTokenSources: string[];
    };
    expect(native.defaultTokenSources).not.toContain('query');
    expect([...DEFAULT_TOKEN_SOURCES]).not.toContain('query');
  });

  it.skipIf(!available)('agrees on what `private` means', () => {
    // PRIVATE_RANGES decides what counts as "inside", and an internal caller may
    // assert any identity. A range present in one list and not the other is a
    // trust divergence between the two pipelines.
    const native = JSON.parse(loadNative().sharedConstants()) as { privateRanges: string[] };
    expect(native.privateRanges).toEqual([...PRIVATE_RANGES]);
    // Loopback specifically: dropping it would break every single-pod
    // deployment, and adding a public range would trust the internet.
    expect(native.privateRanges).toContain('127.0.0.0/8');
    expect(native.privateRanges.some((r) => r.startsWith('0.0.0.0'))).toBe(false);
  });
});
