import { describe, it, expect } from 'vitest';
import { createRequire } from 'node:module';
import { normaliseAuth, methodsOf, type AuthSelector } from '../../src/auth/registry.js';
import { authKey } from '../../src/auth/memo.js';
import { nativeAvailable } from '../../src/native.js';
import type { ConnectionMetadata } from '../../src/auth/types.js';

/**
 * Authentication decisions, TypeScript against Rust.
 *
 * These decide who may reach what. Two pipelines disagreeing is an
 * authentication bug in whichever one is wrong — and from inside either, it
 * looks exactly like working correctly. That is the whole reason this file
 * exists rather than a note in a review.
 */

interface NativeAuth {
  applyPathVerdict(
    methods: string[],
    required: boolean,
    verdict: string,
    defaultMethod?: string,
  ): { methods: string[]; required: boolean };
  authMemoKey(
    methods: string[],
    required: boolean,
    configFingerprint: string | undefined,
    surface: string,
    trusted: boolean,
    kind: string,
  ): string;
}

function loadNative(): NativeAuth {
  const require = createRequire(import.meta.url);
  return require('@gatecast/native') as NativeAuth;
}

/**
 * The TypeScript gate's `require`/`public` handling, extracted.
 *
 * Mirrors `createAuthorizer`'s switch exactly — including that `require` keeps
 * the route's methods and forces only the requirement.
 */
function jsApplyVerdict(
  selector: AuthSelector,
  verdict: 'require' | 'public' | 'none',
  defaultMethod: string | undefined,
): { methods: readonly string[]; required: boolean } {
  if (verdict === 'public') return normaliseAuth(false, undefined);
  if (verdict === 'require') {
    const methods = methodsOf(selector);
    const forced: AuthSelector = methods.length > 0
      ? { methods, required: true }
      : defaultMethod;
    return normaliseAuth(forced, defaultMethod);
  }
  return normaliseAuth(selector, defaultMethod);
}

const SELECTORS: Array<{ label: string; selector: AuthSelector }> = [
  { label: 'required-single', selector: 'oidc' },
  { label: 'optional-two', selector: { methods: ['mtls', 'oidc'], required: false } },
  { label: 'required-two', selector: { methods: ['mtls', 'oidc'], required: true } },
  { label: 'array', selector: ['mtls', 'oidc'] },
  { label: 'false', selector: false },
  { label: 'undefined', selector: undefined },
  { label: 'empty-optional', selector: { methods: [], required: false } },
];

describe('path verdict over a selector — TypeScript vs Rust', () => {
  const available = nativeAvailable();

  it.skipIf(!available)('agrees on every selector × verdict × default', () => {
    const native = loadNative();
    const disagreements: string[] = [];

    for (const { label, selector } of SELECTORS) {
      for (const verdict of ['none', 'require', 'public'] as const) {
        for (const def of ['oidc', undefined]) {
          const js = jsApplyVerdict(selector, verdict, def);
          const { methods, required } = normaliseAuth(selector, def);
          const rust = native.applyPathVerdict([...methods], required, verdict, def);

          const a = JSON.stringify({ m: [...js.methods], r: js.required });
          const b = JSON.stringify({ m: rust.methods, r: rust.required });
          if (a !== b) {
            disagreements.push(`${label}/${verdict}/default=${def}: js=${a} rust=${b}`);
          }
        }
      }
    }

    expect(disagreements, disagreements.join('\n')).toEqual([]);
  });

  it.skipIf(!available)('keeps both methods when a path demands authentication', () => {
    // The regression, in both implementations: an optional multi-method selector
    // must gain `required` and keep BOTH methods. Narrowing to the default would
    // reject the client certificate the surface exists to accept.
    const native = loadNative();
    const rust = native.applyPathVerdict(['mtls', 'oidc'], false, 'require', 'oidc');
    expect(rust).toEqual({ methods: ['mtls', 'oidc'], required: true });

    const js = jsApplyVerdict({ methods: ['mtls', 'oidc'], required: false }, 'require', 'oidc');
    expect({ methods: [...js.methods], required: js.required }).toEqual(rust);
  });
});

/**
 * The memo key is compared as an EQUIVALENCE RELATION, not as a string.
 *
 * The two encodings differ deliberately — TypeScript uses `JSON.stringify`, Rust
 * a length-prefixed form — so byte equality would be the wrong assertion and
 * would fail on two correct implementations.
 *
 * ⚠ The relation is compared over the **normalised** question on both sides, and
 * the first version of this test got that wrong. TypeScript keys on the selector
 * **as written**, so `['mtls','oidc']` and `{methods:['mtls','oidc'],required:true}`
 * — the same question in two spellings — produce different keys and verify the
 * same credential twice. Rust keys on the normalised form and merges them.
 *
 * That difference is safe, and its direction is what makes it so: TypeScript is
 * *more conservative* than necessary, never less. The bypass direction would be
 * merging two questions that genuinely DIFFER, which the final test below rules
 * out directly. (The TypeScript spelling is a small missed optimisation, not a
 * bug — left alone rather than touching live auth code for a micro-optimisation.)
 */
describe('auth memo key — the same questions collide in both', () => {
  const available = nativeAvailable();

  const CONNECTIONS = [
    { surface: 'main', trusted: false, kind: 'http' },
    { surface: 'main', trusted: true, kind: 'http' },
    { surface: 'internal', trusted: false, kind: 'http' },
    { surface: 'main', trusted: false, kind: 'ws' },
    { surface: 'main', trusted: false, kind: 'publish' },
  ] as const;

  const CONFIGS = [undefined, 'aud=a', 'aud=b'];

  const QUESTIONS = SELECTORS.flatMap(({ selector }) =>
    CONNECTIONS.flatMap((c) => CONFIGS.map((config) => ({ selector, c, config }))),
  );

  it.skipIf(!available)('agrees on which pairs of questions are the same', () => {
    const native = loadNative();

    // NORMALISED on both sides, so the two are answering the same question.
    // Feeding the raw selector to TypeScript and the normalised one to Rust
    // compares two different questions and reports a disagreement that is really
    // just TypeScript's conservative keying.
    const jsKeys = QUESTIONS.map(({ selector, c, config }) => {
      const { methods, required } = normaliseAuth(selector, undefined);
      return authKey(
        { methods, required },
        config === undefined ? undefined : ({ probe: config } as unknown as Record<string, object>),
        { surface: c.surface, trusted: c.trusted, kind: c.kind } as unknown as ConnectionMetadata,
      );
    });
    const rustKeys = QUESTIONS.map(({ selector, c, config }) => {
      const { methods, required } = normaliseAuth(selector, undefined);
      return native.authMemoKey([...methods], required, config, c.surface, c.trusted, c.kind);
    });

    const disagreements: string[] = [];
    for (let i = 0; i < QUESTIONS.length; i += 1) {
      for (let j = i + 1; j < QUESTIONS.length; j += 1) {
        const jsSame = jsKeys[i] === jsKeys[j];
        const rustSame = rustKeys[i] === rustKeys[j];
        if (jsSame !== rustSame) {
          disagreements.push(`${i} vs ${j}: js=${jsSame} rust=${rustSame}`);
        }
      }
    }
    expect(disagreements.slice(0, 5), disagreements.join('\n')).toEqual([]);
  });

  it.skipIf(!available)('never shares an answer across a trust boundary', () => {
    // The specific bypass: `internal` admits a caller BECAUSE the surface is
    // trusted. Reusing that on an untrusted surface authenticates the public
    // internet as an internal service.
    const native = loadNative();
    const untrusted = native.authMemoKey(['internal'], true, undefined, 'main', false, 'http');
    const trusted = native.authMemoKey(['internal'], true, undefined, 'main', true, 'http');
    expect(untrusted).not.toBe(trusted);
  });

  it.skipIf(!available)('never shares an answer across differing config', () => {
    const native = loadNative();
    const a = native.authMemoKey(['oidc'], true, 'aud=a', 'main', false, 'http');
    const b = native.authMemoKey(['oidc'], true, 'aud=b', 'main', false, 'http');
    expect(a).not.toBe(b);
  });

  it.skipIf(!available)('merges ONLY questions that are genuinely identical', () => {
    // The bypass direction, ruled out directly: a Rust key collision must imply
    // the normalised questions are equal. Being more conservative than
    // TypeScript would only cost a verification; being less would share an
    // answer between two different questions.
    const native = loadNative();
    const seen = new Map<string, string>();
    const collisions: string[] = [];

    for (const { selector, c, config } of QUESTIONS) {
      const { methods, required } = normaliseAuth(selector, undefined);
      const key = native.authMemoKey([...methods], required, config, c.surface, c.trusted, c.kind);
      // The question, canonically: everything that could change the answer.
      const question = JSON.stringify([
        [...methods], required, config ?? null, c.surface, c.trusted, c.kind,
      ]);
      const previous = seen.get(key);
      if (previous !== undefined && previous !== question) {
        collisions.push(`${key}\n  ${previous}\n  ${question}`);
      }
      seen.set(key, question);
    }

    expect(collisions, collisions.join('\n')).toEqual([]);
  });
});
