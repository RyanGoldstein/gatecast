import { it, expect } from 'vitest';
import { describeEachEngine, globMatchFor, topicMatchFor } from '../support/engines.js';

/**
 * Conformance + differential testing for glob matching.
 *
 * `globMatch` underpins two switchable stages — `router` (path and header
 * matching) and `topics` (subscription patterns) — and it is a compiled-regex
 * translation, which is exactly the kind of code where an edge case hides for
 * years. Today this compares the shipped implementation against an independent
 * ORACLE; once the native addon lands the same corpus runs against
 * both engines and the comparison becomes genuinely differential.
 *
 * Writing the oracle by a different method is the whole value. A second
 * regex-translation would reproduce the same bugs.
 */

/**
 * Reference implementation: recursive backtracking, no regex anywhere.
 *
 *   `**` matches any sequence, `/` included
 *   `*`  matches any sequence NOT containing `/`
 *   everything else is a literal, including regex metacharacters
 */
function oracleWith(separators: string) {
  const match = (pattern: string, value: string): boolean => {
    if (pattern === '') return value === '';

    if (pattern.startsWith('**')) {
      const rest = pattern.slice(2);
      for (let i = 0; i <= value.length; i++) {
        if (match(rest, value.slice(i))) return true;
      }
      return false;
    }

    if (pattern.startsWith('*')) {
      const rest = pattern.slice(1);
      for (let i = 0; i <= value.length; i++) {
        // `*` may not consume a separator.
        if ([...value.slice(0, i)].some((c) => separators.includes(c))) break;
        if (match(rest, value.slice(i))) return true;
      }
      return false;
    }

    if (value === '') return false;
    if (pattern[0] !== value[0]) return false;
    return match(pattern.slice(1), value.slice(1));
  };
  return match;
}

/** Paths: `/` separates, `.` is ordinary. */
const oracle = oracleWith('/');

/** Topics: both `.` and `/` separate. */
const topicOracle = oracleWith('./');

// Deterministic PRNG so a failure is reproducible from the seed alone.
function rng(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state * 1664525 + 1013904223) >>> 0;
    return state / 0x100000000;
  };
}

// Metacharacters are in the alphabet on purpose: a glob translator that forgets
// to escape `.` or `+` passes every test built from letters alone.
const ALPHABET = ['a', 'b', '/', '.', '-', '+', '(', ')', '[', ']', '$', '^', '\\', '?', '|'];

function randomString(next: () => number, maxLen: number): string {
  const len = Math.floor(next() * (maxLen + 1));
  let out = '';
  for (let i = 0; i < len; i++) {
    out += ALPHABET[Math.floor(next() * ALPHABET.length)];
  }
  return out;
}

function randomPattern(next: () => number, maxLen: number): string {
  const len = Math.floor(next() * (maxLen + 1));
  let out = '';
  for (let i = 0; i < len; i++) {
    const roll = next();
    if (roll < 0.18) out += '*';
    else if (roll < 0.26) out += '**';
    else out += ALPHABET[Math.floor(next() * ALPHABET.length)];
  }
  return out;
}

describeEachEngine('glob conformance', (engine) => {
  const globMatch = globMatchFor(engine);
  const createMatcher = (pattern: string) => (topic: string) =>
    topicMatchFor(engine)(pattern, topic);

  // ── Anchored cases the oracle also pins down ──────────────────────
  const CASES: [string, string, boolean][] = [
    ['/api', '/api', true],
    ['/api/*', '/api/users', true],
    ['/api/*', '/api/users/1', false],
    ['/api/**', '/api/users/1', true],
    ['*', 'abc', true],
    ['*', 'a/b', false],
    ['**', 'a/b', true],
    ['', '', true],
    ['', 'a', false],
    ['*.json', 'config.json', true],
    ['*.json', 'a/config.json', false],
    // `.` must be a literal, not "any character" — the classic escaping bug.
    ['a.c', 'abc', false],
    ['a.c', 'a.c', true],
    ['a+', 'aaa', false],
    ['a+', 'a+', true],
    ['a[b]', 'a[b]', true],
    ['a$', 'a$', true],
    // `**` adjacent to literals
    ['**/x', '/x', true],
    ['**/x', 'a/b/x', true],
    ['x**', 'xabc/d', true],
  ];

  it.each(CASES)('globMatch(%j, %j) === %s', (pattern, value, expected) => {
    expect(globMatch(pattern, value)).toBe(expected);
    expect(oracle(pattern, value)).toBe(expected);
  });

  // ── Differential fuzz against the oracle ──────────────────────────
  it('agrees with the reference implementation across 20k random pairs', () => {
    const next = rng(0xc0ffee);
    const mismatches: string[] = [];

    for (let i = 0; i < 20_000; i++) {
      const pattern = randomPattern(next, 8);
      const value = randomString(next, 8);
      if (globMatch(pattern, value) !== oracle(pattern, value)) {
        mismatches.push(`globMatch(${JSON.stringify(pattern)}, ${JSON.stringify(value)})`);
        if (mismatches.length >= 5) break;
      }
    }

    expect(mismatches).toEqual([]);
  });

  it('agrees on values drawn from the pattern itself — the near-miss corpus', () => {
    // Random strings rarely match a random pattern, so most of the fuzz above
    // exercises the false branch. Mutating the pattern into a candidate value
    // produces inputs that land near the boundary, where translation bugs live.
    const next = rng(0x5eed);
    const mismatches: string[] = [];

    for (let i = 0; i < 20_000; i++) {
      const pattern = randomPattern(next, 8);
      let value = pattern.replace(/\*+/g, () => randomString(next, 3));
      if (next() < 0.3 && value.length > 0) {
        const at = Math.floor(next() * value.length);
        value = value.slice(0, at) + value.slice(at + 1);
      }
      if (globMatch(pattern, value) !== oracle(pattern, value)) {
        mismatches.push(`globMatch(${JSON.stringify(pattern)}, ${JSON.stringify(value)})`);
        if (mismatches.length >= 5) break;
      }
    }

    expect(mismatches).toEqual([]);
  });

  // ── Topics use a DIFFERENT separator set ──────────────────────────
  //
  // Paths separate on `/` only; topics separate on `.` as well, so `user.*`
  // matches `user.42` but not `user.42.private`. Fuzzed against its own oracle
  // rather than the path one — sharing an oracle is how the two would silently
  // converge again.
  it('createMatcher follows TOPIC semantics, not path semantics', () => {
    const next = rng(0xbeef);
    const mismatches: string[] = [];

    for (let i = 0; i < 20_000; i++) {
      const pattern = randomPattern(next, 6);
      const topic = randomString(next, 6);
      // A pattern with no `*` is exact equality, a separate documented branch.
      if (!pattern.includes('*')) continue;
      if (createMatcher(pattern)(topic) !== topicOracle(pattern, topic)) {
        mismatches.push(`createMatcher(${JSON.stringify(pattern)})(${JSON.stringify(topic)})`);
        if (mismatches.length >= 5) break;
      }
    }

    expect(mismatches).toEqual([]);
  });

  it('the two separator sets really do disagree', () => {
    // Guards against a refactor quietly collapsing them back together.
    expect(createMatcher('user.*')('user.42')).toBe(true);
    expect(createMatcher('user.*')('user.42.private')).toBe(false);
    expect(globMatchFor('js')('user.*', 'user.42.private')).toBe(true);
  });

  it('createMatcher treats a pattern without * as strict equality', () => {
    expect(createMatcher('user.42')('user.42')).toBe(true);
    expect(createMatcher('user.42')('user.4X')).toBe(false);
    // Not a regex: `.` is literal on both sides of this branch.
    expect(createMatcher('user.42')('userX42')).toBe(false);
  });
});
