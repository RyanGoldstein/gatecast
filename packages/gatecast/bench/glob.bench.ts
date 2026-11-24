import { bench, describe } from 'vitest';
import { globMatch, globToRegex } from '../src/router.js';
import { createMatcher, topicToRegex } from '../src/topics.js';
import { nativeBindings } from '../src/native.js';
import { GLOB_CASES } from './support/scenarios.js';

/**
 * Pattern matching — the hottest pure function in the proxy.
 *
 * It backs route matching, path rules, origin checks and every topic match, so
 * it runs several times per request and once per subscription per publish.
 */

const PRECOMPILED = GLOB_CASES.map(([pattern, value]) => [globToRegex(pattern), value] as const);
const MATCHERS = GLOB_CASES.map(([pattern, value]) => [createMatcher(pattern), value] as const);
const native = nativeBindings();

let i = 0;
const nextCase = () => GLOB_CASES[i++ % GLOB_CASES.length];

describe('glob matching', () => {
  bench('globMatch (cached compile)', () => {
    const [pattern, value] = nextCase();
    globMatch(pattern, value);
  });

  bench('regex compiled per call — what it used to do', () => {
    // The 7.4x the compiled-pattern cache bought. Kept as a benchmark so the
    // gap is visible rather than remembered.
    const [pattern, value] = nextCase();
    globToRegex(pattern).test(value);
  });

  bench('precompiled regex (the ceiling)', () => {
    const [regex, value] = PRECOMPILED[i++ % PRECOMPILED.length];
    regex.test(value);
  });

  if (native) {
    bench('native globMatch (napi)', () => {
      const [pattern, value] = nextCase();
      native.globMatch(pattern, value);
    });
  }
});

describe('topic matching', () => {
  bench('createMatcher closure (compiled once)', () => {
    const [match, value] = MATCHERS[i++ % MATCHERS.length];
    match(value);
  });

  bench('topicToRegex per call', () => {
    const [pattern, value] = nextCase();
    topicToRegex(pattern).test(value);
  });

  if (native) {
    bench('native topicMatch (napi)', () => {
      const [pattern, value] = nextCase();
      native.topicMatch(pattern, value);
    });
  }
});
