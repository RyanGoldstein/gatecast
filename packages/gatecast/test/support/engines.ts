import { describe } from 'vitest';
import type { EngineName } from '../../src/engine.js';
import { nativeAvailable } from '../../src/native.js';

/**
 * Engine-parameterised testing.
 *
 * The risk this exists to manage is drift: once a pipeline stage has both a
 * JavaScript and a Rust implementation, nothing stops them diverging except a
 * test that runs the same assertions against both. Building the mechanism
 * *before* the second implementation exists is deliberate — a conformance
 * harness retrofitted after a divergence is how the divergence survives.
 *
 * Deliberately NOT applied to all 44 suites. Most of them exercise behaviour
 * that has exactly one implementation and always will — the auth plugins, the
 * surface resolver, the policy summary. Parameterising those would double the
 * runtime to assert the same thing twice. Use it for a *switchable stage*.
 */

/**
 * True when the optional native addon can be loaded in this process.
 *
 * The real probe, not a stub: until `@gatecast/native` is built
 * and installed there is nothing to load, so every `rust` arm skips — and the
 * moment one IS installed, the arms start running with no change here.
 */
export { nativeAvailable };

/** The engines a conformance suite should run against, in this process. */
export function enginesUnderTest(): EngineName[] {
  return nativeAvailable() ? ['js', 'rust'] : ['js'];
}

/**
 * Run a suite once per available engine.
 *
 * The `rust` arm is SKIPPED rather than failed when the addon is absent, so a
 * checkout with no Rust toolchain — CI included — still goes green. A skipped
 * arm is visible in the reporter, which is the point: silence would let the
 * native path rot unnoticed.
 */
export function describeEachEngine(
  name: string,
  suite: (engine: EngineName) => void,
): void {
  for (const engine of ['js', 'rust'] as const) {
    const available = engine === 'js' || nativeAvailable();
    const run = available ? describe : describe.skip;
    run(`${name} [${engine}]`, () => suite(engine));
  }
}

// ── Implementation lookup ─────────────────────────────────────────────

import { globMatch as jsGlobMatch } from '../../src/router.js';
import { createMatcher } from '../../src/topics.js';
import { nativeBindings } from '../../src/native.js';

/**
 * The glob implementation for an engine.
 *
 * This is what makes the conformance suite *differential* rather than merely
 * parameterised: the `js` arm runs the regex translation in `router.ts`, the
 * `rust` arm runs the backtracking matcher in `gatecast-core`, and both are compared
 * against the same oracle. Two implementations agreeing is evidence only when
 * they were arrived at independently.
 */
export function globMatchFor(engine: EngineName): (pattern: string, value: string) => boolean {
  if (engine === 'js') return jsGlobMatch;
  // Resolved LAZILY, inside the returned function. `describe.skip` still runs
  // the suite body to collect test names, so a resolver that throws when the
  // addon is absent fails collection of the whole FILE — taking the js arm down
  // with it. Deferring means a skipped arm never calls this.
  return (pattern, value) => requireNative().globMatch(pattern, value);
}

/** The topic-matching implementation for an engine. */
export function topicMatchFor(engine: EngineName): (pattern: string, topic: string) => boolean {
  if (engine === 'js') return (pattern, topic) => createMatcher(pattern)(topic);
  return (pattern, topic) => requireNative().topicMatch(pattern, topic);
}

function requireNative(): NonNullable<ReturnType<typeof nativeBindings>> {
  const native = nativeBindings();
  if (!native) throw new Error('rust arm ran without a loadable addon');
  return native;
}
