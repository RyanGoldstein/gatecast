import { createConnection, removeConnection, getAllConnections } from '../../src/connections.js';
import { lazyBody } from '../../src/hooks.js';
import { addSubscription } from '../../src/topics.js';
import { defaultHooks } from '../../src/hooks.js';
import type { ResolvedRoute } from '../../src/proxy.js';
import type { Context } from '../../src/hooks.js';

/**
 * Shared fixtures for the benchmarks.
 *
 * Kept beside the benchmarks rather than in `test/` because a benchmark fixture
 * has a different job from a test fixture: it has to be REPRESENTATIVE of
 * production, not minimal. `user.<id>` is what the host application actually subscribes to,
 * and the patterns below are the shapes that really appear.
 */

const route: ResolvedRoute = { ...defaultHooks, backend: 'default' };
const requestContext: Context = {
  method: 'GET',
  path: '/',
  headers: {},
  backend: 'default',
  ...lazyBody(async () => Buffer.alloc(0)),
};

/** Patterns and values drawn from real routing and topic use. */
export const GLOB_CASES: readonly (readonly [string, string])[] = [
  ['user.*', 'user.42'],
  ['/api/**', '/api/users/1/detail'],
  ['script.*.updated', 'script.9931.updated'],
  ['/static/*.json', '/static/config.json'],
  ['nomatch.*', 'completely.different.topic'],
];

export function clearConnections(): void {
  for (const entry of getAllConnections()) removeConnection(entry.connectionId);
}

/**
 * A fleet of connections, each with one EXACT subscription.
 *
 * The shape that matters: `the host application/src/handlers/messages.ts` subscribes to
 * `user.${userId}`, so a publish to one user is a lookup among many — which is
 * what made the linear scan O(fleet).
 */
export function populateExact(count: number): void {
  clearConnections();
  for (let i = 0; i < count; i++) {
    const entry = createConnection(route, requestContext, () => {}, 'sse');
    addSubscription(entry.connectionId, `user.${i}`);
  }
}

/** The same fleet, with a fraction holding wildcard subscriptions instead. */
export function populateMixed(count: number, wildcardFraction: number): void {
  clearConnections();
  const wildcards = Math.floor(count * wildcardFraction);
  for (let i = 0; i < count; i++) {
    const entry = createConnection(route, requestContext, () => {}, 'sse');
    if (i < wildcards) addSubscription(entry.connectionId, `room.${i}.*`);
    else addSubscription(entry.connectionId, `user.${i}`);
  }
}

/**
 * The linear scan `findSubscribers` used to be.
 *
 * Kept so the benchmark can measure the CURRENT implementation against the one
 * it replaced, in the same process on the same machine — which is far more
 * stable than comparing against a number recorded on someone else's laptop.
 */
export function findSubscribersLinear(topic: string): unknown[] {
  return getAllConnections().filter((entry) =>
    entry.subscriptions.some((sub) => sub.match(topic)),
  );
}
