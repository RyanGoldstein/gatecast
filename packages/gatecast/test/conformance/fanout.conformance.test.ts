import { describe, it, expect, afterEach } from 'vitest';
import { lazyBody } from '../../src/hooks.js';
import { createRequire } from 'node:module';
import { createConnection, removeConnection, getAllConnections } from '../../src/connections.js';
import { addSubscription, removeSubscription, findSubscribers } from '../../src/topics.js';
import { defaultHooks } from '../../src/hooks.js';
import { nativeAvailable } from '../../src/native.js';
import type { ResolvedRoute } from '../../src/proxy.js';
import type { Context } from '../../src/hooks.js';

/**
 * Fan-out, TypeScript against Rust.
 *
 * Both sides are driven by the SAME scripted sequence of subscribe/unsubscribe/
 * close operations rather than by two sets of hand-written cases — so the
 * implementations cannot drift through their own separate handles on state, and
 * the awkward orderings get covered without anyone thinking to write them.
 *
 * Every divergence here is a message delivered to the wrong person, to nobody,
 * or twice. None of those raise an error; they surface as a user reporting
 * something odd, days later.
 */

interface NativeFanout {
  fanoutReplay(script: string[], topic: string, sender?: string): string[];
  acceptBroadcast(envelopeSource: string | undefined, instanceId: string): boolean;
}

function loadNative(): NativeFanout {
  const require = createRequire(import.meta.url);
  return require('@gatecast/native') as NativeFanout;
}

const route: ResolvedRoute = { ...defaultHooks, backend: 'default' };
const ctx: Context = {
  method: 'GET', path: '/', headers: {}, backend: 'default',
  ...lazyBody(async () => Buffer.alloc(0)),
};

afterEach(() => {
  for (const entry of getAllConnections()) removeConnection(entry.connectionId);
});

/**
 * Run a script through TypeScript.
 *
 * Connection ids are assigned by the registry, so the script's logical names
 * (`c1`, `c2`) are mapped onto real ids and mapped back for comparison.
 */
function runJs(script: string[], topic: string, sender?: string): string[] {
  const idByName = new Map<string, string>();
  const nameById = new Map<string, string>();

  const idFor = (name: string): string => {
    let id = idByName.get(name);
    if (!id) {
      id = createConnection(route, ctx, () => {}, 'sse').connectionId;
      idByName.set(name, id);
      nameById.set(id, name);
    }
    return id;
  };

  for (const op of script) {
    const [kind, name, pattern] = op.split(':');
    if (kind === 'add') addSubscription(idFor(name!), pattern!);
    else if (kind === 'remove') removeSubscription(idFor(name!), pattern!);
    else if (kind === 'close') {
      const id = idByName.get(name!);
      if (id) removeConnection(id);
    }
  }

  const senderId = sender ? idByName.get(sender) : undefined;
  return findSubscribers(topic)
    .map((e) => e.connectionId)
    .filter((id) => id !== senderId)
    .map((id) => nameById.get(id) ?? id)
    .sort();
}

/** Scripts covering the orderings an index can diverge on. */
const SCRIPTS: Array<{ label: string; script: string[]; topic: string; sender?: string }> = [
  { label: 'exact', script: ['add:c1:user.42'], topic: 'user.42' },
  { label: 'exact-miss', script: ['add:c1:user.42'], topic: 'user.43' },
  { label: 'no-partial-match', script: ['add:c1:user.42'], topic: 'userX42' },
  { label: 'wildcard-one-segment', script: ['add:c1:user.*'], topic: 'user.42' },
  { label: 'wildcard-stops-at-dot', script: ['add:c1:user.*'], topic: 'user.42.private' },
  { label: 'double-star', script: ['add:c1:user.**'], topic: 'user.42.private' },
  { label: 'slash-topic', script: ['add:c1:chat/*'], topic: 'chat/room1' },
  { label: 'two-subscribers', script: ['add:c1:t', 'add:c2:t'], topic: 't' },
  { label: 'both-forms-one-connection', script: ['add:c1:user.42', 'add:c1:user.*'], topic: 'user.42' },
  { label: 'duplicate-then-remove-one', script: ['add:c1:t', 'add:c1:t', 'remove:c1:t'], topic: 't' },
  { label: 'duplicate-then-remove-both', script: ['add:c1:t', 'add:c1:t', 'remove:c1:t', 'remove:c1:t'], topic: 't' },
  { label: 'remove-unheld', script: ['add:c1:t', 'remove:c1:other'], topic: 't' },
  { label: 'close-one-of-two', script: ['add:c1:t', 'add:c2:t', 'close:c1'], topic: 't' },
  { label: 'close-then-resubscribe', script: ['add:c1:t', 'close:c1', 'add:c2:t'], topic: 't' },
  { label: 'remove-wildcard', script: ['add:c1:a.*', 'add:c1:b', 'remove:c1:a.*'], topic: 'a.x' },
  { label: 'remove-wildcard-keeps-exact', script: ['add:c1:a.*', 'add:c1:b', 'remove:c1:a.*'], topic: 'b' },
  { label: 'sender-excluded', script: ['add:c1:t', 'add:c2:t'], topic: 't', sender: 'c1' },
  { label: 'sender-only-subscriber', script: ['add:c1:t'], topic: 't', sender: 'c1' },
  { label: 'many', script: ['add:c1:t', 'add:c2:t', 'add:c3:t.*', 'add:c4:**'], topic: 't' },
  { label: 'nobody', script: [], topic: 't' },
];

describe('fan-out — TypeScript vs Rust', () => {
  const available = nativeAvailable();

  it.skipIf(!available)('agrees on every script', () => {
    const native = loadNative();
    const disagreements: string[] = [];

    for (const { label, script, topic, sender } of SCRIPTS) {
      const js = runJs(script, topic, sender);
      // Clean up between scripts — the registry is module-level state.
      for (const entry of getAllConnections()) removeConnection(entry.connectionId);

      const rust = native.fanoutReplay(script, topic, sender).sort();
      if (JSON.stringify(js) !== JSON.stringify(rust)) {
        disagreements.push(`${label}: js=[${js}] rust=[${rust}]`);
      }
    }

    expect(disagreements, disagreements.join('\n')).toEqual([]);
  });

  it.skipIf(!available)('agrees that removing one duplicate leaves the other', () => {
    // The index is derived from the subscription list for exactly this case:
    // subtracting one occurrence from a set would drop both, and the connection
    // would silently stop receiving a topic it is still subscribed to.
    const native = loadNative();
    const script = ['add:c1:t', 'add:c1:t', 'remove:c1:t'];
    expect(runJs(script, 't')).toEqual(['c1']);
    expect(native.fanoutReplay(script, 't', undefined)).toEqual(['c1']);
  });
});

describe('broadcast echo suppression — invariant 4', () => {
  const available = nativeAvailable();

  it.skipIf(!available)("drops this instance's own echo", () => {
    // ⚠ Local fan-out already delivered the message before the transport saw it.
    // Accepting the echo doubles every delivery — no error, no failed counter,
    // just users seeing duplicates and reporting it as a UI bug.
    const native = loadNative();
    expect(native.acceptBroadcast('pod-a', 'pod-a')).toBe(false);
    expect(native.acceptBroadcast('pod-b', 'pod-a')).toBe(true);
  });

  it.skipIf(!available)('delivers an untagged message', () => {
    // A directed transport never tags. Refusing untagged messages would deliver
    // nothing at all — the opposite failure, equally silent.
    const native = loadNative();
    expect(native.acceptBroadcast(undefined, 'pod-a')).toBe(true);
  });
});
