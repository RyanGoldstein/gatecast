import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { createSocket } from 'node:dgram';
import { createHmac } from 'node:crypto';
import type { PubSubPluginContext } from '../src/pubsub/types.js';
import type { MulticastConfig } from '../src/pubsub/plugins/multicast.js';

/**
 * Driven over real loopback multicast rather than a mocked socket: the parts most
 * likely to be wrong are the membership/loopback/TTL setup and the signature
 * framing, and a mock would only prove the mock agrees with itself.
 */

const GROUP = '239.255.42.211';
const PORT = 41999;
/** Loopback, as the cross-runtime suite does. Left unset, membership and sends
 *  use the default interface (Wi-Fi on a laptop), where delivery can stall for
 *  seconds — the cause of this file's intermittent failures in full runs. */
const IFACE = '127.0.0.1';

const delivered: Array<{ topic: string; message: Record<string, unknown> }> = [];
const logged: string[] = [];

function context(
  config: Record<string, unknown> = {},
  instanceId = 'instance-A',
): PubSubPluginContext<never> {
  const values: MulticastConfig = {
    address: GROUP,
    port: PORT,
    interfaceAddress: IFACE,
    ...config,
  };
  return {
    deliver: (topic, message) => {
      delivered.push({ topic, message });
      return 1;
    },
    publishPath: '/_proxy/publish',
    instanceId,
    config: values as never,
    log: {
      info: (m) => logged.push(String(m)),
      warn: (m) => logged.push(String(m)),
      error: (m) => logged.push(String(m)),
    },
  };
}

/** Load the plugin fresh so its module-level socket does not leak between tests. */
async function freshPlugin() {
  vi.resetModules();
  return (await import('../src/pubsub/plugins/multicast.js')).default;
}

const settle = (ms = 250) => new Promise((r) => setTimeout(r, ms));

/**
 * Poll for an expected delivery.
 *
 * Multicast membership takes a moment to become active after `addMembership`,
 * so a fixed sleep before asserting is a race — it passed most of the time and
 * failed occasionally, which is the worst kind of test. Waiting for the outcome
 * removes the timing dependency entirely.
 */
async function waitForDelivery(
  predicate: () => boolean,
  timeoutMs = 3000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await settle(25);
  }
}

/** Publish repeatedly until it lands. UDP is best-effort; a test asserting that
 *  delivery is *possible* must not fail on the one datagram that got dropped. */
async function publishUntilDelivered(
  publish: () => void,
  predicate: () => boolean,
  attempts = 20,
): Promise<void> {
  for (let i = 0; i < attempts && !predicate(); i += 1) {
    publish();
    await waitForDelivery(predicate, 150);
  }
}

let started: Array<{ stop: () => void }> = [];

beforeEach(() => {
  delivered.length = 0;
  logged.length = 0;
  started = [];
});

afterEach(async () => {
  for (const s of started) {
    try { s.stop(); } catch { /* already closed */ }
  }
  await settle(60);
});

describe('multicast plugin — configuration', () => {
  it('activates when a group address is configured', async () => {
    const plugin = await freshPlugin();
    expect(plugin.canActivate?.(context())).toBe(true);
  });

  it('activates on an explicit enable flag', async () => {
    const plugin = await freshPlugin();
    const ctx = { ...context(), config: { enabled: true } as never };
    expect(plugin.canActivate?.(ctx)).toBe(true);
  });

  it('stays inactive when nothing is configured', async () => {
    const plugin = await freshPlugin();
    expect(plugin.canActivate?.({ ...context(), config: {} })).toBe(false);
  });

  it('sorts last so a real broker always wins automatic selection', async () => {
    const plugin = await freshPlugin();
    const redis = (await import('../src/pubsub/plugins/redis.js')).default;
    expect(plugin.priority ?? 100).toBeGreaterThan(redis.priority ?? 100);
  });

  it('warns at startup when the group is unauthenticated', async () => {
    const plugin = await freshPlugin();
    const ctx = context();
    await plugin.start!(ctx);
    started.push({ stop: () => plugin.stop!(ctx) });
    expect(logged.join(' ')).toContain('no MULTICAST_SECRET');
  });
});

describe('multicast plugin — delivery between instances', () => {
  it('carries a published message to another instance in the group', async () => {
    const sender = await freshPlugin();
    const receiver = await freshPlugin();
    const senderCtx = context({}, 'instance-A');
    const receiverCtx = context({}, 'instance-B');

    await receiver.start!(receiverCtx);
    await sender.start!(senderCtx);
    started.push({ stop: () => receiver.stop!(receiverCtx) }, { stop: () => sender.stop!(senderCtx) });

    const landed = () => delivered.some((d) => d.topic === 'user.alice');
    await publishUntilDelivered(() => sender.publish!('user.alice', { event: 'saved' }, senderCtx), landed);

    expect(delivered).toContainEqual({ topic: 'user.alice', message: { event: 'saved' } });
  });

  it('drops its own echo, which loopback would otherwise duplicate', async () => {
    // Loopback is on by default so several instances on one host hear each
    // other; without the instance tag the publisher would see its own message.
    const plugin = await freshPlugin();
    const ctx = context({}, 'instance-A');
    await plugin.start!(ctx);
    started.push({ stop: () => plugin.stop!(ctx) });

    for (let i = 0; i < 5; i += 1) plugin.publish!('user.alice', { event: 'saved' }, ctx);
    await settle(400);

    expect(delivered).toEqual([]);
  });
});

const REJECTED = 'failed signature verification';
const rejections = () => logged.filter((m) => m.includes(REJECTED)).length;

/** Send a raw datagram to the group until the receiver reports rejecting it.
 *  A rejection test that sleeps and then asserts nothing arrived passes when
 *  the datagram was simply late or dropped; waiting for the rejection proves
 *  it arrived AND was refused. */
async function sendUntilRejected(datagram: Buffer, attempts = 20): Promise<void> {
  const before = rejections();
  const raw = createSocket({ type: 'udp4', reuseAddr: true });
  await new Promise<void>((resolve) => raw.bind(0, IFACE, () => resolve()));
  raw.setMulticastInterface(IFACE);
  try {
    for (let i = 0; i < attempts && rejections() === before; i += 1) {
      raw.send(datagram, PORT, GROUP);
      await waitForDelivery(() => rejections() > before, 150);
    }
  } finally {
    raw.close();
  }
  expect(rejections()).toBeGreaterThan(before);
}

describe('multicast plugin — signed datagrams', () => {
  const SECRET = 'shared-secret';

  it('accepts a correctly signed datagram', async () => {
    const sender = await freshPlugin();
    const receiver = await freshPlugin();
    const senderCtx = context({ secret: SECRET }, 'instance-A');
    const receiverCtx = context({ secret: SECRET }, 'instance-B');

    await receiver.start!(receiverCtx);
    await sender.start!(senderCtx);
    started.push({ stop: () => receiver.stop!(receiverCtx) }, { stop: () => sender.stop!(senderCtx) });

    const landed = () => delivered.some((d) => d.topic === 'user.alice');
    await publishUntilDelivered(() => sender.publish!('user.alice', { ok: true }, senderCtx), landed);

    expect(delivered).toContainEqual({ topic: 'user.alice', message: { ok: true } });
  });

  it('discards an unsigned datagram when a secret is configured', async () => {
    // The case that matters: anything on the segment can send, so an unsigned
    // injection must not become a published message.
    const receiver = await freshPlugin();
    const receiverCtx = context({ secret: SECRET }, 'instance-B');
    await receiver.start!(receiverCtx);
    started.push({ stop: () => receiver.stop!(receiverCtx) });

    await sendUntilRejected(
      Buffer.from(JSON.stringify({ topic: 'user.alice', message: { spoofed: true }, _source: 'x' })),
    );

    expect(delivered).toEqual([]);
  });

  it('discards a datagram signed with the wrong secret', async () => {
    const receiver = await freshPlugin();
    const receiverCtx = context({ secret: SECRET }, 'instance-B');
    await receiver.start!(receiverCtx);
    started.push({ stop: () => receiver.stop!(receiverCtx) });

    const payload = JSON.stringify({ topic: 'user.alice', message: { spoofed: true }, _source: 'x' });
    const mac = createHmac('sha256', 'wrong-secret').update(payload, 'utf8').digest();

    await sendUntilRejected(Buffer.concat([mac, Buffer.from(payload, 'utf8')]));

    expect(delivered).toEqual([]);
  });

  it('discards a datagram too short to carry a signature', async () => {
    const receiver = await freshPlugin();
    const receiverCtx = context({ secret: SECRET }, 'instance-B');
    await receiver.start!(receiverCtx);
    started.push({ stop: () => receiver.stop!(receiverCtx) });

    await sendUntilRejected(Buffer.from('short'));

    expect(delivered).toEqual([]);
  });
});

describe('multicast plugin — datagram size', () => {
  it('refuses a message over the datagram limit rather than fragmenting it', async () => {
    // A lost fragment costs the whole message, and a truncated one is worse than
    // an absent one — so this is an error, not a silent best effort.
    const plugin = await freshPlugin();
    const ctx = context({ maxBytes: '200' }, 'instance-A');
    await plugin.start!(ctx);
    started.push({ stop: () => plugin.stop!(ctx) });

    plugin.publish!('big', { blob: 'x'.repeat(500) }, ctx);
    await settle(80);

    expect(logged.join(' ')).toMatch(/over the 200-byte datagram limit/);
  });

  it('sends a message inside the limit', async () => {
    const sender = await freshPlugin();
    const receiver = await freshPlugin();
    const senderCtx = context({ maxBytes: '1400' }, 'instance-A');
    const receiverCtx = context({}, 'instance-B');

    await receiver.start!(receiverCtx);
    await sender.start!(senderCtx);
    started.push({ stop: () => receiver.stop!(receiverCtx) }, { stop: () => sender.stop!(senderCtx) });

    const landed = () => delivered.some((d) => d.topic === 'small');
    await publishUntilDelivered(() => sender.publish!('small', { n: 1 }, senderCtx), landed);
    expect(delivered).toContainEqual({ topic: 'small', message: { n: 1 } });
  });

  it('does nothing when publishing before start', async () => {
    const plugin = await freshPlugin();
    expect(() => plugin.publish!('t', {}, context())).not.toThrow();
  });
});
