/**
 * The browser client retries `subscribe` and `publish` answered `Unavailable`
 * — the gateway's topic authorizer could not answer, typically a cold backend
 * behind it — after the `retryAfterMs` the refusal carries (`unavailableRetries`,
 * default 3). `Forbidden` is the answer and is never retried. Against a real
 * gateway whose authorizer is unavailable a chosen number of times.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { AddressInfo } from 'node:net';
import { startServer, type StartServerResult } from '../src/server.js';
import { MessageClient } from '../src/browser/index';
import { retryUnavailable } from '../src/browser/client';

type Client = InstanceType<typeof MessageClient>;

/** Unavailable this many more times, per topic; then allowed — or denied for `forbidden.*`. */
const failuresLeft = new Map<string, number>();
const asked: { topic: string; action: string; at: number }[] = [];
let server: StartServerResult;
let base: string;

beforeAll(async () => {
  server = await startServer({
    port: 0, logPrefix: 'retry', handlersDir: false, auth: false,
    backends: { default: 'http://127.0.0.1:9' },
    hooks: {
      name: 'rooms', shouldHandle: '/', auth: false, messaging: true,
      onTopicAuth: ({ topic, action }: { topic: string; action: string }) => {
        asked.push({ topic, action, at: Date.now() });
        if (topic.startsWith('forbidden.')) return false;
        const left = failuresLeft.get(topic) ?? 0;
        if (left > 0) {
          failuresLeft.set(topic, left - 1);
          return { allowed: false, reason: 'unavailable', retryAfterMs: 150 };
        }
        return true;
      },
    },
  });
  base = `http://127.0.0.1:${(server.server.address() as AddressInfo).port}`;
});
afterAll(async () => { await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }); });

const connected = (c: Client) => new Promise<void>((resolve, reject) => {
  const off = c.on('connect', () => { off(); resolve(); });
  c.on('error', (err: unknown) => reject(err instanceof Error ? err : new Error(String(err))));
  c.connect();
});

async function open(options: Record<string, unknown> = {}): Promise<Client> {
  const client = new MessageClient({ baseUrl: base, reconnect: false, ...options });
  await connected(client);
  return client;
}

describe('Unavailable is retried', () => {
  it('a subscribe answered Unavailable twice succeeds on the third try, after the wait the gateway asked for', async () => {
    const c = await open();
    try {
      failuresLeft.set('doc.cold', 2);
      asked.length = 0;
      const started = Date.now();
      await expect(c.subscribe('doc.cold')).resolves.toMatchObject({ action: 'subscribed' });
      const tries = asked.filter((a) => a.topic === 'doc.cold');
      expect(tries).toHaveLength(3);
      expect(tries[1].at - tries[0].at).toBeGreaterThanOrEqual(140);
      expect(Date.now() - started).toBeGreaterThanOrEqual(280);
    } finally {
      c.disconnect();
    }
  });

  it('a publish answered Unavailable is retried too', async () => {
    const c = await open();
    try {
      failuresLeft.set('doc.pub', 1);
      await expect(c.publish('doc.pub', { hi: 1 })).resolves.toMatchObject({ action: 'published' });
    } finally {
      c.disconnect();
    }
  });

  it('Forbidden is the answer: never retried', async () => {
    const c = await open();
    try {
      asked.length = 0;
      await expect(c.subscribe('forbidden.x')).rejects.toThrow('Forbidden');
      expect(asked.filter((a) => a.topic === 'forbidden.x')).toHaveLength(1);
    } finally {
      c.disconnect();
    }
  });

  it('past the retries, or with unavailableRetries: 0, the caller gets Unavailable with its retryAfterMs', async () => {
    const c = await open({ unavailableRetries: 0 });
    try {
      failuresLeft.set('doc.none', 1);
      const err = await c.subscribe('doc.none').then(() => null, (e: Error & { retryAfterMs?: number }) => e);
      expect(err?.message).toBe('Unavailable');
      expect(err?.retryAfterMs).toBe(150);
    } finally {
      c.disconnect();
    }
    const d = await open({ unavailableRetries: 1 });
    try {
      failuresLeft.set('doc.many', 5);
      await expect(d.subscribe('doc.many')).rejects.toThrow('Unavailable');
    } finally {
      d.disconnect();
    }
  });
});

describe('retryUnavailable', () => {
  it('passes anything but Unavailable (a timeout here) to the caller at once, untried', async () => {
    let calls = 0;
    await expect(retryUnavailable(async () => { calls++; throw new Error('Pub-sub operation timed out'); }, 3)).rejects.toThrow('timed out');
    expect(calls).toBe(1);
  });
});
