/**
 * ⚠ A revoked subscription leaves the TRANSPORT's registry too.
 *
 * A directed transport (elasticsearch) records each subscription with the
 * owning pod's callback URL, and other pods deliver straight to it. If
 * revocation only touched the local index, a publish on another pod would keep
 * reaching the revoked connection through its callback — the revocation would
 * hold on one pod only. The Rust twin is `ControlPlane::revoke`.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';

import { startServer, type StartServerResult } from '../src/server.js';
import { revokeSubscriptions } from '../src/topics.js';
import type { PubSubPlugin, SubscriberRef } from '../src/pubsub/types.js';

const calls: [string, string, SubscriberRef][] = [];
const recorder: PubSubPlugin = {
  name: 'recorder',
  publish: () => {},
  onSubscribe: (topic, subscriber) => { calls.push(['subscribe', topic, subscriber]); },
  onUnsubscribe: (topic, subscriber) => { calls.push(['unsubscribe', topic, subscriber]); },
};

async function until(check: () => boolean): Promise<void> {
  for (let i = 0; i < 100 && !check(); i++) await new Promise((r) => setTimeout(r, 10));
  expect(check()).toBe(true);
}

describe('revocation and the transport', () => {
  let server: StartServerResult;
  beforeAll(async () => {
    server = await startServer({
      port: 0,
      logPrefix: 'revocation-test',
      handlersDir: false,
      hooks: { messaging: true },
      builtinPlugins: false,
      backends: { default: 'http://127.0.0.1:9' },
      pubsubPlugins: [recorder],
      pubsub: 'recorder',
    });
  });
  afterAll(async () => { await server?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }); });

  it('⚠ revoking a subscription unsubscribes it from the transport', async () => {
    const port = (server.server.address() as { port: number }).port;
    const ws = new WebSocket(`ws://127.0.0.1:${port}/`, 'gatecast.json.v1');
    const frames: Record<string, unknown>[] = [];
    ws.onmessage = (e) => frames.push(JSON.parse(String(e.data)) as Record<string, unknown>);
    await new Promise<void>((resolve) => { ws.onopen = () => resolve(); });
    await until(() => frames.length > 0);
    const connectionId = frames[0].connectionId as string;

    ws.send(JSON.stringify({ topic: 'doc.1', action: 'subscribe', _ref: 's' }));
    await until(() => calls.some(([kind]) => kind === 'subscribe'));

    expect(revokeSubscriptions({ pattern: 'doc.1' })).toBe(1);
    await until(() => calls.some(([kind]) => kind === 'unsubscribe'));
    const [, topic, subscriber] = calls.find(([kind]) => kind === 'unsubscribe')!;
    expect(topic).toBe('doc.1');
    expect(subscriber.connectionId).toBe(connectionId);
    expect(subscriber.callbackUrl).toContain(`/callback/${connectionId}/`);
    // The connection is told, in gatecast's own frame, and the greeting said the gateway marks its frames.
    expect(frames[0].frames).toBe(1);
    await until(() => frames.some((f) => f.action === 'revoked'));
    expect(frames.find((f) => f.action === 'revoked')).toEqual({ topic: 'doc.1', action: 'revoked', $gatecast: true });
    ws.close();
  });
});
