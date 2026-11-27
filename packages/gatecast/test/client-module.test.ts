/**
 * `gatecast/client` as a module, against a real gateway: import it (no window
 * global, no SharedWorker — Node has neither), connect over WebSocket,
 * subscribe, and receive what another client publishes.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { AddressInfo } from 'node:net';
import { startServer, type StartServerResult } from '../src/server.js';
import { MessageClient } from '../src/browser/index';

let proxy: StartServerResult;
let baseUrl: string;

beforeAll(async () => {
  proxy = await startServer({ port: 0, logPrefix: 'client-module', handlersDir: false, hooks: { messaging: true }, builtinPlugins: false, backends: { default: 'http://127.0.0.1:9' } });
  baseUrl = `http://127.0.0.1:${(proxy.server.address() as AddressInfo).port}`;
});

afterAll(async () => {
  await proxy.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
});

function connected(client: InstanceType<typeof MessageClient>): Promise<string> {
  return new Promise((resolve, reject) => {
    client.on('connect', (info: { connectionId: string }) => resolve(info.connectionId));
    client.on('error', (err: unknown) => reject(err instanceof Error ? err : new Error(String(err))));
    client.connect();
  });
}

describe('gatecast/client against a gateway', () => {
  it('importing it installs nothing global', () => {
    expect((globalThis as Record<string, unknown>).MessageClient).toBeUndefined();
  });

  it('two clients: one subscribes, the other publishes, the first receives', async () => {
    const reader = new MessageClient({ baseUrl, reconnect: false });
    const writer = new MessageClient({ baseUrl, reconnect: false });
    try {
      await Promise.all([connected(reader), connected(writer)]);
      const received = new Promise<unknown>((resolve) => reader.on('topic', 'room.1', (m: { data: unknown }) => resolve(m.data)));
      await reader.subscribe('room.1');
      await writer.publish('room.1', { hello: 'world' });
      await expect(received).resolves.toEqual({ hello: 'world' });
    } finally {
      reader.disconnect();
      writer.disconnect();
    }
  });
});
