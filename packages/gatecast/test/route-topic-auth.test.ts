/**
 * ⚠ A route loaded from a handler FILE keeps its `onTopicAuth`. `resolveRoute`
 * did not copy it, so such a route's topic authorization was dropped and every
 * subscribe and publish was allowed; the existing tests defined the hook on a
 * programmatic `hooks` route, which never passes through `resolveRoute`.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { WebSocket } from 'ws';
import { startServer, type StartServerResult } from '../src/server.js';

let dir: string;
let server: StartServerResult;

beforeAll(async () => {
  dir = mkdtempSync(join(tmpdir(), 'gatecast-topic-auth-'));
  const routes = join(dir, 'routes');
  mkdirSync(routes);
  writeFileSync(join(routes, 'live.js'), `export default { name: 'live', shouldHandle: '/', messaging: true, auth: false,
    onTopicAuth: ({ topic }) => topic.startsWith('open.') };`);
  server = await startServer({ port: 0, logPrefix: 'topic-auth', handlersDir: routes, backends: { default: 'http://127.0.0.1:9' } });
});

afterAll(async () => {
  await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  rmSync(dir, { recursive: true, force: true });
});

async function reply(frame: object): Promise<{ action: string }> {
  const ws = new WebSocket(`ws://127.0.0.1:${(server.server.address() as AddressInfo).port}/`, 'gatecast.json.v1');
  const frames: string[] = [];
  ws.on('message', (d) => frames.push(String(d)));
  await new Promise((r) => ws.once('open', r));
  while (frames.length < 1) await new Promise((r) => setTimeout(r, 10)); // connection details
  ws.send(JSON.stringify({ ...frame, _ref: 'r' }));
  while (frames.length < 2) await new Promise((r) => setTimeout(r, 10));
  ws.close();
  return JSON.parse(frames[1]) as { action: string };
}

describe('onTopicAuth on a route loaded from a handler file', () => {
  it('⚠ refuses a subscribe it denies', async () => {
    expect((await reply({ action: 'subscribe', topic: 'secret.x' })).action).not.toBe('subscribed');
  });

  it('⚠ refuses a publish it denies', async () => {
    expect((await reply({ topic: 'secret.x', data: 1 })).action).not.toBe('published');
  });

  it('allows what it allows', async () => {
    expect((await reply({ action: 'subscribe', topic: 'open.x' })).action).toBe('subscribed');
  });
});
