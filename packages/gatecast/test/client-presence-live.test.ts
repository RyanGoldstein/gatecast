/**
 * The browser client's presence against a real gateway (docs/PRESENCE.md):
 * plain clients, and the shared connection's hub with two tabs over
 * in-memory links (one member for the browser). `client-presence.test.ts`
 * holds the same rules against a mock socket.
 */
import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import type { AddressInfo } from 'node:net';
import { startServer, type StartServerResult } from '../src/server.js';
import { MessageClient, isPubSubError } from '../src/browser/index';
import type { PresenceMember } from '../src/browser/presence';
import { createHub, type Hub } from '../src/browser/shared/hub';
import { SharedClient } from '../src/browser/shared/shared-client';
import { localLinkPair } from '../src/browser/shared/links';

let server: StartServerResult;
let base: string;
const hubs: Hub[] = [];
const clients: { disconnect(): void }[] = [];

beforeAll(async () => {
  server = await startServer({
    port: 0, logPrefix: 'client-presence', handlersDir: false, builtinPlugins: false, auth: false,
    backends: { default: 'http://127.0.0.1:9' },
    hooks: {
      name: 'rooms', shouldHandle: '/', auth: false,
      messaging: true,
      presence: { topics: { 'doc.*': { maxDataBytes: 64 } } },
      // doc.ro is read-only: anyone may subscribe, nobody publish (nor set presence data, set by the topic's writers).
      onTopicAuth: (ctx) => !(ctx.action === 'publish' && ctx.topic === 'doc.ro'),
    },
  });
  base = `http://127.0.0.1:${(server.server.address() as AddressInfo).port}`;
});
afterAll(async () => { await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }); });
afterEach(() => {
  for (const h of hubs.splice(0)) h.close();
  for (const c of clients.splice(0)) c.disconnect();
});

async function until(check: () => boolean, what: string, ms = 5000): Promise<void> {
  const end = Date.now() + ms;
  while (!check()) {
    if (Date.now() > end) throw new Error(`timed out: ${what}`);
    await new Promise((r) => setTimeout(r, 10));
  }
}

async function client(options: ConstructorParameters<typeof MessageClient>[0] = {}): Promise<MessageClient> {
  const c = new MessageClient({ baseUrl: base, reconnect: false, ...options });
  clients.push(c);
  c.connect();
  await c.whenConnected(5000);
  return c;
}

async function tab(h: Hub): Promise<SharedClient> {
  const [tabEnd, hubEnd] = localLinkPair();
  h.attach(hubEnd);
  const c = new SharedClient(tabEnd, 'test', { baseUrl: base, reconnect: false });
  clients.push(c);
  c.connect();
  await c.whenConnected(5000);
  return c;
}

const ids = (members: PresenceMember[]) => members.map((m) => m.connectionId);
const wait = () => new Promise((r) => setTimeout(r, 5));

describe('client.presence() against a gateway', () => {
  it('⚠ members see each other join, set their data and leave; refusals reject with their code', async () => {
    const a = await client();
    const pa = a.presence<{ name: string }>('doc.1');
    const joins: string[] = [];
    pa.on('join', (m) => joins.push(m.connectionId));
    await a.subscribe('doc.1');
    expect(ids(await pa.whenReady())).toEqual([a.connectionId]);
    expect(pa.members[0].you).toBe(true);
    await wait();

    const b = await client();
    await b.subscribe('doc.1');
    const pb = b.presence<{ name: string }>('doc.1');
    expect(ids(pb.members)).toEqual([a.connectionId, b.connectionId]);
    await until(() => joins.length === 1, 'a told b joined');
    expect(joins).toEqual([b.connectionId]);

    const updates: unknown[] = [];
    pb.on('update', (m, prev) => updates.push([m.connectionId, prev.data, m.data]));
    await pa.set({ name: 'A' });
    await until(() => updates.length === 1, 'b told a set its data');
    expect(updates).toEqual([[a.connectionId, undefined, { name: 'A' }]]);
    expect(pa.members[0].data).toEqual({ name: 'A' });

    // Over the topic's maxDataBytes (64), on a topic not subscribed.
    await expect(pa.set({ name: 'x'.repeat(80) })).rejects.toSatisfy((e: unknown) => isPubSubError(e, 'too_large'));
    await expect(a.presence('doc.2').set({ name: 'A' })).rejects.toSatisfy((e: unknown) => isPubSubError(e, 'not_member'));

    // A reader is a member, but may not set its data (the topic's writers may).
    await a.subscribe('doc.ro');
    const pr = a.presence('doc.ro');
    expect(ids(pr.members)).toEqual([a.connectionId]);
    await expect(pr.set({ name: 'R' })).rejects.toSatisfy((e: unknown) => isPubSubError(e, 'forbidden'));

    const leaves: string[] = [];
    pa.on('leave', (m) => leaves.push(m.connectionId));
    await b.unsubscribe('doc.1');
    expect(pb.ready).toBe(false);
    await until(() => leaves.length === 1, 'a told b left');
    expect(leaves).toEqual([b.connectionId]);
    const c = await client();
    await c.subscribe('doc.1');
    await until(() => pa.members.length === 2, 'a told c joined');
    const cId = c.connectionId;
    c.disconnect();
    await until(() => leaves.length === 2, 'a told c left');
    expect(leaves[1]).toBe(cId);
    expect(ids(pa.members)).toEqual([a.connectionId]);
    expect(ids(await server.presence('doc.1'))).toEqual([a.connectionId]);
  });
});

describe('presence on the shared connection', () => {
  it('⚠ the browser is one member: every tab sees the same list (you on the browser), any tab sets the data, the last set wins', async () => {
    const hub = createHub({ mode: 'test' });
    hubs.push(hub);
    const t1 = await tab(hub);
    const t2 = await tab(hub);
    const p1 = t1.presence<{ tab: number }>('doc.9');
    await t1.subscribe('doc.9');
    expect(ids(await p1.whenReady())).toEqual([t1.connectionId]);
    await t2.subscribe('doc.9');
    const p2 = t2.presence<{ tab: number }>('doc.9');
    expect(ids(await p2.whenReady())).toEqual([t1.connectionId]);
    expect(p2.members[0].you).toBe(true);

    const other = await client();
    const po = other.presence<{ tab: number }>('doc.9');
    await wait();
    await other.subscribe('doc.9');
    await until(() => p1.members.length === 2 && p2.members.length === 2, 'both tabs told the other joined');

    const seen2: unknown[] = [];
    p2.on('update', (m) => seen2.push(m.data));
    await p1.set({ tab: 1 });
    await p2.set({ tab: 2 });
    await until(() => po.members[0]?.data !== undefined && (po.members[0].data as { tab: number }).tab === 2, 'the other told the last set');
    await until(() => seen2.length === 2, 'tab 2 told both sets');
    expect(p1.members[0].data).toEqual({ tab: 2 });

    // A tab closing its handle closes only its own; the browser stays a member.
    p1.close();
    expect(p2.ready).toBe(true);
    const leaves: string[] = [];
    po.on('leave', (m) => leaves.push(m.connectionId));
    t2.disconnect();
    t1.disconnect();
    await until(() => leaves.length === 1, 'the browser left');
  });
});
