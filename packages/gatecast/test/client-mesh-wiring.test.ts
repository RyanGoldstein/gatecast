/**
 * The mesh's WIRING inside the real browser bundle — the served client.js,
 * executed in a VM against a fake WebSocket.
 *
 * `browser-peer-mesh.test.ts` tests the mesh's own logic; this tests what
 * connects it to `MessageClient`, which is where it nearly shipped broken: the
 * client's `Message.toJSON` serializes known fields only, and would have dropped
 * `to`, turning every addressed signal into a broadcast.
 */
import { describe, expect, it } from 'vitest';
import vm from 'node:vm';

import { getClientJS } from '../src/browser-bundle.js';

const CLIENT_JS = getClientJS().toString();

type Frame = Record<string, unknown>;

class FakeWebSocket {
  static last: FakeWebSocket | undefined;
  readonly sent: Frame[] = [];
  readyState = 0;
  onopen: (() => void) | null = null;
  onmessage: ((e: { data: string }) => void) | null = null;
  onclose: (() => void) | null = null;
  onerror: (() => void) | null = null;
  constructor(readonly url: string) {
    FakeWebSocket.last = this;
    queueMicrotask(() => { this.readyState = 1; this.onopen?.(); });
  }
  send(data: string) { this.sent.push(JSON.parse(data) as Frame); }
  close() { this.readyState = 3; this.onclose?.(); }
  /** A frame from the proxy. */
  deliver(frame: Frame) { this.onmessage?.({ data: JSON.stringify(frame) }); }
  /** Answer the last client frame with the given action/data, echoing its _ref. */
  ack(action: string, data?: unknown) {
    const last = this.sent.at(-1)!;
    this.deliver({ topic: last.topic, action, _ref: last._ref, ...(data === undefined ? {} : { data }) });
  }
}

interface Mesh { state: string; join(): Promise<void>; members(): unknown[]; send(d: unknown): void }
interface Client {
  connect(): void;
  subscribe(t: string): Promise<unknown>;
  unsubscribe(t: string): Promise<unknown>;
  mesh(t: string, o?: unknown): Mesh;
}

const tick = () => new Promise((r) => setTimeout(r, 0));

async function connectedClient(): Promise<{ client: Client; ws: FakeWebSocket }> {
  const context: Record<string, unknown> = {
    WebSocket: FakeWebSocket,
    location: { origin: 'http://proxy.test', href: 'http://proxy.test/', protocol: 'http:', host: 'proxy.test' },
    console, setTimeout, clearTimeout, queueMicrotask, crypto: globalThis.crypto, URL,
    // Not a browser with WebRTC: the mesh must still route signals without one.
  };
  vm.createContext(context);
  vm.runInContext(CLIENT_JS, context);
  const MessageClient = context.MessageClient as new (o: unknown) => Client;
  const client = new MessageClient({ transport: 'websocket', reconnect: false, baseUrl: 'http://proxy.test' });
  client.connect();
  await tick(); await tick();
  const ws = FakeWebSocket.last!;
  ws.deliver({ connectionId: 'me', callbackUrl: '/cb', messageUrl: '/m' });
  await tick();
  return { client, ws };
}

/** Subscribe and join `doc.1`'s mesh, answering as the proxy would. */
async function joined(client: Client, ws: FakeWebSocket): Promise<Mesh> {
  const sub = client.subscribe('doc.1'); ws.ack('subscribed'); await sub;
  const mesh = client.mesh('doc.1');
  const join = mesh.join(); await tick();
  ws.ack('signaled', { connectionId: 'me', writer: true, iceServers: [], candidates: 'lan' });
  await join;
  return mesh;
}

describe('client.mesh() wiring, in the real bundle', () => {
  it('joining sends a hello signal for the topic', async () => {
    const { client, ws } = await connectedClient();
    await joined(client, ws);
    expect(ws.sent.find((f) => f.action === 'signal')).toMatchObject({ topic: 'doc.1', action: 'signal', data: { type: 'hello' } });
  });

  it('⚠ an addressed signal keeps its `to` on the wire', async () => {
    const { client, ws } = await connectedClient();
    await joined(client, ws);
    // A broadcast hello from a peer whose key sorts BEFORE ours: it will offer,
    // so we answer with a hello addressed to it.
    ws.deliver({ topic: 'doc.1', action: 'signal', from: 'aa-peer', writer: true, data: { type: 'hello', peer: 'aa' } });
    await tick();
    const reply = ws.sent.filter((f) => f.action === 'signal').at(-1)!;
    expect(reply).toMatchObject({ to: 'aa-peer', data: { type: 'hello', toPeer: 'aa' } });
  });

  it('a signal reaches the mesh, never the topic listeners', async () => {
    const { client, ws } = await connectedClient();
    const mesh = await joined(client, ws);
    const topicMessages: unknown[] = [];
    (client as unknown as { on(e: string, h: (m: unknown) => void): void }).on('topic', (m) => topicMessages.push(m));
    ws.deliver({ topic: 'doc.1', action: 'signal', from: 'zz-peer', writer: true, data: { type: 'hello', peer: 'zz' } });
    await tick();
    expect(mesh.members()).toHaveLength(1);
    expect(topicMessages).toEqual([]);
  });

  it('⚠ unsubscribing suspends the mesh — send fails loudly — and re-subscribing rejoins it', async () => {
    const { client, ws } = await connectedClient();
    const mesh = await joined(client, ws);
    const unsub = client.unsubscribe('doc.1');
    expect(mesh.state).toBe('disconnected');
    expect(() => mesh.send('x')).toThrow(/disconnected/);
    ws.ack('unsubscribed'); await unsub;

    const sub = client.subscribe('doc.1'); ws.ack('subscribed'); await sub;
    await tick();
    expect(ws.sent.at(-1)).toMatchObject({ action: 'signal', data: { type: 'hello' } });
    ws.ack('signaled', { connectionId: 'me', writer: true, iceServers: [], candidates: 'lan' });
    await tick(); await tick();
    expect(mesh.state).toBe('joined');
  });

  it('a revoked subscription closes its mesh', async () => {
    const { client, ws } = await connectedClient();
    const mesh = await joined(client, ws);
    ws.deliver({ topic: 'doc.1', action: 'revoked' });
    expect(mesh.state).toBe('closed');
  });

  it('without WebRTC the mesh still works — relayed, never crashing', async () => {
    const { client, ws } = await connectedClient();
    const mesh = await joined(client, ws);
    // A later key: we would offer, and there is no RTCPeerConnection here.
    ws.deliver({ topic: 'doc.1', action: 'signal', from: 'zz-peer', writer: true, data: { type: 'hello', peer: 'zz' } });
    await tick();
    expect(mesh.members()).toEqual([expect.objectContaining({ connectionId: 'zz-peer', direct: false })]);
    mesh.send({ cursor: 3 });
    expect(ws.sent.at(-1)).toMatchObject({ action: 'signal', data: { type: 'relay', payload: { cursor: 3 } } });
  });
});
